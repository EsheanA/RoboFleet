#!/usr/bin/env python3
"""Measure Kubernetes provisioning, local ROS 2 delivery, and workload recovery."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from itertools import cycle, islice
import json
import math
import os
from pathlib import Path
import random
import statistics
import subprocess
import sys
import time

SELECTOR = "app.kubernetes.io/name=robofleet"
ROOT = Path(__file__).resolve().parents[1]


@dataclass
class Pod:
    name: str
    uid: str
    node: str
    ready: bool
    restarts: int
    container: str
    exit_code: int | None

    @classmethod
    def read(cls, data):
        meta, status = data["metadata"], data.get("status", {})
        robot = next((c for c in status.get("containerStatuses", []) if c["name"] == "robot"), {})
        ready = robot.get("ready", False) and any(
            c["type"] == "Ready" and c["status"] == "True" for c in status.get("conditions", [])
        )
        return cls(
            meta["name"], meta["uid"], data["spec"].get("nodeName", ""),
            ready and "deletionTimestamp" not in meta, robot.get("restartCount", 0),
            robot.get("containerID", ""), robot.get("lastState", {}).get("terminated", {}).get("exitCode"),
        )


class Fleet:
    def __init__(self, context, namespace):
        self.namespace = namespace
        self.kubectl = ["kubectl", "--context", context, "-n", namespace, "--request-timeout=5s"]

    def kube(self, *args):
        result = subprocess.run(self.kubectl + list(args), capture_output=True, text=True, timeout=10)
        if result.returncode:
            raise RuntimeError(result.stderr.strip() or result.stdout.strip() or f"kubectl exit {result.returncode}")
        return result.stdout

    def pods(self):
        return [Pod.read(p) for p in json.loads(self.kube("get", "pods", "-l", SELECTOR, "-o", "json"))["items"]]

    def scale(self, replicas):
        self.kube("scale", "deployment/robofleet", f"--replicas={replicas}")

    def probe(self, pod):
        route = f"/api/v1/namespaces/{self.namespace}/pods/{pod.name}:8080/proxy/readyz"
        # Keep timeout enforcement in subprocess.run so kubectl adds no timeout query to the app URL.
        data = json.loads(self.kube("get", "--raw", route, "--request-timeout=0"))
        if not (data["ready"] and data["robot_id"] == pod.name and data["telemetry_received"] > 0):
            raise RuntimeError(f"Unhealthy or unexpected robot identity for {pod.name}")
        return data

    def samples(self, pods):
        def read(pod):
            try:
                return self.probe(pod)
            except (RuntimeError, subprocess.TimeoutExpired) as error:
                return {"error": str(error)}

        with ThreadPoolExecutor(max_workers=12) as pool:
            return dict(zip((p.uid for p in pods), pool.map(read, pods)))

    def resources(self, pods):
        readings = {}
        errors = []
        for node in sorted({p.node for p in pods}):
            try:
                data = json.loads(self.kube("get", "--raw", f"/api/v1/nodes/{node}/proxy/stats/summary"))
                readings.update({p["podRef"]["uid"]: p for p in data["pods"]})
            except (RuntimeError, subprocess.TimeoutExpired) as error:
                errors.append(str(error))
        # The benchmark uses one application container per pod.
        containers = [c for p in pods for c in readings.get(p.uid, {}).get("containers", []) if c["name"] == "robot"]
        cpu = [c["cpu"]["usageNanoCores"] / 1e6 for c in containers if "usageNanoCores" in c.get("cpu", {})]
        mem = [c["memory"]["workingSetBytes"] / 2**20 for c in containers if "workingSetBytes" in c.get("memory", {})]
        return {
            "cpu_millicores": round(sum(cpu), 3) if len(cpu) == len(pods) else None,
            "memory_mib": round(sum(mem), 3) if len(mem) == len(pods) else None,
            "cpu_pods": len(cpu), "memory_pods": len(mem), "metrics_errors": errors,
        }


def wait_for(observe, predicate, deadline):
    while time.monotonic() < deadline:
        value = observe()
        if predicate(value) and time.monotonic() <= deadline:
            return value
        time.sleep(0.25)
    raise TimeoutError("Readiness was not observed before the deadline")


def steady(pods, expected):
    return len(pods) == expected and all(p.ready for p in pods)


def delivery_rates(initial, final):
    rates = []
    for uid, old in initial.items():
        new = final.get(uid, {})
        if "error" in old or "error" in new or not new or old["session"] != new["session"]:
            continue
        dt = new["clock_s"] - old["clock_s"]
        delta = new["telemetry_received"] - old["telemetry_received"]
        if dt > 0 and delta >= 0:
            rates.append(delta / dt)
    return rates


def measure_size(fleet, size, timeout, sample_seconds):
    fleet.scale(0)
    wait_for(fleet.pods, lambda pods: not pods, time.monotonic() + timeout)
    start = time.monotonic()
    fleet.scale(size)
    try:
        pods = wait_for(fleet.pods, lambda current: steady(current, size), start + timeout)
    except TimeoutError as error:
        return {"replicas": size, "ready_pods": sum(p.ready for p in fleet.pods()), "error": str(error)}
    result = {"replicas": size, "ready_pods": size, "scale_to_ready_s": round(time.monotonic() - start, 3)}
    first = fleet.samples(pods)
    time.sleep(sample_seconds)
    last = fleet.samples(pods)
    rates = delivery_rates(first, last)
    return result | fleet.resources(pods) | {
        "sample_seconds": sample_seconds, "telemetry_pods": len(rates),
        "telemetry_pods_with_delivery": sum(rate > 0 for rate in rates),
        "observed_telemetry_messages_s": round(sum(rates), 3) if rates else None,
        "telemetry_errors": sorted({data["error"] for data in (*first.values(), *last.values()) if "error" in data}),
        "ready_pods_after_sampling": sum(p.ready for p in fleet.pods()),
    }


def recovered_pod(pods, baseline, target, mode):
    if not steady(pods, len(baseline)):
        return None
    current = {pod.uid: pod for pod in pods}
    if mode == "container_restart":
        pod = current.get(target.uid)
        if (pod and current.keys() == baseline and pod.container != target.container
                and pod.restarts > target.restarts and pod.exit_code == 42):
            return pod
    elif baseline - current.keys() == {target.uid}:
        return next(current[uid] for uid in current.keys() - baseline)
    return None


def trial(fleet, size, mode, rng, timeout):
    record = {"type": mode, "recovered": False, "injected": False}
    try:
        pods = wait_for(fleet.pods, lambda current: steady(current, size), time.monotonic() + timeout)
    except TimeoutError as error:
        return record | {"error": str(error)}

    target = rng.choice(sorted(pods, key=lambda pod: pod.name))
    try:
        previous = fleet.probe(target)
    except (RuntimeError, subprocess.TimeoutExpired) as error:
        return record | {"target": target.name, "error": str(error)}
    record |= {"target": target.name, "target_uid": target.uid, "before_restarts": target.restarts}
    baseline = {p.uid for p in pods}
    start = time.monotonic()
    try:
        if mode == "container_restart":
            fleet.kube("exec", target.name, "-c", "robot", "--", "sh", "-c", "kill -USR1 1")
        else:
            fleet.kube("delete", "pod", target.name, "--wait=false")
        record["injected"] = True
    except (RuntimeError, subprocess.TimeoutExpired) as error:
        # A successful crash can disconnect kubectl exec before it returns.
        record["inject_command_error"] = str(error)

    def observe():
        replacement = recovered_pod(fleet.pods(), baseline, target, mode)
        if replacement:
            try:
                current = fleet.probe(replacement)
                if current["session"] != previous["session"]:
                    return replacement
            except (RuntimeError, subprocess.TimeoutExpired):
                pass
        return None

    try:
        pod = wait_for(observe, bool, start + timeout)
        return record | {
            "injected": True, "recovered": True, "latency_s": round(time.monotonic() - start, 3),
            "recovered_pod": pod.name, "recovered_uid": pod.uid, "after_restarts": pod.restarts,
        }
    except TimeoutError as error:
        return record | {"error": str(error)}


def summarize(records):
    times = sorted(r["latency_s"] for r in records if r["recovered"])
    return {
        "trials": len(records), "injected": sum(r["injected"] for r in records), "successful": len(times),
        "success_pct": round(100 * len(times) / len(records), 2) if records else None,
        "median_s": round(statistics.median(times), 3) if times else None,
        "p95_s": times[math.ceil(len(times) * 0.95) - 1] if times else None,
        "max_s": times[-1] if times else None,
    }


def run(args):
    fleet = Fleet(args.context, args.namespace)
    report = {
        "context": args.context, "namespace": args.namespace, "seed": args.seed,
        "requested_trials": args.trials, "timeout_s": args.timeout, "requested_sizes": args.sizes,
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "sizes": [], "trials": [], "recovery": {}, "status": "running",
    }

    def save():
        args.output.parent.mkdir(parents=True, exist_ok=True)
        temp = args.output.with_suffix(args.output.suffix + ".tmp")
        temp.write_text(json.dumps(report, indent=2) + "\n")
        temp.replace(args.output)

    save()
    original = None
    try:
        deployment = json.loads(fleet.kube("get", "deployment/robofleet", "-o", "json"))
        original = deployment["spec"]["replicas"]
        report["image"] = deployment["spec"]["template"]["spec"]["containers"][0]["image"]
        report["kubernetes"] = json.loads(fleet.kube("version", "-o", "json"))["serverVersion"]["gitVersion"]
        for size in args.sizes:
            result = measure_size(fleet, size, args.timeout, args.sample_seconds)
            report["sizes"].append(result)
            print(json.dumps(result), flush=True)
            save()
        usable = [s["replicas"] for s in report["sizes"] if s.get("telemetry_pods_with_delivery") == s["replicas"]]
        if args.trials and not usable:
            raise RuntimeError("No tested size had full telemetry coverage; check pod proxy permissions and robot health.")
        if args.trials:
            size = report["failure_fleet_size"] = max(usable)
            fleet.scale(size)
            rng = random.Random(args.seed)
            modes = list(islice(cycle(("container_restart", "pod_replacement")), args.trials))
            rng.shuffle(modes)
            for mode in modes:
                result = trial(fleet, size, mode, rng, args.timeout)
                report["trials"].append(result)
                print(json.dumps(result), flush=True)
                save()
        report["status"] = "complete"
    except (RuntimeError, subprocess.TimeoutExpired, TimeoutError, OSError, KeyboardInterrupt) as error:
        report["status"], report["error"] = "incomplete", str(error) or type(error).__name__
        print(report["error"], file=sys.stderr)
    finally:
        for mode in ("container_restart", "pod_replacement"):
            report["recovery"][mode] = summarize([r for r in report["trials"] if r["type"] == mode])
        if original is not None:
            try:
                fleet.scale(original)
            except (RuntimeError, subprocess.TimeoutExpired) as error:
                report["restore_error"] = str(error)
        save()
    complete_sizes = all(s.get("telemetry_pods_with_delivery") == s.get("ready_pods_after_sampling")
                         == s["replicas"] for s in report["sizes"])
    return int(report["status"] != "complete" or "restore_error" in report or not complete_sizes
               or any(not r["recovered"] for r in report["trials"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default=os.getenv("KUBE_CONTEXT", "kind-robofleet"))
    parser.add_argument("--namespace", default=os.getenv("KUBE_NAMESPACE", "robofleet"))
    parser.add_argument("--sizes", nargs="+", type=int, default=[1, 5, 10, 25, 50])
    parser.add_argument("--trials", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--timeout", type=float, default=90)
    parser.add_argument("--sample-seconds", type=float, default=15)
    parser.add_argument("--output", type=Path, default=ROOT / "results" / "benchmark.json")
    args = parser.parse_args()
    if (not 0 <= args.trials <= 100 or min(args.sizes) < 1
            or not math.isfinite(args.timeout) or args.timeout <= 0
            or not math.isfinite(args.sample_seconds) or args.sample_seconds <= 0):
        parser.error("Require 0–100 trials, positive sizes, and finite positive time limits.")
    raise SystemExit(run(args))


if __name__ == "__main__":
    main()
