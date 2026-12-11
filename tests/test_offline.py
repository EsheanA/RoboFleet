"""Socket-free checks of robot behavior, probe HTTP responses, and benchmark logic."""
from dataclasses import replace
from io import BytesIO
import json
import unittest
from unittest.mock import patch

from robofleet.robot import Health, Simulation, http_handler
from scripts.benchmark import Pod, delivery_rates, recovered_pod, steady, summarize, wait_for


def request(health, path):
    class MemorySocket:
        def settimeout(self, timeout):
            pass

        def makefile(self, *args):
            return BytesIO(f"GET {path} HTTP/1.0\r\nHost: test\r\n\r\n".encode())

        def sendall(self, data):
            response.write(data)

    response = BytesIO()
    http_handler(health)(MemorySocket(), ("127.0.0.1", 0), None)
    headers, body = response.getvalue().split(b"\r\n\r\n", 1)
    return int(headers.splitlines()[0].split()[1]), body


class RobotTests(unittest.TestCase):
    def test_simulation_payload(self):
        sim = Simulation("robot-a")
        current = sim.step(0, 1)
        self.assertEqual(current, {
            "robot_id": "robot-a", "battery_pct": 99.975,
            "velocity_mps": 0.5, "position_m": 0.5, "status": "operational",
        })

    def test_simulation_battery_transitions(self):
        sim = Simulation("robot-a")
        for input_dt, expected in [(0, "operational"), (3300, "low_battery"), (700, "depleted")]:
            with self.subTest(expected=expected):
                self.assertEqual(sim.step(0, input_dt)["status"], expected)
        self.assertEqual(sim.step(1, 1)["velocity_mps"], 0)

    def test_probe_lifecycle(self):
        health = Health("robot-a", 5)
        with patch("robofleet.robot.time.monotonic", return_value=0) as clock:
            for live, ready, action in [
                (503, 503, lambda: None),
                (200, 503, health.published),
                (200, 200, lambda: health.received_message({"session": health.session, "robot_id": "robot-a"})),
                (200, 503, lambda: setattr(clock, "return_value", 3)),
                (503, 503, lambda: setattr(clock, "return_value", 6)),
            ]:
                with self.subTest(live=live, ready=ready):
                    action()
                    self.assertEqual(request(health, "/livez")[0], live)
                    self.assertEqual(request(health, "/readyz")[0], ready)
            self.assertEqual(request(health, "/missing")[0], 404)
            self.assertEqual(json.loads(request(health, "/readyz")[1])["telemetry_received"], 1)

    def test_probe_rejects_other_robot_or_session(self):
        health = Health("robot-a", 5)
        health.published()
        for session, robot_id in [("old", "robot-a"), (health.session, "robot-b")]:
            with self.subTest(session=session, robot_id=robot_id):
                health.received_message({"session": session, "robot_id": robot_id})
                self.assertEqual(health.snapshot()["telemetry_received"], 0)
                self.assertFalse(health.snapshot()["ready"])

    def test_probe_accepts_query_parameters(self):
        health = Health("robot-a", 5)
        health.published()
        health.received_message({"session": health.session, "robot_id": "robot-a"})

        self.assertEqual(request(health, "/livez?timeout=5s")[0], 200)
        status, body = request(health, "/readyz?timeout=5s")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["telemetry_received"], 1)


class BenchmarkTests(unittest.TestCase):
    def setUp(self):
        self.target = Pod("robot-a", "uid-a", "node", True, 0, "old", None)
        self.peer = Pod("robot-b", "uid-b", "node", True, 0, "peer", None)
        self.baseline = {self.target.uid, self.peer.uid}

    def test_pending_and_terminating_do_not_count_ready(self):
        raw = {"metadata": {"name": "robot-a", "uid": "uid-a"}, "spec": {}}
        self.assertFalse(Pod.read(raw).ready)
        raw["metadata"]["deletionTimestamp"] = "now"
        raw["status"] = {
            "containerStatuses": [{"name": "robot", "ready": True}],
            "conditions": [{"type": "Ready", "status": "True"}],
        }
        self.assertFalse(Pod.read(raw).ready)
        self.assertFalse(steady([self.target, Pod.read(raw)], 2))

    def test_detects_restart_only_with_new_container_and_crash_exit(self):
        new = replace(self.target, restarts=1, container="new", exit_code=42)
        classify = lambda candidate: recovered_pod([candidate, self.peer], self.baseline, self.target, "container_restart")
        self.assertEqual(classify(new), new)
        for candidate in (self.target, replace(new, exit_code=137), replace(new, ready=False),
                          replace(new, uid="other"), replace(new, container="old")):
            with self.subTest(candidate=candidate):
                self.assertIsNone(classify(candidate))

    def test_detects_pod_replacement_only_after_target_leaves(self):
        new = replace(self.target, name="robot-c", uid="uid-c", container="new")
        classify = lambda pods: recovered_pod(pods, self.baseline, self.target, "pod_replacement")
        self.assertEqual(classify([new, self.peer]), new)
        for pods in ([new, self.target], [new, self.target, self.peer], [replace(new, ready=False), self.peer],
                     [new, replace(self.peer, uid="uid-d")]):
            with self.subTest(pods=pods):
                self.assertIsNone(classify(pods))

    def test_delivery_counts_same_session_only(self):
        start = {"session": "same", "telemetry_received": 10, "clock_s": 2}
        end = dict(start, telemetry_received=35, clock_s=7)
        self.assertEqual(delivery_rates({"a": start}, {"a": end}), [5])
        for bad_end in ({}, {"a": {"error": "proxy"}}, {"a": dict(end, session="different")},
                        {"a": dict(end, telemetry_received=0)}, {"a": dict(end, clock_s=2)}):
            with self.subTest(bad_end=bad_end):
                self.assertEqual(delivery_rates({"a": start}, bad_end), [])

    def test_summary_quantiles_and_failures(self):
        records = [{"recovered": True, "injected": True, "latency_s": i} for i in range(1, 21)]
        records += [{"recovered": False, "injected": True}, {"recovered": False, "injected": False}]
        self.assertEqual(summarize(records), {
            "trials": 22, "injected": 21, "successful": 20, "success_pct": 90.91,
            "median_s": 10.5, "p95_s": 19, "max_s": 20,
        })
        self.assertIsNone(summarize([])["success_pct"])
        self.assertEqual(summarize(records[-2:])["success_pct"], 0)

    def test_wait_rejects_observation_returned_after_deadline(self):
        with patch("scripts.benchmark.time.monotonic", side_effect=[0, 2, 2]):
            with patch("scripts.benchmark.time.sleep"):
                with self.assertRaises(TimeoutError):
                    wait_for(lambda: "ready", bool, 1)
