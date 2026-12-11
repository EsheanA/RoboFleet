"""Live suite for a deployed RoboFleet on a disposable local cluster."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from scripts.benchmark import Fleet, ROOT, steady


@unittest.skipUnless(os.environ.get("ROBOFLEET_INTEGRATION") == "1", "requires a running local RoboFleet deployment")
class ClusterTests(unittest.TestCase):
    def setUp(self):
        self.fleet = Fleet(
            os.environ.get("KUBE_CONTEXT", "kind-robofleet"),
            os.environ.get("KUBE_NAMESPACE", "robofleet"),
        )

    def test_ros_publication_and_unique_identity(self):
        pods = self.fleet.pods()
        self.assertGreaterEqual(len(pods), 2, "Deploy two ready pods before running the live suite.")
        self.assertTrue(steady(pods, len(pods)))
        samples = [self.fleet.probe(pod) for pod in pods]
        self.assertEqual(len({data["robot_id"] for data in samples}), len(pods))
        self.assertEqual(len({data["session"] for data in samples}), len(pods))
        payload = subprocess.check_output(
            self.fleet.kubectl + ["--request-timeout=0", "exec", pods[0].name, "-c", "robot", "--",
                                 "bash", "-c", ". /opt/ros/humble/setup.bash; ros2 topic echo /telemetry std_msgs/msg/String --once --full-length --no-daemon"],
            text=True, timeout=30,
        )
        for field in ("battery_pct", "velocity_mps", "position_m", "status", pods[0].name):
            self.assertIn(field, payload)

    def test_provisioning_and_both_recovery_paths(self):
        replicas = lambda: json.loads(self.fleet.kube("get", "deployment/robofleet", "-o", "json"))["spec"]["replicas"]
        original = replicas()
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "smoke.json"
            run = subprocess.run(
                [sys.executable, str(ROOT / "scripts/benchmark.py"), "--sizes", "1", "2", "--trials", "2",
                 "--sample-seconds", "3", "--timeout", "45", "--output", str(output)],
                text=True, capture_output=True, timeout=360,
            )
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)
            report = json.loads(output.read_text())
        self.assertEqual([size["ready_pods"] for size in report["sizes"]], [1, 2])
        for mode in ("container_restart", "pod_replacement"):
            self.assertEqual(report["recovery"][mode]["successful"], 1)
        self.assertEqual(replicas(), original)
