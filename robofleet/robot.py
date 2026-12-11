"""Publish a simulated robot's telemetry and expose the local ROS health check."""
import json
import math
import os
import signal
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer


class Simulation:
    def __init__(self, robot_id):
        self.robot_id = robot_id
        self.battery = 100.0
        self.position = 0.0

    def step(self, elapsed, dt):
        velocity = (0.5 + 0.2 * math.sin(elapsed)) if self.battery > 0 else 0.0
        self.position += velocity * dt
        self.battery = max(0.0, self.battery - 0.025 * dt)
        status = "depleted" if self.battery == 0 else "low_battery" if self.battery < 20 else "operational"
        return {
            "robot_id": self.robot_id, "battery_pct": round(self.battery, 3),
            "velocity_mps": velocity, "position_m": self.position, "status": status,
        }


class Health:
    def __init__(self, robot_id, hz):
        self.robot_id = robot_id
        self.session = uuid.uuid4().hex
        self.ready_age = max(2, 3 / hz)
        self.live_age = max(5, 5 / hz)
        self.lock = threading.Lock()
        self.last_publish = self.last_receive = float("-inf")
        self.received = 0

    def published(self):
        with self.lock:
            self.last_publish = time.monotonic()

    def received_message(self, message):
        with self.lock:
            if message["session"] == self.session and message["robot_id"] == self.robot_id:
                self.last_receive = time.monotonic()
                self.received += 1

    def snapshot(self):
        with self.lock:
            now = time.monotonic()
            live = now - self.last_publish <= self.live_age
            return {
                "robot_id": self.robot_id, "session": self.session,
                "live": live, "ready": live and now - self.last_receive <= self.ready_age,
                "telemetry_received": self.received,
                "clock_s": now,
            }


def http_handler(health):
    class Handler(BaseHTTPRequestHandler):
        timeout = 1

        def do_GET(self):
            path = self.path.partition("?")[0]
            check = {"/livez": "live", "/readyz": "ready"}.get(path)
            if check is None:
                self.send_error(404)
                return
            data = health.snapshot()
            body = json.dumps(data).encode()
            self.send_response(200 if data[check] else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass  # Keep kubelet probe requests out of robot logs.

    return Handler


def main():
    import rclpy
    from rclpy.executors import ExternalShutdownException
    from std_msgs.msg import String

    robot_id = os.environ.get("ROBOT_ID", "local-robot")
    hz = float(os.environ.get("TELEMETRY_HZ", "5"))
    if not 0.5 <= hz <= 20:
        raise ValueError("TELEMETRY_HZ must be between 0.5 and 20")

    simulation = Simulation(robot_id)
    health = Health(robot_id, hz)
    rclpy.init()
    # Only an operator with container exec access can trigger the test crash.
    signal.signal(signal.SIGUSR1, lambda *_: os._exit(42))
    node = rclpy.create_node("sim_robot")
    publisher = node.create_publisher(String, "telemetry", 10)
    node.create_subscription(
        String, "telemetry", lambda message: health.received_message(json.loads(message.data)), 10,
    )
    start = previous = time.monotonic()

    def publish():
        nonlocal previous
        now = time.monotonic()
        sample = simulation.step(now - start, now - previous)
        previous = now
        sample["session"] = health.session
        publisher.publish(String(data=json.dumps(sample)))
        health.published()

    node.create_timer(1 / hz, publish)
    with HTTPServer(("0.0.0.0", 8080), http_handler(health)) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        node.get_logger().info(f"Robot {robot_id} publishing at {hz:g} Hz")
        try:
            rclpy.spin(node)
        except (ExternalShutdownException, KeyboardInterrupt):
            pass
        finally:
            server.shutdown()
            thread.join()
            node.destroy_node()
            rclpy.try_shutdown()


if __name__ == "__main__":
    main()
