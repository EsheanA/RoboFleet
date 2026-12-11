# RoboFleet

RoboFleet runs simulated robots on a local Kubernetes cluster. Each robot publishes battery level, velocity, position, and operating status over ROS 2.

## Why I built this

I wanted to see how Kubernetes brings robot workloads back after a crash, and how to verify that the robot is producing telemetry again.

## Features

- Scale the fleet through a Kubernetes Deployment.
- Check robot health using recent ROS 2 publishes and subscriber deliveries.
- Test container restarts and pod replacements and record recovery time as JSON.

## Tech stack

Python, ROS 2 Humble, Docker, Kubernetes, and kind.

## Architecture

- **Robot** runs a ROS 2 publisher and subscriber in each pod. HTTP endpoints report whether messages are still being sent and received.
- **Deployment** manages replicas. The ConfigMap sets the telemetry rate, and the pod name identifies the robot.
- **Benchmark** scales the fleet, injects faults, and reads readiness and telemetry counters through the Kubernetes API.

## How it works

1. The deployment script builds the Docker image, loads it into kind, and starts the requested number of pods.
2. Each robot publishes telemetry on its local ROS 2 topic. Its subscriber confirms delivery.
3. The benchmark crashes a container or deletes a pod. It records recovery once the fleet is ready and the affected workload delivers telemetry in a new session.

## Running the project

Start Docker and install kind, kubectl, and Python 3.10 or newer.

```bash
./scripts/fleet.sh deploy 2
./scripts/fleet.sh monitor
./scripts/fleet.sh scale 5
```

Run the Python tests and the short benchmark from the project directory.

```bash
python3 -m unittest discover -s tests -v
python3 scripts/benchmark.py --sizes 1 5 --trials 4 --seed 42 --output results/smoke.json
```

For the live tests, set `ROBOFLEET_INTEGRATION=1` when running the test command with the fleet deployed. To remove the test cluster, run `./scripts/fleet.sh teardown --cluster`.

## Benchmark results

Five pods reached Ready in **2.93 seconds** using a preloaded image and delivered about **25 ROS 2 messages per second**. Both container restarts and both pod replacements recovered within **4 seconds**. [Benchmark results](results/smoke-baseline.json)

## What I learned

This project was a way to practice Kubernetes readiness probes, ROS 2 delivery checks, and recovery testing across container and pod failures.

## Limitations

- Telemetry stays inside each pod.
- Restarting a robot resets its simulated state. Replacing its pod also changes its ID.
- The benchmark used a local kind cluster and a preloaded image.
