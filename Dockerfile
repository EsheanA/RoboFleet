FROM ros:humble-ros-base-jammy
ENV PYTHONUNBUFFERED=1 ROS_LOCALHOST_ONLY=1 ROS_LOG_DIR=/tmp/ros
WORKDIR /app
COPY robofleet/robot.py .
USER 10001:10001
EXPOSE 8080
# The inherited ROS entrypoint sources Humble, then execs this as PID 1.
CMD ["python3", "robot.py"]
