import os
import random
import signal
import threading
import time
from docker_client import DockerClient
import logging

INITIAL_DELAY_SECONDS = int(os.environ["INITIAL_DELAY_SECONDS"])
MIN_INTERVAL_SECONDS = int(os.environ["MIN_INTERVAL_SECONDS"])
MAX_INTERVAL_SECONDS = int(os.environ["MAX_INTERVAL_SECONDS"])

GATEWAY_CONTAINER = "gateway"

class ChaosMonkey:
    """
    ChaosMonkey class that randomly kills containers with the label "chaos.monkey.enabled=true" at random intervals. It uses a Docker client to interact with the Docker API and perform the container kills.
    """
    def __init__(self, docker_client):
        """
        Initialize the ChaosMonkey with a Docker client.
        """
        self.docker_client = docker_client
        self._stop_event = threading.Event()

    def stop(self, signum=None, frame=None):
        """
        Stop the Chaos Monkey process gracefully when a termination signal is received.
        """
        logging.info("Received termination signal. Stopping Chaos Monkey...")
        self._stop_event.set()

    def run(self):
        """
        Run the Chaos Monkey process. It waits for an initial delay, then continuously selects a random target container to kill at random intervals.
        """
        if self._stop_event.wait(INITIAL_DELAY_SECONDS):
            return
        while not self._stop_event.is_set():
            targets = [t for t in self.docker_client.get_targets() if t.name != GATEWAY_CONTAINER]
            if targets:
                target = random.choice(targets)
                logging.info("Killing container: %s", target.name)
                self.docker_client.kill(target)
            else:
                logging.info("No targets found to kill.")
            interval = random.randint(MIN_INTERVAL_SECONDS, MAX_INTERVAL_SECONDS)
            logging.info("Next kill in %d seconds", interval)
            self._stop_event.wait(interval)

def main():
    logging.basicConfig(level=logging.INFO)
    logging.info( "Chaos Monkey started. Initial delay: %d seconds", INITIAL_DELAY_SECONDS)
    docker_client = DockerClient()
    chaos_monkey = ChaosMonkey(docker_client)
    signal.signal(signal.SIGTERM, chaos_monkey.stop)
    signal.signal(signal.SIGINT, chaos_monkey.stop)
    chaos_monkey.run()

   
if __name__ == "__main__":
    main()