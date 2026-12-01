import docker


class DockerClient:
    def __init__(self):
        self.client = docker.from_env()

    def get_targets(self):
        """
        Get all containers that have the label "chaos.monkey.enabled=true"
        """
        containers = self.client.containers.list(
            filters={"label": "chaos.monkey.enabled=true"})
        return containers

    def kill(self, container):
        """
        Kill the given container.
        """
        container.kill()