"""Starts copies of the application and talks to their API. Needs only Python 3.9+."""

import json
import os
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

JAR = Path(__file__).parent.parent / "target" / "job-scheduler.jar"


class Copy:
    """One running copy of the application."""

    def __init__(self, port, settings):
        if not JAR.exists():
            raise SystemExit("Build the application first: ./mvnw package -DskipTests")
        self.url = f"http://127.0.0.1:{port}"
        self.log = tempfile.NamedTemporaryFile("w+", suffix=f"-{port}.log", delete=False)
        command = ["java", "-jar", str(JAR), f"--server.port={port}"]
        command += [f"--{name}={value}" for name, value in settings.items()]
        self.process = subprocess.Popen(command, stdout=self.log, stderr=subprocess.STDOUT, env=os.environ)

    def wait_until_ready(self, seconds=60):
        deadline = time.time() + seconds
        while time.time() < deadline:
            if self.process.poll() is not None:
                break
            try:
                if call(f"{self.url}/actuator/health")["status"] == "UP":
                    return
            except (urllib.error.URLError, ConnectionError):
                pass
            time.sleep(0.3)
        self.kill()
        raise SystemExit(f"A copy did not start. Is the database running? See {self.log.name}")

    def kill(self):
        """Ends the process at once, like a power cut. It gets no chance to clean up."""
        self.process.kill()
        self.process.wait()


def start_copies(count, first_port=8081, **settings):
    copies = [Copy(first_port + i, settings) for i in range(count)]
    for copy in copies:
        copy.wait_until_ready()
    return copies


def call(url, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def create_jobs(copies, bodies):
    """Sends the jobs to all copies in turn and returns their ids."""
    with ThreadPoolExecutor(16) as pool:
        return list(pool.map(
            lambda item: call(f"{copies[item[0] % len(copies)].url}/api/jobs", item[1])["id"], enumerate(bodies)))


def unfinished(url):
    counts = call(f"{url}/api/overview")["counts"]
    return counts["QUEUED"] + counts["RUNNING"]


def all_jobs(url, first_id):
    """Every job from first_id on, read page by page."""
    jobs, before = [], ""
    while True:
        page = call(f"{url}/api/jobs?limit=200{before}")
        jobs += [job for job in page if job["id"] >= first_id]
        if len(page) < 200 or page[-1]["id"] < first_id:
            return jobs
        before = f"&before={page[-1]['id']}"
