"""Run with an isolated test etcd. Creates one fresh, empty HA namespace.

    python3 memory_ha_listener_smoke.py --etcd HOST:PORT --master PATH

No running Master is signalled. Only subprocesses created here are stopped.
The namespace (two small configuration keys) is intentionally not reused.
"""

import argparse
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path


def wait_for(predicate, timeout, description):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise TimeoutError(description)
        time.sleep(0.1)


def run(master, etcd, port, output):
    cluster = "listener-smoke-" + uuid.uuid4().hex
    peers = "127.0.0.1,127.0.0.2,127.0.0.3"

    def start(log, members=peers):
        return subprocess.Popen(
            [
                master,
                "--enable_memory_ha=true",
                "--memory_ha_member_id=0",
                "--cluster_id=" + cluster,
                "--etcd_endpoints=" + etcd,
                "--memory_ha_peers=" + members,
                "--rpc_address=127.0.0.1",
                f"--rpc_port_base={port}",
                f"--replication_port_base={port + 10}",
                f"--metrics_port={port + 20}",
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

    def healthy():
        try:
            url = f"http://127.0.0.1:{port + 20}/healthz"
            with urllib.request.urlopen(url, timeout=0.5) as response:
                return response.status == 200
        except urllib.error.URLError:
            return False

    def finish(proc):
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)

    with output.open("wb") as log, socket.socket() as blocker:
        blocker.bind(("127.0.0.1", port + 10))
        blocker.listen()
        proc = start(log)
        try:
            wait_for(
                lambda: b"HA_LISTEN_FAILED role=replication" in output.read_bytes(),
                10,
                "listener conflict not exercised",
            )
            assert not healthy() and proc.poll() is None
            blocker.close()
            wait_for(healthy, 10, "follower did not recover")
            assert proc.poll() is None
        finally:
            finish(proc)

    with output.open("wb") as log:
        proc = start(log, "127.0.0.1,127.0.0.3,127.0.0.2")
        try:
            assert proc.wait(timeout=10) == 78
            assert b"HA_MEMBERSHIP_REJECTED" in output.read_bytes()
        finally:
            finish(proc)

    with output.open("wb") as log, socket.socket() as blocker:
        blocker.bind(("127.0.0.1", port + 10))
        blocker.listen()
        proc = start(log)
        try:
            assert proc.wait(timeout=35) == 78
            assert b"exhausted=1" in output.read_bytes()
        finally:
            finish(proc)
    print("PASS temporary bind conflict, incompatible voters, permanent conflict")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--master", default="memory_network_master")
    parser.add_argument("--etcd", required=True)
    parser.add_argument("--port", type=int, default=26300)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder:
        run(args.master, args.etcd, args.port, Path(folder) / "master.log")
