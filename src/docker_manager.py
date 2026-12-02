import re
import subprocess
import time
import urllib.request

from src.config import DOCKER_DIR, HADOOP_NAMENODE_CONTAINER, PROJECT_ROOT
from src.db import get_local_client

REQUIRED_CONTAINERS = [
    "namenode",
    "datanode",
    "resourcemanager",
    "nodemanager",
    "historyserver",
    "mongodb",
]

LIVE_DATANODES_RE = re.compile(r"Live datanodes\s*\((\d+)\)", re.IGNORECASE)


def _running_containers() -> set[str]:
    proc = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            "Docker nie odpowiada. Upewnij sie, ze Docker Desktop jest uruchomiony.\n"
            + (proc.stderr or "")
        )
    return {line.strip() for line in proc.stdout.splitlines() if line.strip()}


def _wait_for_hdfs(timeout_s: int = 120) -> None:
    """Wait until NameNode is reachable, SafeMode is OFF, and at least 1 DataNode is live."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://localhost:9870/", timeout=3) as resp:
                if resp.status == 200:
                    sm = subprocess.run(
                        ["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfsadmin", "-safemode", "get"],
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    if sm.returncode == 0 and "OFF" in sm.stdout.upper():
                        rep = subprocess.run(
                            ["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfsadmin", "-report", "-live"],
                            capture_output=True,
                            text=True,
                            check=False,
                        )
                        m = LIVE_DATANODES_RE.search(rep.stdout or "")
                        if m and int(m.group(1)) >= 1:
                            return
        except Exception:
            pass
        time.sleep(3)
    raise TimeoutError("HDFS (NameNode + Live DataNode) nie osiagnal gotowosci w wyznaczonym czasie.")


def _wait_for_yarn(timeout_s: int = 90) -> None:
    """Wait until YARN ResourceManager Web UI is reachable."""
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        try:
            with urllib.request.urlopen("http://localhost:8088/ws/v1/cluster/info", timeout=3) as resp:
                if resp.status == 200:
                    return
        except Exception:
            pass
        time.sleep(3)
    raise TimeoutError("YARN ResourceManager (port 8088) nie osiagnal gotowosci w wyznaczonym czasie.")


def _wait_for_local_mongo(timeout_s: int = 60) -> None:
    deadline = time.time() + timeout_s
    last_err = ""
    while time.time() < deadline:
        try:
            client = get_local_client(timeout_ms=2500)
            client.close()
            return
        except Exception as exc:
            last_err = str(exc)
            time.sleep(2)
    raise TimeoutError(f"Lokalne MongoDB (TLS) nie osiagnelo gotowosci: {last_err}")


def ensure_docker_running(build: bool = False) -> None:
    """Verify all Hadoop + MongoDB containers are running; start them with docker compose if needed."""
    running = _running_containers()
    missing = [c for c in REQUIRED_CONTAINERS if c not in running]

    if not missing and not build:
        print(f"[Docker] Wszystkie kontenery ({len(REQUIRED_CONTAINERS)}/6) juz dzialaja.")
    else:
        print(f"[Docker] Uruchamiam brakujace kontenery: {missing or 'rebuild'}...")
        compose_file = DOCKER_DIR / "docker-compose.yml"
        env_file = PROJECT_ROOT / ".env"
        cmd = ["docker", "compose", "-f", str(compose_file)]
        if env_file.exists():
            cmd.extend(["--env-file", str(env_file)])
        cmd.extend(["up", "-d"])
        if build or missing:
            cmd.append("--build")
        subprocess.run(cmd, check=True)

    print("[Docker] Sprawdzam gotowosc HDFS (NameNode + DataNode), YARN i lokalnego MongoDB (TLS)...")
    _wait_for_hdfs()
    _wait_for_yarn()
    _wait_for_local_mongo()
    print("[Docker] Klaster Hadoop (HDFS + YARN) oraz lokalne MongoDB (TLS) sa gotowe.")
