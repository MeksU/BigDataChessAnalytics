import datetime
import subprocess
import time
from typing import Any

from src.config import (
    DATA_TSV_DIR,
    HADOOP_NAMENODE_CONTAINER,
    HADOOP_STREAMING_JAR,
    HDFS_FULL_FILE,
    HDFS_INPUT_DIR,
    HDFS_SAMPLE_FILE,
    MAPREDUCE_DIR,
)

ELO_BUCKET_ORDER = {
    "<1200": 1,
    "1200-1399": 2,
    "1400-1599": 3,
    "1600-1799": 4,
    "1800-1999": 5,
    "2000-2199": 6,
    "2200+": 7,
}


def _run(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=check,
    )


def ensure_hdfs_input(mode: str = "sample") -> dict[str, Any]:
    """Idempotently upload sample or full TSV dataset to HDFS if missing."""
    filename = HDFS_FULL_FILE if mode == "full" else HDFS_SAMPLE_FILE
    hdfs_path = f"{HDFS_INPUT_DIR}/{filename}"
    local_path = DATA_TSV_DIR / filename

    # Check if file already exists in HDFS
    check_res = _run(
        ["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfs", "-test", "-e", hdfs_path],
        check=False,
    )
    if check_res.returncode == 0:
        stat_res = _run(
            ["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfs", "-stat", "%b", hdfs_path],
            check=False,
        )
        size_bytes = int(stat_res.stdout.strip()) if stat_res.returncode == 0 and stat_res.stdout.strip().isdigit() else 0
        print(f"[HDFS] Plik juz istnieje: {hdfs_path} ({size_bytes / (1024**3):.2f} GB) - pomijam upload.")
        return {"hdfs_path": hdfs_path, "size_bytes": size_bytes, "uploaded": False}

    if not local_path.exists():
        raise FileNotFoundError(
            f"Nie znaleziono pliku lokalnego: {local_path}. Uruchom najpierw: python main.py prepare-data --mode {mode}"
        )

    print(f"[HDFS] Kopiowanie {local_path.name} do kontenera {HADOOP_NAMENODE_CONTAINER}:/tmp/ ...")
    _run(["docker", "cp", str(local_path), f"{HADOOP_NAMENODE_CONTAINER}:/tmp/{filename}"])

    print(f"[HDFS] Tworzenie katalogu {HDFS_INPUT_DIR} i wgrywanie do HDFS...")
    _run(["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfs", "-mkdir", "-p", HDFS_INPUT_DIR])
    try:
        _run(["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfs", "-put", "-f", f"/tmp/{filename}", hdfs_path])
    finally:
        # Remove temporary copy inside namenode container to avoid wasting 7.7 GB of Docker disk space
        _run(["docker", "exec", HADOOP_NAMENODE_CONTAINER, "rm", "-f", f"/tmp/{filename}"], check=False)

    stat_res = _run(["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfs", "-stat", "%b", hdfs_path])
    size_bytes = int(stat_res.stdout.strip())
    print(f"[HDFS] Wgrano pomyslnie: {hdfs_path} ({size_bytes / (1024**3):.2f} GB).")
    return {"hdfs_path": hdfs_path, "size_bytes": size_bytes, "uploaded": True}


def _parse_hadoop_counters(log_text: str) -> dict[str, Any]:
    data_quality: dict[str, int] = {}
    job_stats: dict[str, int] = {}

    in_dq = False
    for raw_line in log_text.splitlines():
        line = raw_line.strip()
        if line == "DataQuality":
            in_dq = True
            continue
        if in_dq:
            if "=" in line and not line.startswith("20"):
                k, v = line.split("=", 1)
                try:
                    data_quality[k.strip()] = int(v.strip())
                    continue
                except ValueError:
                    in_dq = False
            else:
                in_dq = False

        for key in (
            "Launched map tasks",
            "Launched reduce tasks",
            "Map input records",
            "Map output records",
            "Reduce output records",
            "HDFS: Number of bytes read",
            "HDFS: Number of bytes written",
        ):
            if line.startswith(key + "="):
                try:
                    job_stats[key] = int(line.split("=", 1)[1].strip())
                except ValueError:
                    pass

    return {"data_quality": data_quality, "job_stats": job_stats}


def run_mapreduce_job(
    job_name: str,
    mapper_name: str,
    reducer_name: str,
    mode: str = "sample",
    extra_cmdenv: dict[str, str] | None = None,
) -> tuple[list[str], dict[str, Any]]:
    """Run a single Hadoop Streaming MapReduce job and return (output_lines, metadata)."""
    input_file = HDFS_FULL_FILE if mode == "full" else HDFS_SAMPLE_FILE
    input_hdfs = f"{HDFS_INPUT_DIR}/{input_file}"
    output_hdfs = f"/user/root/chess_output_{job_name}_{mode}"

    mapper_local = MAPREDUCE_DIR / mapper_name
    reducer_local = MAPREDUCE_DIR / reducer_name

    # Copy mapper and reducer to namenode and ensure Unix LF endings
    _run(["docker", "cp", str(mapper_local), f"{HADOOP_NAMENODE_CONTAINER}:/tmp/{mapper_name}"])
    _run(["docker", "cp", str(reducer_local), f"{HADOOP_NAMENODE_CONTAINER}:/tmp/{reducer_name}"])
    _run([
        "docker", "exec", HADOOP_NAMENODE_CONTAINER, "bash", "-c",
        f"sed -i 's/\\r$//' /tmp/{mapper_name} /tmp/{reducer_name} && chmod +x /tmp/{mapper_name} /tmp/{reducer_name}",
    ])

    # Remove previous output directory so Hadoop Streaming does not fail on existing output
    _run(["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfs", "-rm", "-r", "-f", output_hdfs])

    cmd = [
        "docker", "exec", HADOOP_NAMENODE_CONTAINER,
        "hadoop", "jar", HADOOP_STREAMING_JAR,
        "-D", f"mapreduce.job.name=chess_{job_name}_{mode}",
        "-files", f"/tmp/{mapper_name},/tmp/{reducer_name}",
        "-mapper", f"python3 {mapper_name}",
        "-reducer", f"python3 {reducer_name}",
        "-input", input_hdfs,
        "-output", output_hdfs,
    ]
    if extra_cmdenv:
        for k, v in extra_cmdenv.items():
            cmd.extend(["-cmdenv", f"{k}={v}"])

    print(f"\n[Hadoop MR] Uruchamiam zadanie '{job_name}' (tryb={mode}, wejscie={input_hdfs})...")
    t0 = time.time()
    proc = _run(cmd, check=False)
    elapsed = round(time.time() - t0, 2)

    combined_log = (proc.stdout or "") + "\n" + (proc.stderr or "")
    if proc.returncode != 0:
        tail = "\n".join(combined_log.splitlines()[-30:])
        raise RuntimeError(f"Zadanie MapReduce '{job_name}' zakonczylo sie bledem ({proc.returncode}):\n{tail}")

    parsed_counters = _parse_hadoop_counters(combined_log)

    # Fetch result lines from HDFS
    cat_res = _run(["docker", "exec", HADOOP_NAMENODE_CONTAINER, "hdfs", "dfs", "-cat", f"{output_hdfs}/part-*"])
    output_lines = [ln for ln in cat_res.stdout.splitlines() if ln.strip()]

    metadata = {
        "_id": f"{job_name}_{mode}",
        "run_id": f"{job_name}_{mode}",
        "job_name": job_name,
        "mode": mode,
        "input_hdfs": input_hdfs,
        "output_hdfs": output_hdfs,
        "elapsed_seconds": elapsed,
        "output_records": len(output_lines),
        "data_quality": parsed_counters["data_quality"],
        "job_stats": parsed_counters["job_stats"],
        "completed_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }
    print(f"[Hadoop MR] Zakonczono '{job_name}' w {elapsed}s -> {len(output_lines)} rekordow wynikowych.")
    if parsed_counters["data_quality"]:
        dq = parsed_counters["data_quality"]
        print(f"            Jakosc danych: {dq}")
    return output_lines, metadata


def parse_openings_output(lines: list[str]) -> list[dict[str, Any]]:
    docs = []
    for line in lines:
        parts = line.split("\t")
        if len(parts) < 10:
            continue
        eco, opening = parts[0].strip(), parts[1].strip()
        docs.append({
            "_id": f"{eco}|{opening}",
            "eco": eco,
            "volume": eco[0],
            "opening": opening,
            "total_games": int(parts[2]),
            "white_win_pct": float(parts[3]),
            "black_win_pct": float(parts[4]),
            "draw_pct": float(parts[5]),
            "avg_elo": float(parts[6]),
            "std_elo": float(parts[7]),
            "avg_moves": float(parts[8]),
            "std_moves": float(parts[9]),
        })
    return docs


def parse_elo_time_output(lines: list[str]) -> list[dict[str, Any]]:
    docs = []
    for line in lines:
        parts = line.split("\t")
        if len(parts) < 10:
            continue
        elo_bucket, time_cat = parts[0].strip(), parts[1].strip()
        docs.append({
            "_id": f"{elo_bucket}|{time_cat}",
            "elo_bucket": elo_bucket,
            "elo_order": ELO_BUCKET_ORDER.get(elo_bucket, 99),
            "time_category": time_cat,
            "total_games": int(parts[2]),
            "normal_pct": float(parts[3]),
            "time_forfeit_pct": float(parts[4]),
            "other_term_pct": float(parts[5]),
            "white_win_pct": float(parts[6]),
            "black_win_pct": float(parts[7]),
            "draw_pct": float(parts[8]),
            "avg_moves": float(parts[9]),
        })
    return docs


def parse_elo_diff_output(lines: list[str]) -> list[dict[str, Any]]:
    docs = []
    for line in lines:
        parts = line.split("\t")
        if len(parts) < 10:
            continue
        bucket = int(parts[0])
        docs.append({
            "_id": f"diff_{bucket:+04d}",
            "diff_bucket": bucket,
            "total_games": int(parts[1]),
            "avg_diff": float(parts[2]),
            "white_win_pct": float(parts[3]),
            "black_win_pct": float(parts[4]),
            "draw_pct": float(parts[5]),
            "empirical_white_score": float(parts[6]),
            "expected_elo_score": float(parts[7]),
            "score_delta": float(parts[8]),
            "avg_moves": float(parts[9]),
        })
    return docs
