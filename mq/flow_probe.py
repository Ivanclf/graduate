"""Run the TCP flow matrix in a fresh directory and publish only complete results."""
import csv
import shutil
import statistics
import subprocess
import sys
import uuid
from pathlib import Path


def summarize(root):
    log = (root / "maven.log").read_text(encoding="utf-8", errors="replace")
    if "BUILD SUCCESS" not in log or "LEAK:" in log:
        raise ValueError("missing successful build or detected leak")
    expected = {(r, p, m) for r in range(-1, 3)
                for p in ("publish", "pull", "push", "end")
                for m in range(4 if p in ("push", "end") else 2)}
    rows = []
    for line in log.splitlines():
        if not line.startswith("FLOW "):
            continue
        r, path, mode, *data = line[5:].split(",")
        r, mode = int(r), int(mode)
        expected.remove((r, path, mode))
        n, size, ns, total, p50, p95, p99, cpu, gc, heap, direct, written, prefetch = map(int, data)
        if (n, size) != (96, 16384) or min(ns, written) <= 0:
            raise ValueError(line)
        if r >= 0:
            rate = n * 1e9 / ns
            rows.append([path, mode, r, n, size, prefetch, rate, rate * size / 2**20,
                         total / n / 1e6, p50 / 1e6, p95 / 1e6, p99 / 1e6, cpu / n,
                         gc, heap, direct, written / (n * size), 0])
    if expected:
        raise ValueError(f"missing samples {expected}")
    fields = "path mode round n bytes prefetch msg_s MiB_s mean_ms p50_ms p95_ms p99_ms cpu_ns_msg gc heap_B direct_B logical_write_ratio failure_rate".split()
    rows.sort()
    with (root / "rounds.csv").open("x", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(fields)
        writer.writerows(rows)
    with (root / "summary.csv").open("x", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(["path", "mode", "stat", *fields[6:]])
        for i in range(0, len(rows), 3):
            for stat in (min, statistics.median, max):
                cols = list(zip(*rows[i:i + 3]))
                writer.writerow([*rows[i][:2], stat.__name__, *(stat(c) for c in cols[6:])])


if __name__ == "__main__":
    project = Path(__file__).resolve().parent
    root = (Path(sys.argv[1]) if len(sys.argv) > 1 else
            project.parent / "experiments" / f"flow-{uuid.uuid4().hex}")
    root.mkdir(parents=True, exist_ok=False)
    print(root.resolve(), flush=True)
    with (root / "maven.log").open("xb") as log:
        mvn = "mvn.cmd" if sys.platform == "win32" else "mvn"
        subprocess.run([shutil.which(mvn) or mvn, "-o", "-Dmq.flowProbe=true",
                        "-Dtest=BackpressureTcpIntegrationTest#compareBodyAndConsumerPaths",
                        "-DargLine=-Xmx64m", "test"], cwd=project, stdout=log,
                       stderr=subprocess.STDOUT, check=True)
    summarize(root)
