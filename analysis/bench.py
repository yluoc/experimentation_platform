"""Benchmark the analysis engine: wall time and peak memory per run.

    uv run python -m analysis.bench --runs 3 --out docs/results/v2/analysis-bench-sql.txt \\
        --case NAME DATA REGISTRY DATE [--case ...]

For every case it runs ``python -m analysis ... --no-postgres`` as a fresh
process ``--runs`` times. Wall time is measured around the process, so it
includes interpreter start-up. Peak memory is the largest sum of resident set
sizes of the process and all of its descendants, sampled from /proc every
50 ms; a spike shorter than that can be missed. (Phase 12 compared the v1
engine with this one: docs/results/v2/analysis-bench.txt.)
"""

from __future__ import annotations

import argparse
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

PAGE = os.sysconf("SC_PAGE_SIZE")


def _tree_rss(root: int) -> int:
    """Resident bytes of ``root`` and every descendant."""
    parents: dict[int, int] = {}
    rss: dict[int, int] = {}
    for d in os.listdir("/proc"):
        if not d.isdigit():
            continue
        try:
            with open(f"/proc/{d}/stat") as f:
                stat = f.read()
            with open(f"/proc/{d}/statm") as f:
                pages = int(f.read().split()[1])
        except OSError:
            continue
        ppid = int(stat.rsplit(")", 1)[1].split()[1])
        parents[int(d)] = ppid
        rss[int(d)] = pages * PAGE
    total, todo = 0, [root]
    seen = set()
    while todo:
        p = todo.pop()
        if p in seen:
            continue
        seen.add(p)
        total += rss.get(p, 0)
        todo += [c for c, pp in parents.items() if pp == p]
    return total


def measure(cmd: list[str], env: dict) -> tuple[float, int, str]:
    t0 = time.monotonic()
    proc = subprocess.Popen(
        cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
    )
    peak = [0]

    def sample():
        while proc.poll() is None:
            peak[0] = max(peak[0], _tree_rss(proc.pid))
            time.sleep(0.05)

    th = threading.Thread(target=sample, daemon=True)
    th.start()
    out, _ = proc.communicate()
    wall = time.monotonic() - t0
    th.join()
    if proc.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed:\n{out}")
    line = next((ln for ln in out.splitlines() if ln.startswith("analysis ")), "")
    return wall, peak[0], line


def header() -> list[str]:
    cpu = next(
        (
            ln.split(":", 1)[1].strip()
            for ln in open("/proc/cpuinfo")
            if ln.startswith("model name")
        ),
        "?",
    )
    mem = next(int(ln.split()[1]) for ln in open("/proc/meminfo") if ln.startswith("MemTotal"))
    commit = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True
    ).stdout.strip()
    dirty = subprocess.run(["git", "diff", "--quiet"], check=False).returncode != 0
    import duckdb

    return [
        "# produced by: make bench-analysis",
        f"# date: {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}  commit: {commit}"
        + ("-dirty" if dirty else ""),
        f"# cpu: {cpu}  logical cpus: {os.cpu_count()}  ram: {mem // 1024 // 1024} GB",
        f"# os: {platform.system()} {platform.release()}; python {platform.python_version()};"
        f" duckdb {duckdb.__version__}",
    ]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m analysis.bench")
    p.add_argument(
        "--case",
        nargs=4,
        action="append",
        required=True,
        metavar=("NAME", "DATA", "REGISTRY", "DATE"),
    )
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--out", type=Path)
    a = p.parse_args(argv)

    lines = header() + [
        f"# each case: {a.runs} runs, a fresh `python -m analysis --no-postgres` process each;",
        "# wall = process start to exit; "
        "peak RSS = max over 50 ms samples of the process tree's RSS",
        "",
    ]
    table = []
    for name, data, registry, date in a.case:
        for engine in ("sql",):
            env = dict(os.environ)
            cmd = [
                sys.executable,
                "-m",
                "analysis",
                "--data",
                data,
                "--registry",
                registry,
                "--date",
                date,
                "--no-postgres",
            ]
            walls, peaks = [], []
            for i in range(a.runs):
                out = Path(tempfile.mkdtemp(prefix="abp-bench-"))
                try:
                    wall, peak, line = measure([*cmd, "--out", str(out)], env)
                finally:
                    shutil.rmtree(out, ignore_errors=True)
                walls.append(wall)
                peaks.append(peak)
                shown = " ".join(c for c in cmd[1:] if not c.startswith(sys.executable))
                if i == 0:
                    lines.append(f"$ python {shown} --out <tmp>")
                lines.append(
                    f"  run {i + 1}: wall {wall:7.1f} s  peak RSS {peak / 2**30:6.2f} GiB  | {line}"
                )
                print(lines[-1], file=sys.stderr, flush=True)
            table.append(
                (name, engine, statistics.median(walls), min(walls), max(walls), max(peaks))
            )
            lines.append("")
    lines += [
        "## summary (median wall of the runs; peak = largest peak RSS of the runs)",
        "",
        f"{'case':22s} {'engine':6s} {'median s':>9s} {'min s':>7s} {'max s':>7s} {'peak GiB':>9s}",
    ]
    for name, engine, med, lo, hi, peak in table:
        lines.append(f"{name:22s} {engine:6s} {med:9.1f} {lo:7.1f} {hi:7.1f} {peak / 2**30:9.2f}")
    text = "\n".join(lines) + "\n"
    print(text)
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
