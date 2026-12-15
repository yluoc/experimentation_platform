"""Median ns/op per benchmark in two `make bench` outputs, side by side.

    python3 deploy/benchcmp.py docs/results/phase1-bench.txt docs/results/v2/module-path/bench.txt

Also the config propagation p50/p99 lines. Standard library only.
"""

import re
import statistics
import sys
from collections import defaultdict


def parse(path):
    ns, prop = defaultdict(list), {}
    for ln in open(path):
        m = re.match(r"^(Benchmark\S+)\s+\d+\s+([\d.]+) ns/op", ln)
        if m:
            ns[m.group(1)].append(float(m.group(2)))
        m = re.search(r"p50=([\d.]+)ms p90=[\d.]+ms p99=([\d.]+)ms", ln)
        if m:
            prop = {"p50 ms": float(m.group(1)), "p99 ms": float(m.group(2))}
    return {k: statistics.median(v) for k, v in ns.items()}, prop


a, pa = parse(sys.argv[1])
b, pb = parse(sys.argv[2])
print(f"{'benchmark (median of runs)':45s} {'before':>10s} {'after':>10s} {'change':>8s}")
for k in a:
    if k in b:
        print(f"{k:45s} {a[k]:10.2f} {b[k]:10.2f} {100 * (b[k] / a[k] - 1):+7.1f}%")
for k in pa:
    print(
        f"{'config propagation ' + k:45s} {pa[k]:10.2f} {pb.get(k, float('nan')):10.2f} "
        f"{100 * (pb.get(k, float('nan')) / pa[k] - 1):+7.1f}%"
    )
