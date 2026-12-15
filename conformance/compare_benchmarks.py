"""Flag a repeatable slowdown across three paired Criterion captures."""
import json
import math
from pathlib import Path
import sys


def median(path):
    value = json.loads((path / "estimates.json").read_text())["median"]["point_estimate"]
    if not math.isfinite(value) or value <= 0:
        raise SystemExit(f"Invalid median in {path}")
    return value


def compare(cell, before, after):
    ratios = []
    for pair in (1, 2, 3):
        base = median(cell / f"{before}{pair}")
        candidate = median(cell / f"{after}{pair}")
        ratios.append(candidate / base)
        print(f"Pair {pair}: {base:.1f} -> {candidate:.1f} ns ({ratios[-1] - 1:+.1%})")
    if min(ratios) >= 1.20:
        raise SystemExit("Review required: all three pairs slowed by at least 20%")


if __name__ == "__main__":
    if len(sys.argv) != 4:
        raise SystemExit("Usage: compare_benchmarks.py CELL BEFORE_PREFIX AFTER_PREFIX")
    compare(Path(sys.argv[1]), sys.argv[2], sys.argv[3])
