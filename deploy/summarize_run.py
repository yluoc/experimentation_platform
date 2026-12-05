"""Print the measured numbers of a simulator run directory (used by make bench-pipeline).

python deploy/summarize_run.py data/runs/e2e
"""

import json
import sys
from pathlib import Path


def main(run: Path) -> None:
    emit = json.loads((run / "emit_summary.json").read_text())
    events = sum(emit["events"].values())
    print(
        f"simulator: {events} events generated in {emit['simulate_seconds']:.2f}s; "
        f"emit -mode {emit['mode']}: {emit['seconds']:.2f}s = "
        f"{emit['events_per_second']:.0f} events/s"
        + (f", {emit['files']} files" if emit.get("files") else "")
    )
    stats = run / "sink_stats.json"
    if stats.exists():
        s = json.loads(stats.read_text())["summary"]
        print(
            f"sink: {s['rows']} rows ({s['late_rows']} late) in {s['files']} files, "
            f"{s['flushes']} flushes, "
            f"active {s['active_seconds']:.2f}s = {s['rows_per_second']:.0f} events/s"
        )
    check = json.loads((run / "pqcheck.json").read_text())
    print(f"pqcheck: {'OK' if check['ok'] else 'FAILED ' + str(check['problems'])}")
    for topic, t in sorted(check["topics"].items()):
        print(
            f"  {topic}: on_time_rows={t['on_time_rows']} late_rows={t['late_rows']} "
            f"files={t['files']} duplicate_offsets={t['duplicate_offsets']} "
            f"duplicate_event_ids={t['duplicate_event_ids']} "
            f"misplaced_rows={t['misplaced_rows']}"
        )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
