"""Measure the whole container's cgroup high-water mark, including its child."""

import argparse
import json
import os
import resource
import subprocess
import sys
import time
from pathlib import Path


def memory_peak():
    for name in ("/sys/fs/cgroup/memory.peak",
                 "/sys/fs/cgroup/memory/memory.max_usage_in_bytes"):
        try:
            return int(Path(name).read_text().strip()), name
        except (OSError, ValueError):
            pass
    return None, None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--outdir", required=True)
    parser.add_argument("--label", required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    command = args.command
    if command[:1] == ["--"]:
        command = command[1:]
    if not command:
        parser.error("a child command is required")
    started = time.monotonic()
    code = subprocess.call(command)
    peak, method = memory_peak()
    result = {"label": args.label, "exit_code": code,
              "seconds": time.monotonic() - started,
              "cgroup_peak_bytes": peak, "cgroup_counter": method,
              "child_maxrss_kib": resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss,
              "note": "cgroup includes wrapper, child, charged cache and kernel memory"}
    folder = Path(args.outdir)
    folder.mkdir(parents=True, exist_ok=True)
    index = os.getenv("JOB_COMPLETION_INDEX")
    suffix = f"-{index}" if index is not None else ""
    (folder / f"{args.label}{suffix}.json").write_text(
        json.dumps(result, indent=2), encoding="utf-8")
    print("MEMORY_METRICS", json.dumps(result), flush=True)
    sys.exit(code if code >= 0 else 128 - code)


if __name__ == "__main__":
    main()
