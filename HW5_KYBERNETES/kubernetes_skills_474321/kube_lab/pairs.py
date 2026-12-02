"""The same filtering and pair counting rules as mapreduce.py."""

import csv
import hashlib
import itertools
import json
import re
from collections import Counter
from pathlib import Path

from common import ROLE, PATTERN, write_csv


def count_pairs(rows):
    counts = Counter()
    stats = {"rows": 0, "selected": 0, "with_skills": 0}
    for row in rows:
        stats["rows"] += 1
        if (row.get("role") or "") != ROLE:
            continue
        if not re.search(PATTERN, (row.get("name") or "").lower()):
            continue
        stats["selected"] += 1
        skills = sorted({s.strip().lower()
                         for s in (row.get("key_skills") or "").split(";")
                         if s.strip()})
        stats["with_skills"] += bool(skills)
        counts.update(itertools.combinations(skills, 2))
    return counts, stats


def load_counts(path):
    with open(path, encoding="utf-8-sig", newline="") as stream:
        return Counter({tuple(json.loads(r["skills"])): int(r["count"])
                        for r in csv.DictReader(stream)})


def top10(counts):
    return sorted(counts.items(), key=lambda item: (-item[1], item[0]))[:10]


def verify(counts, reference):
    expected = load_counts(reference)
    missing = expected.keys() - counts.keys()
    extra = counts.keys() - expected.keys()
    different = [key for key in counts.keys() & expected.keys()
                 if counts[key] != expected[key]]
    return {"all_pairs_equal": not (missing or extra or different),
            "top10_equal": top10(counts) == top10(expected),
            "unique_pairs": len(counts), "pair_occurrences": sum(counts.values()),
            "missing_keys": len(missing), "extra_keys": len(extra),
            "different_counts": len(different),
            "reference": "results/mapreduce_1/counts_2.csv from homework 3"}


def save_result(out, counts, stats, reference):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    write_csv(out / "counts_2.csv", ["skills", "count"],
              [(json.dumps(k, ensure_ascii=False), v)
               for k, v in sorted(counts.items())])
    write_csv(out / "top10.csv", ["skill_1", "skill_2", "count"],
              [(k[0], k[1], v) for k, v in top10(counts)])
    check = verify(counts, reference)
    check.update(stats)
    (out / "verification.json").write_text(
        json.dumps(check, ensure_ascii=False, indent=2), encoding="utf-8")
    if not check["all_pairs_equal"] or not check["top10_equal"]:
        raise ValueError(f"Result differs from homework 3: {check}")
    return check


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def split_csv(source, folder, parts, total_rows):
    """Split logical CSV records; quoted newlines never break a record."""
    if parts < 1 or total_rows < 1:
        raise ValueError("parts and total_rows must be positive")
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    per_part = (total_rows + parts - 1) // parts
    written = 0
    with open(source, encoding="utf-8-sig", newline="") as incoming:
        reader = csv.DictReader(incoming)
        required = {"name", "role", "key_skills"}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError(f"CSV must have columns {sorted(required)}")
        for index in range(parts):
            path = folder / f"part-{index:03d}.csv"
            n = 0
            with path.open("w", encoding="utf-8", newline="") as outgoing:
                writer = csv.DictWriter(outgoing, fieldnames=reader.fieldnames)
                writer.writeheader()
                for _ in range(per_part):
                    row = next(reader, None)
                    if row is None:
                        break
                    writer.writerow(row)
                    n += 1
            written += n
            yield {"index": index, "file": str(path), "rows": n,
                   "sha256": sha256_file(path), "bytes": path.stat().st_size}
        if next(reader, None) is not None or written != total_rows:
            raise ValueError("The number of CSV records differs from homework 3")
