"""Run inside a Job: full file, one S3 shard, or the final reducer."""

import argparse
import csv
import json
import os
import tempfile
import time
from collections import Counter
from pathlib import Path

from common import BUCKET, s3
from kube_lab.pairs import count_pairs, save_result, sha256_file, split_csv

REFERENCE = Path(__file__).resolve().parents[1] / "reference/counts_2.csv"


def put_json(client, key, value):
    client.put_object(Bucket=BUCKET, Key=key,
                      Body=json.dumps(value, ensure_ascii=False).encode("utf-8"),
                      ContentType="application/json")


def get_json(client, key):
    body = client.get_object(Bucket=BUCKET, Key=key)["Body"]
    try:
        return json.load(body)
    finally:
        body.close()


def download_verified(client, key, path, digest):
    client.download_file(BUCKET, key, str(path))
    actual = sha256_file(path)
    if actual != digest:
        raise ValueError(f"SHA256 mismatch for {key}: {actual}")


def prepare(args):
    client = s3()
    expected = json.loads((REFERENCE.parent / "input_object.json").read_text())
    summary = json.loads((REFERENCE.parent / "hw3_summary.json").read_text())
    actual = sha256_file(args.source)
    if actual != expected["sha256"]:
        raise ValueError("Input is not the CSV recorded in homework 3")
    try:
        client.head_bucket(Bucket=BUCKET)
    except client.exceptions.ClientError as exc:
        if str(exc.response["Error"]["Code"]) not in {"404", "NoSuchBucket"}:
            raise
        client.create_bucket(Bucket=BUCKET)
    key = "it_vacancies_2024.csv"
    # TransferConfig prevents large multipart buffers in the helper container.
    from boto3.s3.transfer import TransferConfig
    transfer = TransferConfig(
    	multipart_threshold=1024 * 1024 * 1024,
    	max_concurrency=1,
    	use_threads=False
    )
    client.upload_file(args.source, BUCKET, key,
                       ExtraArgs={"Metadata": {"sha256": actual}}, Config=transfer)
    # Verify actual bytes from S3, not just the metadata supplied by this program.
    import hashlib
    body = client.get_object(Bucket=BUCKET, Key=key)["Body"]
    digest = hashlib.sha256()
    try:
        for block in iter(lambda: body.read(1024 * 1024), b""):
            digest.update(block)
    finally:
        body.close()
    if digest.hexdigest() != actual:
        raise ValueError("Original CSV did not survive the S3 transfer")
    manifest = {"run_id": args.run_id, "source_sha256": actual,
                "source_bytes": Path(args.source).stat().st_size,
                "source_key": key, "download_verified": True,
                "total_rows": summary["rows"], "parts": []}
    temporary = Path(args.out) / "temporary-shards"
    for shard in split_csv(args.source, temporary, args.parts, summary["rows"]):
        path = Path(shard.pop("file"))
        shard["key"] = f"k8s/{args.run_id}/shards/{path.name}"
        client.upload_file(str(path), BUCKET, shard["key"], Config=transfer)
        manifest["parts"].append(shard)
        path.unlink()
        print("SHARD", json.dumps(shard), flush=True)
    put_json(client, f"k8s/{args.run_id}/manifest.json", manifest)
    Path(args.out).mkdir(parents=True, exist_ok=True)
    (Path(args.out) / "manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8")
    print("S3_PREPARED", json.dumps(manifest), flush=True)


def full(args):
    with open(args.source, encoding="utf-8-sig", newline="") as stream:
        counts, stats = count_pairs(csv.DictReader(stream))
    check = save_result(args.out, counts, stats, REFERENCE)
    print("FULL_RESULT", json.dumps(check), flush=True)


def part(args):
    started = time.monotonic()
    index = int(os.environ["JOB_COMPLETION_INDEX"])
    client = s3()
    manifest = get_json(client, f"k8s/{args.run_id}/manifest.json")
    if manifest["run_id"] != args.run_id:
        raise ValueError("Manifest belongs to another run")
    shard = manifest["parts"][index]
    if shard["index"] != index:
        raise ValueError("Invalid manifest index")
    with tempfile.TemporaryDirectory() as folder:
        source = Path(folder) / "part.csv"
        download_verified(client, shard["key"], source, shard["sha256"])
        with source.open(encoding="utf-8-sig", newline="") as stream:
            counts, stats = count_pairs(csv.DictReader(stream))
    if stats["rows"] != shard["rows"]:
        raise ValueError("Part row count mismatch")
    payload = {"index": index, "run_id": args.run_id,
               "source_sha256": manifest["source_sha256"],
               "shard_sha256": shard["sha256"], "stats": stats,
               "seconds": time.monotonic() - started,
               "pairs": [[a, b, n] for (a, b), n in sorted(counts.items())]}
    put_json(client, f"k8s/{args.run_id}/parts/part-{index:03d}.json", payload)
    print("PART_RESULT", json.dumps({k: v for k, v in payload.items() if k != "pairs"}),
          flush=True)


def combine(manifest, payloads):
    expected = {p["index"]: p for p in manifest["parts"]}
    counts = Counter()
    stats = {"rows": 0, "selected": 0, "with_skills": 0}
    seen = set()
    for payload in payloads:
        index = payload["index"]
        if index in seen or index not in expected:
            raise ValueError("Duplicate or unknown part")
        seen.add(index)
        if (payload["run_id"] != manifest["run_id"]
                or payload["source_sha256"] != manifest["source_sha256"]
                or payload["shard_sha256"] != expected[index]["sha256"]
                or payload["stats"]["rows"] != expected[index]["rows"]):
            raise ValueError("Part belongs to another input or run")
        counts.update({(a, b): int(n) for a, b, n in payload["pairs"]})
        for name in stats:
            stats[name] += payload["stats"][name]
    if seen != set(expected) or stats["rows"] != manifest["total_rows"]:
        raise ValueError("Missing part or incorrect total row count")
    return counts, stats


def reduce(args):
    client = s3()
    manifest = get_json(client, f"k8s/{args.run_id}/manifest.json")
    payloads = [get_json(client, f"k8s/{args.run_id}/parts/part-{p['index']:03d}.json")
                for p in manifest["parts"]]
    counts, stats = combine(manifest, payloads)
    baseline = json.loads((REFERENCE.parent / "hw3_summary.json").read_text())
    for name in stats:
        if stats[name] != baseline[name]:
            raise ValueError(f"{name} differs from homework 3")
    stats["source_sha256"] = manifest["source_sha256"]
    stats["parts"] = len(payloads)
    check = save_result(args.out, counts, stats, REFERENCE)
    for name in ("counts_2.csv", "top10.csv", "verification.json"):
        client.upload_file(str(Path(args.out) / name), BUCKET,
                           f"k8s/{args.run_id}/final/{name}")
    print("REDUCE_RESULT", json.dumps(check), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["prepare", "full", "part", "reduce"])
    parser.add_argument("--source", default="/work/input.csv")
    parser.add_argument("--out", default="/work/result")
    parser.add_argument("--run-id", default="manual")
    parser.add_argument("--parts", type=int, default=4)
    args = parser.parse_args()
    {"prepare": prepare, "full": full, "part": part, "reduce": reduce}[args.mode](args)


if __name__ == "__main__":
    main()
