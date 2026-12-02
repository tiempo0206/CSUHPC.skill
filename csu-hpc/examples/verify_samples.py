#!/usr/bin/env python3
"""Check every synthetic sample, then score the predeclared accuracy gain."""
import argparse
import json
import os
from pathlib import Path


def assess(root, backend, prediction, only_shard=None):
    receipt = os.environ.get("CSU_HPC_COLLECTION_RECEIPT")
    stage = None
    if receipt:
        collected = json.loads(Path(receipt).read_text(encoding="utf-8"))
        stage = collected["scheduler"]["stages"]["predict"]
        if stage["state"] != "completed":
            raise ValueError("predict stage has no successful accounting receipt")
    reference = {0: 0, 1: 1, 2: 1, 3: 1}
    shards = [0, 1] if backend == "gpu" else [0]
    if only_shard is not None:
        if only_shard not in shards:
            raise ValueError("requested shard does not exist")
        shards = [only_shard]
    baseline_correct = candidate_correct = total = 0
    for shard in shards:
        filename = f"gpu-part-{shard}.json" if backend == "gpu" else "cpu-samples.json"
        rows = json.loads((root / "results" / filename).read_text(encoding="utf-8"))
        expected_ids = {i for i in reference if backend == "cpu" or i % 2 == shard}
        if not isinstance(rows, list) or len(rows) != len(expected_ids):
            raise ValueError(f"wrong sample count in {filename}")
        seen = set()
        runs = set()
        for row in rows:
            i = row["id"]
            if type(i) is not int or i not in expected_ids or i in seen:
                raise ValueError(f"invalid or duplicate sample ID {i!r}")
            seen.add(i)
            for field, expected in (("label", reference[i]), ("baseline", 0),
                                     ("prediction", prediction), ("shard", shard)):
                if type(row[field]) is not int or row[field] != expected:
                    raise ValueError(f"unexpected {field} for sample {i}")
            device = row["device"]
            if row["backend"] != backend or not isinstance(device, str) or not device.strip():
                raise ValueError(f"missing or unexpected device for sample {i}")
            if not isinstance(row["job_id"], str) or not row["job_id"]:
                raise ValueError(f"invalid job ID for sample {i}")
            if stage is not None:
                is_array = backend == "gpu" and only_shard is None
                expected = stage["job_id"] + (f"_{shard}" if is_array else "")
                allocation = row["allocation"]
                if allocation != expected or expected not in stage["accounting"]:
                    raise ValueError(f"sample {i} belongs to a different Slurm allocation")
                if not row["job_id"].isdigit() or (not is_array and row["job_id"] != expected):
                    raise ValueError(f"unexpected job ID for sample {i}")
            runs.add((row["job_id"], device))
            baseline_correct += row["baseline"] == reference[i]
            candidate_correct += row["prediction"] == reference[i]
        if len(runs) != 1:
            raise ValueError(f"jobs or devices disagree within {filename}")
        total += len(rows)
    if total != len(reference):
        return {"engineering": "pass", "scientific": "inconclusive",
                "details": f"verified {total}/4 samples from repair shard; full set required"}
    gain = (candidate_correct - baseline_correct) / total
    return {"engineering": "pass", "scientific": "met" if gain >= 0.25 else "not_met",
            "details": f"n=4; baseline={baseline_correct}/4; candidate={candidate_correct}/4; "
                       f"gain={gain:+.2f}; required>=0.25"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=["cpu", "gpu"])
    parser.add_argument("prediction", type=int, choices=[0, 1])
    parser.add_argument("--shard", type=int, choices=[0, 1])
    parser.add_argument("collected", type=Path)
    args = parser.parse_args()
    try:
        assessment = assess(args.collected, args.backend, args.prediction, args.shard)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        assessment = {"engineering": "fail", "scientific": "inconclusive", "details": str(exc)}
    print(json.dumps(assessment, ensure_ascii=False))


if __name__ == "__main__":
    main()
