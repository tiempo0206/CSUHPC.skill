#!/usr/bin/env python3
"""Generate predictions on four fixed labels, with CPU or CUDA device memory."""
import argparse
import ctypes as ct
import json
import os
from pathlib import Path
import tempfile


def cuda_constant(count, value):
    # Each operation runs through the installed NVIDIA driver. No toolkit needed.
    driver = ct.CDLL("libcuda.so.1")

    def call(name, *args):
        error = getattr(driver, name)(*args)
        if error:
            raise RuntimeError(f"{name}: CUDA driver error {error}")

    call("cuInit", 0)
    device = ct.c_int()
    call("cuDeviceGet", ct.byref(device), 0)
    name = ct.create_string_buffer(256)
    call("cuDeviceGetName", name, len(name), device)
    context = ct.c_void_p()
    call("cuDevicePrimaryCtxRetain", ct.byref(context), device)
    try:
        call("cuCtxSetCurrent", context)
        address = ct.c_uint64()
        size = ct.c_size_t(count * ct.sizeof(ct.c_uint32))
        call("cuMemAlloc_v2", ct.byref(address), size)
        try:
            # This synthetic classifier writes the same class ID to each sample.
            call("cuMemsetD32_v2", address, ct.c_uint(value), ct.c_size_t(count))
            output = (ct.c_uint32 * count)()
            call("cuMemcpyDtoH_v2", output, address, size)
            return list(output), name.value.decode()
        finally:
            call("cuMemFree_v2", address)
    finally:
        call("cuDevicePrimaryCtxRelease", device)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=["cpu", "gpu"])
    parser.add_argument("prediction", type=int, choices=[0, 1])
    parser.add_argument("--shards", type=int, choices=[1, 2], default=1)
    parser.add_argument("--shard", type=int, help="Select one shard when repairing outside an array")
    args = parser.parse_args()
    shard = args.shard
    if shard is None:
        shard = int(os.environ.get("SLURM_ARRAY_TASK_ID", "0"))
    if not 0 <= shard < args.shards:
        parser.error("shard index is outside the requested shard count")
    if args.backend == "gpu" and args.shards != 2:
        parser.error("GPU example requires two shards")
    labels = [0, 1, 1, 1]
    indices = list(range(shard, len(labels), args.shards))
    if args.backend == "gpu":
        predictions, device = cuda_constant(len(indices), args.prediction)
    else:
        predictions, device = [args.prediction] * len(indices), "CPU"

    raw_job = os.environ.get("SLURM_JOB_ID", "offline")
    allocation = raw_job
    if "SLURM_ARRAY_JOB_ID" in os.environ:
        allocation = os.environ["SLURM_ARRAY_JOB_ID"] + "_" + os.environ["SLURM_ARRAY_TASK_ID"]
    rows = [
        {"id": i, "shard": shard, "label": labels[i], "baseline": 0, "prediction": prediction,
         "backend": args.backend, "device": device,
         "job_id": raw_job, "allocation": allocation}
        for i, prediction in zip(indices, predictions)
    ]
    filename = f"gpu-part-{shard}.json" if args.backend == "gpu" else "cpu-samples.json"
    target = Path("results") / filename
    target.parent.mkdir(parents=True, exist_ok=True)
    # Publish only a complete result and refuse to reuse another run's output.
    with tempfile.NamedTemporaryFile("w", dir=target.parent) as stream:
        json.dump(rows, stream, ensure_ascii=False, allow_nan=False)
        stream.write("\n")
        stream.flush()
        os.link(stream.name, target)


if __name__ == "__main__":
    main()
