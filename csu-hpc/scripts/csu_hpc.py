#!/usr/bin/env python3
"""Submit and verify one approved CSU Slurm experiment batch."""
import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time


class Error(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Error(message)


def read_json(path):
    with path.open(encoding="utf-8") as stream:
        return json.load(stream)


def write_json(path, value):
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as out:
        temp = Path(out.name)
        try:
            json.dump(value, out, ensure_ascii=False, indent=2, allow_nan=False)
            out.write("\n")
            out.flush()
            os.fsync(out.fileno())
        except BaseException:
            temp.unlink(missing_ok=True)
            raise
    os.replace(temp, path)
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def digest_file(path):
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def portable_path(value):
    require(isinstance(value, str) and value and "\x00" not in value and "\n" not in value
            and not value.startswith("-") and not PurePosixPath(value).is_absolute()
            and all(s not in ("", ".", "..") for s in value.split("/")),
            f"Expected a relative project file: {value!r}")
    return value


def valid_int(value, name, minimum=1):
    require(type(value) is int and value >= minimum, f"Invalid {name}: {value!r}")
    return value


def fields(obj, allowed, required, name):
    require(isinstance(obj, dict), f"{name} must be an object")
    require(not (set(obj) - set(allowed)), f"Unknown {name} fields: {set(obj) - set(allowed)}")
    require(set(required) <= set(obj), f"Missing {name} fields: {set(required) - set(obj)}")


def name_ok(value, typ):
    require(isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,39}", value),
            f"Invalid {typ}: {value!r}")


def string_list(items, name):
    require(isinstance(items, list) and all(isinstance(x, str) and "\x00" not in x for x in items),
            f"{name} must be a list of strings")


def time_seconds(value):
    match = re.fullmatch(r"(?:(\d+)-)?(\d+):([0-5]\d):([0-5]\d)", str(value))
    require(match, "Use HH:MM:SS or D-HH:MM:SS for time")
    day, hour, minute, second = match.groups()
    seconds = 86400 * int(day or 0) + 3600 * int(hour) + 60 * int(minute) + int(second)
    require(seconds > 0 and (not day or int(hour) < 24), "Invalid wall time")
    return seconds


def plan_digest(manifest, profile, hashes):
    packet = {"version": 1, "manifest": manifest, "profile": profile, "source_sha256": hashes}
    canonical = json.dumps(packet, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(canonical.encode()).hexdigest()


def load_plan(args):
    m = read_json(args.manifest)
    p = read_json(args.profile)
    fields(p, ["transport", "remote_root", "host", "port", "control_path"], ["transport", "remote_root"], "profile")
    require(p["transport"] in ("ssh", "local"), "transport must be local or ssh")
    root = p["remote_root"]
    require(isinstance(root, str) and root.startswith("/") and "\n" not in root and "\x00" not in root
            and ".." not in PurePosixPath(root).parts, "remote_root must be an absolute project directory")
    if p["transport"] == "ssh":
        require(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.@-]*", str(p.get("host", ""))), "Invalid SSH host or alias")
        if "port" in p:
            require(valid_int(p["port"], "port") <= 65535, "Invalid SSH port")
        if "control_path" in p:
            require(isinstance(p["control_path"], str) and p["control_path"], "Invalid control_path")
    fields(m, ["name", "max_jobs", "max_gpu_hours", "stages", "artifacts", "validator", "acceptance"],
           ["name", "max_jobs", "max_gpu_hours", "stages", "artifacts"], "manifest")
    name_ok(m["name"], "batch name")
    if "acceptance" in m:
        require(isinstance(m["acceptance"], str) and m["acceptance"].strip(), "Invalid acceptance description")
    valid_int(m["max_jobs"], "max_jobs")
    gh = m["max_gpu_hours"]
    require(type(gh) in (int, float) and math.isfinite(gh) and gh >= 0, "Invalid max_gpu_hours")
    require(isinstance(m["stages"], list) and m["stages"], "Expected at least one stage")
    require(isinstance(m["artifacts"], list) and m["artifacts"], "Expected at least one named output file")
    jobs = gpu_minutes = cpu_minutes = 0
    effective_minutes = {}
    hashes = {}
    names = set()
    base = args.manifest.resolve().parent
    for stage in m["stages"]:
        fields(stage, ["name", "script", "args", "resources", "array", "after"],
               ["name", "script", "resources"], "stage")
        name = stage["name"]
        name_ok(name, "stage name")
        require(name not in names, f"Duplicate stage: {name}")
        after = stage.get("after", [])
        string_list(after, "after")
        require(set(after) <= names, "after must refer to earlier stages")
        names.add(name)
        path = portable_path(stage["script"])
        hashes[path] = digest_file(base / path)
        string_list(stage.get("args", []), "args")
        res = stage["resources"]
        fields(res, ["partition", "account", "qos", "nodes", "gpus_per_node", "cpus_per_task", "mem", "time"],
               ["partition", "time"], "resources")
        for key in ("partition", "account", "qos", "mem"):
            if key in res:
                require(isinstance(res[key], str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9,_.-]*", res[key]),
                        f"Invalid resource {key}")
        cpus = valid_int(res.get("cpus_per_task", 1), "cpus_per_task")
        nodes = valid_int(res.get("nodes", 1), "nodes")
        gpus = valid_int(res.get("gpus_per_node", 0), "gpus_per_node", 0)
        count = 1
        if "array" in stage:
            arr = stage["array"]
            fields(arr, ["count", "concurrency"], ["count", "concurrency"], "array")
            count = valid_int(arr["count"], "array.count")
            require(valid_int(arr["concurrency"], "array.concurrency") <= count, "Concurrency exceeds count")
        jobs += count
        minutes = (time_seconds(res["time"]) + 59) // 60
        effective_minutes[name] = minutes
        gpu_minutes += nodes * gpus * count * minutes
        cpu_minutes += nodes * cpus * count * minutes
        # Embedded directives could override omitted options and invalidate the budget.
        with (base / path).open(encoding="utf-8") as script:
            require(not any(line.lstrip().startswith("#SBATCH") for line in script),
                    f"Move #SBATCH directives into manifest resources: {path}")
    require(jobs <= m["max_jobs"] and gpu_minutes / 60 <= gh, "Batch exceeds its approved job or GPU-hour limit")
    paths = set()
    for item in m["artifacts"]:
        fields(item, ["path", "sha256", "records"], ["path"], "artifact")
        path = portable_path(item["path"])
        require(path not in paths and not any(path.startswith(p + "/") or p.startswith(path + "/") for p in paths),
                f"Overlapping artifact path: {path}")
        paths.add(path)
        if "records" in item:
            valid_int(item["records"], "records", 0)
            require(path.endswith((".json", ".jsonl")), "records requires a JSON array or JSONL file")
        if "sha256" in item:
            require(re.fullmatch(r"[a-f0-9]{64}", str(item["sha256"])), "Invalid artifact SHA256")
    validator = m.get("validator")
    if validator is not None:
        string_list(validator, "validator")
        require(validator, "Empty validator")
        for arg in validator:
            if arg and (base / arg).is_file():
                hashes[str(arg)] = digest_file(base / arg)
    sha = plan_digest(m, p, hashes)
    return m, p, {"plan_sha256": sha, "job_tasks": jobs, "gpu_hours_upper_bound": gpu_minutes / 60,
                  "cpu_hours_upper_bound": cpu_minutes / 60, "effective_minutes_per_task": effective_minutes,
                  "resource_estimate_basis": "Requested resources at Slurm minute resolution, one task per node; "
                                             "site accounting and billing can reflect larger allocations.",
                  "source_sha256": hashes, "manifest": m, "profile": p,
                  "existing_outputs": "Pending online check (plan --online or submit)",
                  "acceptance_checks": ["all declared allocations completed with 0:0",
                                        "declared files nonempty and SHA256 verified",
                                        "declared record counts and project validator, when supplied"]}


# Run on the Slurm client host so SSH login-shell variables are filtered too.
_CLEAN_SLURM_CLIENT = """import os
import sys
env = {k: v for k, v in os.environ.items()
       if not k.startswith("SBATCH_") and k not in ("SLURM_CLUSTERS", "SLURM_HINT")}
os.execvpe(sys.argv[1], sys.argv[1:], env)
"""


class Cluster:
    def __init__(self, profile):
        self.root = profile["remote_root"]
        self.ssh = []
        self._user = None
        if profile["transport"] == "ssh":
            self.ssh = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=12"]
            if "port" in profile:
                self.ssh += ["-p", str(profile["port"])]
            if "control_path" in profile:
                self.ssh += ["-o", "ControlPath=" + os.path.expanduser(profile["control_path"])]
            self.ssh += ["--", profile["host"]]

    def run(self, argv, output=None):
        command = argv
        if argv[0] in ("sbatch", "squeue", "sacct"):
            executable = "python3" if self.ssh else sys.executable
            command = [executable, "-c", _CLEAN_SLURM_CLIENT, *argv]
        cmd = self.ssh + [shlex.join(command)] if self.ssh else command
        result = subprocess.run(cmd, stdout=output or subprocess.PIPE, stderr=subprocess.PIPE,
                                stdin=subprocess.DEVNULL, cwd=None if self.ssh else self.root)
        if result.returncode:
            raise Error(f"{argv[0]} failed ({result.returncode}): " + result.stderr.decode(errors="replace").strip())
        if output is None:
            return result.stdout.decode().strip()

    def user(self):
        if self._user is None:
            self._user = self.run(["id", "-un"])
            require(re.fullmatch(r"[A-Za-z0-9_.-]+", self._user), "Invalid cluster username")
        return self._user

    def exists(self, name):
        path = str(PurePosixPath(self.root) / name)
        if self.ssh:
            value = self.run(["python3", "-c", "import os,sys; print(int(os.path.lexists(sys.argv[1])))", path])
            require(value in ("0", "1"), "Unexpected remote file status")
            return value == "1"
        return os.path.lexists(path)

    def absent(self, name):
        require(not self.exists(name), "Output already exists; choose a fresh run directory: " + name)

    def file_hash(self, name):
        if not self.ssh:
            return digest_file(Path(self.root) / name)
        res = self.run(["sha256sum", "--", str(PurePosixPath(self.root) / name)])
        tokens = res.split()
        require(tokens and re.fullmatch("[a-f0-9]{64}", tokens[0]), "Unexpected SHA256 output")
        return tokens[0]

    def copy(self, name, out):
        if self.ssh:
            self.run(["cat", "--", str(PurePosixPath(self.root) / name)], output=out)
        else:
            with (Path(self.root) / name).open("rb") as source:
                shutil.copyfileobj(source, out)

def job_options(stage, token, cluster, dep_ids=()):
    res = stage["resources"]
    flags = ["--job-name=" + token, "--chdir=" + cluster.root,
             "--nodes=" + str(res.get("nodes", 1)), "--ntasks-per-node=1", "--cpus-per-task=" + str(res.get("cpus_per_task", 1))]
    for key in ("partition", "account", "qos", "mem", "time"):
        if key in res:
            flags.append(f"--{key}={res[key]}")
    if res.get("gpus_per_node", 0):
        flags.append("--gres=gpu:" + str(res["gpus_per_node"]))
    if "array" in stage:
        a = stage["array"]
        flags.append(f"--array=0-{a['count'] - 1}%{a['concurrency']}")
    logfile = str(PurePosixPath(cluster.root) / log_name(token, "%A_%a" if "array" in stage else "%j"))
    flags.extend(["--output=" + logfile, "--error=" + logfile])
    if dep_ids:
        flags += ["--dependency=afterok:" + ":".join(dep_ids), "--kill-on-invalid-dep=yes"]
    return flags + [str(PurePosixPath(cluster.root) / stage["script"]), *stage.get("args", [])]


def log_name(token, job):
    return f".csu-hpc-{token}-{job}.log"


def label(stage, sha):
    return f"csu-{sha[:20]}-{stage['name']}"


def discover(cluster, token, since):
    # Extend start-time for client/cluster timezone differences. Queue records can
    # disappear before allocation accounting is visible; an empty result is unknown.
    user = "--user=" + cluster.user()
    queued = cluster.run(["squeue", user, "--noheader", "--array", "--name=" + token, "--format=%i|%j|%T"])
    accounted = cluster.run(["sacct", user, "-X", "-n", "-P", "--name=" + token, "--starttime=" + since,
                             "--format=JobID%70,JobName%100,State%40,ExitCode"])
    return parse_jobs(queued, token, 3), parse_jobs(accounted, token, 4)


def parse_jobs(raw, token, n):
    found = {}
    for line in raw.splitlines():
        if not line.strip():
            continue
        parts = [s.strip() for s in line.strip().split("|")]
        if len(parts) == n + 1 and not parts[-1]:
            parts.pop()
        require(len(parts) == n, "Unexpected Slurm row: " + line)
        job, name, state = parts[:3]
        if name != token or "." in job:
            continue
        require(re.fullmatch(r"\d+(?:_(?:\d+|\[[\d,:%-]+\]))?", job),
                "Unrecognized job identity: " + job)
        record = {"state": state, "exit_code": parts[3] if n == 4 else None}
        require(job not in found or found[job] == record, f"Conflicting records for {job}")
        found[job] = record
    return found


def inspect_stage(cluster, stage, entry):
    q, a = discover(cluster, entry["label"], entry["since"])
    candidates = {job.split("_", 1)[0] for job in (*q, *a)}
    known = entry.get("job_id")
    if known:
        candidates.add(known)
    require(len(candidates) <= 1, f"Several matching submissions for {entry['label']}: {sorted(candidates)}")
    job_id = next(iter(candidates), None)
    if not job_id:
        return {"job_id": None, "state": "unknown", "queue": q, "accounting": a}
    ids = [job_id] if "array" not in stage else [f"{job_id}_{i}" for i in range(stage["array"]["count"])]
    success = all(a.get(job) == {"state": "COMPLETED", "exit_code": "0:0"} for job in ids)
    terminal_bad = {"BOOT_FAIL", "CANCELLED", "DEADLINE", "FAILED", "NODE_FAIL", "OUT_OF_MEMORY",
                    "PREEMPTED", "REVOKED", "SPECIAL_EXIT", "TIMEOUT"}
    failure = any(row["state"].split()[0].rstrip("+") in terminal_bad or
                  (row["state"] == "COMPLETED" and row["exit_code"] != "0:0") for row in a.values())
    state = "failed" if failure else "running_or_pending" if q else "completed" if success else "unknown"
    return {"job_id": job_id, "state": state, "queue": q, "accounting": a}


def preflight(cluster, stage, info):
    require(cluster.file_hash(stage["script"]) == info["source_sha256"][stage["script"]],
            f"Remote script differs: {stage['script']}")
    cluster.run(["sbatch", "--test-only", *job_options(stage, label(stage, info["plan_sha256"]), cluster)])


def submit(m, info, cluster, state, receipt_path):
    entries = state["stages"]
    if not state.get("fresh_outputs_checked"):
        for item in m["artifacts"]:
            cluster.absent(item["path"])
    for stage in m["stages"]:
        if not entries.get(stage["name"], {}).get("job_id"):
            preflight(cluster, stage, info)
    for stage in m["stages"]:
        name = stage["name"]
        token = label(stage, info["plan_sha256"])
        entry = entries.get(name)
        if entry and entry.get("job_id"):
            continue
        # Look for a named allocation before writing an intent. A stale intent
        # with no matching allocation must be resolved before another submission.
        fresh = entry is None
        if fresh:
            # A given state directory identifies the whole life of this batch.
            # Retain the date in the intent; do not move the accounting window on retries.
            since = (dt.date.today() - dt.timedelta(days=2)).isoformat()
            entry = {"label": token, "since": since}
        observed = inspect_stage(cluster, stage, entry)
        if observed["job_id"]:
            entry["job_id"] = observed["job_id"]
            entries[name] = entry
            write_json(receipt_path, state)
            continue
        require(fresh, f"Unresolved submission intent for {name}: no matching queue/accounting record. "
                       "Keep this state directory and check the cluster before retrying.")
        entries[name] = entry
        state["fresh_outputs_checked"] = True
        write_json(receipt_path, state)
        deps = [entries[d]["job_id"] for d in stage.get("after", [])]
        response = cluster.run(["sbatch", "--parsable", *job_options(stage, token, cluster, deps)])
        require(re.fullmatch(r"\d+(?:;[\w.-]+)?", response), "Unrecognized sbatch receipt; intent retained")
        entry["job_id"] = response.split(";")[0]
        write_json(receipt_path, state)
    return {"plan_sha256": info["plan_sha256"], "stages": entries}


def status(m, cluster, state):
    stages = {}
    for stage in m["stages"]:
        name = stage["name"]
        entry = state["stages"].get(name)
        stages[name] = (inspect_stage(cluster, stage, entry) if entry else
                        {"job_id": None, "state": "unsubmitted", "queue": {}, "accounting": {}})
    return {"plan_sha256": state["plan_sha256"], "stages": stages}


def collect_logs(m, cluster, state, directory):
    target = directory / "logs"
    target.mkdir(exist_ok=True)
    records = {}
    for stage in m["stages"]:
        name = stage["name"]
        entry = state["stages"].get(name)
        if not entry:
            records[name] = {"status": "unsubmitted"}
            continue
        job = entry.get("job_id")
        if not job:
            job = inspect_stage(cluster, stage, entry)["job_id"]
        if not job:
            records[name] = {"status": "unknown_job_id"}
            continue
        ids = [job] if "array" not in stage else [f"{job}_{i}" for i in range(stage["array"]["count"])]
        for ident in ids:
            source = log_name(entry["label"], ident)
            if not cluster.exists(source):
                records[ident] = {"stage": name, "status": "unavailable", "remote": source}
                continue
            dst = target / f"{name}-{ident}.log"
            with tempfile.NamedTemporaryFile(dir=target, delete=False) as stream:
                tmp = Path(stream.name)
                try:
                    cluster.copy(source, stream)
                    stream.flush()
                except BaseException:
                    tmp.unlink(missing_ok=True)
                    raise
            os.replace(tmp, dst)
            records[ident] = {"stage": name, "status": "collected", "remote": source,
                              "local": str(dst), "bytes": dst.stat().st_size, "sha256": digest_file(dst)}
    report = {"plan_sha256": state["plan_sha256"], "logs": records}
    write_json(directory / "logs.json", report)
    return report


def collect(m, cluster, state, directory):
    snapshot = status(m, cluster, state)
    incomplete = [k for k, row in snapshot["stages"].items() if row["state"] != "completed"]
    require(not incomplete, "Collection requires successful accounting for all tasks: " + ", ".join(incomplete))
    log_report = collect_logs(m, cluster, state, directory)
    target = directory / "artifacts"
    target.mkdir(exist_ok=True)
    receipt_path = directory / "collection.json"
    if receipt_path.exists():
        receipt = read_json(receipt_path)
        require(receipt["plan_sha256"] == state["plan_sha256"], "Different collection plan")
        for item in m["artifacts"]:
            name = item["path"]
            require(digest_file(target / name) == receipt["sha256"][name] == cluster.file_hash(name),
                    f"Previously collected artifact changed: {name}")
        receipt["logs"] = log_report["logs"]
        write_json(receipt_path, receipt)
        return receipt
    hashes = {}
    for item in m["artifacts"]:
        name = item["path"]
        remote_digest = cluster.file_hash(name)
        require("sha256" not in item or item["sha256"] == remote_digest, "Unexpected source artifact hash: " + name)
        dst = target / name
        dst.parent.mkdir(parents=True, exist_ok=True)
        require(dst.resolve().is_relative_to(target.resolve()), "Artifact destination escapes collection")
        if dst.exists():
            require(digest_file(dst) == remote_digest, "Refusing to overwrite conflicting artifact: " + name)
        else:
            with tempfile.NamedTemporaryFile(dir=dst.parent, delete=False) as stream:
                tmp = Path(stream.name)
                try:
                    cluster.copy(name, stream)
                    stream.flush()
                    os.fsync(stream.fileno())
                except BaseException:
                    tmp.unlink(missing_ok=True)
                    raise
            try:
                require(digest_file(tmp) == remote_digest, "Transport hash mismatch: " + name)
                os.replace(tmp, dst)
            finally:
                tmp.unlink(missing_ok=True)
        hashes[name] = remote_digest
    receipt = {"plan_sha256": state["plan_sha256"], "sha256": hashes, "scheduler": snapshot, "logs": log_report["logs"]}
    write_json(receipt_path, receipt)
    return receipt

def count_records(path):
    with path.open(encoding="utf-8") as f:
        if path.suffix == ".json":
            value = json.load(f)
            require(isinstance(value, list), "Expected JSON array: " + str(path))
            return len(value)
        count = 0
        for line in f:
            if line.strip():
                json.loads(line)
                count += 1
        return count


def verify(m, state, directory, base):
    collection = read_json(directory / "collection.json")
    require(collection["plan_sha256"] == state["plan_sha256"], "Collection belongs to a different plan")
    target = directory / "artifacts"
    for item in m["artifacts"]:
        name = item["path"]
        file = target / name
        require(file.is_file() and file.stat().st_size > 0, "Missing or empty artifact: " + name)
        digest = digest_file(file)
        require(digest == collection["sha256"].get(name) == item.get("sha256", digest),
                "Artifact SHA256 mismatch: " + name)
        if "records" in item:
            require(count_records(file) == item["records"], "Incorrect record count: " + name)
    result = {"engineering": "pass", "scientific": "inconclusive", "details": "Declared artifacts verified."}
    if "validator" in m:
        env = dict(os.environ, CSU_HPC_COLLECTION_RECEIPT=str((directory / "collection.json").resolve()))
        process = subprocess.run([*m["validator"], str(target.resolve())], cwd=base, env=env,
                                 capture_output=True, text=True)
        require(process.returncode == 0, "Validator failed: " + (process.stderr or process.stdout).strip())
        result = json.loads(process.stdout)
        require(isinstance(result, dict) and result.get("engineering") in ("pass", "fail") and
                result.get("scientific") in ("met", "not_met", "inconclusive"),
                "Invalid validator result")
        if result["engineering"] == "fail":
            result["scientific"] = "inconclusive"
    return {**result, "plan_sha256": state["plan_sha256"]}


@contextlib.contextmanager
def locked(directory):
    directory.mkdir(exist_ok=True, parents=True)
    with (directory / ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise Error("Another command is using this state directory") from exc
        yield


def watch(args):
    require(args.interval >= 1, "--interval must be at least 1 second")
    while True:
        try:
            snapshot = run(argparse.Namespace(**{**vars(args), "action": "status"}))
        except (Error, OSError) as exc:
            msg = str(exc)
            if not any(t in msg.lower() for t in ("timed out", "connection refused", "connection reset",
                                                  "connection closed", "unable to contact", "no route to host")):
                raise
            print("Cluster temporarily unreachable. Retaining receipts. " + msg, file=sys.stderr, flush=True)
            time.sleep(args.interval)
            continue
        stages = snapshot["stages"]
        failed = [k for k, v in stages.items() if v["state"] == "failed"]
        if failed:
            run(argparse.Namespace(**{**vars(args), "action": "logs"}))
            raise Error("Failed stages: " + ", ".join(failed) + ". See logs.json and status.")
        require(all(v["job_id"] for v in stages.values()),
                "Submission is incomplete or an intent is unresolved. Inspect status and resume approved submission.")
        if all(v["state"] == "completed" for v in stages.values()):
            run(argparse.Namespace(**{**vars(args), "action": "collect"}))
            return run(argparse.Namespace(**{**vars(args), "action": "verify"}))
        time.sleep(args.interval)


def run(args):
    if args.action == "watch":
        return watch(args)
    if args.action == "plan":
        m, p, info = load_plan(args)
        if args.online:
            probe = Cluster(p)
            for item in m["artifacts"]:
                probe.absent(item["path"])
            for stage in m["stages"]:
                preflight(probe, stage, info)
            info["existing_outputs"] = "Online check passed; all declared paths absent"
        return info
    directory = args.state_dir.resolve()
    with locked(directory):
        receipt_path = directory / "submission.json"
        if args.action == "submit":
            m, p, info = load_plan(args)
            sha = info["plan_sha256"]
            require(args.confirm == sha, "submit requires --confirm with the approved full plan_sha256")
            if receipt_path.exists():
                state = read_json(receipt_path)
                require(state["plan_sha256"] == sha, "State directory belongs to a different plan")
            else:
                state = {"plan_sha256": sha, "approved_plan": info, "stages": {}}
                write_json(receipt_path, state)
            return submit(m, info, Cluster(p), state, receipt_path)
        require(receipt_path.is_file(), "Submission receipt is missing")
        state = read_json(receipt_path)
        info = state["approved_plan"]
        m, p, sha = info["manifest"], info["profile"], state["plan_sha256"]
        require(sha == info["plan_sha256"] == plan_digest(m, p, info["source_sha256"]),
                "Frozen plan does not match its approved digest")
        cluster = Cluster(p)
        if args.action == "status":
            return status(m, cluster, state)
        if args.action == "logs":
            return collect_logs(m, cluster, state, directory)
        if args.action == "collect":
            return collect(m, cluster, state, directory)
        # A changed validator blocks a new verdict; preserve the previous verdict
        # and keep all read-only scheduler and collection commands usable.
        base = args.manifest.resolve().parent
        for arg in m.get("validator", []):
            expected = info["source_sha256"].get(arg)
            if expected:
                path = base / arg
                require(path.is_file() and digest_file(path) == expected,
                        f"Approved validator file changed or is missing: {arg}. Prior verification retained.")
        try:
            result = verify(m, state, directory, base)
        except (Error, ValueError, OSError, KeyError) as exc:
            result = {"plan_sha256": sha, "engineering": "fail", "scientific": "inconclusive",
                      "details": str(exc)}
        write_json(directory / "verification.json", result)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "submit", "status", "logs", "collect", "verify", "watch"))
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--profile", required=True, type=Path)
    parser.add_argument("--state-dir", required=True, type=Path)
    parser.add_argument("--confirm", help="For submission, the exact plan_sha256 approved by the researcher")
    parser.add_argument("--online", action="store_true", help="Also check the deployed scripts, outputs and scheduler during plan")
    parser.add_argument("--interval", type=int, default=60, help="Seconds between watch polls")
    args = parser.parse_args()
    try:
        result = run(args)
    except (Error, ValueError, OSError, KeyError, TypeError) as exc:
        print(json.dumps({"error": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
    return int(result.get("engineering") == "fail")


if __name__ == "__main__":
    sys.exit(main())
