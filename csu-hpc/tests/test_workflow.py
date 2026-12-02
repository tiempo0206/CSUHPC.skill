#!/usr/bin/env python3
"""Offline end-to-end tests. All scheduler calls run against files in a temporary directory."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

PACKAGE = Path(__file__).resolve().parents[1]
CLI = PACKAGE / "scripts/csu_hpc.py"

def write(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")

def fake_scheduler():
    action = Path(sys.argv[0]).name
    args = sys.argv[1:]
    dbpath = Path(os.environ["MOCK_SLURM_DB"])
    jobs = json.loads(dbpath.read_text())
    flags = dict(a[2:].split("=", 1) for a in args if a.startswith("--") and "=" in a)
    if action == "squeue":
        return
    if action == "sacct":
        for job in jobs:
            if job["label"] == flags["name"]:
                for row in job["rows"]:
                    print("|".join((row[0], job["label"], row[1], row[2])))
        return
    if "--test-only" in args:
        return
    assert action == "sbatch" and "--parsable" in args
    job_id = str(400 + len(jobs))
    index = next(i for i, arg in enumerate(args) if not arg.startswith("-"))
    script, values = args[index], args[index + 1:]
    ntasks = 1
    if "array" in flags:
        ntasks = int(flags["array"].split("%")[0].split("-")[1]) + 1
    job = {"id": job_id, "label": flags["job-name"], "flags": flags, "rows": []}
    for task in range(ntasks):
        ident = f"{job_id}_{task}" if "array" in flags else job_id
        env = dict(os.environ, SLURM_JOB_ID=job_id)
        if "array" in flags:
            env.update(SLURM_ARRAY_TASK_ID=str(task), SLURM_ARRAY_JOB_ID=job_id)
        proc = subprocess.run([sys.executable, script, *values], cwd=flags["chdir"], env=env,
                              capture_output=True)
        if "output" in flags:
            log = flags["output"].replace("%j", job_id).replace("%A", job_id).replace("%a", str(task))
            Path(log).write_bytes(proc.stdout + proc.stderr)
        job["rows"].append([ident, "FAILED" if proc.returncode else "COMPLETED", f"{proc.returncode}:0"])
    jobs.append(job)
    write(dbpath, jobs)
    if os.environ.get("MOCK_LOSE_RECEIPT"):
        sys.exit(2)
    print(job_id)

class Workflow(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.project = root / "project"
        shutil.copytree(PACKAGE / "examples", self.project)
        self.mpath = self.project / "cpu.json"
        self.manifest = json.loads(self.mpath.read_text())
        self.profile = root / "profile.json"
        write(self.profile, {"transport": "local", "remote_root": str(self.project)})
        self.state = root / "state"
        self.bin = root / "bin"
        self.bin.mkdir()
        stub = self.bin / "scheduler"
        stub.write_text(Path(__file__).read_text().replace("#!/usr/bin/env python3", "#!" + sys.executable, 1))
        stub.chmod(0o755)
        for name in ("sbatch", "squeue", "sacct"):
            (self.bin / name).symlink_to(stub.name)
        self.db = root / "scheduler.json"
        write(self.db, [])
        self.env = dict(os.environ, MOCK_SLURM_DB=str(self.db), PATH=str(self.bin) + os.pathsep + os.environ["PATH"])

    def call(self, action, *extra, ok=True):
        proc = subprocess.run([sys.executable, str(CLI), action, "--manifest", str(self.mpath),
                               "--profile", str(self.profile), "--state-dir", str(self.state), *extra],
                              cwd=self.project, env=self.env, capture_output=True, text=True)
        self.assertEqual(proc.returncode == 0, ok, proc.stdout + proc.stderr)
        return json.loads(proc.stdout)

    def approve(self):
        return self.call("plan")["plan_sha256"]

    def array_fixture(self):
        (self.project / "stage.py").write_text(
            "#!/usr/bin/env python3\nimport os,sys,json\nfrom pathlib import Path\n"
            "name=os.getenv('SLURM_ARRAY_TASK_ID','done')\n"
            "Path(name+'.json').write_text(json.dumps([name]))\n")
        self.manifest.update(name="array-fixture", max_jobs=3, stages=[
            {"name":"units","script":"stage.py","resources":{"time":"00:01:00","partition":"dummy"},
             "array":{"count":2,"concurrency":1}},
            {"name":"merge","script":"stage.py","resources":{"time":"00:01:00","partition":"dummy"},
             "after":["units"]}],
            artifacts=[{"path":i+".json","records":1} for i in ("0","1","done")])
        self.manifest.pop("validator",None)
        write(self.mpath,self.manifest)

    def test_cpu_success_review_reuse_and_verify(self):
        sha = self.approve()
        self.call("submit","--confirm","000",ok=False)
        self.assertEqual(json.loads(self.db.read_text()),[])
        self.call("submit","--confirm",sha)
        self.call("submit","--confirm",sha)
        self.assertEqual(len(json.loads(self.db.read_text())),1)
        result=self.call("watch","--interval","1")
        self.assertEqual((result["engineering"],result["scientific"]),("pass","met"))
        self.assertTrue((self.state/"collection.json").exists())
        self.assertTrue((self.state/"verification.json").exists())
        self.assertTrue(any(row["state"]=="completed" for row in self.call("status")["stages"].values()))
        artifact=self.state/"artifacts"/self.manifest["artifacts"][0]["path"]
        artifact.write_text("[]")
        self.assertEqual(self.call("verify",ok=False)["engineering"],"fail")

    def test_foreign_job_cannot_satisfy_scientific_goal(self):
        self.call("submit", "--confirm", self.approve())
        file = self.project / self.manifest["artifacts"][0]["path"]
        rows = json.loads(file.read_text())
        for row in rows:
            row["job_id"] = row["allocation"] = "999999"
        write(file, rows)
        result = self.call("watch", ok=False)
        self.assertEqual((result["engineering"], result["scientific"]), ("fail", "inconclusive"))

    def test_changed_validator_allows_read_only_reconnect(self):
        self.call("submit", "--confirm", self.approve())
        validator = self.project / "verify_samples.py"
        with validator.open("a") as f:
            f.write("\n# changed validator\n")
        self.assertEqual(self.call("status")["stages"]["predict"]["state"], "completed")
        self.call("collect")
        self.call("verify", ok=False)

    def test_minute_allocation_budget(self):
        self.manifest["stages"][0]["resources"].update(time="00:00:01", gpus_per_node=1)
        self.manifest["max_gpu_hours"] = 1 / 3600
        write(self.mpath, self.manifest)
        self.call("plan", ok=False)
        self.manifest["max_gpu_hours"] = 1 / 60
        write(self.mpath, self.manifest)
        self.assertAlmostEqual(self.call("plan")["gpu_hours_upper_bound"], 1 / 60)

    def test_gpu_validator_joins_array_receipt_and_rejects_wrong_shard(self):
        result_dir = self.project / "results"
        result_dir.mkdir()
        parent = "501"
        rows_by_shard = []
        for shard in (0, 1):
            allocation = f"{parent}_{shard}"
            rows = [{"id": i, "shard": shard, "label": int(i != 0), "baseline": 0,
                     "prediction": 0, "backend": "gpu", "device": "mock GPU",
                     "job_id": str(601 + shard), "allocation": allocation}
                    for i in range(shard, 4, 2)]
            rows_by_shard.append(rows)
            write(result_dir / f"gpu-part-{shard}.json", rows)
        receipt = self.project / "collection.json"
        accounting = {f"{parent}_{i}": {"state":"COMPLETED", "exit_code":"0:0"} for i in (0, 1)}
        write(receipt, {"scheduler":{"stages":{"predict":{"job_id":parent,
            "state":"completed", "accounting": accounting}}}})
        def verify():
            result = subprocess.check_output([sys.executable, str(self.project / "verify_samples.py"),
                "gpu", "0", str(self.project)], env={**self.env, "CSU_HPC_COLLECTION_RECEIPT": str(receipt)})
            return json.loads(result)
        result = verify()
        self.assertEqual((result["engineering"], result["scientific"]), ("pass", "not_met"))
        for row in rows_by_shard[1]:
            row["allocation"] = parent + "_0"
        write(result_dir / "gpu-part-1.json", rows_by_shard[1])
        self.assertEqual(verify()["engineering"], "fail")

    def test_complete_negative(self):
        self.manifest["stages"][0]["args"][-1]="0"
        self.manifest["validator"][-1]="0"
        write(self.mpath,self.manifest)
        self.call("submit","--confirm",self.approve())
        result=self.call("watch","--interval","1")
        self.assertEqual((result["engineering"],result["scientific"]),("pass","not_met"))

    def test_receipt_loss_reconnect_and_ambiguous_history(self):
        sha=self.approve()
        self.env["MOCK_LOSE_RECEIPT"]="yes"
        self.call("submit","--confirm",sha,ok=False)
        self.env.pop("MOCK_LOSE_RECEIPT")
        recorded=json.loads(self.db.read_text())
        write(self.db,[])
        self.call("submit","--confirm",sha,ok=False)
        self.assertEqual(json.loads(self.db.read_text()),[])
        write(self.db,recorded)
        self.call("submit","--confirm",sha)
        self.assertEqual(len(json.loads(self.db.read_text())),1)
        self.assertEqual(self.call("watch","--interval","1")["engineering"],"pass")

    def test_array_missing_or_failed_element(self):
        self.array_fixture()
        self.call("submit","--confirm",self.approve())
        jobs=json.loads(self.db.read_text())
        self.assertEqual(jobs[0]["flags"]["array"],"0-1%1")
        self.assertEqual(jobs[1]["flags"]["dependency"],"afterok:"+jobs[0]["id"])
        self.assertEqual(self.call("status")["stages"]["units"]["state"],"completed")
        element=jobs[0]["rows"].pop()
        write(self.db,jobs)
        self.assertEqual(self.call("status")["stages"]["units"]["state"],"unknown")
        self.call("collect",ok=False)
        jobs[0]["rows"].append([element[0],"FAILED","1:0"])
        write(self.db,jobs)
        self.assertEqual(self.call("status")["stages"]["units"]["state"],"failed")
        self.call("watch",ok=False)

    def test_success_without_artifact(self):
        self.call("submit","--confirm",self.approve())
        (self.project/self.manifest["artifacts"][0]["path"]).unlink()
        self.call("collect",ok=False)
        self.assertFalse((self.state/"collection.json").exists())

    def test_old_outputs_and_changed_source(self):
        sha=self.approve()
        artifact=self.project/self.manifest["artifacts"][0]["path"]
        artifact.parent.mkdir(parents=True)
        artifact.write_text("old")
        self.call("submit","--confirm",sha,ok=False)
        self.assertEqual(json.loads(self.db.read_text()),[])
        artifact.unlink()
        script=self.project/self.manifest["stages"][0]["script"]
        with script.open("a") as f: f.write("\n# changed\n")
        self.call("submit","--confirm",sha,ok=False)
        self.assertEqual(json.loads(self.db.read_text()),[])

if __name__=="__main__":
    if Path(sys.argv[0]).name in {"sacct","squeue","sbatch"}:
        fake_scheduler()
    else:
        unittest.main()
