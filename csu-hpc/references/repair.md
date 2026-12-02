# GPU 数组中只补一个失败分片

以下命令针对随包的 `gpu.json`。两个分片串行使用一张 GPU，分片 0 负责样本 0、2，分片 1 负责样本 1、3。两个分片共用预先声明的验收条件，写入独立文件。以下假设分片 0 已成功、分片 1 已失败。若结果仍在排队、运行或等待记账，继续跟踪。

1. 使用原批次的 `batch status` 和 `batch logs` 确认父 JobID、分片 0 的 `COMPLETED / 0:0`、分片 1 的终态和故障原因，保留该状态目录。对照 `sacct -j <父ID> -X -P -o JobID,JobIDRaw,State,ExitCode` 记录分片 0 的实际作业号，后续核对样本记录的 `job_id`。保留原提交的配置和摘要。先确定修复可重试的原因，再为新增的一项任务计算预算。

2. 在本地原清单所在目录生成一个单任务清单。保持原方法、代码、切分和单任务资源不变。若修复涉及方法或数据口径变更，作为新实验另行比较。

```sh
python3 - <<'PY'
import json
from pathlib import Path
m = json.loads(Path("gpu.json").read_text())
m.update(name="gpu-repair-part-1", max_jobs=1, max_gpu_hours=0.1)
stage = m["stages"][0]
del stage["array"]
stage["args"] += ["--shard", "1"]
m["artifacts"] = [a for a in m["artifacts"] if a["path"] == "results/gpu-part-1.json"]
m["validator"] += ["--shard", "1"]
m["acceptance"] = "Validate samples 1 and 3. The scientific conclusion requires both shards."
with Path("repair.json").open("x") as stream:
    json.dump(m, stream, indent=2)
PY
```

3. 复制个人 profile 到 `repair-profile.json`，将 `remote_root` 改为新的绝对路径。照主手册部署同一版本的 `simulate.py`，保留此前已授权的原始数据、代码和环境版本。用新的状态目录预览并按新的摘要提交。示例沿用主手册中定义的 `batch` 函数。

```sh
manifest="$run_dir/repair.json"
profile="$run_dir/repair-profile.json"
state="$run_dir/repair-state"
batch plan --online
# 填入已获授权的修复计划摘要
batch submit --confirm 'PASTE_REVIEWED_REPAIR_SHA256'
batch watch --interval 60
```

4. 补跑成功时，单分片应为 `pass / inconclusive`。在原批次失败的情况下，工具会拒绝整批采集。对已成功的原分片另行拷贝，下例使用个人 SSH 别名和无空格的远端路径。把 `original_job` 填为已核对的原分片 0 的数值 JobID，把 `repair_job` 填为新回执的数值 JobID。将完成的完整验收与两个批次的回执一并归档。

```sh
original_run=/absolute/path/to/original/array
original_job=ORIGINAL_SHARD_0_JOB_NUMBER
repair_job=REPAIR_JOB_NUMBER
merged="$(mktemp -d)"
mkdir "$merged/results"
ssh -o BatchMode=yes csu-hpc "cd '$original_run' && sha256sum results/gpu-part-0.json" > "$merged/original.sha256" &&
  scp -o BatchMode=yes "csu-hpc:$original_run/results/gpu-part-0.json" "$merged/results/gpu-part-0.json" &&
  cp "$state/artifacts/results/gpu-part-1.json" "$merged/results/"
python3 - "$merged" "$original_job" "$repair_job" <<'PY'
import hashlib, json, subprocess, sys
from pathlib import Path
base = Path(sys.argv[1])
checksums = (base / "original.sha256").read_text().split()
if len(checksums) != 2 or checksums[1] != "results/gpu-part-0.json":
    raise SystemExit("missing original shard hash")
for shard, job in enumerate(sys.argv[2:]):
    path = base / "results" / f"gpu-part-{shard}.json"
    content = path.read_bytes()
    if shard == 0 and hashlib.sha256(content).hexdigest() != checksums[0]:
        raise SystemExit("original checksum mismatch")
    if not job.isdigit() or any(row["job_id"] != job for row in json.loads(content)):
        raise SystemExit("sample job ID does not match receipt")
report = json.loads(subprocess.check_output(
    [sys.executable, "verify_samples.py", "gpu", "0", str(base)], text=True
))
print(json.dumps(report, ensure_ascii=False))
if report["engineering"] != "pass":
    raise SystemExit("full-set validation failed")
PY
```
