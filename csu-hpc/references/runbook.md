# 运行一个实验批次

## 安装和个人工作目录

解包后保留完整的 `csu-hpc/` 目录。在技能目录内运行以下命令即可将其链接到当前用户的技能目录。若目标已存在，先确认它指向所需版本。公开技能包只保存示例配置；将真实配置、状态目录和研究数据放在个人工作目录。

```sh
skill_dir="$(pwd -P)"
skill_home="${CODEX_HOME:-$HOME/.codex}/skills"
mkdir -p "$skill_home"
if [ ! -e "$skill_home/csu-hpc" ] && [ ! -L "$skill_home/csu-hpc" ]; then
  ln -s "$skill_dir" "$skill_home/csu-hpc"
fi
```

客户端使用 Python 3.9 或更高版本及支持文件锁的 Linux/macOS 环境。在技能目录运行 `python3 tests/test_workflow.py -v` 可离线验证提交流程。从新的 Codex 对话调用 `$csu-hpc`，或直接使用命令行。以下示例使用 POSIX shell，从技能目录开始，在本地临时目录生成一份独立清单。

```sh
skill_dir="$(pwd -P)"
run_dir="$(mktemp -d)"
cp -R "$skill_dir/examples/." "$run_dir/"
cd "$run_dir"
cp profile.example.json profile.json
```

`profile.json` 的 `host` 对应个人 SSH 别名，`remote_root` 改为本人有写权限、计算节点可见的全新实验目录的绝对路径。连接项 `port`、`control_path` 可显式设置。已在具有 Slurm 命令的主机上使用本工具时，可用 `{"transport":"local","remote_root":"/absolute/path/to/run"}`。这种模式对接该主机的实际 Slurm 调度器。把 `cpu.json` 或 `gpu.json` 中的计费账户及示例分区和 QoS 替换为当前查询到的值。每换一个批次，使用新的运行和状态目录。

## 离线试读与真实提交

示例的标签为 `[0,1,1,1]`，基线恒预测 0。验收器先核对四个唯一 ID、各自标签、输出、设备和作业标识，再复算正确率。预先声明的目标是准确率相对基线至少提高 **25 个百分点**。CPU 清单使用恒 1 候选，准确率从 0.25 提升到 0.75，得到 `pass / met`。GPU 清单用两个数组分片运行同一个零增益候选，每片两个样本，并发上限为 1，合并后正确率为 0.25，得到 `pass / not_met`。两个示例使用不同预测规则，仅用于演示正负验收。GPU 计算节点需有 NVIDIA 驱动与 Python 3，其作业通过 CUDA 分配、写入、读回设备内存，并记录设备名称。

可先在**个人工作站**运行 CPU 正例，不使用 Slurm 或 GPU。命令在新的离线目录生成结果。若改成 `cpu 0`，用另一新目录运行生成器，并把验收器参数同步改成 `cpu 0`，即可得到有效负例。

```sh
offline_dir="$(mktemp -d)"
(cd "$offline_dir" && python3 "$run_dir/simulate.py" cpu 1)
python3 verify_samples.py cpu 1 "$offline_dir"
```

以下以 CPU 清单为例。先用 `plan` 检查资源、脚本和预算。GPU 示例改用 `gpu.json`，两个数组任务各申请一张卡五分钟，合计理论上界约 0.1667 GPU 小时。

```sh
cli="$skill_dir/scripts/csu_hpc.py"
manifest="$run_dir/cpu.json"
profile="$run_dir/profile.json"
state="$run_dir/state"
batch() {
  action="$1"
  shift
  python3 "$cli" "$action" --manifest "$manifest" --profile "$profile" --state-dir "$state" "$@"
}
batch plan
```

取得提交授权后，在同一个 SSH 别名下将 `simulate.py` 放入 `profile.remote_root`。示例远端目录的父目录须已存在。把下面的绝对路径与 `profile.json` 对齐，目录名只用字母、数字、下划线、短横线与斜杠。第一条会在目标已存在时失败，遇到这种情况先核对运行目录。

```sh
remote_run=/absolute/path/to/your/new/run
ssh -o BatchMode=yes csu-hpc "mkdir -- '$remote_run'" &&
  scp -o BatchMode=yes simulate.py "csu-hpc:$remote_run/simulate.py"
```

部署之后可运行 `batch plan --online`，在线核对脚本、目标产物路径并进行 Slurm 测试提交。该操作不占用计算资源。将 `plan_sha256` 与用户授权的资源和条件核对，填入下列命令。保管同一 `state` 的回执，以便断线后继续查询。仅在任务及全部数组成员成功退出后采集。

```sh
plan_digest='PASTE_REVIEWED_PLAN_SHA256'
batch submit --confirm "$plan_digest"
batch status
# 等作业成功结束后执行
batch collect
batch verify
```

需要跟踪至结束时，可在 `submit` 后运行 `batch watch --interval 60`，它会定期查询已有回执，全部成功后采集并验收。中断监控后用同一状态目录重启 `watch`。`collect` 同时取回 Slurm 日志，`batch logs` 可单独获取已有日志至本地状态目录的 `logs/`；失败时查看 `logs.json` 中缺失项。GPU 数组部分失败时，按 [只补一个失败分片](repair.md) 准备新清单，归并保留的成功分片并重新核验全部样本。

## 接入已有项目

- 清单的 `stages` 按拓扑顺序填写。每项指定 `name`、`script`、分词后的 `args`、`resources`，下游的 `after` 列出上游阶段名。数组用 `array: {"count": N, "concurrency": K}` 描述；用 `SLURM_ARRAY_TASK_ID` 选择固定的任务行。按所有任务的总数填写 `max_jobs`，按本批的累计 GPU 小时上界设置 `max_gpu_hours`。
- 脚本位于清单目录下，在远端使用相同的相对路径。作业从 `remote_root` 启动，资源统一写在清单。同步运行时引用的模块、锁文件及数据，使用独立输出路径。数据协议、代码版本、文件摘要、随机种子、模型及环境标识写入项目运行记录。
- `artifacts` 逐项声明相对 `path`，可用 `records` 校验 JSON 数组或 JSONL 行数，也可用预先已知的 `sha256`。产物采集到 `state/artifacts/`。验收器还应比对预期样本 ID 集，拒绝缺失、重复、错切分或不可解析的值。随项目交付逐样本产物、汇总和关键日志。
- `validator` 接受可执行命令的参数列表。本地运行时工作目录为清单目录，环境变量 `CSU_HPC_COLLECTION_RECEIPT` 指向本次采集回执，可将逐样本记录与对应 Slurm 作业及数组下标交叉核对。工具会在参数尾部追加采集目录。标准输出只写一个 JSON 对象，其中 `engineering` 是 `pass` 或 `fail`，`scientific` 是 `met`、`not_met` 或 `inconclusive`，`details` 给出覆盖和判断依据。未定义假设或工程核验失败时输出 `inconclusive`。
