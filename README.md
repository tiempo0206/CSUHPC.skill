![中南大学高性能计算平台 Logo](docs/csu-hpc-logo.png)

# CSUHPC.skill

在中南大学高性能计算公共平台上，用 Codex 或命令行管理一批 Slurm 实验。你决定跑哪些条件、投入多少资源、怎样判断结果。工具把这些条件整理成提交清单，等你确认后提交，再按作业号跟踪、取回日志和验收产物。

本项目由个人维护。平台账号、登录方式、资源权限和使用规定以中南大学信息与网络中心公布的信息为准。[校方服务指南](https://nic.csu.edu.cn/hpc/fwzn.htm)

**[下载 CSUHPC.skill](https://github.com/tiempo0206/CSUHPC.skill/raw/refs/heads/main/CSUHPC.skill)** · [中文操作手册](csu-hpc/references/runbook.md) · [平台连接与队列选择](csu-hpc/references/platform.md)

## 安装与离线试跑

在 Linux 或 macOS 上准备 Python 3.9 或更高版本。以下命令把技能链接到个人 Codex 技能目录，并用模拟调度器运行测试。测试在临时目录运行，可以在没有平台账号的电脑上完成。

```sh
git clone https://github.com/tiempo0206/CSUHPC.skill.git
cd CSUHPC.skill
skill_dir="$(pwd -P)/csu-hpc"
skill_home="${CODEX_HOME:-$HOME/.codex}/skills"
mkdir -p "$skill_home"
if [ ! -e "$skill_home/csu-hpc" ] && [ ! -L "$skill_home/csu-hpc" ]; then
  ln -s "$skill_dir" "$skill_home/csu-hpc"
fi
python3 csu-hpc/tests/test_workflow.py -v
```

如果直接下载 `.skill` 文件，可用 `python3 -m zipfile -e CSUHPC.skill ./csuhpc-unpacked` 解包。进入解包后的 `csu-hpc/`，按[安装说明](csu-hpc/references/runbook.md)链接到个人技能目录。

## 提交第一批实验

打开新的 Codex 对话，在自己的项目中输入：

> $csu-hpc 帮我把这组实验整理成 Slurm 提交清单，列出每个条件的 CPU、GPU、时限和总 GPU 小时。先给我看清单，等我确认后再提交。

首次连接时，按校方要求完成身份认证，复制示例配置并填写自己的 SSH 别名、远端运行目录、计费账户、分区和 QoS。每批使用独立运行目录，保存本地回执，断线后即可继续查询。[示例配置](csu-hpc/examples/profile.example.json) · [校方二次认证说明](https://nic.csu.edu.cn/info/1046/1709.htm)

| 阶段 | 命令 | 可以检查什么 |
|---|---|---|
| 预览 | `plan`、`plan --online` | 查看作业数、依赖、数组并发、资源上限与验收条件；在线预检还核对已部署脚本与输出路径。 |
| 按批确认 | `submit --confirm <清单摘要>` | 用已审阅的摘要提交，保存 JobID。补跑失败分片时重新预览并确认。 |
| 跟踪 | `status`、`logs`、`watch` | 查看已有作业和日志；`watch` 在整批成功后自动采集和验收。 |
| 验收 | `collect`、`verify` | 核对文件摘要、记录数，并调用项目验收器，分别记录运行完整性和科研目标达成情况。 |

仓库提供两个可复算的合成实验。CPU 示例在四个样本上将正确数从 1 个提高到 3 个，达到预设目标。GPU 示例分两片处理同样四个样本，并发上限为 1；样本齐全、计算成功，正确数仍是 1 个，验收报告会保留这个负结果。[CPU 示例](csu-hpc/examples/cpu.json) · [GPU 数组示例](csu-hpc/examples/gpu.json) · [单分片补跑](csu-hpc/references/repair.md)
