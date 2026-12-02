# CSU 平台操作手册

## 首次连接与会话恢复

从学校给本人发的注册邮件取得登录主机、端口和用户名。在校外先连校园 VPN，手动完成密码和动态验证码认证。算力门户与内网手册的入口均由学校维护。[学校快速使用指南](https://nic.csu.edu.cn/info/1046/1293.htm) · [二次认证说明](https://nic.csu.edu.cn/info/1046/1709.htm) · [账户、存储与计费指南](https://nic.csu.edu.cn/hpc/fwzn.htm)

在个人 `~/.ssh/config` 设置别名，替换以下三项。连接复用可让查询、提交、传输共享本人已认证的会话。密码、动态码、二维码、恢复码和私钥留在个人认证流程中。

```sshconfig
Host csu-hpc
    HostName YOUR_LOGIN_HOST
    Port YOUR_LOGIN_PORT
    User YOUR_USERNAME
    ControlMaster auto
    ControlPath ~/.ssh/csu-%C
    ControlPersist 30m
```

运行 `ssh -O check csu-hpc` 检查现有连接。若没有连接，由本人在终端运行 `ssh -MNf csu-hpc` 并按提示认证，再用 `ssh -o BatchMode=yes csu-hpc hostname` 检查批处理通道。连接失效后重新认证，继续读取既有 JobID。关闭复用连接的命令是 `ssh -O exit csu-hpc`。登录节点用于调度、查账及文件管理，训练、评测、仿真和 GPU 调试在计算节点运行。[学校快速使用指南](https://nic.csu.edu.cn/info/1046/1293.htm)

## 按账户查可用资源

在已登录的终端运行以下只读命令。学校 FAQ 中的 `cpuQ`、`gpu4Q` 和 `gpuq` 等是查询起点。先核对本人计费账号、分区允许的 QoS、GPU 类型及数量、最长时限及该账号当下的并发限制。若无权读取关联表，用 `qosinfo`、个人算力门户或管理员提供的信息交叉核对。[学校 FAQ](https://nic.csu.edu.cn/info/1046/1296.htm)

```sh
qosinfo
sinfo -o '%P %a %l %D %G'
sacctmgr -nP show assoc where user="$USER" format=Account,Partition,QOS,DefaultQOS
squeue -u "$USER" -o '%.18i %.12P %.12T %.11M %R'
```

运行小样本前检查共享目录是否可写、候选分区的内存与 GPU 是否匹配。用门户或平台提供的配额查询核对个人余量；`df` 显示文件系统总量。把大模型、容器和固定数据放在可复用位置，提前校验摘要。每次运行仅传变更代码、配置和输入索引，回传日志、逐样本结果、指标及必要检查点。长期保留的结果另行备份。[学校平台管理办法](https://nic.csu.edu.cn/__local/A/F5/A2/18AEB7A284DCD8CF225C4A06E0F_C3294698_37BFC.pdf)

## 用实测调整资源

| 信号 | 处理方式 |
|---|---|
| 大矩阵首次启动 | 先用同一环境和输入格式跑一个条件，记录用时、峰值内存、GPU 显存、每秒样本数和样本覆盖。按数据规模估算全量时间，留出检查点落盘和收尾时间。 |
| 大量同构条件 | 用数组让下标映射到固定条件表，显式限制并发。相同模型的短评测可在一个作业内顺序执行，以摊薄模型加载时间；保留逐条件结果。 |
| 训练完成后启动多个评测 | 用 `afterok` 连接训练与评测，在评测入口检查检查点目录、配置、权重完整性。独立基线无需等待训练。 |
| `PENDING`，原因是 `Resources`、`Priority` 或 QoS 并发限制 | 保留队列位置，降低后续批次的并发或资源申请。持续排队时检查预约、权限和大节点需求。 |
| `OUT_OF_MEMORY`、`TIMEOUT` 或 Python 异常 | 从具体作业的 stderr 和 `sacct` 判别节点内存、GPU 显存、时限或软件问题。调整批量、时限、内存或环境后，只补失败条件；变更影响比较口径时记录新条件。 |
| 节点异常、认证断连或提交回执缺失 | 先核对原 JobID、作业名、提交时间、记账及输出。节点失败且明确终止时，列出仅含失败任务的新清单及预算，等用户确认后补跑。提交结果不明时保留状态，避免重复申请资源。 |

对单个批次优先按 JobID 合并查询 `squeue` 和 `sacct`，不要逐任务高频轮询。查终态和数组成员时可用 `sacct -X -j "$JOB_ID" --format=JobID,State,ExitCode,Elapsed,AllocTRES -P`；分析内存再看作业步骤的 `MaxRSS`，按站点实际采集能力解释。GPU 小时上界按各阶段的任务数 × 节点数 × 每节点 GPU 数 × 最长小时数相加。实际耗用另查 `Elapsed`、`AllocTRES` 和平台账单。[Slurm 记账](https://slurm.schedmd.com/sacct.html) · [作业数组](https://slurm.schedmd.com/job_array.html) · [作业依赖](https://slurm.schedmd.com/sbatch.html)
