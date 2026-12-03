# 共享卷滚动驱动升级协调器（pointwise-delivery / 26.11）

一个**纯标准库、确定性、可测试**的升级协调仿真与核对工程。它把三件事放在同一张调度决策里判断：

1. **失败重试**——存储回执驱动的指数退避重试（`STORAGE_BUSY / MOUNT_TIMEOUT / VOLUME_BUSY / RATE_LIMITED` 为可重试瞬时错误，`NODE_LOST / NODE_DOWN` 不在死节点上盲目重试）；
2. **卷占用**——同一共享卷的重挂操作严格串行（后端独占租约为ground truth，协调器准入前先查占用）；
3. **各服务可用实例数**——按 `replicas - min_available` 得到每服务 `max_unavailable`，准入时把“在途重挂数 + 掉线节点损失实例数”一起计入预算。

在此之上注入一次**节点掉线**故障，按**真实挂载回执**把节点上的升级任务分成两队列：

- 已有 `SUCCEEDED` 回执、挂载已生效 → **续跑（RESUME）**：保留进度，继续整体滚动；
- 尚无生效回执（仍在排队 / 退避中 / 在途被 `NODE_LOST` 终止）→ **撤回（WITHDRAW）**：取消意图、释放预留与卷租约。

最后让**两种升级队列**（传统节点滚动 FIFO 对照队列 `node_fifo` 与联合协调队列 `joint`）在**完全相同的故障脚本**下各自跑一遍，后端生成同一套确定性的真实回执，独立核对 **卷归属、服务缺口、升级时间** 三个维度。

## 运行

```bash
# 完整事件轨迹 + 续跑/撤回决策 + 卷归属回执链 + ASCII 挂载时间线
python3 -m coordinator.cli demo

# 两种队列同故障对照 + 三项核对，终端打印报告并写 JSON
python3 -m coordinator.cli compare
#   -> report/upgrade_report.json（含两队列全部回执、决策、事件、逐秒可用性样本）

# 全部单元/端到端测试（stdlib unittest，无需 pytest）
python3 run_tests.py
# 或：python3 -m unittest discover -s tests -v
```

要求 Python 3.11+，无第三方依赖。

## 代码结构

```
coordinator/
  model.py       领域模型：节点/服务/副本/卷/任务、MountReceipt、Decision、状态枚举
  clock.py       虚拟整数时钟 + 滑动窗口限流（(now-60, now] 语义）+ 确定性 ID
  storage.py     MountBackend：真实存储侧仿真
                 - 每分钟挂载次数滑动窗口（超限给 RATE_LIMITED 失败回执）
                 - 每卷独占重挂租约（重叠给 VOLUME_BUSY 失败回执）
                 - 挂载时延、脚本化瞬时故障、节点掉线（在途 op -> NODE_LOST 回执，
                   已完成的 SUCCEEDED 回执保留），append-only 回执日志
  scenario.py     canonical 场景：5 节点 / 4 服务 / 19 个重挂任务 / 2 个共享卷
                 + 相同 FaultScript（node-b@t=40 掉线、3 个脚本瞬时故障、2 个时延覆盖）
  queues.py      两种队列策略：
                 - NodeFifoQueue      节点滚动 FIFO，不做联合准入（对照）
                 - JointCoordinatedQueue 卷/限流/服务预算联合准入，阻塞即跳过
  coordinator.py UpgradeCoordinator 引擎：逐 tick 回执处理、退避重试、
                 驱动滚动队列、准入闸门 gate_reason、handle_node_crash 分流、
                 逐秒可用性采样
  verify.py      独立核对（只信回执日志与 op 记录，不信协调器自述）+ 对照报告 + 文本渲染
  cli.py         demo / compare 命令
tests/           19 个 unittest：存储后端、时钟、协调器、故障分流、回执注入、
                 两队列对照、CLI 端到端、确定性
run_tests.py     测试入口
```

##  canonical 场景（确定性）

| 项 | 配置 |
|---|---|
| 节点 | node-a..e，驱动 `driver-26.10 → driver-26.11`，滚动步长 6s（完成时刻 6/12/18/24/30） |
| 服务 | pay 5 副本 minAvail 3；catalog 5/min2；search 5/min2；gateway 4/min2 |
| 共享卷 | `vol-catalog-shared`（cat-a/b/b2/c/e）、`vol-search-index`（srch-b/b2/c/d/e） |
| 存储限制 | 10 挂载/分钟（60s 滑动窗口）；常规挂载时延 14s |
| 故障 | `node-b` 在 **t=40s** 掉线；`mt-srch-b` 时延覆盖 30s（掉线时仍在途） |
| 脚本瞬时故障 | `mt-cat-a#1 STORAGE_BUSY`、`mt-srch-c#1 MOUNT_TIMEOUT`、`mt-gw-b#1 STORAGE_BUSY`（后者时延覆盖 4s，重试在掉线前成功） |

node-b 上共 6 个任务，故障时联合队列的分流为 **3 续跑 / 3 撤回**（时刻均来自报告事件流）：

- 续跑（均引用 `SUCCEEDED` 回执 + mount token）：
  - `mt-gw-b`：t=12 首次受理，t=16 收到 `STORAGE_BUSY`（rcp 失败回执），退避 2s 后 t=18 第 2 次受理、**t=22 生效**（`rcp-0014` / `mnt-0003`）；
  - `mt-pay-b`：t=12 受理、**t=26 生效**（`rcp-0016` / `mnt-0004`）；
  - `mt-cat-b`：t=20 同卷前序失败重试链让出窗口后受理、**t=34 生效**（`rcp-0018` / `mnt-0006`）。
- 撤回：
  - `mt-srch-b`：t=12 受理、挂载时延覆盖 30s，t=40 掉线时仍在途，被后端终止并发出 `NODE_LOST` 失败回执 **`rcp-0020`**，分流原因 `inflight_mount_lost_no_effective_receipt`，WITHDRAW 决策引用该回执；
  - `mt-cat-b2`、`mt-srch-b2`：直到 t=40 从未拿到成功回执（前者先被 catalog 卷占用挡住、t=34 起又被每分钟配额闸门挡住；后者始终被 srch-b 持有的 search 卷租约挡住），原因 `still_queued_before_mount_effective`，WITHDRAW 决策无回执引用。

每个 RESUME 决策都引用一条 `SUCCEEDED` 回执；每个 WITHDRAW 任务都没有成功回执。故障分流在 t=40 同一 tick 完成（先由后端把在途 op 落为 `NODE_LOST` 回执并释放租约，再做分区），核对记录的故障响应时延为 **0s**。

联合队列全程留下 **29 条闸门停留决策**（按原因去重后的片段数）：卷占用 14、限流配额 11、服务可用预算 4——闸门是真实参与调度的，而不是事后核对。

## 核对结果（`python3 -m coordinator.cli compare` 实测）

| 维度 | 节点滚动 FIFO 对照队列 | 联合协调队列 |
|---|---|---|
| 卷归属核对（回执身份/归因） | ✓ | ✓ |
| 同卷重挂区间串行（op 记录独立重建） | ✓（后端拒绝了 17 次重叠尝试，产生 `VOLUME_BUSY` 回执） | ✓（**0** 次冲突回执，准入前串行化） |
| 租约泄漏 | 无 | 无 |
| 故障分流回执有据 | ✓（2 续跑 / 4 撤回，时序不同导致分流不同，均逐条核对） | ✓（3 续跑 / 3 撤回） |
| 准入时服务预算回放 | **3 次违规**（t=18/24 pay 三侧重叠，可用 2 < min 3；t=76 gw-e 计入掉线损失后仍双在途） | **0 次** |
| 服务缺口时间线（逐秒采样） | **峰值缺口 1 实例，12 个违约采样**（pay t=18-19/24-25；gateway t=76-83） | **峰值 0，全程满足 minAvailable** |
| 限流 | 40 条 `RATE_LIMITED` 拒绝回执；58 次重试决策；1 个任务 8 次重试耗尽 | **0** 拒绝、**3** 次脚本故障重试（均成功） |
| 全量可恢复升级完成时刻 | **未达成**（14/19 完成，1 个 `FAILED_FINAL`，4 个撤回） | **t=122 完成 16/19**（其余 3 个为故障撤回项） |
| 故障响应时延 | 0s | 0s |

联合队列的 **12 项**独立核对全部通过（CLI `compare` 退出码 0；`demo --json` 同样输出 `passed: true`）；对照队列的预算/SLO 失败是**刻意保留的对照缺陷**，用来量化“只按节点顺序 FIFO、不联合判断卷占用/限流/可用实例”的代价。

> 说明：存储后端本身是硬执法者（卷互斥、限流都会拒绝并出回执），所以两个队列在“已接受操作”层面都不会产生物理重叠；协调器的价值体现在**事前闸门**——联合队列不制造拒绝/重试风暴，并且服务可用实例预算只有协调器在管，因此服务缺口的差异只在两队列间真实出现。

## 三种“队列”的对应关系

需求中的“两种升级队列”在工程里有两层落点，均有代码与测试覆盖：

1. **两种调度队列策略**（`queues.py`）：`node_fifo` 与 `joint`，在同一 `FaultScript` 下对照跑、注入同一套真实回执并核对三维度；
2. **故障后的两条处置队列**（`coordinator.py` 的 `resume_queue` / `withdraw_queue`）：掉线瞬间按回执把 node-b 的任务分为续跑与撤回，各自产出带回执引用的 `Decision` 审计记录。

此外引擎内部还有顺序执行的**驱动升级队列** `driver_jobs`（节点驱动滚动）与全局**重挂任务队列** `tasks`（由策略准入）。

## 接入真实系统的边界

仿真把外部系统收敛为 `MountBackend` 契约：`submit(spec, attempt, now) -> MountReceipt`、`tick(now)` 完成回执、`crash_node` 故障注入、append-only 回执日志。接入真实 CSI/存储侧时，只需用适配器把真实挂载 API 的受理/完成/失败事件映射为 `MountReceipt`（保留真实 receipt id 与 mount token），协调器的闸门、重试、分流与 `verify.py` 的核对逻辑无需改动；虚拟时钟可替换为真实事件驱动循环。
