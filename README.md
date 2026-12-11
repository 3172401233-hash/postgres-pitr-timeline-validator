# PostgreSQL PITR Timeline Validator

这是一个零第三方依赖的 PostgreSQL 时间点恢复（PITR）时间线安全参考模型和验收器。它用确定性的 WAL 段、LSN、时间线历史、数据页来源和连接围栏，复现“旧时间线迟到段混入新恢复链、检查点一致但页面来自废弃分支、旧主残留连接继续写、归档覆盖必需 WAL”的事故，并验证修复协议是否满足题目中的全部硬约束。

该仓库不连接真实 PostgreSQL、归档存储或 `pg_wal` 目录，也不会在生产机执行恢复。它提供可重复运行的状态机、故障注入、单元/不变量测试和 JSON 验收报告；接入真实系统时，应把模型中的闸门映射到 PostgreSQL 的时间线历史、`restore_command`、`recovery_target_*`、连接隔离和归档保留策略。

## 复现的事故

默认 canonical 场景使用 16 MiB 逻辑 WAL 段和固定时间点：

| 对象 | 模型中的位置 | 结果 |
| --- | --- | --- |
| 基础快照/检查点 | `base-snap-pitr-20261211-0209`，redo LSN `0/10000100` | 检查点校验和有效 |
| 目标前规范链 | TLI 1 段 `...000E`、`...000F`、`...0010` | 事务 `1001`、`1002`、目标事务 `7001` |
| 恢复目标 | LSN `268439296` / `0/10000F00`，时间 `2026-12-11T02:09:00Z` | 目标提交必须存在 |
| 旧时间线迟到尾 | TLI 1 段 `...0011`、`...0012`，分支 `tl1-rogue-tail` | 路由到隔离台账，不进入恢复队列 |
| 新时间线 | TLI 2 段 `...00000001`、`...00000002`，分支 `tl2-promoted` | 晋升后由健康副本继续追日志 |
| 残留写入 | `conn-old-residual-1/2`，fence epoch 仍为 0 | 恢复开始即被 fence，后续写入返回 `FENCE_VIOLATION` |
| 归档覆盖 | 对已 pin 的目标段写入不同摘要 | 返回 `ARCHIVE_OVERWRITE_REJECTED`，原段不变 |

仓库同时提供 `run_unsafe_pipeline()` 负面对照：按段号顺序把旧时间线迟到段直接追加到恢复链后，会得到来自废弃分支的页面、事务和至少三条违规。这个对照证明测试不是只检查 happy path。

## 安全恢复协议

实现中的顺序是固定闸门，不能跳过：

1. **先围栏旧写入域。** `ClusterRegistry.fence_node()` 递增单调 `fence_epoch`，并把该节点所有连接标记为 fenced。残留连接的旧 epoch 与新 fence epoch 不一致时，`authorize_write()` 拒绝写入并记录 `rejected_writes`。
2. **确定唯一恢复谱系和截止 LSN。** `RecoveryOrchestrator.build_plan()` 从基础检查点的 `redo_lsn` 到目标 LSN 枚举连续段，生成带 record ID、LSN、分支和摘要的恢复队列。
3. **恢复前做缺段预检。** `WALArchive.availability()` 检查必需段是否存在、文件名/TLI 是否匹配、段校验和记录顺序是否有效。缺段或坏段抛出 `MissingWALSegmentError`，发生在装载恢复队列和回放之前。
4. **接收路由按谱系而不是按段号拼接。** 目标前的 TLI 1 规范段进入主归档和恢复计划；目标 LSN 之后的同 TLI 迟到段进入 `quarantine-branch-segments`；TLI 2 合法新段进入归档但不进入晋升前回放队列。相同摘要重复投递幂等返回 `DUPLICATE`。
5. **必需段不可变并 pin。** `WALArchive.put()` 拒绝同文件名、不同摘要的覆盖；恢复预检通过后 pin 全部必需段。攻击中的覆盖尝试不会改变已完成恢复所需的 WAL。
6. **回放时验证页面来源。** 队列条目必须属于父 TLI、`tl1-canonical` 分支且 LSN 不超过目标。页面更新记录携带摘要；最终快照只保留目标链上的页面和事务。检查点自身校验和有效不再被当作分支正确性的充分条件。
7. **到达目标后晋升唯一新时间线。** 写入 TLI 2 history 记录，父时间线为 1，switch LSN 等于目标 LSN；`active_timeline_id` 切换为 2。TLI 1 作为祖先历史保留，但不再是可写活跃时间线。
8. **重试产生同一快照。** 快照 ID 由基础快照、检查点、目标、必需段和记录身份的指纹确定性生成。同一请求重复调用返回同一个 `RecoveryReport`；缺段修复后重试也得到同一 `snap_9f983d03a9bd8af3`。并发 8 个重试线程只得到一个快照 ID。
9. **资源和 SLO 有硬边界。** 时间线历史、待归档段、恢复队列、检查点元数据均同时有条目数和逻辑字节预算；溢出抛 `CapacityExceeded`，不会无限增长。归档性能使用固定 LCG 成本模型比较基线和带校验快路径，并可通过 CLI 复现。

## 快速运行

要求 Python 3.10+，仅标准库；不需要安装依赖，也不需要真实 PostgreSQL。

```bash
# 编译、34 个 unittest、canonical demo、24 个混沌种子和 JSON 报告
bash run_checks.sh

# 只运行测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 运行 canonical 事故并打印人类可读结果
python3 -m postgres_pitr_timeline_validator demo

# 输出完整 JSON 报告
python3 -m postgres_pitr_timeline_validator demo --json

# 生成 artifacts/acceptance-report.json
python3 -m postgres_pitr_timeline_validator acceptance --output artifacts/acceptance-report.json --chaos-cases 24

# 查看确定性归档吞吐/P99 模型
python3 -m postgres_pitr_timeline_validator benchmark --iterations 20000
```

`run_checks.sh` 的退出码为 0 当且仅当编译、全部测试、demo 和验收矩阵都成功。

## 当前验收结果

以下数字由 `artifacts/acceptance-report.json` 对应代码生成；确定性模型在同一环境重复运行保持一致：

| 契约 | 阈值 | 实测 | 结果 |
| --- | --- | --- | --- |
| 恢复收敛 | `<= 10.0s` | 确定性回放成本 `0.461s`，进程内墙钟远低于 10s | PASS |
| 归档吞吐比 | `>= 0.80` 基线 | `0.951493`（20,000 次固定成本样本） | PASS |
| 归档 P99 增幅 | `<= 15%` | ratio `1.044099`（基线 3855ns，保护路径 4025ns） | PASS |
| 最终有效时间线 | 仅 TLI 2 活跃 | history chain `1 -> 2` | PASS |
| 异支页面/事务 | 0 | 回放事务仅 `1001,1002,7001` | PASS |
| 迟到旧 TLI 段 | 不污染恢复链 | `...0011`、`...0012` 隔离 | PASS |
| 残留写入 | 全部拒绝 | 2 条 residual connection 均 `FENCE_VIOLATION` | PASS |
| WAL 覆盖 | 拒绝 | pinned 段覆盖返回 `ARCHIVE_OVERWRITE_REJECTED` | PASS |
| 缺段处理 | 恢复前明确失败 | 缺 `...000F`，错误码 `MISSING_WAL_SEGMENT` | PASS |
| 修复后重试 | 同一快照 | `snap_9f983d03a9bd8af3` | PASS |
| 混沌矩阵 | 全部通过 | 24/24 种子，随机到达顺序和 1–4 个 rogue 段 | PASS |
| 自动化测试 | 全部通过 | 34/34 `unittest` | PASS |

内存上限默认值：

| 结构 | 条目上限 | 逻辑字节预算 |
| --- | ---: | ---: |
| Timeline history | 32 | 128 KiB |
| Pending archive segments | 256 | 4 MiB |
| Recovery queue | 1024 | 4 MiB |
| Checkpoint metadata | 256 | 256 KiB |
| Quarantine branch segments | 128 | 4 MiB |
| Event ring / latency samples | 1000 / 4096 | ring 固定容量 |

字节计费使用 canonical JSON 长度加每对象 64 字节固定开销，是准入控制用的保守逻辑账，不等同于 Python 进程 RSS。生产实现应把同一限额映射为实际队列、缓存、WAL 元数据和 history 文件的字节/条目配额，并在超限时背压或显式失败。

## 编程接口

```python
from postgres_pitr_timeline_validator import run_acceptance, run_canonical_incident

report = run_canonical_incident()
assert report.ok
assert report.final_timeline_id == 2
assert report.snapshot_id == "snap_9f983d03a9bd8af3"

acceptance = run_acceptance("artifacts/acceptance-report.json", chaos_cases=24)
assert acceptance["ok"]
```

构造缺段、修复和重试：

```python
from postgres_pitr_timeline_validator.scenario import create_incident_lab, recover_missing_then_repair

lab = create_incident_lab(missing_segment=True)
result = recover_missing_then_repair(lab)
assert result["first_error"]["code"] == "MISSING_WAL_SEGMENT"
assert result["repaired"].snapshot_id == result["repeated"].snapshot_id
```

直接使用协调器时，典型顺序是：注册节点和连接 → fence 旧主 → stage 归档段 → `recover(request)`；若预检缺段，补齐段后再次调用同一个 `RecoveryRequest`。已完成的请求会幂等返回原报告。

## 目录结构

- `postgres_pitr_timeline_validator/models.py` — WAL、段、检查点、时间线历史、连接、副本、恢复报告等领域模型。
- `postgres_pitr_timeline_validator/limits.py` — `Limits`、字节会计、有界队列、有界元数据表和固定事件环。
- `postgres_pitr_timeline_validator/wal.py` — PostgreSQL 风格段名、LSN 范围、校验和、不可变归档、pin、缺段查询和隔离台账。
- `postgres_pitr_timeline_validator/timeline.py` — 时间线历史注册、父链校验和 history 文本。
- `postgres_pitr_timeline_validator/cluster.py` — 节点、残留连接和 monotonic fence epoch。
- `postgres_pitr_timeline_validator/recovery.py` — 路由、计划、预检、队列装载、严格回放、晋升、幂等快照和内存统计。
- `postgres_pitr_timeline_validator/validator.py` — 独立不变量检查和内存容量递归核对。
- `postgres_pitr_timeline_validator/performance.py` — P99 tracker、确定性归档 SLO 成本模型和恢复耗时模型。
- `postgres_pitr_timeline_validator/scenario.py` — 题述事故工厂、攻击注入、负面对照和缺段修复流程。
- `postgres_pitr_timeline_validator/acceptance.py` — canonical、缺段重试、负面对照、24 混沌种子、容量矩阵和 JSON 报告。
- `postgres_pitr_timeline_validator/cli.py` / `__main__.py` — `demo`、`acceptance`、`benchmark` 命令。
- `tests/` — 34 个 `unittest`，覆盖 WAL/时间线、安全恢复、并发幂等、容量、SLO、副本和 CLI。
- `run_checks.sh` — 一键编译、测试、演示和验收。
- `artifacts/acceptance-report.json` — 最近一次完整验收机器可读报告。

## 映射到真实 PostgreSQL 运维

模型中的闸门对应以下生产动作，但真实操作仍应由 PostgreSQL 运维流程和备份系统执行：

- `fence_node()` 对应确认旧主已停止、吊销残留应用连接、在网络/控制面拒绝旧节点写入，并使用单调 fencing token 防止旧连接复活；不能只依赖应用层“主从切换”。
- timeline history 和 cutoff 对应 `pg_wal` 中的 `00000002.history`、父 TLI、switch LSN，以及 `recovery_target_lsn/time/xid`。恢复链必须沿 history 选择单一祖先，不能按文件名序号拼接不同分支。
- 缺段预检对应恢复前核对基础备份到目标点之间的全部 WAL 段、`restore_command` 返回码、文件校验和归档完整性；缺段时保持恢复失败，补齐并重新校验后再启动。
- 不可变 pin 对应归档存储的 WORM/对象锁、段级保留和恢复窗口内禁止 `pg_archivecleanup` 或轮转覆盖；归档器应使用临时文件加原子 rename，已密封段不得原地覆盖。
- 页面来源校验对应 PostgreSQL 自身的 WAL 回放、页头 LSN、full-page image、checkpoint/backup label 和恢复一致性检查；运维验收还应做业务表计数、校验和或逻辑对账，不能只看 `pg_control` 或 checkpoint 状态。
- 晋升后健康副本对应重新配置 `primary_conninfo`/槽位并读取新 timeline history，持续观察 `pg_stat_replication` 的 replay LSN 和延迟；本模型中的两个副本在恢复后都推进到 TLI 2 且错误数为 0。
- SLO 模型中的固定成本样本应替换为真实归档器吞吐、网络上传延迟、WAL 哈希和 P99 采样；状态机闸门和容量上限可以保留。

## 设计取舍

这个仓库选择“确定性参考模型 + 可执行不变量验收”，而不是直接修改某个 PostgreSQL 源码树或伪造真实数据库集群。原因是起点仓库只有脚手架，题目给出的是分布式恢复协议和验收阈值；在本机用真实 PostgreSQL 也无法稳定复现残留连接、归档覆盖和双分支迟到段的组合。模型把所有竞态做成固定事件和可重复种子，使评审、CI 和后续脚本验证都能在一秒级完成。

如果后续要接入真实系统，建议保留 `RecoveryOrchestrator` 的顺序和检查项，把 `WALArchive` 换成只读的 `pg_wal`/对象存储适配器，把 `ClusterRegistry` 换成 `pg_stat_activity`、控制面 fence 和连接终止接口，并把 `performance.py` 的成本模型换成真实基准采样。
