# 热门抢券与门店混合压测

[压测指南](README.md) · [最新六轮](#统一网关六轮) · [逐轮数据](#完整六轮对比) · [持续轮失败原因](#中段未过线的原因) · [历史对照与专项复测](#历史对照与专项复测)

## 统一网关六轮

### 多实例唤醒与批次复测

**2026-12-28 · 单活动每秒 600 人，3/6 轮通过，整组未通过。** 10 秒突发通过 3/3，60 秒持续通过 0/3。持续轮均未同时满足中段提交量和积压要求。126,000 人次全部在两秒内见券，门店 29,760 笔全部成功，逐笔核账后无残留待办、占用槽位和缺失决定。

[本次六轮及诊断数据](results/inbox-wakeup-20261228.json) · [上轮基线](results/worker-commit-20261227.json) · [运行编排](../scripts/bench/unified-claim.ps1) · [验收门槛](../scripts/bench/queue-capacity-milestone.ps1)

本机 Docker 实验使用 Nginx、独立结果 API 和 SQL `enforce + balanced`。[默认部署](../docs/operations.md#如何识别当前运行配置)使用 Node 网关，由热门 API 兼办结果读取。另有[压测端分流的双入口实验](#默认部署的双窗口验收与回退检查)，三种配置的成绩分开记录。

#### 复跑统一入口

在项目根目录用 PowerShell 7 运行。准备 JDK 21、Docker Desktop、宿主机 Node、项目内 Maven 缓存和压测镜像，包括 `public.ecr.aws/docker/library/node:22.14.0-alpine` 和 `public.ecr.aws/docker/library/nginx:1.28.0-alpine`。

```powershell
./scripts/measure-deployment.ps1 -MavenOffline -Window Unified -GatewayEngine nginx -SeparateResultApi -SqlFeedbackPolicy balanced -DirectBurstWaitMs 500 -WorkerTier1 -ApiTier1 -MysqlGroupNoDelayCount 4 -MysqlLogSamples -InboxWakeupRows 12
```

每轮独立启动，热门窗口依次为 10、60、60、10、10、60 秒。先预热 200 人，门店业务开始 20 秒后叠加热门申请。用 `.local/perf/unified-*/rounds.json` 定位各轮目录和失败项，用同目录的 `verdict.json` 核对整组判定。任一轮未过线，汇总后命令返回非零状态。

读取归档时取两份报告各自的 `measurements.final`。本次以同一构建完整重跑的六轮为准，[中断的首次运行](#验收记录与下一步)单独保留。每个 10 秒段至少要有 5,700 名顾客（共 6,000 名）在两秒内拿到本人券详情。从计划发起和实际派发两个时刻算起，同一人都达标才计入。持续轮另检查第 10 至 50 秒的提交和积压，见[中段判定](#中段未过线的原因)。

基线命令将 `-InboxWakeupRows` 设为 16，代码对应 `8657e73`。两版使用独立构建目录。最终版的 12 行是本轮验收参数，未修改生产部署默认值。

<details>
<summary>查看归档分组、提示计数和采样边界</summary>

归档按 `measurements` 下的键区分。执行顺序为原版加计数 `before`、第一组 `first`、主键跳锁单轮 `probe` 和 `probe12`、最终版首次 `interrupted`、同包完整重跑 `final`、旧版后置 `control`。前三个单轮对照和后置对照仅在临时测试副本中将执行计划缩为一次 60 秒。两次原版复跑使用同一 JAR。

**指标口径。** `inboxWorkerDiagnostics` 复用三个 Worker 与热门 API 的资源日志，按实例取热门开始前两秒和结束后两秒内各自最后一份累计样本做差，保留实际端点。缺测、时钟无效、计数回退时不生成汇总。原版两次加计数单跑用同一规则从原始采样复算。脱敏文件中的 `dispatch.observed` 保留这些差值，`committedBatchesBySize1To32` 的第 1–32 项对应每批 1–32 笔的成功事务数。

- `directed` 和 `broadcast` 计发送，`received` 计收到的有效消息。`queued` 和 `dequeued` 含本地满批回队，不能当作 Redis 消息数。
- `scans` 计兜底查询，`scanned` 计返回活动次数。`misses` 在取批锁查询返回空时累加。`hint.empty` 和 `scan.empty` 计对应来源完成零笔的调用，可能包含空取以外的原因。
- 采样覆盖收尾，时间点不完全同步，不能用于正式中段判定。报告另外校验了每批笔数的加权和、实际发券数、提示及扫描处理量。

</details>

#### 完整六轮对比

持续三轮中，发券事务减少 42.3%，仅发一张券的事务减少 98.5%。同期见券 P95 和待办峰值上升。基线采用 16 行提前唤醒，最终组改用定向提示、兜底扫描按主键跳锁和 12 行提前唤醒。相同 Nginx、独立结果 API、balanced、热门每秒 600 人、门店每秒 62 笔、40 条主库连接、MySQL 双 1 持久化与组提交阈值 4。事务数取三轮合计，平均批量与每千张事务数按合计计算。延迟、CPU 和峰值取三轮中位数，P95 先按轮计算。

| 指标 | 10 秒 × 3，原版 → 最终 | 60 秒 × 3，原版 → 最终 |
| --- | ---: | ---: |
| 正式通过 | 3 → 3 | 0 → 0 |
| 成功发券事务 | 2,173 → 1,288 | 13,453 → 7,763 |
| 其中仅一笔的事务 | 163 → 1 | 996 → 15 |
| 平均每批笔数 | 8.28 → 13.98 | 8.03 → 13.91 |
| 每千张券的事务数 | 120.72 → 71.56 | 124.56 → 71.88 |
| 计划至回执 P95，ms | 44 → 47 | 47 → 55 |
| 计划至提交上界 P95，ms | 98 → 103 | 101 → 115 |
| 计划至本人见券 P95，ms | 124 → 135 | 127 → 153 |
| 门店直领 / 核销 P95，ms | 33 / 32 → 30 / 27 | 40 / 36 → 45 / 42 |
| 待办采样峰值，笔 | 53 → 52 | 57 → 83 |
| 最老待办采样年龄峰值，ms | 109 → 136 | 119 → 153 |
| 热门期平均 CPU | 79.92% → 73.12% | 83.75% → 85.79% |
| MySQL 显式提交均耗时，ms | 6.68 → 7.01 | 7.95 → 9.83 |

| 最终轮次 / 秒 | 两秒见券 / 门店成功 | 发布 / 接收提示 | 空取 | 发券事务 / 单笔事务 | 兜底处理笔数 | 回执 / 见券 P95，ms | 正式判定 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 1 / 10 | 6,000 / 3,720 | 432 / 432 | 6 | 429 / 0 | 0 | 43 / 123 | 通过 |
| 2 / 60 | 36,000 / 6,200 | 2,612 / 2,612 | 46 | 2,604 / 3 | 251 | 55 / 153 | 未过 |
| 3 / 60 | 36,000 / 6,200 | 2,563 / 2,563 | 134 | 2,559 / 7 | 1,066 | 75 / 194 | 未过 |
| 4 / 10 | 6,000 / 3,720 | 438 / 438 | 7 | 431 / 1 | 0 | 47 / 135 | 通过 |
| 5 / 10 | 6,000 / 3,720 | 428 / 428 | 5 | 428 / 0 | 13 | 51 / 148 | 通过 |
| 6 / 60 | 36,000 / 6,200 | 2,605 / 2,605 | 45 | 2,600 / 5 | 294 | 52 / 139 | 未过 |

**去重的效果和代价。** 最终六轮 9,078 条定向提示对应 9,078 次接收，无公共广播。每轮三实例接收数最多相差 1。持续轮实际空取中位数为 46，原版增加计数后的前置单跑为 3,564。原版历史六轮未埋该计数，不能把单次对三轮中位数写成三对三的降幅。持续三轮兜底查询共执行 8,916 次，返回活动 181 次，实际处理 1,611 笔，占 1.49%。扫描仍消耗数据库资源。

#### 中段未过线的原因

固定取热门第 10 秒到第 50 秒，左闭右开。正式要求保守确认提交至少 24,000 笔，期末积压上界不高于期初下界。联合核验使用主库快照和逐人提交窗口，保留“先提交后收到回执”的修正项，不能把原验收失败改为通过。

| 持续轮 | 同期收到回执 | 保守提交 | 正式积压界限 | 联合确认提交 | 联合确认积压 | 结论 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 2 | 24,003 | 23,989 | 23 → 37 | 24,005 | 23 → 21 | 联合核验达标，正式未过 |
| 3 | 24,017 | 24,000 | 5 → 22 | 24,019–24,035 | 24–40 → 22 | 实际至少净减 2 笔，正式积压界限未过 |
| 6 | 24,026 | 23,998 | 5 → 33 | 23,998–24,017 | 5–11 → 20–33 | 确认积压净增 9–28 笔，提交量能否达标仍不确定 |

- 保守提交中位数 23,983 → 23,998。三轮中段平均积压上界中位数 25.01 → 28.14，回执至提交上界 P95 中位数 61 → 68 ms。平均积压上界按每人从收到回执至提交上界的区间与窗口重叠的毫秒数求和，除以窗口时长。与时点净变化分开报告。
- 第 6 轮仅空取 45 次、单笔事务 5 个，每秒 600 笔的计划流量在中段实际收到 24,026 个回执。同期即使按提交上界也少消化 9 笔。四段 10 秒平均积压上界为 32.34 / 31.11 / 28.70 / 31.85 笔，未呈连续上升，两个边界之间的净增长仍然存在。
- 主机资源和提交延迟有波动。第 3 轮热门期 CPU 均值 90.03%，MySQL 显式提交均耗时 11.79 ms。六轮 Worker 借连接前采样等待人数峰值均为 0。现有数据无法把延迟上升全部归因于代码或环境。

<details>
<summary>查看多实例唤醒过程、单轮对照与启动中断记录</summary>

#### 多实例为什么会拆小批次

1. **广播重复。** 原版已合并同一活动的发送提示，但三个订阅者都会收到相同的活动号。加上每个实例独立扫表，同一批可用的待办可能被并发分走，或让后来者启动一个取不到行的事务。原版加计数后单跑 60 秒，API 发布 2,206 条，三台各收 2,206 条。锁查询空取 3,564 次，按返回结果统计则有 3,568 次零完成。两者分开记录，避免把库存暂不可用等情形也计为空取。
2. **按提示轮转。** 使用 Lettuce 连接单主 Redis 时，每个 Worker 同时订阅公共频道和实例专属频道。发送线程按需发现在线频道，最多每秒刷新一次，依次选择实例。同一活动的不同提示可以并行处理。实例退订且 Redis 明确返回零订阅者时补发公共频道。发现受限、无可用实例和集群模式使用广播。发布超时且结果未知时等后续提示或主库补偿，避免重复发布。Redis 只传活动号，领取资格、库存和提交仍以主库为准。
3. **扫描也会抢任务。** 第一组改为定向提示，并把到期未满 40 ms 的待办留给提示路径，每 60 ms 调度兜底扫描。两项合计沿用 100 ms 的调度预算，实际恢复还受线程忙碌、查询耗时等影响。第一组六轮通过 4 次，三轮持续仍有 28,346 笔由扫描处理，占 26.2%。两个连接复现发现，Worker 持有唯一待办的行锁时，普通扫描仍能看到该活动。直接在扫描使用的覆盖索引上加共享跳锁也未排除它。
4. **扫描按主键核实。** 仅在集成模式的周期补偿查询中，按主键用 `FOR SHARE SKIP LOCKED` 检查仍待处理且未被锁住的行。实际发券时再次加活动共享锁、待办更新锁并跳过竞争行。启动恢复、非集成扫描和正常提示都不走 40 ms 过滤。保持满批活动排队续取、异常隔离和事务回滚。主键复查有额外读和短时共享锁，扫描次数也会增加，需与减少的空取分别衡量。

#### 逐步验证

两组正式验收之间另跑了两次主键跳锁单轮，两次使用同一应用包。表内均为每秒 600 人、热门 60 秒，各轮最终发券 36,000 张，两秒见券 36,000 人次，门店成功 6,200 笔。原版为 `8657e73` 加相同观测计数。三次单跑均未通过正式中段门槛，不替换任何正式轮次。

| 60 秒单跑 | 旧版广播，16 行 | 定向并按主键跳锁，16 行 | 定向并按主键跳锁，12 行 |
| --- | ---: | ---: | ---: |
| 发布 / 接收提示 | 2,206 / 6,618 | 2,200 / 2,200 | 2,603 / 2,603 |
| 兜底扫描次数 / 返回活动次数 | 1,486 / 1,427 | 2,994 / 38 | 2,980 / 44 |
| 经扫描处理笔数 | 8,289 | 341 | 364 |
| 锁查询空取次数 | 3,564 | 43 | 47 |
| 发券事务 / 单笔事务 | 4,483 / 355 | 2,205 / 4 | 2,598 / 6 |
| 平均每批笔数 | 8.03 | 16.33 | 13.86 |
| 正式提交 / 积压界限 | 23,980 / 0 → 28 | 23,990 / 7 → 28 | 23,983 / 6 → 26 |
| 联合确认提交 / 积压 | 23,987–24,010 / 7–10 → 8–28 | 24,006 / 23 → 28 | 24,010 / 18 → 11 |
| 中段平均积压上界 | 24.14 | 29.35 | 23.04 |
| 中段回执至提交上界 P95，ms | 62 | 68 | 54 |
| 计划至本人见券 P95，ms | 156 | 161 | 168 |
| 热门期主机平均 CPU | 82.21% | 79.74% | 78.16% |

16 行下空取最低，但平均批量已超过 16，积压和回执后等待均升高。12 行对照的回执至提交上界 P95 缩短 14 ms，代价是多 393 个事务，端到端见券 P95 也增加 7 ms。基于这组取舍，最终六轮选择 12 行，保留 24 ms 最长定时、每批最多 32 笔和原部署默认值。单次主机负载不同，改善幅度以完整验收复核。

#### 验收记录与下一步

- **第一组。** 16 行定向提示加扫描宽限，尚未按主键跳锁。突发 3/3，持续 1/3，正式 4/6。持续三轮空取 2,114 次，成功发券事务 9,440 个，待办采样峰值中位数 75。第 3 轮确有 17 笔提交缺口，积压 20 → 28。该组合的正式通过轮数高于最终组，但未解决扫描竞争。
- **最终版首次运行。** 第 5 轮发压前 Worker 初始化 `inboxSubscription` 时 Redis 连接关闭，记录 `StacklessClosedChannelException`，未生成结果。该组 2 轮通过、3 轮持续未过、1 轮缺报。第 6 轮固定校时失败，备用时差范围为 ±77 ms。保留原失败及日志摘要，未放宽启动重试规则。相同 JAR、参数和六轮顺序重新跑完整组，使用完整重跑数据，不用单轮拼接。启动异常未在重跑复现，尚未证明已修复。
- **后置对照。** 恢复前置测试保存的原版包与测试类，校验两份原版 JAR 摘要相同。旧版再次单跑 60 秒，2,204 条广播对应 6,612 次接收，空取 3,254 次，发券事务 4,803 个，其中单笔 407 个。36,000 人次两秒见券，6,200 笔门店业务成功。正式提交 23,978，积压界限 4 → 27，联合确认 23,989–23,993，积压 15 → 23–27。CPU 76.42%，见券 P95 为 101 ms，低于新版持续轮中位数。
- **回归。** 425 个单元测试、84 个针对性 Docker 集成测试、6 个 Node 测试及 PowerShell 单轮和六轮断言通过。测试覆盖三实例轮转、公共频道、发现受限、订阅者消失、发布结果未知、持锁与解锁、扫描补偿、满批公平性、回滚和缺证。核对了 21 份有效报告及其请求时间线摘要、批量分布和空取计数，另存 1 份启动失败摘要。未运行全库集成测试。
- **继续推进。** 第 6 轮仍确认净增长，应优先按批次关联受理提交、提示发布和 Worker 开始办理时间，量出凑批等待与 MySQL 提交长尾各自的占比。用相近 CPU 负载交替复测，另查订阅首次建连中断。保留每秒 600 人、40 秒提交不少于 24,000、积压不增长和门店原门槛，暂不承诺持续容量。

</details>

## 历史对照与专项复测

按问题展开对应专题。各节保留当时的版本、参数和判定，文中的“默认”“本轮”均以该次实验为准。比较时应使用相同负载和计时边界。

| 要回答的问题 | 实验与计量 |
| --- | --- |
| 多个活动同时过载时，能接住多少新申请 | [两档多活动命令](#p4-多活动入口分段) · [峰段回执与门店核销](#p4-results) |
| 售罄、重复申请和进程故障会不会多发或丢失 | [售罄复跑命令](#p4-统一入口验证) · [十万人售罄](#单活动售罄) · [受理故障演练](#p3-受理一致性与故障恢复) |
| 入口切换和回退后能否正常领券 | [统一入口故障验证](#统一入口对照与故障验证) · [双入口与回退](#默认部署的双窗口验收与回退检查) |
| 消费者和数据库连接数如何影响门店请求 | [Worker 容量](#queue-capacity) · [小批发券与连接占用](#local-batch) · [门店高并发](#store-concurrency) |

### 统一入口的历次复测

[批量发券与中段提交复测](#批量发券与中段提交复测) · [批量受理与提交校时复测](#批量受理与提交校时复测) · [持续提交与突发门店复测](#持续提交与突发门店复测) · [MySQL 提交与连接池复测](#mysql-提交与连接池复测) · [Redis 与门店复测](#redis-与门店复测) · [首轮实测与判定](results/unified-claims-20261227.json)

<details>
<summary>2026-12-27 · 批量发券、批量受理与提交校时</summary>

#### 批量发券与中段提交复测

2026-12-27 · [六轮、两次旧版 60 秒对照与同库测试](results/worker-commit-20261227.json) · [原版六轮](results/inbox-clock-20261227.json)

**结果为 3/6。** 基线为 `e420166`。两组均突发 3/3、持续 0/3。新版六轮 126,000 人次全部按时查到本人券、29,760 笔门店业务成功，固定偏移校时有效 6/6。失败项全部来自中段提交与积压门槛。门槛不变，正式命令返回失败。

```powershell
./scripts/measure-deployment.ps1 -MavenOffline -Window Unified -GatewayEngine nginx -SeparateResultApi -SqlFeedbackPolicy balanced -DirectBurstWaitMs 500 -WorkerTier1 -ApiTier1 -MysqlGroupNoDelayCount 4 -MysqlLogSamples -InboxWakeupRows 16
```

按 10 / 60 / 60 / 10 / 10 / 60 秒顺序运行，比较各档三轮中位数。热门每秒 600 人，门店每秒 62 笔，保留原 40 条主库连接、MySQL 双 1 持久化、组提交阈值 4 与 16 行唤醒。独立目录构建，归档摘要已核对原始 `result.json` 和 `routing-timeline.csv`。

| 热门窗口 | 回执 P95，ms | 见券 P95，ms | 门店直领 / 核销 P95，ms | 待办采样峰值 | 最老待办，ms | 热门期主机 CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 秒 | 47 → 44 | 138 → 124 | 28 / 27 → 33 / 32 | 51 → 53 | 134 → 109 | 76.38% → 79.92% |
| 60 秒 | 45 → 47 | 127 → 127 | 38 / 35 → 40 / 36 | 70 → 57 | 116 → 119 | 78.82% → 83.75% |

**复核第 10 至 50 秒。** `sustainedInterval` 仍按提交的保守下界和积压的最坏两端判定。原始主库快照见 `mixedCommitSnapshots`，归档为 `window.snapshots`。同一采样器保留总量与 300 人范围读，在边界前 18 ms 至边界最多安排 19 次 120 人窄读，得到完整后读即跳过余下窄读。跨界查询不能证明任一端点。单轮只使用原连接，六个端点累计主库采样 60 → 64 次。前后两次完整待办读含往返的跨度中位数约 12.23 → 8.71 ms，读间空档 3.36 → 3.59 ms。旧值从微秒级读数复算，存在取整误差。

`jointCommitEvidence` 逐人校验领取号、决定与提交前后的微秒窗口，分别使用全轮时差的上下界，与主库证据取交集。对每个边界校验“已完成 = 已收回执 − 已收未提交 + 已提交未收回执”。三轮六个端点的最后一项均为零。核验不能把原失败改成成功，证据缺失返回不可判定，矛盾会阻止通过。

| 轮次 | 原版主库提交范围 | 新版正式提交 / 积压界限 | 新版主库与联合提交 | 收到回执 | 确认积压 | 判读 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 2 | 24,031 | 23,983 / 6 → 22 | 23,996 | 23,999 | 13 → 16 | 少 4 笔且积压增加 3 |
| 3 | 23,993–24,004 | 23,973 / 7 → 43 | 24,004 | 24,009 | 21 → 26 | 提交够，积压增加 5 |
| 6 | 23,983–24,016 | 24,001 / 12 → 19 | 24,033 | 24,008 | 35 → 10 | 交叉核验达标，正式判定仍失败 |

主库提交区间为单值的轮次从 1/3 增到 3/3，本次联合证据与主库单值完全一致。正式提交中位数 23,993 → 23,983。归档的 `backlog` 另将每人从回执至提交上界的区间与观察窗求交，累加等待毫秒数除以窗长。中段按四个连续 10 秒计算，三轮分别为 21.75 / 21.20 / 21.22 / 20.98、24.63 / 26.24 / 24.62 / 24.57、27.30 / 27.57 / 24.13 / 23.84 笔。均为时间平均的上界，不能代替时点积压。Worker 每秒记录的提交计数只用于定位批量分布，不能直接作为校时后的正式证据。

**集成发券对照。** 活动共享锁与到期待办跳锁合为一条查询，多单在同一事务按订单唯一键直接写入关联真实券号的通知，两个环节由 4 次往返减为 2 次。六轮 15,626 个成功发券事务中 14,467 个为多单，按同样分批推算共少 30,093 次 Mapper 调用。未将此值当作两组数据库总查询数的实测差。

同一 MySQL 8.4.13 测试容器，读已提交，单客户端。取固定 32 条待办的前 8 或 32 条，对照原 `shareDueCampaign + lockDue` 与 `lockDueBatch`。另用 32 个固定订单逆序写券，对照 `issuedVouchers + writeNotifications` 与 `writeInboxNotifications`。各路径各批量预热 50 次、测量 200 次，交替 AB / BA。只计 Mapper 调用，逐次验证归属、顺序、行数和回滚。总计 2,000 个事务均回滚，待办仍有 32 条，通知残留 0 条。

| 环节 / 批量 | P50，ms | P95，ms | 新版更快的配对数 |
| --- | ---: | ---: | ---: |
| 加锁 / 8 | 2.236 → 1.354 | 4.526 → 2.716 | 188/200 |
| 加锁 / 32 | 1.647 → 1.088 | 2.648 → 1.933 | 184/200 |
| 通知 / 8 | 2.741 → 1.859 | 4.303 → 2.814 | 188/200 |
| 通知 / 32 | 3.320 → 1.993 | 5.876 → 4.032 | 181/200 |

**独立复跑。** 新版六轮前后各单跑一次旧版 60 秒，JAR 摘要均与 `e420166` 历史六轮一致。两轮各 36,000 人两秒内见券，6,200 笔门店业务成功，均未通过中段门槛。前置复跑的固定时差区间相差 1 ms，正式判定使用较宽的备用校时区间，主库缺少完整边界。后置复跑固定校时有效。

| 60 秒口径 | 热门期 CPU | 回执 / 见券 P95，ms | 保守提交 | 保守积压界限 | 主库提交 | 中段平均积压上界 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 旧版前置 | 80.37% | 39 / 114 | 23,922 | 0 → 52 | 无法界定 | 52.33 |
| 新版三轮中位数 | 83.75% | 47 / 127 | 23,983 | 见逐轮表 | 24,004 | 25.01 |
| 旧版后置 | 77.28% | 45 / 124 | 23,996 | 3 → 18 | 23,996–24,016 | 24.89 |

前置复跑的提交时间上界受校时影响，不能据此声称积压减半。有效校时下，旧版后置与新版三轮中位数的回执至提交上界 P95 同为 61 ms。相同的 108,000 张券，原版三轮持续共 12,134 个成功发券事务，新版为 13,453 个，增加 10.9%。平均每批 8.90 → 8.03 笔。单批往返减少的同时，提交次数上升。

**提前唤醒阈值对照。** 新版另跑两次 60 秒，只把 `-InboxWakeupRows` 从 16 改为 24，定时上限仍为 24 ms。正式三轮每轮提前发布尝试中位数 1,483 次、成功发券事务中位数 4,412 个。两次单跑均发券 36,000 张，门店均成功 6,200 笔。以下结果不计入正式六轮。

| 24 行诊断 | CPU | 提前发布尝试 | 发券事务 | 待办峰值 | 见券 P95，ms | 中段证据 |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 首次 | 80.28% | 130 | 4,366 | 78 | 132 | 固定校时冲突，连续采样检测到时钟跳变。正式提交和两秒达标人数缺证。仅主库观察到 23,999 笔，积压 21 → 25 |
| 复核 | 90.68% | 257 | 3,857 | 142 | 205 | 正式提交 24,000，积压界限 6 → 27。联合确认 24,018–24,059，积压 23–55 → 17–26，仍无法证明不增长 |

**决定。** 提高阈值减少了提前提示，但首次事务数仅比 16 行中位数少 1.0%，复核的主机负载和待办峰值更高。现有数据不足以支持调高阈值。本轮不修改部署默认值，正式验收保留 16 行。下一步将三实例收到的同一活动提示、定期扫描、空取与实际批量逐一关联，在相近 CPU 负载下比较每千张券的提交次数和受理到提交时间。仍以六轮全部过线为容量承诺条件。

**回归。** 417 个单元测试、78 个 Docker 集成测试、6 个 Node 路由测试均通过，PowerShell 单轮和六轮验收断言通过。覆盖活动共享锁、待办跳锁、暂停、通知归属与短写回滚、异常申请隔离、死锁及超时恢复、提交早于回执、边界跨读和矛盾证据。复核六轮文件摘要和正式判定一致。未执行全库集成测试。

#### 批量受理与提交校时复测

2026-12-27，[上轮](results/inbox-window-20261227.json)与[本轮](results/inbox-clock-20261227.json)均看 `measurements.final`。正式成绩 **3/6 → 3/6**，两次的通过轮均为第 1、4、5 轮。三轮持续负载仍未同时满足中段提交与积压要求。六轮 126,000 人全部两秒内见券，门店 29,760 笔全成功。

| 同窗口三轮中位数 | 突发 10 秒，前 → 后 | 持续 60 秒，前 → 后 |
| --- | ---: | ---: |
| 计划至回执 P95，ms | 117 → 47 | 91 → 45 |
| 计划至本人见券 P95，ms | 290 → 138 | 238 → 127 |
| 受理批次平均事务耗时，ms | 26.71 → 14.45 | 24.43 → 14.69 |
| 主库待办峰值采样，笔 | 83 → 51 | 118 → 70 |
| 热门期宿主 CPU 平均值 | 93.45% → 76.38% | 95.54% → 78.82% |

在 `6410c68` 和本轮代码中使用同一命令。顺序为 10、60、60、10、10、60 秒。主库 40 条连接、双 1、反馈准入、每秒 600 次热门申请和 62 笔门店请求保持不变。

```powershell
./scripts/measure-deployment.ps1 -MavenOffline -Window Unified -GatewayEngine nginx `
    -SeparateResultApi -SqlFeedbackPolicy balanced -DirectBurstWaitMs 500 `
    -WorkerTier1 -ApiTier1 -MysqlGroupNoDelayCount 4 -MysqlLogSamples -InboxWakeupRows 16
```

- **受理 SQL。** 负载前后计数相减，`diagnostics.inbox.combinedLookups` 与 `freshBatches` 合计均为 30,882 次。后者是省掉的独立查询次数，不能当作相对上轮的事务减少量。批次事务耗时按 `commitTimeMs.total / count` 计算，含借连接和事务内处理。批次分段的旧申请探测已包括活动查询，不能只比较活动检查一段。
- **计时。** 保留固定偏移的阶段、读数交集、单次 50 ms 限制和最宽外界。同一 Redis 连接上额外串行采 TIME。固定偏移冲突时，若来源时钟单调、相邻读数相容且连续覆盖整轮，用上一次请求开始到下一次应答结束包围两个读数之间的事件。向外取整，保留全轮最宽范围。断档超过 250 ms、倒退、异常或缺阶段均不可启用备用估计。原样本摘要和备用结果见 `clockEvidence`。正式校时有效 5/6 → 6/6。全部六轮使用原固定偏移，备用证据在第 3、5、6 轮不可用。未实测到由备用路径恢复的轮次。
- **中段。** 目标在热门第 10 至 50 秒内确认至少 24,000 笔，且期末积压上界不高于期初下界。第 2、3、6 轮分别为 24,002（19 → 20）、23,993（15 → 20）、23,972（0 → 37）。`window.snapshots` 只用完整落在边界一侧的主库读，按订单与待办共同确认。第 2 轮收窄到 24,031 笔且积压 40 → 12，另两轮为 23,993–24,004 和 23,983–24,016。独立证据不能将失败轮改为通过，证据冲突时验收拒绝。

#### 同库批量受理查询对照

```powershell
. ./scripts/lib/project-runtime.ps1
Invoke-ProjectMaven -MavenArguments @('-o','test-compile','-Dvf.bench.inboxLookups=true','-Dit.test=ClaimInboxAdmissionIT#compareInboxLookups','failsafe:integration-test','failsafe:verify')
```

独立启动两次。每次在 10,000 行已完成待办上分别测 4 人全新批次和 1 人复领的 4 人混合批次。两路径各预热 100 次，按 ABBABAAB 交替，每块 250 次，每次独立事务。A 先读旧申请再共享锁定活动，B 合并探测、命中后回查。按场景取每路径 8 个块的分位数中位数，见 `lookupComparison`。全新批 P50 从 1.594 降到 0.910 ms，P95 从 3.011 降到 1.824 ms。混合批 P50 从 1.532 升至 1.692 ms，P95 从 3.086 升至 3.159 ms。仅计 Mapper 耗时，不能据此推算整体吞吐。默认测试校验结果等价，不对时延作断言。

`measurements.before` 是本轮六轮后额外导出 `6410c68` 的单次 60 秒对照。仅在临时副本中将 `Get-UnifiedClaimPlan` 的时长清单缩为一个 60。核对 552 个源文件，内容一致或仅行尾不同，重建包摘要与历史归档不同。单轮宿主 CPU 均值 74.41%，回执和见券 P95 为 37 和 106 ms，快于新版持续轮中位数。主库快照中段 23,984–23,998，仍有真实缺口。该轮不计入正式验收。

</details>

<details>
<summary>2026-12-27 · 门店突发、MySQL 连接池和 Redis 会话</summary>

#### 持续提交与突发门店复测

2026-12-27，统一入口 **3/6 轮通过，整组未通过**。[本轮分段数据](results/inbox-window-20261227.json)与[改动前六轮](results/mysql-pool-20261227.json)均取 `measurements.final`。原有两项中段要求保持不变，热门期第 10 至 50 秒至少确认 24,000 张，且期末积压上界不得高于期初下界。无效校时不计成绩。

| 热门窗口 | 通过轮数 | 最终本人见券 | 门店失败 | 回执 / 本人见券 P95 中位数，ms | 核销 P95 中位数，ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 10 秒 × 3 | 1 → 3 | 14,621 → 18,000 | 52 → 0 | 414 / 944 → 117 / 290 | 176 → 52 |
| 60 秒 × 3 | 0 → 0 | 108,000 → 108,000 | 0 → 0 | 141 / 347 → 91 / 238 | 93 → 65 |

```powershell
./scripts/measure-deployment.ps1 -MavenOffline -Window Unified -GatewayEngine nginx `
    -SeparateResultApi -SqlFeedbackPolicy balanced -DirectBurstWaitMs 500 `
    -WorkerTier1 -ApiTier1 -MysqlGroupNoDelayCount 4 -MysqlLogSamples -InboxWakeupRows 16
```

按 10、60、60、10、10、60 秒顺序独立启动。每秒计划 600 次热门申请和 62 笔门店请求，门店另有前后各 20 秒。保留 40 条连接、直领 6 个许可、16 个等待位、500 ms 突发等待、MySQL 双 1 与 Redis AOF。改动前用 `3ab69b3` 去掉最后的 `-InboxWakeupRows 16`。当前版本可以改用 `-InboxWakeupRows 0` 单独关闭按行触发。各组主应用 SHA256 见 `profiles`。

- **直领查询。** 事务内以活动共享锁查询附带订单存在性探测，命中才读取完整回执。六轮 14,400 笔成功本地直领全部单次尝试，完整订单查询计时非零的请求为 0。对比时按请求先加总 `campaign` 和 `lookup`，再求 P95，前者已包括存在性探测。突发轮直领许可持有 P95 中位数从 117.73 降至 32.34 ms。热门期宿主 CPU 平均值的三轮中位数也从 99.02% 降到 93.45%，不能把端到端差值全算作 SQL 收益。
- **提交后提示。** 热门 API 按活动累计已提交的新待办，满 16 条提前发 Redis 提示，首笔开始的 24 ms 定时不顺延。定期主库扫描仍为 100 ms。通过 Actuator 验证门槛，负载前后计数相减，六轮共 4,902 次提前发布尝试。0 仅关闭按行触发，多活动仍各自计时。
- **中段复核。** 第 2、6 轮保守提交 23,942 和 23,975 张。主库快照分别为 23,973–23,998、23,996–24,010 张。前者有真实缺口，后者能证明积压从 28 降到 12–26，提交量仍不能判定达标。第 3 轮校时交集为空，缺少两秒与正式中段成绩。按客户端计划起点统计的回执和见券延迟仍可用。逐轮 `window` 保存主库与提交时间边界，`worker.by10s` 仅用于定位批量和等待，不能累加代替验收值。

两组独立 60 秒诊断只在项目隔离副本中将 `Get-UnifiedClaimPlan` 的时长清单临时改为单个 60，使用与上面对应的参数，其余门槛不变。单轮不构成六轮验收，均不计入总分。`before` 复跑旧版，35,812 人见券，188 人被限流，峰值待办采样 368。`timerOnly` 与本轮第 6 轮同一 JAR，改用阈值 0。两轮热门期 CPU 均值 92.62% 和 92.61%。仅定时 → 满 16 行提前提示，计划至本人见券 P95 为 192 → 172 ms，Worker 有效提交事务 3,578 → 3,780，中段保守计数 23,976 → 23,975。仅定时的独立主库快照确认至少 24,004 张，积压从 32 降到 17–22，正式门槛仍未通过。一组相邻样本不足以证明持续吞吐提高，保留默认值 0。

#### MySQL 提交与连接池复测

2026-12-27，本机 Docker。对比[上轮六轮](results/redis-store-20261227.json)和[本轮报告](results/mysql-pool-20261227.json)的 `measurements.final`。六轮均核对镜像、网关连接、实际 JVM 编译层级及双 1 持久化配置。第 4 轮通过，总计 **1/6，整组未通过**。门店总失败从 55 降到 52，全部为第 1 轮的并发拒绝。保留现有部署默认值。

| 窗口 | 最终见券人数合计 | 计划发起至 202 P95 中位数 | 计划发起至本人见券 P95 中位数 | 门店失败 |
| --- | --- | --- | --- | --- |
| 10 秒 × 3 | 16,026 → 14,621 | 675 → 414 ms | 2,020 → 944 ms | 38 → 52 |
| 60 秒 × 3 | 103,135 → 108,000 | 175 → 141 ms | 460 → 347 ms | 17 → 0 |

三轮持续负载均有 36,000 人两秒内见券、6,200 笔门店业务成功。中段分别确认 23,994、23,768、23,991 张，未证明积压不增长。首轮短窗缺少有效校时，2,621 人最终见券，两秒达标数缺测。该轮热门期主机 CPU 平均 99.02%，直领等许可 P95 为 270.75 ms。随后两轮短窗均收齐 6,000 张券，回执 P95 分别为 65 和 414 ms。主机负载存在波动，不能据中位数断言短窗已稳定。

```powershell
# 需要下文列出的镜像和本地 Maven 依赖。独立测量在临时 MySQL 内按 0、4、4、0 切换阈值
. .\scripts\lib\project-runtime.ps1
Invoke-ProjectMaven -MavenArguments @('-o','test-compile','-Dit.test=MySqlCommitGroupCheck','failsafe:integration-test','failsafe:verify')

# 仅在统一入口的独立结果服务候选上组合两个编译选项
.\scripts\measure-deployment.ps1 -MavenOffline -Window Unified -GatewayEngine nginx -SeparateResultApi -SqlFeedbackPolicy balanced -DirectBurstWaitMs 500 -WorkerTier1 -ApiTier1 -MysqlGroupNoDelayCount 4 -MysqlLogSamples
```

- **提交实验。** [MySqlCommitGroupCheck](../src/test/java/com/example/voucherflow/support/MySqlCommitGroupCheck.java) 使用同一临时库，每线程独立连接、独立主键行，屏障后同步提交。每档 8 线程共 1,920 个样本，JDBC 提交均值 6.58 → 4.57 ms，下降 30.6%。1 线程每档 240 个样本，均值 6.51 → 6.11 ms，两次 P95 交叉。此结果不代表线上 HTTP 提速幅度。默认最大等待 2,000 微秒，阈值 0 不提前结束，4 表示凑齐 4 个事务时停止等待。主库可用 `VF_MYSQL_GROUP_NO_DELAY_COUNT` 单独配置，压测仅作用于临时容器。
- **门店观测。** 两个额外诊断轮在隔离副本中单跑 10 秒网关突发并开启 `StoreProbe`，不计六轮。基线为 `ba5f54b`，中间版启用连接池封顶、阈值 4 和 Worker 一级编译。直领借连接 P95 从 12.63 降至 0.04 ms，提交 P95 从 109.53 降至 94.02 ms，等许可 P95 从 15.07 升至 62.43 ms。并发上限读取 `vf.claim.direct.limit`，本轮实际 6，等待队列仍为 16。
- **正式采样。** `-MysqlLogSamples` 复用驱动连接，在每秒中点读取 `performance_schema` 中的显式提交和日志文件累计统计，写入 `apiDiagnostics.mysqlSampleTimeline`。服务端均值由相邻或首末有效样本的耗时增量除以次数增量。MISC 包含同步、打开和关闭，不能等同于刷盘。门店本地分段与跨进程时钟分开核验。日志计时仅含成功请求，需同时看拒绝数。

#### Redis 与门店复测

2026-12-27，本机 Docker。[复测逐轮数据](results/redis-store-20261227.json)的 `final` 和首轮报告的六轮 `candidate` 使用相同入口、连接预算和计划负载。改动前额外诊断轮 `before`、150 ms 中间版 `trial` 单列。两组六轮都通过 0/6，暂不调整默认部署。

| 指标 | 首轮候选 | 会话优化并开启 500 ms 排队 |
| --- | ---: | ---: |
| 60 秒三轮门店失败 / 18,600 | 306 | 17 |
| 10 秒三轮门店失败 / 11,160 | 17 | 38 |
| 门店失败合计 / 29,760 | 323 | 55 |
| 热门最终见券 / 126,000 | 103,313 | 119,161 |
| 热门未确认 | 107 | 0 |

复测查券 9,600 笔、核销 4,800 笔全部成功。直领 50 笔、供应商首领 5 笔仍被并发保护拒绝，均为 429。持续第 2 轮（总第 3 轮）一笔直领持有许可 1,039 ms，其中提交 1,011 ms。短窗第 3 轮（总第 5 轮）热门时段核销 P95 达 1,653 ms。总第 2 轮虽有 36,000 人两秒内见券，仍未证明中段积压不增长。第六轮建库中断后沿用原镜像补跑，校时无效，Docker 报告内存相差 8 KiB，严格跨轮环境检查失败。六轮各自也均未达标。

默认 Compose 通过 `VF_SESSION_REQUEST_REUSE` 打开派发内会话复用。门店首次会话读超时最多重查一次，不重放写入。隔离 Redis 暂停 420 ms 时，三组各 12 人的会话读取均从 0/12 恢复到 12/12。最终六轮未记录会话重查或 Redis 命令超时，最后一轮缺少可对齐的客户端命令计数。复测中仍有 AOF 写延迟，单次采样无超时不能证明后续不会再发生。

```powershell
# 使用本节下方的镜像和离线依赖，故障注入仅操作测试新建的 Redis
. .\scripts\lib\project-runtime.ps1
Invoke-ProjectMaven -MavenArguments @('-o','test','-Dtest=InboxSessionConcurrencyTest,RedisSessionFailureFilterTest,DirectClaimRecoveryTest,DirectClaimConcurrencyTest,RedisServerDiagnosticsTest,GatewayHttpTransportTest')
Invoke-ProjectMaven -MavenArguments @('-o','test-compile','-Dit.test=AccessTimeSessionRepositoryIT,ClaimReceiptRecoveryIT,IsolatedSessionReceiptRecoveryIT,StoreSessionStallCheck','failsafe:integration-test','failsafe:verify')

# 仅本次开启事务前有界排队。设为 0 可对照默认等待，仍包含新版会话逻辑
.\scripts\measure-deployment.ps1 -MavenOffline -Window Unified -GatewayEngine nginx -SeparateResultApi -SqlFeedbackPolicy balanced -DirectBurstWaitMs 500
```

</details>

<details>
<summary>2026-12-27 · 首轮网关对照与十轮运行顺序</summary>

#### 首轮网关对照

**2026-12-27 本机 Docker 验收，候选通过 0/6 轮。** 六轮共派发 126,000 次，103,313 人见券，22,580 人明确被限流，107 笔未确认且事后无受理记录。门店成功 29,437/29,760。保留现有默认部署，不据此承诺稳定每秒 600 人。

| 窗口 | 配置 | 最终见券 | 完整 202 P95 | 见券 P95 | 门店成功 | 核销 P95 |
| --- | --- | --- | --- | --- | --- | --- |
| 10 秒 | Node 基线 | 1,967/6,000 | 2,853 ms | 3,935 ms | 3,698/3,720 | 458 ms |
| 10 秒 | 候选中位数 | 5,092/6,000 | 426 ms | 1,167 ms | 3,712/3,720 | 187 ms |
| 60 秒 | Node 基线 | 30,855/36,000 | 1,010 ms | 4,325 ms | 6,194/6,200 | 279 ms |
| 60 秒 | 候选中位数 | 28,656/36,000 | 244 ms | 624 ms | 6,113/6,200 | 157 ms |

每种时长各取一轮 Node 基线，候选每列取三轮指标的中位数。热门时延从计划发起计，只包含对应阶段的有效样本。持续轮成功用户的等待时间缩短，最终见券人数却减少了 2,199 人。第 1、4、5、7 轮校时失败，报告保留空值和客户端单调时钟复算，不用复算人数代替正式成绩。第 4、7 轮各有一次启动期 Redis 初始化超时，脚本只在未生成报告且日志确认该启动错误时重试一次。已发压的失败轮保留。

```powershell
# 先测门槛反例与逐请求连接计划
.\scripts\checks\test-queue-capacity-milestone.ps1
node --test scripts/p0/routing-report.test.mjs

# 网关使用本地镜像，缺少相应标签时先拉取
docker pull public.ecr.aws/docker/library/node:22.14.0-alpine
docker pull public.ecr.aws/docker/library/nginx:1.28.0-alpine

# Docker 已启动，本机已缓存 Maven 依赖及其余压测镜像
. .\scripts\lib\project-runtime.ps1
Invoke-ProjectMaven -MavenArguments @('-o','test-compile','-Dit.test=SqlAdmissionIT,SqlGlobalBurstIT','failsafe:integration-test','failsafe:verify')
.\scripts\measure-deployment.ps1 -MavenOffline -Window UnifiedCompare

# 仅复跑候选六轮时改用以下命令
.\scripts\measure-deployment.ps1 -MavenOffline -Window Unified -GatewayEngine nginx -SeparateResultApi -SqlFeedbackPolicy balanced
```

`UnifiedCompare` 共十次独立部署。前三轮热门窗口均为 10 秒，依次使用 Node 共享结果、Nginx 共享结果、Nginx 独立结果，SQL 反馈均为 `legacy`。候选用 Nginx 独立结果和 `balanced`，按 10、60、60、10、10、60 秒交错，首次持续轮后插入 Node 共享结果的 60 秒基线。四个诊断轮均不计入候选成绩。单项变化只有一次短窗对照，不能据此推断独立收益。

所有组固定 SQL 准入 `enforce`、40 条主库连接和同一批应用镜像。使用预置会话、Docker bridge 和 Node 22.14.0 客户端，预热 256 个连接，默认复用。可单列 `-ConnectionPlan fixed` 每秒新建 30 条连接。每轮先在另一个活动预热 200 人并核对本人券，再开始门店业务。第 20 秒起叠加每秒 600 位不同用户的申请，门店总时长分别为 60 和 100 秒。申请、本人取券及门店流量均通过网关，逐笔核实入口、后端和取券地址。

在 `.local/perf/unified-*/rounds.json` 查看每轮目录、摘要、连接校验和失败项，在 `verdict.json` 查看六轮结论。任何候选轮未达标都会在汇总后返回非零状态。保留原始报告与时间线供本地复查，公开结果仅摘录统计值。完整 202、提交和本人详情分别检查，按时人数要求从计划发起和实际派发两个起点均在两秒内见券，每段都须达到 5,700/6,000。持续轮还须在 [10, 50) 秒确认至少 24,000 张不同券且积压不增长。逐秒实发取驱动派发时刻，跨主机分段仅用于定位。

`SqlGlobalBurstIT` 在两个控制器实例间共用真实 Redis 和 MySQL，固定脚本逻辑时钟并延长测试键有效期，按 720/s、突发 144 验证全局耗尽、跨入口幂等和小活动补额。报告位于 `target/sql-global-burst/result.json`，该专项不计入吞吐量。

</details>

### 入口、过载与售罄

<details>
<summary>P0 · 发压端校准、网关路径与故障验证</summary>

### P0 发压端校准与基线复现

使用 PowerShell 7、JDK 21、Node 22.14 以上和 Docker。P0 和 P1 单独编译网关客户端时，通过 Maven 离线读取主项目的 Jackson 依赖。首次使用先在项目根目录运行以下命令准备缓存。

```powershell
. ./scripts/lib/project-runtime.ps1
Invoke-ProjectMaven -MavenArguments @('dependency:build-classpath', '-DincludeArtifactIds=jackson-core,jackson-databind,jackson-annotations')
```

校准需要本地缓存的 `eclipse-temurin:21-jre` 和 `public.ecr.aws/docker/library/node:22.14.0-alpine`。每轮新建轻量服务，随机映射回环端口，只处理测试编号和模拟报文。按顺序单独运行，避免并行争用本机资源。

```powershell
# 轻量服务、报告及客户端协议回归
node --test scripts/p0/*.test.mjs
# Java 发压，600、1,200、1,800 笔申请/秒，依次各 60 秒
.\scripts\bench\measure-p0.ps1
# Node HTTP/1.1 分段计时，按宿主、容器、容器、宿主独立启动
.\scripts\bench\measure-p0.ps1 -Engine node -Paths host,bridge,bridge,host -Rates 600
# 固定 200 ms 结果等待，比较 96 和 192 个查询名额
.\scripts\bench\measure-p0.ps1 -Rates 600 -WaitMs 200 -Slots 96,192,192,96
# 复现真实业务基线，记录各自的报告路径
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing -Entry single
.\scripts\measure-deployment.ps1 -MavenOffline -Window Sustained
```

预热 200 笔申请和结果后，每笔申请收到有效回执触发一次结果查询。另有普通直领、查券、核销、供应商申请每秒 30、20、10、2 笔。默认模拟结果等待 25 ms，96 个查询名额。每类请求按编号每 20 笔让服务端关闭一次连接，`-CloseEvery 0` 关闭抽样。连接首笔以服务端的 `sequence=1` 识别。各类到达计划逐秒核对，申请窗口最前和最后各留 5 ms 用于毫秒级计时，统计窗口固定不延长。调度与业务压测共用 `ArrivalPacer`。

以 HTTP 客户端实际发起时间分秒，申请、结果查询和门店合计三组分别要求每秒偏差 ≤ 5%。申请和门店每笔都应在原窗口内发出。结果请求随回执触发，允许压后收尾，另列排队、超窗数量和从计划到收齐结果的耗时。核对状态、编号、申请与结果配对以及服务端收到的各类总数。`server.arrivals` 按服务端接收时间独立分秒，供交叉核验。任一轮不达标都保留报告，全部跑完后返回非零退出码。200 ms 固定等待时，96 个名额的理论上限为每秒 480 笔，预期无法通过每秒 600 笔的查询检查。

查看 `.local/perf/p0-*/manifest.json`、各轮 `run.json`、`timeline.csv` 和 `summary.json`。取前后两组校时样本中各自往返最短的一次，按开始偏移对齐，单列末尾漂移和误差。Java 组不提供逐笔 TCP 事件。Node 组的 `socketUs`、`connectUs`、`finishUs`、`headersUs` 均从客户端发起计时，连接完成减去取得连接是建连耗时，容器域名路径含解析时间。复用连接的建连字段为空。跨时钟分段不能用于判定亚毫秒差异。

用 `.\scripts\bench\compare-p0-baseline.ps1 -Single $single -Sustained $sustained` 比较真实业务。两个变量分别传入对应的报告目录或路径数组。可追加 `-OutputPath` 写入项目内全新 JSON。旧报告缺失时列明缺项，指纹或配置不同时保留差异。`comparisons` 对照历史，`repeats` 对照同场景本批首轮，`singleRunFailures` 列出单轮未过项。

以下复算命令只向标准输出写入 JSON，不覆盖原始证据。轻量服务传单轮目录，真实网关传一个或多个 `queued-capacity-*` 目录。

```powershell
node scripts/p0/report.mjs $calibrationRound --json
node scripts/p0/routing-report.mjs $host1 $bridge1 $bridge2 $host2
```

### 统一入口对照与故障验证

在项目根目录用 PowerShell 7 执行。需要本地 Maven 依赖、Docker Desktop 以及部署所用的 Node 22 镜像。网关测试可在宿主机有 Node 22 或更高版本时单独执行。

```powershell
node --test deploy/gateway/server.test.mjs deploy/gateway/host.test.mjs
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing -Entry gateway -GatewayPath both
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing -Entry gateway -GatewayPath host -GatewayClient node
```

最后一条在真实网关前改用 Node 客户端，按请求在 `routing-timeline.csv` 增加 `peerNew`、`peerSocketUs`、`peerConnectUs`、`peerFinishUs` 和 `peerHeadersUs`。计时含义与轻量组一致。`firstQueryMs` 和 `firstQueryResponseMs` 是主压测进程在取得查询名额后首次发起查询和收齐响应的时间戳。缺测留空。可将 `host` 换成 `bridge`，或用 `abba` 在同一组部署镜像上依次跑宿主、容器、容器、宿主。两条路径的客户端运行环境也发生变化。使用 `-GatewayClient node` 需要显式指定网关路径，缺省仍用 Java 客户端。

#### 固定连接计划与真实查询名额对照

在项目根目录用 PowerShell 7 顺序执行。固定连接计划要求宿主机和容器都使用 Node 22.14.0。若当前 `node` 版本不同，将当前进程的 `$env:VF_P0_NODE` 指向已校验的 22.14.0 可执行文件。该路径仅传给宿主机诊断客户端。

```powershell
# 一次构建，先复用四轮，再按每秒 30 个新连接跑四轮
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing -Entry gateway -GatewayPath abba -GatewayClient node -ConnectionPlan both

# 普通 API 单入口，Java 实际业务客户端，依次使用 96、192、192、96 个查询名额
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing -Entry single -QuerySlots abba
```

- `-ConnectionPlan reuse` 和 `fixed` 可分别单跑。每轮先完成 200 个真实用户的原预热，再用网关本地返回 404 的保留路径预开 256 条热门申请连接。正式流量仍走真实申请接口。门店和结果查询使用各自的连接池，不计入热门申请的首笔数。固定新建模式每秒第 10、30、…、590 笔使用单独的短连接，其他申请复用预开连接。缺省 `auto` 保持原客户端行为。
- `claimIndex` 从 0 起，`plannedNew` 表示该序号是否计划新建。按计划秒分桶，`node scripts/p0/routing-report.mjs <报告目录...>` 将计划与客户端建连事件、网关连接序号逐笔对齐。任一轮 6,000 个序号不完整、首笔或复用不符，部署脚本停止该对照。另核对原始 `peerSentMs` 观察跨秒调度。
- `-QuerySlots` 仅调整压测端等结果的并发上限，默认 96。可单跑 `-Entry single -QuerySlots 192`。计时仍从原定申请时间起算。`queryQueuedMs` 为首次尝试获取名额的时间。`livePolling.allHandoffs` 下的 `receiptToQueue`、`queueToPermit`、`firstGetToBody` 分别统计回执到排队、获取名额和收到查询响应体的耗时。分段使用单调时钟，每笔向上取整为毫秒，各段分位数不能相加。
- 资源对照可在第二个 PowerShell 执行 `.\scripts\p0\measure-resources.ps1 -DeploymentId <本次构建编号>`。编号为 `vf-claim-check:` 后 32 位。每次仅运行一个部署对照，使用脚本生成的默认构建目录。采样随构建目录清理而结束，记录位于 `.local/perf/p0-resources-*.jsonl`。按报告的 `hotWindowStartMs` 和 `hotWindowEndMs` 截取热门时段。采样间隙可能漏掉短峰值。
- 逐轮检查 `Get-Queue600ProfileFailures`、`Get-QueueMilestoneFailures` 和停机演练。脚本因门店失败返回非零时，仍保留各轮实测报告。路由检查通过也可能存在回执等性能未过项。

`Routing` 共用一次构建的应用和供应商镜像，按 `single`（普通 API 单入口）、`split`（客户端分别直连）、`gateway`（统一网关）独立启动三组。三组均启动网关，固定 40 条主库连接、另一活动 200 人预热，门店 60 秒共 3,720 笔，第 20 秒起叠加 600 人/秒热门申请 10 秒。对照使用预置会话。只复现一组时追加 `-Entry gateway` 等对应参数。

报告目录下的 `result.json` 包含 `routing.counts`、`routing.misrouted`、`flows.redeem.successfulP99Ms` 和 `hotDelivery.eligibleWithinTwoSeconds`。检查入口与结果查询去向、正常时回流为零、门店零失败及业务核账。用 `routing-timeline.csv` 对齐计划、发起、响应、提交上界与本人见券。网关组额外记录网关和应用收到请求的时间及应用分段，跨主机时间差应结合校时误差解读。空白、-1 和为 0 的探针时间戳表示未采集。

网关组在计时结束后用新账号执行真实登录、刷新 CSRF、领券、等待和旧地址查询，再停止该组的热门容器，验证原号回查、按活动回查、提交受限和门店核销。按每秒 10 笔安排 50 笔核销，包含真实登录顾客的券和 49 张准备好的券，按计划起点计时，要求全部成功且 P95 ≤ 300 ms。结果单列在 `gatewayExercise`。这是短时故障演练，不计入正式六轮。

每组还要逐笔检查 `routing.missingId`、`duplicateId` 和 `misrouted` 均为 0。路由实验按独立的业务核账、门店与故障条件退出。验收脚本输出的两秒见券结论另行记录。客户端发起时刻是调用 HTTP 客户端的时间，网关时刻是收到请求头的时间，二者之间还包含客户端排队和容器端口转发。

诊断网关接收拥塞时可用 `-Window Routing -Entry gateway -GatewayWorkers 4`。另测宿主机网关时改用单进程和 `-GatewayPath native`。时间线中的 `gatewayThread` 标识监听线程，`socketRequest=1` 才可用 `acceptedSocketMs` 区分新连接建立前后的延迟。复用连接直接看 `sentMs` 到 `gatewayMs`。这段也包含客户端调度、HTTP 连接和容器端口转发，不能全部归给网关。

排查新建连接拥塞时，可保持 600/s 的到达计划、200 人原预热和 96 个结果查询并发，额外做一轮 `-Window Routing -Entry gateway -RoutingClaimConnections 128`。该选项只限制测量窗口内同时发送的热门 POST，默认 0 表示不额外限制。等候连接的时间计入计划到回执、计划到见券的总延迟。比较 `plannedMs`、`sentMs`、`gatewayMs` 和到达窗口外的笔数。该诊断不能代替默认入口验收。

用 `-GatewayPath both` 依次从宿主机访问网关映射端口（`host`）、从临时容器直连同网网关（`bridge`）。两个 HTTP/1.1 客户端使用同一份 Java 21 探针代码。调度、用户、请求体、会话、到达计划和核账都由原发压进程控制。每轮独立启动，复用同一组应用镜像。首组如有核账失败会停止对照，可单传 `host` 或 `bridge` 复现。省略此参数仍走原进程内发压路径。

从 `routing-timeline.csv` 分别计算计划到调度、调度到探针发起、探针发起到网关、网关到应用以及回传开销。对照新增的 `peerSentMs`、`peerReceivedMs` 是探针调用 HTTP 客户端前和收到完整响应后的时间。新连接建立之前的时间还包括客户端排队。没有网关或应用时间戳的请求单列，不能当作零耗时。可另用 `native` 将监听器放在 Windows 回环随机端口，由宿主 Node 转发给容器 API。它只供定位，需本机 Node 22 以上。

</details>

<details>
<summary>P1–P3 · 固定响应、独立结果服务和受理恢复</summary>

### P1 固定响应网关对照

在项目根目录使用 PowerShell 7.2 以上、JDK 21、Docker 和 Node 22.14.0。宿主机有多个 Node 版本时，把当前进程的 `$env:VF_P0_NODE` 指向 22.14.0。先按 [P0 的准备步骤](#p0-发压端校准与基线复现)缓存网关客户端依赖。预先缓存两个镜像，脚本按本地镜像 ID 启动只读容器。每轮独立建后端与网关，结束释放容器和本次网络。

```powershell
docker pull public.ecr.aws/docker/library/node:22.14.0-alpine
docker pull public.ecr.aws/docker/library/nginx:1.28.0-alpine
.\scripts\bench\measure-p1.ps1
# 将路径换成本次输出的 P1 reports 目录
node scripts/p1/compare.mjs .local/perf/p1-<编号>

# 单独检查 Nginx 与真实应用的兼容性、停机恢复和门店保护
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing -Entry gateway -GatewayEngine nginx -GatewayPath host -GatewayClient node -ConnectionPlan both
```

- 全量先测全复用，再每秒新建 30 条。每档依次跑宿主机、容器直达，每条路径按 Node → Nginx → Nginx → Node，合计 16 轮。可用 `-Paths host`、`-Fresh 30` 单独复现。加 `-Smoke` 仅验证接线，不计入正式成绩。
- 每轮预热 200 人、预开 256 条连接。门店每秒 30 次直领、20 次查券、10 次核销及 2 次供应商申请，持续 60 秒。第 20 秒起叠加 600 次申请/秒，持续 10 秒。每人收到回执后发一次结果查询，最多 96 个并发，后端延迟 25 ms 返回固定详情。这里没有数据库、鉴权或发券事务。
- `timeline.csv` 记录单调时钟下的计划到收齐响应、客户端连接事件及服务端毫秒打点。`prepare` 截止 Node 调用上游 HTTP 客户端或 Nginx 生成代理请求头。`toBackend` 截止固定后端读到请求头，包含上游连接等待和传输，用它保守检查 10 ms。Nginx 时间按事件循环更新，0 ms 表示同一毫秒刻度。新建连接的 `finishToAccept` 跨时钟，Nginx 由连接年龄估算，结合校时误差和漂移判断。
- `summary.json` 分列申请、查询、门店、混合窗口和新建、复用申请。按逐笔序号、连接事件、网关连接序号、后端端口、计数和响应校验有效性。`compare.mjs` 重算每轮分位数并比对文件哈希。容器 CPU 由热门窗口内采样区间的累计使用量换算为核数，含采样开销。宿主机和 Java 驱动的 CPU 值为全机占比，短峰值可能漏采。
- 真实对照仅在 `Routing` 模式叠加 `deploy/bench/compose.claim-nginx-bench.yaml`。显式热门申请走 `/hot/api/campaigns/{id}/claim`，普通 API 兼容旧申请和无前缀领取号查询。静态模式下应用生成回执地址，热门 API 拒绝误投的直领和 Broker 活动。网关只对读取失败启用限流回查，POST 禁止自动重放。省略 `-GatewayEngine nginx` 即复用原 Node 网关。日常启动配置不变。

### P2 独立结果与回执找回

沿用 P1 的 Nginx 镜像、Node 22.14.0 和连接计划。在项目根目录执行以下命令复测最终两轮。当前开关仅用于隔离的 Nginx Routing 对照，不影响日常启动。

```powershell
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing -Entry gateway -GatewayEngine nginx -SeparateResultApi -WorkerTier1 -GatewayPath host -GatewayClient node -ConnectionPlan both
# 用上一步输出的两个 queued-capacity 目录替换引号内的占位符，导出脱敏汇总
node scripts/p0/routing-report.mjs '<全复用目录>' '<每秒新建30条目录>'
```

- 部署使用同一应用镜像。申请 API 使用 4 条主库连接，结果 API 使用 2 条。门店 7 条通用、2 条核销，夹具保留 1 条，Worker 共 24 条，合计 40 条。新进程与申请进程分别配置 2 和 4 个处理器提示，均无 CPU 配额保证。检查 `environment.flowPeers` 的结果订阅状态和实际连接池，以及部署镜像、网关和覆盖文件哈希。
- 结果服务仅放行已登录用户的领取号 GET 及等待接口，保留健康检查与管理员指标。等待请求还须验证本人票据。终态命中时在原请求内读取本人详情。未命中时登记等待、再次检查，通知只负责唤醒，超时前仍会回源复查。结果服务允许 192 个等待者、8 个读取线程、192 个排队任务，主库回源并发为 2。客户端继续用 96 个查询名额。
- 按活动找回经网关的独立连接池进入普通 API。状态和券详情分别按本人领取号合并，共享 1 个回源名额，最多再容纳 16 笔。回源名额等待 100 ms，同键等待 500 ms。过载或主库不可用返回 503、`RESULT_UNKNOWN` 和 `Retry-After: 1`，保留原活动查询地址。未查到本人记录仍按旧约定返回可重试的 404。禁止重放 POST。
- `resultReads.alreadyCommittedAtFirstGet` 只统计首次 GET 严格晚于校准后提交时间上界的有效详情，按客户端单调时钟计至收齐本人券详情。`commitToDetailUpper` 从 Worker 提交时间的校准下界计到本人见券，包含尚未发起查询的等待。`queueByPlannedSecond` 按原计划申请秒列出客户端获取查询名额的耗时。对照 `waitMetrics` 看服务端读队列、超时、兜底复查及直接返回数量。
- 混合窗口核账后另做 600 笔已就绪查询，每秒 600 笔。再按每秒 30 人、每人同时 4 次查询原活动，核对 120 个返回的本人归属和券码。两组均从计划发起计时，不补写前面的成绩。`recoveryQueueMs` 和 `recoveryOriginMs` 分别记录实际回源任务获取名额与执行主库查询的计数及总毫秒数。
- 混合窗口内已提交样本和单独 600 笔的读取 P95 都应 ≤ 100 ms，同时检查逐秒排队、两秒见券、门店、身份和核账。停申请实例后仍要能从结果服务取券，再停结果实例，检查两种门店回查、拒绝新申请及 50 笔核销。省略 `-SeparateResultApi` 返回 P1 的共享处理模式，省略 `-GatewayEngine nginx` 且不加独立结果开关返回原 Node 入口。

#### P2 突发时的 Worker 编译对照

上面的 `-WorkerTier1` 只将三台 Worker 的 `-XX:TieredStopAtLevel` 设为 1。保留申请、结果与门店三个 JVM 的四级分层编译。省略此开关恢复 Worker 原编译设置。核对 `compilationScope.peers` 六个进程的实测值和制品摘要，按 `resourceWindow.samples` 的同进程累计差值比较 CPU、编译与 GC 时间。不同编译线程的时间可能重叠，不能把累计编译时间直接当作 CPU 使用量。该参数仅供短窗口对照，持续吞吐需另行验证。

仅[独立结果服务覆盖文件](../deploy/bench/compose.claim-result-bench.yaml)将虚拟线程调度并行度设为 8。要复测上一个对照组，保留 `-WorkerTier1`，仅移除结果服务的 `-Djdk.virtualThreadScheduler.parallelism=8`，由 JVM 按处理器提示数 2 调度。用 `claim.queryByPlannedSecond` 对照每秒的全量首次查询与已提交样本。CSV 只有毫秒精度，验收取 `resultReads`。

### P3 受理一致性与故障恢复

沿用 P2 的版本和资源配置。运行下面的命令，每档连接计划先跑 600 人/秒的 10 秒突发和 60 秒门店流量，再使用新建的 SQL 活动，通过宿主机映射端口的 Nginx 做故障验证。故障段使用 Java HTTP 客户端和 TCP 套接字，单独记账。只操作本次压测创建的三个 Worker 和两个测试用户的状态缓存键。

```powershell
.\scripts\measure-deployment.ps1 -MavenOffline -Window Routing -Entry gateway -GatewayEngine nginx -SeparateResultApi -WorkerTier1 -GatewayPath host -GatewayClient node -ConnectionPlan both -VerifyAcceptance
```

- **重复申请**。暂停 Worker。同一登录用户同时向热门路径发起 16 次申请。首笔提交前可能被限流或收到结果未知，保留所有状态码。主库确认一条待办、一个名额后，再从热门与兼容路径各发 8 次，全部应返回 202 和原领取号。
- **回执丢失**。另一用户发送真实 POST，读取 202 状态行后从主库确认受理，使用 TCP RST 关闭连接，不向业务调用方交付响应体。按活动找回本人待办，再提交仍返回原号。该场景不推断响应体是否已到达操作系统缓冲区。
- **提交前后重启**。用事务锁住本活动已占的两个名额。恢复 Worker 后，要求 MySQL 记录到 Worker 等待本连接的名额锁，再向三个 Worker 发送 SIGKILL，并确认都退出。此时应保留两笔待办和两个名额，订单、券、决定、发券流水均为零。启动后应各发一张券且名额归零。确认已提交后再次终止三个 Worker，检查已发券仍可查，启动后重复申请并核对账实。
- **丢失终态缓存**。在第二次停机期间逐个删除两名测试用户本次活动的 Redis 终态键，分别通过等待和按号查询恢复。核对主库的领取号、用户、订单、券、适用门店、有效期、核销码和缓存重建，另一个用户持原票据应收到 404。演练保留登录会话。

检查每轮 `result.json` 中的 `acceptanceExercise`。对照 `pending`、`rolledBack`、`afterRestart`、`committed` 四次核账，检查 `initialHttp`、`replay202`、`blockedTransactions`、`cacheRefills` 与 `refillMs`。脚本保留 P2 门槛，同时要求计划发起至完整 202 的 P95 ≤ 150 ms。省略 `-VerifyAcceptance` 即返回原 P2 对照。

</details>

<details>
<summary>P4 · 多活动过载与单活动售罄的命令、配置和判定</summary>

### 多活动与售罄压测

```powershell
.\scripts\measure-deployment.ps1 -MavenOffline -Window SqlCapacity
.\scripts\measure-deployment.ps1 -MavenOffline -Window SqlCapacity -CapacityCase multi
.\scripts\measure-deployment.ps1 -MavenOffline -Window SqlCapacity -CapacityCase soldout -SqlAdmission enforce
.\scripts\measure-deployment.ps1 -MavenOffline -Window SqlCapacity -CapacityCase multi -SqlAdmission enforce -SqlFeedbackPolicy both -DirectBurstWaitMs 150
```

第一条命令依次跑多活动观察、执行和售罄执行，复用镜像，每次重建隔离数据。第二、三条分别复测多活动对照和售罄。多活动中每 20 笔 SQL 申请有 1 笔经普通 API，其余经热门 API，两者共享 Redis。单独验证网关用上面的 `Routing`。账号由测试夹具预置独立会话和 CSRF，登录不计入这一窗口。

最后一条固定门店事务前排队上限为 150 ms，比较 `legacy` 和 `balanced`，也可单独指定其中一组。省略 `-DirectBurstWaitMs` 保留旧的 5 ms 等待。检查门店 `VF_FLOW_READY` 的 `burstWaitMs` 和实测的争用、排队后获准次数。`feedback` 按 Redis 时间记录逐秒调整，结合 `feedbackStartMs` 对齐计划。比较 `reason`、`newErrors`、`waitersLast`、`waitStreak` 和 `ingressSaturatedLast`，同时看各活动受理数、两秒见券人数及门店成功率。

- 门店每秒直领 30、读券 20、核销 10、供应商领券 2，持续 36 秒。第 12 秒开始，两场热门活动各 600/s、小活动 40/s，持续 16 秒，随后降低为 120、120、40/s，观察 8 秒。门店供应商延迟计到受理，最终出券另核主库。
- 售罄组以 1,000/s 持续 100 秒申请 1,000 张券。比对主库确认时刻、确认后新待办、终态决定和不同持有人数。已受理但最终因无库存被拒的申请也应有可查的终态。
- 从计划时刻计时。申请并发上限 1,024，结果查询沿用正式窗口的 96 并发，门店独立 24 个。申请满载记未发送并判失败。逐活动核对 `sentBySecond`、`acceptedBySendSecond`、`byPhase`、`firstReadDelayMs` 和 `voucherWithinTwoSeconds`。峰段实发不足计划的 99% 时该组不可作为通过证据。按 `pendingSamples` 看每半秒的待办、队龄和建议额度，按 `counterDelta` 核对两入口放行、借用和拒绝。
- 多活动峰段每个活动各抽一人跨入口重放 3 次，核对 `peakReplays`。压后每活动抽取最多 8 位已受理用户跨入口无票据找回，再各重放 3 次核对原领取号。所有已受理结果逐笔验证归属。报告的 `consistent` 仅表示账实核对，`passed` 还核对负载、响应、恢复和门店门槛。按上面的完整命令跑时任一组未过均返回非零退出码，包括观察组。这两组实验不能替代每秒 600 人正式六轮。

#### P4 统一入口验证

先运行上面的双入口三轮基线。再用 P3 的 Nginx、独立结果服务和 Worker 编译设置运行下面的四轮验证。固定连接计划需要与 P3 相同的 Node 22.14.0，可通过当前进程的 `VF_P0_NODE` 指定。用 `-CapacityCase multi` 或 `-CapacityCase soldout` 可单测一个场景。

```powershell
.\scripts\measure-deployment.ps1 -MavenOffline -Window SqlCapacity -Entry gateway -GatewayEngine nginx -GatewayPath host -GatewayClient node -SeparateResultApi -WorkerTier1 -SqlAdmission enforce -SqlFeedbackPolicy balanced -DirectBurstWaitMs 150 -ConnectionPlan both
```

- 各场景依次全复用、每秒固定新建 30 条连接。每轮使用独立数据库与会话，预开 256 条测量用连接。按计划秒合并全部 SQL 活动，在 1,240、280 或 1,000 笔中均匀选 30 笔新建，门店、结果读取与重试不计入该计划。多活动每 20 笔新申请中 1 笔走普通 API，其余走热门 API。售罄新申请全部走热门 API。
- `gateway` 核对逐笔客户端连接事件与 Nginx 的连接序号、请求标识、路由和应用角色。完整计划与实测数不同也会使 `verified` 为 false。结合 `measured`、`routeOrIdErrors` 和 `connectionErrors` 区分漏发与实际错路由。`sentBySecond` 统计驱动发起时间，包含后续等待可用连接的请求，不代表到达网关的时刻。
- 多活动峰段各抽取一笔已受理申请，经普通 API 按活动无票据找回，再跨入口重放三次。检查 `peakLookups` 与 `peakReplays`。正常结果等待经过独立结果服务。压后无票据找回和重复提交另见各活动 `recovery`。所有用户的终态、券归属和数据库决定仍逐笔核对。
- `supplierToVoucherMs` 从计划发起计到供应商订单完成并关联到本人券，使用 Docker Redis 时钟校准上界。时间证据无效、数量不足或 P95 超过 2,000 ms 均判失败。双入口旧报告的供应商 P95 只计到受理。售罄场景单独运行，不叠加门店流量。
- 观察 `feedback` 的新错误、调额原因与恢复过程，按 `pendingSamples` 区分发压并发、查询并发和主库待办。计数器包含窗口内重试，按活动的 `outcomes` 只记首笔。明确拒绝允许，未发出、结果未知、漏发终态和门店失败均不允许。该对照同时改变入口、角色、反馈策略与门店等待时间，只判断整组能否过关。

#### P4 多活动入口分段

下面的命令对应 12 月 17 日最终候选，两档均使用宿主机端口和 Nginx，Node 22.14.0 负责发压。固定连接计划会检查 Node 版本。可在当前 PowerShell 进程设置 `VF_P0_NODE` 指向对应可执行文件。依赖已缓存时使用 `-MavenOffline`。三个 API 和 Worker 分别通过 `-ApiTier1` 与 `-WorkerTier1` 限定编译层级，检查报告 `compilationScope` 的实测值。这些选项只作用于隔离部署。

```powershell
.\scripts\measure-deployment.ps1 -MavenOffline -Window SqlCapacity -CapacityCase multi -Entry gateway -GatewayEngine nginx -GatewayPath host -GatewayClient node -SeparateResultApi -WorkerTier1 -ApiTier1 -SqlAdmission enforce -SqlFeedbackPolicy balanced -DirectBurstWaitMs 150 -ConnectionPlan both
# 用上述命令实际输出的报告路径替换 <run>，每档各执行一次
node scripts/p0/capacity-ingress.mjs .local/perf/<run>/adaptive-3x250/result.json
```

每轮在 `result.json` 同目录写入 `capacity-ingress.csv`，按计划顺序保留全部 22,080 行，未发出行只记录计划、尝试获取名额的时刻和结果。只统计首次 SQL 申请。分段报告以毫秒计，`seconds` 按计划秒列 P95，`arrivals` 单独按网关收到的秒计。峰段为第 12～28 秒，右端不含，第 12～17 秒为开场五秒。

- `schedule` 从计划到尝试获取名额，`toPeer` 从驱动发起到客户端开始 HTTP 调用，`socket` 为等待分配连接，`socketToWrite` 含新建连接握手。`claimHeld` 从检查名额到释放前，`complete` 从计划到驱动收齐响应。
- `gatewayToApp` 为网关到应用过滤器。`beforeAdmission` 包含入口等待、鉴权和活动路由，`admission` 为准入检查，`afterAdmission` 到响应提交前，包含写入队列或限流后回查。会话、借连接、提交等子项有重叠，不能相加各项 P95。
- 跨机器时间使用校时区间中点，`writeToGatewayUncertaintyMs` 给出写完请求到网关时间差的不确定度。小于误差的负数保留原值。`coverage` 只统计整个校时区间都落在峰段内的网关到达数下界。Docker 校时无效时跨机项为空，保留同机指标，整轮仍按原门槛判失败。

- `seconds[].acceptedByPlan` 按计划秒归属最终拿到 202 的申请，`receipts` 按驱动收齐 202 的实际秒计。`throughput.peakAccepted` 是峰段计划中最终受理的数量，其中峰段内已收齐回执的计入 `peakReceipts`，跨到恢复段的计入 `latePeakReceipts`。用 `peakReceiptsPerSecond` 比较有效受理吞吐，分母固定 16 秒。先检查零漏发、门店、本人查券、重试和对账门槛，再比较两档各自的吞吐。

</details>

<a id="p4-results"></a>

<details>
<summary>2026-12-17 · 多活动两档过载与十万人售罄结果</summary>

### 2026-12-17 多活动与售罄实测

#### 两档多活动过载

使用 Nginx 静态分流、独立结果 API、SQL `enforce + balanced` 和 `-DirectBurstWaitMs 150`。40 条主库连接分给门店通用 7、核销 2、驱动核账 1、热门 4、结果 2、三个 Worker 各 8。与[默认部署](../docs/operations.md#如何识别当前运行配置)分开计量。12 秒门店预热后，两场热门活动各 600 人/秒、小活动 40 人/秒，共 16 秒。随后 8 秒分别降到 120、120、40 人/秒。每档计划 `1,240 × 16 + 280 × 8 = 22,080` 笔首次申请，此外有 36 秒门店负载。

| 版本与连接计划 | 峰段计划中最终受理 | 峰段收齐 202 | 跨窗回执 | 全程受理 | 全程 429 | 核销 P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 本次原版，全复用 | 7,514 | 7,491 | 23 | 9,752 | 12,328 | 65 ms |
| 本次原版，每秒新建 30 条 | 3,860 | 3,811 | 49 | 6,099 | 15,981 | 117 ms |
| 最终版，全复用 | 9,058 | 9,010 | 48 | 11,295 | 10,785 | 65 ms |
| 最终版，每秒新建 30 条 | 8,465 | 8,424 | 41 | 10,704 | 11,376 | 65 ms |

- **峰段吞吐**　两档各占 16 秒。原版每秒收齐 `(7,491 + 3,811) / 32 = 353.1875` 笔，最终版为 `(9,010 + 8,424) / 32 = 544.8125` 笔。按原始计数计算增幅 `17,434 / 11,302 − 1 ≈ 54.3%`。单档分别达到 563.125 和 526.5 笔/秒。
- **全程受理**　15,851 增至 21,999 笔，增加 38.8%。最终两档的 44,160 笔首次申请全部发出，22,161 笔收到明确限流。21,999 笔受理均在两秒内查到本人券。小活动每秒 40 笔全部受理。门店 4,464 笔全部成功，核销 P95 按每档全程 360 笔分别计算。两档收尾待办均为零。
- **改动**　入口占用过半时暂停借用，取得名额确有等待且占用仍高才升级重压。减少拒绝时的冗余工作，保留原回执找回。对仍有提交、队龄低且借连接快的单个等待样本，按[反馈规则](../docs/operations.md#sql-全局容量与售罄)停止累计连续压力。没有提高全局额度或数据库连接数。
- **失败与边界**　11 轮中有三个中间候选窗口分别漏发 2,813、697、1,951 笔。最终版新建连接档一次客户端校时无效，整轮失败，表中列同一应用构建的补测。原版和最终版的应用 SHA-256 前八位分别为 `fbc77891` 和 `3cd3d9e8`。每档各取一个有效窗口，结果包含多项改动和宿主机负载波动，不能拆解成单项收益，也不能据此承诺稳定容量。

#### 单活动售罄

独立实验每轮持续 100 秒，每秒 1,000 人争抢总共 1,000 张券，不叠加门店流量。这三轮使用较早的构建，分别核对受理数、最终发券及封存结果。

| 入口 | 首次 202 | 首次 429 | 首次 409 | 受理后判售罄 | 不同持券人 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 直达 API | 1,124 | 1,060 | 97,816 | 124 | 1,000 |
| 网关全复用 | 1,131 | 266 | 98,603 | 131 | 1,000 |
| 网关每秒新建 30 条 | 1,095 | 222 | 98,683 | 95 | 1,000 |

每轮前三种首次响应之和为 100,000。受理数减去受理后判售罄数，均为 1,000 张券，持券人各不相同。主库封存后新增受理为零。单活动售罄触发过全局额度拒绝，多活动最终两档的全局令牌耗尽拒绝为零，后者仍需单独构造争用场景。

</details>

### 双入口与 SQL 待办

<details>
<summary>2026-12-15 · 双入口双窗口、回退检查与 Worker 消费余量</summary>

### 默认部署的双窗口验收与回退检查

**2026-12-15 · 双入口直连。** 首组通过 0/6，同版本复测通过 2/6。复测中 126,000 人次全部在两秒内取到券，门店成功 29,754/29,760 笔，持续段提交量和积压仍未同时达标。该实验由压测端分流，统一网关的成绩见[最新六轮](#多实例唤醒与批次复测)。

在项目根目录用 PowerShell 7 执行。先启动 Docker Desktop，准备项目的 Maven 依赖和 Docker 基础镜像。依赖已缓存时可用 `-MavenOffline`。

```powershell
.\scripts\measure-deployment.ps1 -MavenOffline
.\scripts\measure-deployment.ps1 -MavenOffline -Window Legacy
```

第一条以项目 Dockerfile 构建应用和供应商模拟器，复用默认应用配置并由驱动分流门店和热门请求。该命令不覆盖统一网关链路。每轮独立启动门店 API、热门 API、三个 Worker、供应商模拟器及其 MySQL，通过管理接口创建未指定引擎和派发方式的活动，校验默认使用 SQL 待办。预热另一活动 200 笔，使用 `wait-with-voucher`。默认 `Both` 依次执行 600/s × 10 秒及 600/s × 60 秒各三轮，门店流量分别持续 60 秒和 100 秒。按 `-RequireMilestone` 判定，任一轮不达标都返回失败。只做单轮诊断可用 `-Window Burst` 或 `-Window Sustained`。

为隔离已有数据，验收在独立网络上使用随机本地端口、独立项目名和临时镜像。主库使用 Docker 数据卷，Testcontainers 提供主库、Redis AOF、RocketMQ 和 NameServer。门店预留一个连接给压测驱动核账，主库连接总预算仍为 40。使用预置登录会话，保留请求鉴权和 CSRF 校验。记录不覆盖登录吞吐、现有主库的目录挂载性能或外部网关。默认部署的请求分流与客户端等待参数见 [运行手册](../docs/operations.md)。

第二条加载 `-Legacy` 的同一份覆盖配置，校验各实例实际开关、连接池和两条领券路径。新活动省略路由应走 Broker，显式 SQL 活动仍须完成发券和本人取券。该项只验证兼容性。每次执行后在 `.local/perf/queued-capacity-*/` 查看报告、容器日志与压测逐用户时间线。双窗口按各轮验收项和跨轮校验判定，旧版 `targetMet` 含 Broker 专属指标。

### 独立测量 Worker 消费余量

在项目根目录用 PowerShell 7 和 Docker Desktop 执行。每条命令创建独立的临时部署，结果写入 `.local/perf/queued-capacity-*/adaptive-3x250/result.json`。

```powershell
.\scripts\measure-deployment.ps1 -MavenOffline -Window Worker
.\scripts\measure-deployment.ps1 -MavenOffline -Window Worker -WorkerSlots 512
```

第一条只在隔离实验中为单活动预留 4,096 个待办名额，每次补给最多 512 笔。第二条对照部署默认的 512 个名额，每次补给最多 192 笔。生产路径的默认值不变。两组供给条件不同，无法用来判断单独调大名额的收益。

同一套部署镜像启动 3 个 Worker，每实例 4 个处理线程、8 个主库连接，批量上限 32。主库总预算保持 40，夹具占其中 1 个连接。另一活动用 200 人预热后，测试通过管理接口发布库存单元活动，使用真实受理映射器占用名额、插入不同用户的 SQL 待办并在提交后发送提示。预置后连续补给，6 秒进入稳定状态，固定观察 40 秒，再停止补给、排空并逐单核账。窗口内没有 HTTP 抢券、取券和门店流量。

- `supply` 基于主库可见的累计供给量减去 PENDING 数量。取计时窗口内完整读操作的首尾差值作下界。每次采样核对上次已经提交且仍保持原到期时间的旧待办。旧待办下界为零时标记 `SUPPLY_UNPROVEN`，不能据此认定消费能力不足。
- `window` 从同一 Docker 虚拟机的主库 UTC 时间确定起点，按 Worker 事务提交前后微秒时间计数。只有整个提交区间都在窗口内的券计入下界，逐秒按提交后时间分桶。主库单调计时和容器 UTC 使用两个独立口径，不要求计数精确相等。
- 门槛要求持续有待办、真实补货至少两批、主库与 Worker 下界均至少 28,800 张，并核对用户、订单、券、通知、库存流水、领取决定和名额。目标是 40 秒平均 720 张/秒。逐秒分布、队龄、全库锁等待和 Worker 借连接耗时供定位。该实验不代表完整领券的承载能力。

</details>

<details>
<summary>每秒 600 人 · SQL 联合候选、持久化、发券写入和预热</summary>

### 600/s SQL 联合候选

独立的 `-MysqlWriteHeadroom` 对照会把本轮临时 MySQL 的缓冲池和重做日志容量分别设为 512 MiB。保持事务与 binlog 同步刷盘。对比时两组同时设置该参数并核对 `environment.mysqlCapacity`。不传此选项沿用镜像默认值。

`-MysqlGroupCommit` 仅对当轮测试容器启用 2,000 微秒的 binlog 组提交等待，关闭专用 InnoDB 日志写线程。查看 `environment.mysqlLogSettings` 的实测值。两种测试配置都保留 `innodb_flush_log_at_trx_commit=1` 和 `sync_binlog=1`。要观察阻塞，可单独追加 `-LockSamples`，查看 `apiDiagnostics.mysqlSampleTimeline` 中的会话状态、等待类型和日志 I/O 增量。采样会增加负载，结果单列。

运行前启动 Docker Desktop，准备好项目内离线 Maven 仓库和测试镜像。下面命令每次独立启动，热门窗口 60 秒，门店窗口 100 秒，使用 40 个数据库连接。预热活动领取和本人取券各 200 次。`start.cmd` 默认启用 `VF_INTEGRATED_CLAIM_FLOW`。独立应用未配置时保持关闭。下方对照脚本通过 `-IntegratedClaimFlow` 单独向测试进程传递该开关。

```powershell
$mixed = @{
    MavenOffline = $true
    BuildDirectory = '.local/tmp/claim-perf-' + [guid]::NewGuid().ToString('N')
    Cases = 'adaptive-3x250'
    Scenarios = @('mixed')
    BurstRate = 600
    SqlInbox = $true
    UnitPool = $true
    InboxBatchLookup = $true
    InboxCapacity = 512
    InboxAdmissionBatchWindowMs = 5
    WorkerConnections = 24
    ApiConnections = 10
    HotApiConnections = 6
    HotApiProcessors = 6
    WorkerProcessors = 4
    WorkerReceiveBatchSize = 24
    ConsumerThreads = 4
    Buckets = 16
    BucketGroups = $true
    WriteIsolation = $true
    StatusCache = $true
    SingleLedger = $true
    Inflight = 4096
    FeedbackMode = 'enforce'
    FeedbackMaxRate = 1100
    ServiceRate = 500
    QueueBudgetSeconds = 7
    QueuedRate = 1300
    QueuedBurst = 1300
    InitialPollBackoff = $true
    DockerPeers = $true
    SeparateStoreApi = $true
    DockerStoreApi = $true
    HotApiVirtualThreads = $true
    IncludeVoucher = $true
    WarmupCount = 200
    WarmupRate = 600
    WarmupResults = $true
    WorkerDiagnostics = $true
    IngressDiagnostics = $true
    IngressOutput = 'Quiet'
}
$baseline = @{ WorkerBatchSize = 24; ResultVoucherBatchSize = 16; InboxAdmissionBatchSize = 16 }
$candidate = @{
    IntegratedClaimFlow = $true
    WaitForResult = $true
    InboxAdmissionBatchSize = 32
    WorkerBatchSize = 32
    ResultVoucherBatchSize = 32
    DirectWaitMs = 5
}
$window = @{ Rounds = 1; BurstSeconds = 60; MixedSeconds = 100 }
.\scripts\checks\test-queue-capacity-milestone.ps1
.\scripts\measure-queue-capacity.ps1 @mixed @baseline @window
.\scripts\measure-queue-capacity.ps1 @mixed @candidate @window
.\scripts\measure-queue-capacity.ps1 @mixed @candidate @window
.\scripts\measure-queue-capacity.ps1 @mixed @baseline @window
```

对照时核对每份报告的 `workerJarSha256`、`environment.flowPeers` 和 `environment.storeApiPlacement`。`-DockerStoreApi` 需要门店容器能够经 `host.docker.internal` 回连本机测试供应商。省略该选项可使用原来的宿主机门店，必须分组对照。两种部署均由宿主机发压。

候选保留常规 16 笔收集上限，已有积压时最多从队列取 32 笔。Worker 的活动提示最多合并 24 ms，每实例另有一次间隔 100 ms 的兜底扫描，取满一批可以立即继续。客户端区分领取和等待连接池，结果侧最多 96 个在途请求。`livePolling.openingHandoffs` 计入回执至首次 GET 发起的全部排队时间。`commitToPublicationMs` 只统计确认发布的通知，仍以实际发券事务退出记录判定提交。进程启动后检查各池、订阅和首扫，先通过一致性，再检查每轮输出的验收通过数。持续候选两轮均达标后，用 `.\scripts\measure-queue-capacity.ps1 @mixed @candidate -Rounds 3 -Both600Windows -RequireMilestone` 正式验收。

#### MySQL 持久化存储对照

在 Windows Docker Desktop 上运行。复用上面的 `$mixed`、`$candidate`、`$window` 参数定义，独立启动各轮。`-MysqlStorageRoot` 指定一个已有且允许写入的本地父目录，脚本在其中新建随机命名的空子目录并挂载到本轮 MySQL 的 `/var/lib/mysql`。路径经过重解析点时会拒绝执行。不要把已有数据库目录作为测试目录。省略此参数时使用镜像的 Docker 本地卷。

```powershell
$storageCase = @{ MysqlGroupCommit=$true; MysqlWriteHeadroom=$true; LockSamples=$true }
.\scripts\measure-queue-capacity.ps1 @mixed @candidate @window @storageCase
.\scripts\measure-queue-capacity.ps1 @mixed @candidate @window @storageCase -MysqlStorageRoot '.local/tmp'
# 仅在已允许使用 E 盘临时目录且确认另一块物理盘时运行
.\scripts\measure-queue-capacity.ps1 @mixed @candidate @window @storageCase -MysqlStorageRoot 'E:\'
```

核对 `environment.mysqlStorage` 中的挂载方式、文件系统、宿主机根路径和日志位置。使用绑定目录时还要验证宿主机生成的 MySQL 标识、redo 目录和 binlog 索引。脚本在 Maven 退出并核实测试容器停止后清理本轮空目录衍生的数据文件，遇到未知链接或仍在使用的目录会保留目录并报错。测试报告留在项目 `.local/perf`。在本机执行 `Get-Partition -DriveLetter C,D,E` 可以核实盘符对应的磁盘编号，仅更换 Docker 卷名不足以证明换了物理磁盘。比较两个盘时应保持相同挂载方式，另列默认卷作为参考。

将脚本打印的报告路径传入 `$report` 后可查看本轮诊断。保留原始服务端日志和时间线。

```powershell
$io = .\scripts\bench\read-load.ps1 -View Storage -Report $report
$io | Select-Object planned,accepted,issued,timely,cohorts,middle,passed
$io.seconds | Where-Object { $_.planned429 -or $_.workerLogCommits -lt 300 }
$io.syncObservations | Sort-Object statementMs -Descending | Select-Object -First 10
$io.slowStatementSamples | Sort-Object maxStatementMs -Descending | Select-Object -First 10
$io.storeRejectIntervals
$io.longestPermitHolds
```

`planned429` 按用户计划发起秒归组，`receipts` 及 `workerLogCommits` 反映当秒回执与提交日志流量，不能混作同一批申请。`databaseMs` 是数据库原始时钟相对热门起点的毫秒差，需结合 `databaseClock` 误差区间。门店许可按调用开始时刻给出可能落入的秒区间。`statementMs` 是采到等待时该语句已经经历的总时长，`largeMiscDeltas` 是相邻采样间日志杂项等待增长至少 500 ms 的记录，均不能作为单次刷盘用时。`fullSamples=0` 表示未取得全量数据库快照。所有采样只用于定位原因，验收仍按原逐人门槛和保守提交边界执行。

#### 发券写入对照

在前面定义的 `$mixed`、`$candidate` 和 `$window` 下逐次独立启动。下面使用 Docker 本地卷。对照挂载目录时，为前两轮追加相同的 `-MysqlStorageRoot` 和 `-LockSamples`。分段诊断与无分段诊断的结果分别记录。

```powershell
$writeCase = @{ MysqlGroupCommit=$true; MysqlWriteHeadroom=$true }
.\scripts\measure-queue-capacity.ps1 @mixed @candidate @window @writeCase -IssueStages
.\scripts\measure-queue-capacity.ps1 @mixed @candidate @window @writeCase -IssueStages -IssueValues
.\scripts\measure-queue-capacity.ps1 @mixed @candidate @window @writeCase -IssueValues
```

`-IssueValues` 开启本地直领和 SQL 待办的批量写入，`start.cmd` 默认开启 `VF_ISSUE_VALUES`，独立应用未配置时关闭。直领复用订单号和单券生成键。待办按活动与用户取已建订单，按订单取券号，按用户关联领取号。库存流水、券、通知、完整领取决定、待办终态和席位归还同事务提交。Broker 仍先占领取决定。压测报告的 `localIssueAudit` 分别核对热门与门店订单、券主、门店、有效期、核销码存在性、通知关联及两版流水。核对成功仅表示已发券数据一致，仍须检查计划人数、分段、门店和中段门槛。

`-IssueStages` 只在成功发券事务提交后记录一行微秒耗时。将对应报告路径赋给 `$report`，核对样本覆盖，再对照开场与全程。

```powershell
$s = .\scripts\bench\read-load.ps1 -View Stages -Report $report
$s | Select-Object clockValid,issueValues,issueStages,workerRowsMatch,storeRowsMatch
$s.worker.opening.stagesUs
$s.store.opening.stagesUs
$s.seconds | Where-Object { $_.planned429 -or $_.directRejected -or $_.supplierRejected }
$s.worker.slowest
$s.permits.longest
```

按事务开始时间与校准偏差中点分秒，热门只取正式活动，门店取完整混合窗口，开场均取热门前 10 秒。每批是一个样本，分位数不能相加。`orders` 包含批量回查订单号，`vouchers` 包含批量回查券号，`slotReturn` 为完成待办及释放席位的语句时间。实际席位在提交后可见。`commit` 包含事务同步回调，`total` 从事务建立后计至提交回调，未计借连接。门店许可另按请求开始归组。验收仍使用逐人到达分段和提交时间上下界。

要复核持续窗口第 10 至 50 秒的提交量，把 `$report` 指向核账通过、具备有效时间边界和主库快照的单轮 60 秒混合报告。保留对应的 `result.json-mixed-1.jsonl` 和 `queued-worker-*.log`。启用 `-BatchTrace` 时还需同目录的 `queued-hot-api.log` 和报告中的库存来源记录。

```powershell
$b = .\scripts\bench\read-load.ps1 -View Batches -Report $report
$b | Select-Object scriptCommitted,scriptPassed,jointCommittedMin,jointCommittedMax
$b.start.possibleBatches
$b.end.possibleBatches
```

`jointCommittedMin` 和 `jointCommittedMax` 是逐笔提交证据与主库快照共同限定的区间，仅供诊断。正式验收仍使用原报告中的保守提交量和判定。

#### 开场预热对照

以下参数分别追加到相同的混合压测命令上。各轮只跑一个场景，固定线程模式、连接数、结果协议和正式流量。诊断时指定 `-Rounds 1`，以独立启动后的首轮为准。

| 目的 | 预热参数 | 观测内容 |
| --- | --- | --- |
| 复核常规基准 | `-WarmupCount 200 -WarmupRate 600 -WarmupResults` | 发券排空后才开始查券，保留正式验收配置。 |
| 增加预热量 | `-WarmupCount 1800 -WarmupRate 600 -WarmupResults` | 维持顺序预热，单独观察增加预热量后的变化。 |
| 读写重叠 | 上一行再加 `-WarmupOverlap` | 每个用户收到 202 后按原协议开始轮询或等待。正式流量前先排空预热活动，并逐笔校验本人券。 |
| 零业务预热 | `-WarmupCount 0`，去掉两个预热开关 | 跳过预热活动、试领和结果查询。进程就绪、数据准备和门店背景负载仍会运行。 |

整秒轮询至少等待 1 秒，200 笔按 600/s 发出时通常来不及重叠。`warmup.traffic` 记录首笔 POST 至末笔发送的跨度和首次 GET 相对首笔 POST 的时间。`firstQueriesDuringPost` 为至少一笔 POST 尚未返回时启动首查的人数。`shared100msBuckets` 为两类请求均有发起的 100 ms 时间桶数。重叠实验要求两项均大于零，否则停止该轮。重叠时 `elapsedMs` 与 `resultsElapsedMs` 时间区间有交集，不能相加。零预热和重叠预热仅用于诊断，600/s 正式验收要求常规预热 200 笔。

600/s 双窗口验收在选定配置的压测命令中加入 `-SeparateStoreApi -Both600Windows -RequireMilestone -BurstRate 600 -Rounds 3 -Scenarios mixed -FeedbackMode enforce`，由脚本设置窗口时长。脚本打包一次，在 60 秒和 100 秒门店负载的第 20 秒分别叠加 10 秒和 60 秒的抢券窗口。每种时长独立启动三次，每次只取预热 200 笔后的首轮。六轮逐一过线，且制品 SHA-256、环境、资源配置、结果协议和预热速率一致才通过。每个自然对齐到热门窗口起点的 1 秒区间计划 600 笔，允许边界调度偏差，每秒实发须在 570–630 笔，窗口内实发总量须分别等于 6,000、36,000。持续轮还检查中间 40 秒的提交量、积压和单元池真实补货。单窗口单轮诊断可指定 `-BurstSeconds`、`-MixedSeconds` 和 `-Rounds 1`，用于筛选候选配置。

`-UnitPool` 通过生产管理 API 创建库存单元引擎活动，并将请求交给独立消费组。`-HotApiConnections` 大于零时，热门入口和领取状态查询由单独的 JVM 办理，值为该进程的连接上限。比较方案时将这个上限计入总连接预算。

在相同的 `-UnitPool` 配置下追加 `-SqlInbox`，可对照 MySQL 持久待办的受理回执。默认每活动 512 个在途名额，受理微批最多 16 个唯一申请，收集窗口最长 5 ms。用 `-IngressDiagnostics` 查看 SQL 持久受理时段、Broker 各段以及最慢 5% 回执的分段。如果编辑器会重写 `target` 类文件，可使用项目内独立的 `-BuildDirectory .local/tmp/claim-perf`，该目录用于构建和测试类。

默认由同一个测试 JVM 运行发压客户端和门店 API。`-SeparateStoreApi` 将门店 API 迁到单独的宿主机 JVM，报告记录 `environment.loadLayout=driver-and-store-api-separate`。使用时须配置 `-HotApiConnections`，并使用脚本自动配置的 Redis 会话。可与 `-DockerPeers` 联用，热门 API 与 Worker 使用独立容器。发压客户端、门店 API 和 Docker 共用本机 CPU，正式对照需记录各轮的部署和资源配置。

开启 `-SeparateStoreApi` 后，从 `-ApiConnections` 中划出一个连接供测试数据准备和对账使用，剩余连接供门店 API 使用。配合 `-WriteIsolation` 时，余量中含 2 个核销专用连接，因此 `-ApiConnections` 的最小值为 4，普通配置的最小值为 2。`-ConnectionAttribution` 的连接采样限于门店 API 在测试 JVM 内运行的拓扑。

</details>

<details>
<summary>门店停顿、主库提交与开场连接</summary>

### 门店直领停顿和主库提交边界

在项目根目录用 PowerShell 7 执行。每条命令使用独立 Docker 部署，主库连接预算仍为 40。前两条保持原混合流量。最后一条主动制造锁等待，只用于验证拒绝原因和诊断记录。

```powershell
.\scripts\measure-deployment.ps1 -MavenOffline -Window Burst -StoreProbe
.\scripts\measure-deployment.ps1 -MavenOffline -Window Sustained -StoreProbe
.\scripts\measure-deployment.ps1 -MavenOffline -Window Burst -StoreLockControl
```

门店调试日志保留 `VF_DIRECT_CLAIM`，并在同一请求结束时输出 `VF_DIRECT_STAGE_NS`。报告的 `storeClaimTimings.directStages` 和 `supplierStages` 统计成功请求中有记录的阶段，单位毫秒。各阶段分位数不能相加。提交由事务管理器的提交前后回调界定，包含数据库往返。通过 `slowOrFailed` 查看许可持有至少 100 毫秒的请求和异常、拒绝的明细。偏移量从门店开场算起，阶段耗时单位纳秒。重试的耗时累加，只记录首次连接号。池活跃和排队数取借连接前采样峰值，-1 表示没有采到。

`-StoreProbe` 使用压测驱动已有的连接，查询临时主库的行锁、会话事件和日志文件等待计数。通常间隔约 250 毫秒，热门开场后第 20～30 秒缩短到约 40 毫秒。按 `apiDiagnostics.mysqlSampleTimeline` 实际起止时间核对。通过 `firstConnectionId` 对齐活跃会话和锁等待，采样空白无法排除瞬时阻塞。日志文件的 MISC 操作包含同步、打开、关闭等，不能直接解释为刷盘时间。

`-StoreLockControl` 自动启用门店诊断，限定为单轮突发。计划在热门开场后 25.020～25.490 秒对本轮临时门店活动持有排他行锁，使用同一驱动连接查询被阻塞的连接号，再回滚。实际时间和连接号见 `storeLockControl`。这段时间驱动的其他采样会等待。此对照不参与容量验收。

持续混合压测启用 SQL 待办和入口诊断后，`mixedCommitSnapshots` 在原中段起止点两侧读主库。只取整次读取都位于边界同一侧的结果。按回执到达时间与尚未完成的用户集合求积压范围，记录主库微秒时钟和客户端读取区间。只有所有计划热门用户都核账成功后才判断完成量。上下界重叠时可能无法判定。正式检查仍使用原有 `sustainedInterval`。门店拒绝单独影响整轮结果，热门排空时间按热门链路计算。

### 开场定位与门店拒绝

用 [分段诊断](../src/test/java/com/example/voucherflow/QueuedLoadDiagnostics.java) 对照 `hotDelivery` 与 `hotArrivalCohorts` 的整轮及每 10 秒数据。跨主机提交和排空先检查 `commitClock` 与 `databaseClock`。受理慢时，Broker 关注预约、发送确认与 Redis 登记，SQL 关注 `inboxAdmissionMetrics`、MySQL 待办、名额和批大小。改变 `VF_CLAIM_CONSUMER_THREADS` 时固定负载、消费目标速率和连接池配置，比较门店与热门请求 P95 和停压后排空时间。

固定 `-Scenarios mixed -Rounds 1 -SeparateStoreApi -WriteIsolation -IngressDiagnostics` 及其他负载参数。先只切换 `-HotApiVirtualThreads`。若门店拒绝来自直领并发许可，再固定热门 API 线程模式，分别跑 `-DirectWaitMs 0`、`5` 和 `10`。每次独立启动并核对制品哈希。应用配置 `VF_DIRECT_WAIT_MS` 允许 0–10 ms，默认 0 立即拒绝。启用写隔离后，普通和供应商领取在进入事务前最多等待这一时长获取许可，超时仍返回 429。用户及活动限流规则保持不变。

| 报告字段 | 解读方法 |
| --- | --- |
| `hotOpeningSeconds` | 前 10 秒逐秒按计划发起分组。`sent` 表示组内实际发出的笔数，`sentInSecond` 表示这一秒实际发送的笔数。`receiptsOver200Ms` 从计划发起计，只统计成功的 202。首 10 秒总体分位数见 `hotArrivalCohorts[0]`。 |
| `ingressTraceTimings.openingAcceptedBySecond` | 按活动和用户关联入口日志，逐秒查看匹配数、过滤器前耗时上界和 SQL 持久受理耗时。各段 P95 不能直接相加。 |
| `openingResourceSamples` | 独立进程按秒采样，保留开场前 2 秒至后 12 秒。门店使用 `hostClock`，热门 API 和 Worker 使用 `commitClock`，按校时区间中点估算相对时间，校时无效则该进程样本留空。GC、JIT 和计时器均为累计值，区间均值用相邻样本的总耗时差除以次数差。连接池等待数和活跃请求数是瞬时值，可能遗漏短峰。 |
| `resourceWindow` | 同一组进程从热门开场前 2 秒采到本轮等待业务排空结束，`throughRelativeMs` 含混合流量余下时段。`samples` 按进程保留源时间与相对时刻，`coverage` 统计首末点、倒序次数、含首尾边界的最长间隔与超过 1,500 ms 的间隔数。校时失败看 `clockValid`，不可把空样本当作没有停顿。 |
| `storeClaimRejections` | 分开核对 `direct` 与 `supplier` 的客户端 429 和服务端计数差。`claim_user`、`claim_campaign`、`concurrency` 分别为用户限流、活动限流和直领并发许可耗尽。若 `countsMatch=false`，先核对缺失计数。 |
| `storePermitContention` | `contended` 为首次未拿到许可的笔数，`grantedAfterWait` 为随后等到许可的笔数。结合 `flows.*.successfulP99Ms` 查看普通领取与核销尾延迟。仍须逐项检查全量成功、持续提交和两秒见券门槛。 |
| `storeClaimTimings` | 启用独立门店、写隔离和入口诊断时，按普通与供应商分别记录通过 Redis 后的直领请求。成功请求的许可等待、持有、借连接和事务耗时分别见 `permitWait`、`permitHeld`、`acquire`、`transaction`，许可被拒单看 `rejectedWait`。每次请求按重试累加，事务内借连接已包含在事务耗时内。 |

### 开场 HTTP 连接、Redis 与宿主机

在 `-SqlInbox -HotApiConnections 6 -SeparateStoreApi -IngressDiagnostics` 的隔离压测中，按热门窗口起点对齐以下字段。保留同一构建和资源预算。改变预热量的结果只用于诊断，正式 600/s 验收仍要求 200 笔。

| 报告字段 | 采样与使用 |
| --- | --- |
| `clientTransport.bySecond` | 热门 API 的 POST、GET 按发压端实际调用 HTTP 客户端的秒数归组。测试专用过滤器按 Servlet 连接 ID 区分首次观测与复用，包含预热历史。响应只带分类与入口时间。缺少响应标记单列 `withoutMarker`，无法按连接分类。每组 `peakHotInFlightAtStart` 是该类请求开始时热门 POST、GET 合计在途峰值。 |
| `firstToEntryUpperMs / reuseToEntryUpperMs` | 发起至进入过滤器的上界，包括客户端调度、传输、端口转发与服务端排队。校时无效时留空。另用同一客户端时钟看 `toHeadersMs` 与 `headersToBodyMs`，失败保留 `failureMs`、异常类型链和白名单原因，未能细分的记作 `UNCLASSIFIED`。 |
| `clientTransport.loopbackTcp` | 独立线程向隔离热门 API 的宿主机回环端口新建一次 TCP 连接，最长等待 1 秒，随即关闭。容器同网模式间隔 500 ms，其他模式为 1 秒。无业务请求。仅作端口可达性和建连耗时的同期参考，无法代表某笔 HTTP 请求的握手时间。 |
| `listenerDiagnostics` | 另启用 `-DockerPeers` 时，热门 API 容器每次间隔 500 ms 读取本地监听队列和内核累计计数，再向自身 HTTP 端口做相同的 TCP 探测。按 `kernelRelativeMs` 差分内核计数，按 `relativeMs` 查看连接结果。两端独立采样，校时有效时以偏移区间中点近似对齐，失效时只保留本地时刻。 |
| `storeOpening` | 门店混合窗口按热门开场前 2 秒至后 20 秒归组。分别看客户端发起和收到结果的秒数、服务端拒绝时刻、Redis 超时原因行数和带会话保存栈的日志条目。门店 Redis 命令差分保留实际采样起止。主机校时无效时仅使用客户端数据。 |
| `commitBoundaries` | 持续窗口复算原始提交上下界和边界未提交人数区间。`gateMatches` 检查与原中段统计是否一致。加 `-WorkerDiagnostics` 后，SQL Inbox Worker 在提交前后记录微秒时刻，`workerMicros` 沿用原校时外界，`commonOffsetSensitivity` 另假设全程有共同偏移。两项均不参与门槛。 |
| `resourceWindow.samples.*.metrics.redisCommands` | 各进程 Lettuce 命令从写入事件至客户端 Future 完成的累计计数与耗时，含异常和取消。按相邻样本差分看 `completed`、`totalMs`、`over100Ms`，按类型看 `byType`。`peakInFlight` 为上次采样以来的峰值，`inFlight` 为瞬时值，`untracked` 为未能关联 Future 的命令计数。不记录键、值和原始错误。 |
| `redisServerDiagnostics` | 发压端独立线程约每秒对隔离 Redis 执行一次只读 INFO，保留指定计数、耗时、失败及超时。以 `commands` 下同名命令的 `usec` 差除以 `calls` 差计算服务端平均执行微秒数。覆盖所有客户端和脚本内部命令，不能从单个 JVM 的客户端延迟中直接减去这个均值。 |
| `apiDiagnostics.hostSamples` | 发压 JVM 按秒记录宿主机和本进程 CPU 比例、可用内存、累计 GC 和 JIT 耗时、采样延迟和开销。使用 `hostClock` 对齐此处及 Redis INFO 的驱动时间。与 `-LockSamples` 相互独立。 |
| `clockDiagnostics.host / redis` | 复用原主机时钟与 Redis TIME 校时请求，以发压端单调时钟为基准。各自的 `bounds` 与 `hostClock`、`databaseClock` 一致。容器同网模式使用 Redis TIME 代表容器时钟，未直接向 MySQL 询时。 |

校时诊断按发起时间排列 `readings`。每项记录相对热门开场的毫秒数、耗时纳秒数及允许的客户端偏移区间。Redis TIME 超过 50 ms、无返回值或调用异常时，分别以 `TOO_SLOW`、`NO_TIME`、`ERROR` 标记并排除。`phases` 按开场前、窗口中和结束后三个阶段统计纳入样本数、最大下界与最小上界。缺阶段或所有纳入样本没有共同交集时，仍判校时无效。有效时的判定沿用原始全区间外界。

首次失去交集时，`firstConflict.lowerIndex` 和 `upperIndex` 分别指向当时最大下界与最小上界在完整 `readings` 中的下标，从 0 开始。`gapMs` 为两界相差的毫秒数。冲突时刻只表示此时首次检测到偏移不相容。单纯缺阶段不会产生冲突样本对。

各采样点可能错开或遗漏短峰。比较区间累计值需保留实际采样边界，校验时间有效性及覆盖率。额外 TCP 连接与 INFO 采样不计业务请求数。`listenRxQueue` 是该端口的瞬时积压。`ListenOverflows`、`ListenDrops` 等累计量覆盖容器网络命名空间，事件可能重叠或包含重传，不能相加或换算成用户数。不可读的内核指标留空，计数回退时检查 `counterResets`。

Worker 观测复用提交日志，`VF_COMMIT_US` 记录同一事务在 Spring 提交前后的两个时刻。决策列仍为毫秒精度。读取不到或时序异常的事务退回原始边界，核对 `windowRows`、`invalidWindows` 与 `issuedRows`。缺校时或提交证据时不输出跨时钟估计。

预热 POST 失败时，`Warmup POST failures` 汇总 HTTP 业务码或传输异常分类，仍会中止该轮。混合窗口按实际发起秒在 `clientTransport.bySecond` 的 `errors` 中汇总异常链，逐笔业务结果保留原判定。服务端路由已写出状态码时，客户端仍可能未读完正文。不要用路由记录数推算成功回执数。

</details>

<details>
<summary>SQL 受理合批、回执延迟与回执缺失</summary>

### SQL 受理合批诊断

排查受理停顿时，固定同一构建、预热、负载和资源预算。使用 `-DockerPeers -SqlInbox -IngressDiagnostics` 独立启动，先跑无锁采样基准，再选一种诊断方式。容量判定沿用原门槛。

| 采样选项 | 隔离 MySQL 中的观测 |
| --- | --- |
| 两项均关闭 | 容量基准，保留原轮前轮后全库行锁计数及应用批次计时 |
| `-SessionSamples` | 每秒取活跃会话、行锁等待边和死锁计数。计数增加时才读取最近一次死锁。跳过事务年龄、每秒全库状态和文件 I/O 查询 |
| `-LockSamples` | 完整快照，另查事务年龄、全库状态及文件 I/O，适合短时专项对照 |

两个选项互斥。先用 `InboxSamplingIT` 在已知行锁等待上对照两种查询，再按真实负载的 `mysqlSampleTimeline` 核对查询次数、各项耗时与失败数。

- `inboxBatchTimings.slowBatches` 保留耗时至少 500 ms 的事务尝试。按 `writer`、`connectionId`、`attempt` 和 `claimIds` 关联，`queueNanos` 与领取号顺序一致。`stages` 的起止纳秒相对批次起点，使用 `earliestStartMs/latestStartMs` 映射到热门窗口。JDBC 提交包含在收尾中。先校验 `tracedAttempts`、`attemptsWithConnectionId`、`inboxBatchTracesComplete` 和 `inboxFinishBreakdownComplete`。500 ms 只用于筛查。
- `inboxBatchTimings.writerDiagnostics.attempts` 保留含重试在内的每次事务及插入、JDBC 提交阶段，不记录领取号。`all`、`opening`（前 10 秒）和 `steady`（第 30 至 40 秒）同时按写线程和合计汇总。按批次开始时刻的校时中点归组。校时无效时只保留全轮汇总和本地时间。`takeInterval` 只用同一窗口、同一写线程相邻两次不同的首笔出队时刻，重试不重复计入。间隔包含处理上一批及等候下一批的时间。`depth` 在取出首笔后、批量取出前读取，可能有并发入队，无法据此还原每次拒绝的瞬时队深。内存队列上限 256，`-InboxCapacity` 控制数据库席位。
- 两种采样在 Docker 的 SQL 入口诊断中仅对本轮临时测试库开启 `events_waits_current`，用 `mysqlCurrentWaits` 核对是否启用。每秒用现有驱动连接查询其他活跃会话。`mysqlSampleTimeline[].sessions` 保留事件类别、连接号和概括后的会话状态。`sessionError` 表示查询失败，空列表表示查询成功但未采到活跃连接。`statementElapsedUs` 是快照时的语句已耗时间。单次快照无法给出连续等待时长。
- `lockSamples` 将锁事件关联的语句类别 `waitingStatement`、`blockingStatement` 与两方当前语句分开。匹配依据 `waitingBasis` 和 `blockingBasis` 为同线程事件号相等（`EXACT`）、落在历史语句起止区间（`HISTORY_RANGE`）或位于活动语句起点之后（`ACTIVE_RANGE`）。后两种只列为候选。缺证据时留空，不能用当前语句补填持锁语句。
- 轻量模式的 `apiDiagnostics.deadlockEvidence` 以预热后计数为起点。每次只保留最新一例的结构化证据，计数增量、抓取数、完整环数和未捕获数分别记录。轮询失败与计数重置单列。解析器只识别测试库收件箱相关表与索引，逐边核对表、索引、表空间、页和记录位置，缺失受害方或无法闭环时标为不完整。原始引擎状态、SQL 文本和记录内容不写入报告。`inboxMysqlObservations.victims` 仅在校时有效时，按完整环的受害连接、两次轮询之间的时间范围和回滚结果列出候选批次下标。没有候选或存在多个候选时不归到具体批次。
- `inboxMysqlObservations` 通过物理连接号和时间区间匹配 `SESSION`、行锁等待方 `WAITER` 和阻塞方 `BLOCKER`。`tick` 为采样序号，`row` 指向本次会话列表或本轮 `lockSamples`。`candidates` 是 `writerDiagnostics.attempts` 的下标，均从 0 开始。计入整个采样查询耗时和原校时外界后，唯一候选完全覆盖采样且阶段明确时才标记 `INSERT` 或 `JDBC_COMMIT`。`POSSIBLE` 只有一个时间相交的候选，`AMBIGUOUS` 存在连接复用歧义。不同连接、无连接、时段不重合和校时失效分别列出。全库日志文件计数只作同期对照，不能归到某个写线程。
- `inboxTimeoutTraces` 关联超时事件、尝试、首次响应和终账。即使未收到领取号，也按同一活动和用户推导的领取号核对。撤回仅代表成功移出本地队列，未撤回要进一步检查写入尝试。受理尝试结束与 Worker 最终发券提交分开记录，后者的源时钟见 `commitClock`。恢复查询不能补计首次申请成功。
- `resourceWindow.samples` 中的 `gcPause`、`processCpuMs` 和 Linux 可见的 `cgroupCpu` 为累计值，比较相邻差值。GC 暂停不覆盖所有 JVM 停顿。另看调度迟到 `sampleDelayMs` 与采集开销 `snapshotCostMs`，后者不含序列化和日志写出。缺失计数器留空。
- `apiDiagnostics.mysqlSampleTimeline` 在开启锁采样后每秒记录一次，核对驱动端采样区间、各查询耗时、错误和日志文件累计 I/O。对齐 `lockSamples` 的等待与阻塞连接 ID、`resourceSamples` 的全局状态和慢批次。锁快照每次最多 16 行，可能漏掉短时等待。文件 `miscWaitMs` 包含同步、打开和关闭等操作，不能单凭它判定刷盘停顿。独立门店模式下 `apiDiagnosticsScope=driver-fixture`，驱动进程资源不能代替热门 API 的采样。

固定 `-SqlInbox -UnitPool -IngressDiagnostics -InboxAdmissionBatchSize 16`，分别用 `-InboxAdmissionBatchWindowMs 5`、`3`、`1` 独立启动。窗口从首笔申请入队开始计算，满批或首笔等待已超窗时立即提交。它无法限制全部排队时间。正式 600/s 系列要求各轮的批量和窗口相同。

- `inboxAdmissionMetrics.rejectedByReason` 统计实际返回的 SQL 受理 429。`queue_full` 为本地入队失败，`stopping` 为停机时从队列移出，`slots_unavailable` 为事务未拿到足够名额，可能包含被其他事务锁住的名额。成功重放不计入拒绝。另查 Redis 准入和客户端状态码。
- `inboxBatchTimings.all` 按本轮活动汇总，`opening` 按校时区间中点估算在热门窗口前 10 秒启动的事务。校时无效时省略后者。开场事务和按用户计划到达统计的 `hotOpeningSeconds` 分组边界不同。
- `attempts`、`attemptedRows` 和 `batchSizes` 包含重试，`retriedRows` 是再次尝试的行数。实际平均批量为尝试行数除以尝试次数。`outcomes` 记录成功、唯一键冲突、死锁和其他异常。若 `inboxBatchTracesComplete` 为假，检查日志和计量器的尝试次数、行数差异。成功事务也可能只接收部分请求，最终受理量以唯一回执和数据库对账为准。
- `queue` 按申请统计首次办理前的排队耗时。`stages` 按成功事务统计开启事务、查原申请、校验活动、锁定空闲名额、更新名额、写待办、提交收尾和事务总耗时。分位数单位为毫秒，未执行的步骤不参加该步骤的统计。`finish` 从事务回调结束计到事务模板返回，包含事务清理等开销，不能直接当成数据库刷盘时间。

### 持久受理后的 202 回执

独立热门 API 开启 `-SqlInbox -UnitPool -IngressDiagnostics` 后，查看 `ingressTraceTimings.receiptTimings`。按活动和用户匹配成功请求，要求客户端和服务端均为 202，且有领取号返回标记。只记录时长和次数，不记录票据或响应正文。不开启入口诊断时直接使用原响应。

- `all` 为全部匹配样本，`opening` 与 `later` 按计划发起时间在第 10 秒处分组。`slowest` 为整轮实际发起至收到成功回执最慢的 5%（向上取整），与 `slowestFivePercentAccepted` 使用同一批人。
- `stages` 给出各段及 `total` 的样本数、P50、P95、P99，单位为毫秒。`longestStage` 按单笔最长阶段计数。`writeCalls`、`flushCalls`、`sessionSaves` 为调用次数，`requestsWithSessionSave` 为观察到保存的请求数。
- `complete` 要求有效分段覆盖全部已发送且有效的成功请求，至少一笔，且无重复入口记录。还需核对 `requestsWithSessionSave` 和刷新次数。会话计时依赖独立热门 API 的测试探针，未观察到保存时无法据此估计保存成本。旧版入口日志仍可统计原有阶段。

同一行 `VF_CLAIM_ROUTE` 前可出现 `VF_RECEIPT_NS`。前九项按下表顺序记录纳秒数，随后为九项之和及写入、刷新、会话保存次数。解析时拒绝缺项、负值、溢出、合计不符或没有写入的分段。单笔时长可以核对加总，各列分位数不能相加。

| 阶段 | 计时范围 |
| --- | --- |
| `ticketSign`、`responseBuild` | 领取号返回后签发票据、直至构造完响应的其他工作 |
| `beforeWrite` | 响应构造完毕至首次流操作，包括框架处理和首次写入前的序列化 |
| `write`、`flush` | 委托底层流写入、刷新或关闭与刷新响应缓冲区的累计调用时间 |
| `betweenWrites`、`filterTail` | 各次流操作之间、最后一次操作结束至入口过滤器返回的间隔 |
| `sessionBeforeFlush`、`sessionAfterFlush` | 首次观测到刷新完成前、后调用 Redis 会话仓库 `save` 的耗时，已从上述间隔中扣除 |

计时从控制器拿到领取号开始，包含线程调度等待。过滤器结束时客户端可能已经收到回执。判断 200 ms 指标仍用客户端 `hotDelivery.planToReceipt`，分析会话保存时须区分刷新前后。

#### 持久受理后的回执缺失

同一配置下，`ingressTraceTimings.receiptExceptions` 按首次异常阶段、入口状态、客户端实际结果和终账分组。仅统计已匹配到 `INBOX_COMMITTED` 且客户端回执无效或入口检测到异常的请求。未匹配到入口的请求仍须核对逐笔证据。客户端完成校验后才算收到有效回执。

- 入口日志的 `VF_RECEIPT_FAILURE` 保留首次失败阶段。会话保存分为 `SESSION_BEFORE_FLUSH`、`SESSION_AFTER_FLUSH`，输出流分为 `WRITE`、`FLUSH`。其余为请求链异常退出 `CHAIN`、状态异常 `STATUS` 或未观察到写入 `NO_WRITE`。出现该标记时不输出 `VF_RECEIPT_NS`。
- `UNOBSERVED` 表示客户端缺少有效回执，但未定位到服务端失败阶段。入口 202、完成一次写入或成功刷新都不能证明客户端收到完整正文。热门申请出现传输异常时，逐笔结果保留异常类型链及分类，如 `INCOMPLETE_RESPONSE`，省略异常消息。
- `inboxReceiptRecovery` 在混合窗口、性能指标和逐笔记录固定后运行。对已发出申请、没有有效回执且终账有本人可用券的用户，按计划顺序使用原会话执行一次[按活动取券](../docs/api.md)，校验领取号、订单、券、门店和核销码。最多串行查 256 人，12 秒后停止发起新查询，单次请求仍按原超时处理。报告列出符合条件、已查、核对成功、未查人数及失败分类。符合条件人数为零代表本轮没有可恢复样本。查询不补提申请，也不回填首次回执、两秒达标人数或一致性结果。

</details>

<details>
<summary>Redis 会话、容器时钟、编译负载与请求线程恢复</summary>

### 热门入口的 Redis 会话连接对照

使用独立热门 API、`-SqlInbox -IngressDiagnostics`。基准组由会话和业务命令共享 Lettuce 连接。对照组仅增加 `-HotApiIsolatedSessionRedis`，由测试探针给热门 API 的 Spring Session 单独分配一个连接工厂，沿用同一 Redis、数据库、客户端配置及命令超时。其他进程和独立结果 API 不切换，保持两组的 `-HotApiAtomicSessionTouch` 设置一致。

两组在预热前分别通过业务和会话模板读取两次 Redis 连接编号。各模板须复用自己的连接，两个模板的编号应按组别相同或不同。报告只记录 `ingressTraceTimings.sessionRedisConnection`，预期为 `SHARED` 或 `ISOLATED`。缺失、冲突或与开关不符的结果不能作为对照。核对两组热门进程的 `redisCommands.byType` 均覆盖会话和业务命令。

- `ingressTraceTimings.sessionDiagnostics.bySendSecond` 按客户端实际发起秒统计首 10 秒申请、403 各类结果、限流不可用和 429。没有匹配到控制器的请求也计入客户端统计。成功回执只在完整的会话分段通过校验后记录刷新前后的保存耗时。
- `VF_SESSION_FAILURE` 按首次刷新前、后分别保留首个保存失败。只记录阶段、操作、异常类别、操作耗时和保存耗时，单位为纳秒。无法匹配到具体操作时记 `UNKNOWN`。报告中的 `failedSaves` 按阶段、操作和异常类别分组，分位数单位为毫秒。未知操作不计入操作耗时。一个请求可能有两个阶段的失败，人数以首次回执为准。保留首个失败阶段但缺少该阶段有效细节的笔数见 `missingFailureDetails`。
- 通过 `resourceWindow` 的热门 API 采样核对同时段的 Redis 在途峰值及相邻快照的累计计数差。校时无效时仅保留各自时钟内的统计。客户端耗时包含网络和调度，不能由在途数推算纯排队时间。

### 会话读取与命令等待

在上述隔离压测下，`sessionReads.warmup` 覆盖预热申请和重试，`sessionReads.opening` 覆盖热门窗口前 10 秒实际发起的申请。各窗口的 `bySendSecond` 分别以首笔预热和热门窗口起点为零点。预热中断时，在本次结果目录检查 `warmup-failure.json` 的 `sessionReads`，不要将其作为完整轮次。

- 压测端为每次尝试分配临时序号，通过 `X-VF-Load-Sequence` 与热门 API 最外层过滤器的 `VF_SESSION_READ` 配对。报告只汇总结果。用 `lookupAndClient` 核对会话查询与客户端结果，包含未到控制器的请求。`NONE` 表示有记录但未查询，`NO_TRACE`、`DUPLICATE`、`MALFORMED` 分别表示缺少、重复和无效记录。
- `findById` 按请求累计多次查询的耗时，保留首次异常或未命中。`operations.RECEIPT_READ` 统计持久受理后回执阶段的 HGETALL。`READ` 包含其他阶段的 HGETALL，同一请求可能有多次。核对首次读取时，取每条匹配记录中最早的 HGETALL。其他操作按命令类型合并，可能在刷新前后多次执行。
- `total` 包含全部同步调用，`pairedTotal` 只含 `MATCHED`。同一次调用的三段依次为同步调用开始至 Lettuce 命令开始事件、事件至观察到 Future 完成回调、回调至同步调用返回。第一处边界早于网络发送，第二段包含客户端、网络和服务端等待，末段包含线程调度和返回处理。用 `longestPart` 查看逐次比较结果，不对分位数做减法。
- `pairing` 单列未匹配启动事件、多命令、未观察到回调、时间反序和调用失败。回调可能晚于同步返回，缺少回调不代表命令失败。比较各段时同时核对配对覆盖率及全部调用与配对子集的耗时分布。

### Docker 混合压测的时钟对照

同时启用 `-DockerPeers -SqlInbox -IngressDiagnostics` 时，报告增加 `clockComparison`。图表或分析使用相对热门开场的毫秒数。先把 `-BurstRate` 设为 60，检查各进程的覆盖和失败样本，再以 600 复测。沿用原连接预算及默认分层编译。

- `driverRedis` 复用发压端原有的 Redis TIME。原报告 `databaseClock` 仍来自 Redis。新增的 `driverMysql` 从每 250 ms 的待办统计一起读取 `UTC_TIMESTAMP(6)`，换算为距 UTC 纪元的微秒数，往返覆盖连接获取、查询及读取结果。两组差值均为发压端单调时钟映射值减去相应服务时间。映射起点取毫秒墙钟，计时单位为纳秒，实际分辨率取决于平台。
- `peers` 仅包含热门 API 与各 Worker。每个进程在每秒资源采样末尾用现有连接发一次 TIME，命令按 TIME 归入 Redis 统计，可能增加采样开销。差值为该进程毫秒墙钟减去 Redis 微秒时间。`wallMinusElapsedUs` 用同一 JVM 首次采样至今的墙钟增量减去单调时钟增量。按本轮开始时的日志位置切分，避免混入预热与上一轮。
- 每条读数保留 `durationNanos` 和向外取整的偏移区间 `[lowerUs, upperUs]`，计入服务端微秒截断以及进程墙钟的毫秒截断。各组给出首末相对位置、有效区间数和超过 50 ms 的次数。慢读数仍在对照中，失败保留原因。进程的 `relativeMs` 借助热门窗口中往返最短的发压端 Redis 读数作近似定位，缺少参照时留空。不同 JVM 的单调时钟起点不可直接相减。
- 验收仍用原 `clockDiagnostics` 的全部合格样本和共同偏移区间。校时无效时，全轮、首十秒和分段的 `eligibleWithinTwoSeconds` 以及中段、分段的提交数与期初期末积压留空。首次回执、实际发券与事后找回分开核对，客户端同钟耗时仍可使用。

### 热门 API 编译负载对照

使用独立热门 API、`-SqlInbox -IngressDiagnostics`。默认不开启 `-HotApiTier1`。开启后仅给热门 API 的 JVM 增加 `-XX:TieredStopAtLevel=1`，独立结果 API、Worker 和门店 JVM 的启动参数不变。若查询与热门领取共享同一个 JVM，两类请求都受该 JVM 编译设置影响。

- 按默认、一级、默认的顺序独立启动，固定构建、预热、负载、连接数、虚拟线程、超时和诊断项。每次仅取首轮。记录失败轮次，复跑时另建报告。
- `environment.hotApiTier1` 表示请求的组别。`compilationScope.peers` 从每个独立进程的首份资源快照读取运行时 `tieredCompilation` 与 `tieredStopAtLevel`，不依赖跨进程校时。所有进程须开启分层编译。一级组仅热门 API 为 1，其他均为 4。基准组全部为 4。缺失或不符时 `compilationScope.verified` 为假，该轮不能用于对照。预热失败时检查 `warmup-failure.json`。
- 分别比较开场前 10 秒和第 30 至 40 秒的编译与 GC 累计时间增量、调度漏采和延迟、Redis 与 SQL 通知后的等待、排队及 JDBC 提交。JIT 时间可由多个编译线程累计。用同一轮的首次回执、两秒内本人见券、门店拒绝和核销延迟判断是否改善，保留原验收门槛。

### 请求线程恢复与受理通知

使用独立热门 API、`-SqlInbox -IngressDiagnostics`。报告的 `requestResume` 按热门进程的单调时钟对齐。以离热门窗口起点最近的资源快照为锚点，使用提交校时偏移区间中点定位窗口。校时无效或无锚点时分别标记 `INVALID_CLOCK`、`NO_ANCHOR`，不生成对齐统计。`maxClockDifferenceMs` 显示采样中墙钟相对单调时钟的最大偏移变化，不能替代提交校时。

- `opening` 取前 10 秒，`steady` 取第 30 至 40 秒，窗口不足 40 秒时留空。`bySecond` 与 `window` 均按事件发生时刻统计，区间左闭右开。延迟单位为毫秒。跨边界的请求可能在不同秒出现，不能直接与按发起时间统计的回执人数对账。
- `VF_DISPATCH` 由专用平台线程每 50 ms 采样。`platformLate` 是定时唤醒相对计划时刻的偏差，`virtualStart` 从提交新虚拟线程到任务开始，包含创建成本。最多一个在途任务，错过的周期和未完成采样单列于 `missed`，不以零补齐。阻塞期间样本会变少。平台线程以唤醒时刻分桶，虚拟线程以提交时刻分桶。`probeCost` 仅计平台线程测量与提交开销，不含日志写出。
- `VF_REDIS_RESUME` 只取每份申请首次成功配对的入口读取。若首次读取无法配对，不用后续读取替代。预热和开场仍有逐次配对统计，后续使用固定的 `steady` 标记。`redisCommand`、`redisResume` 分别统计命令开始事件到完成回调、完成回调到同步返回，均以回调时刻分桶。
- `VF_INBOX_SIGNAL` 由同一份受理待办将写线程时间传递给请求线程。每次等待各计一条。`MATCHED`、`RETRIED` 按写线程开始通知的时刻分桶，`sqlQueue` 取首批开始前的排队时间，`sqlTransaction` 取最终成功批次耗时，`sqlResume` 从调用完成通知前到等待方法返回。重试前的回滚、回查等间隔未包括在三段中。`sqlLongest` 在同一份等待记录内比较三段，事务按等待者加权。
- `READY` 表示在开始等待前已经发起通知，`UNPAIRED` 缺少可用的成功事务或时间顺序异常。两者与拒绝、失败、撤回、超时和中断均按请求线程观察时刻单列于 `sqlOutcomes`，不参与分位数。两种通知后的时间均含返回处理，不能直接解释为线程调度时间。
- `resources` 提供同进程快照的 HTTP 活跃量、受理队深及距上次采样的时间、GC 和 JIT 累计毫秒增量。缺测或累计计数回退留空。比较不同指标时同时核对样本数、漏采和 `malformed`。

#### 入口逐笔输出对照

固定独立热门 API、`-SqlInbox -UnitPool -IngressDiagnostics` 和同一组业务参数。每轮只切换 `-IngressOutput`。保留 Worker、资源采样、校时及首次一致性检查，核对 `environment.ingressOutput`。关闭全部诊断时该值为 `OFF`。

| 模式 | 热门入口行为 | 核对项 |
| --- | --- | --- |
| `Quiet` | 关闭 `vf.load.claimIngress` 和 `vf.load.inboxBatch` 的 DEBUG 采集与输出 | 客户端结果、队满计数、连接、资源与定时调度探针仍可比较。逐笔恢复时间无样本，不能当 0 ms。与 `-SessionSamples`、`-HotApiAtomicSessionTouch` 互斥 |
| `Sync` | 默认诊断方式，由调用线程写日志 | 记录从调用 DEBUG 到返回的墙上耗时，包含中途暂停 |
| `Batch` | 仅在压测探针内把两类 DEBUG 消息交给一个平台线程，每批最多 64 条。队列满 8,192 条时生产者等待，关闭时排空 | `inboxBatchTimings.batchedOutput` 应为真。调用耗时包含格式化与入队等待，后台写出时间另计在进程负载内 |

SQL 压测的 `inboxBySecond` 按热门窗口计划秒统计。每秒区间左闭右开。先看计划数、已发起数、首次有效回执数和从计划到回执的 P95。`sentInSecond` 独立按实际发送时刻统计。`http429` 含各种限流，用全轮 `inboxAdmissionMetrics.rejectedByReason` 核对队满原因。`connectFailures` 仅计建连异常。`clientWithinTwoSeconds` 要求有效回执、账券匹配和本人详情验证，正式验收仍看含提交校时的 `eligibleWithinTwoSeconds`。门店核销按同一计划秒统计，延迟只取成功核销。

比较 Sync 与 Batch 前，核对 `inboxBatchTracesComplete`、`inboxFinishBreakdownComplete`、`ingressTraceTimings.receiptTimings.complete` 及 `inboxBatchTimings.receipts` 中未配对和重复数量。查两组分段时均需保留样本量。

- `writerDiagnostics.opening/steady` 按事务开始时刻归组。同一线程下一批携带上一条日志的调用时间。仅当上一批首次成功、下一批重新取批、时间顺序及事务起点匹配时，逐对计算事务结束到再次取批的 `endToTake`、`batchLog`、`endToTakeExcludingLog`。最后一条无法配对。剩余间隔含应用处理、线程暂停和可能的空队列等待。
- `receipts.openingWriters/steadyWriters` 按申请计划时间和实际提交的写线程归组。看通知到等待返回的 `notifyToResume`，再看等待返回到控制器的 `resumeToController`，其中 `signalLog` 为通知日志调用，`logToController` 为调用结束至控制器开始处理回执。`controllerToFlush` 止于首次刷新开始。每段独立计算分位数，不能相加或相减。

### Redis 会话续期对照

沿用独立热门 API、Redis 7、`-SqlInbox -UnitPool -IngressDiagnostics`。每轮独立启动，核对 `workerJarSha256`、`environment.hotApiInboxEarlyTouch` 和 `environment.hotApiAtomicSessionTouch`。

| 压测参数 | 已登录、仅改变访问时间的 SQL 排队申请 |
| --- | --- |
| 无额外开关 | 在控制器准入检查及活动可领检查之后、进入待办队列之前原子续期，回执阶段不再写入或检查 Redis 会话 |
| `-SaveSessionOnResponse` | 恢复原始基准，按 Spring Session 默认方式在响应阶段保存 |
| `-HotApiAtomicSessionTouch` | 复现此前的原子续期对照，自动选择响应阶段。该开关还作用于热门 API 的其他路由和独立结果查询进程 |

应用中 `voucherflow.redis-inbox-early-touch` 默认开启，使用 Redis 会话并启用 SQL 受理入口时生效。只处理本次请求认证读出的现有会话。续期时已被注销或已过期返回 401，续期访问 Redis 失败返回 503，均发生在入队前。续期之后的并发注销不撤销已经在处理中的申请，该请求仍可能取得 202。旧会话不会被只读请求重新创建，凭旧 Cookie 不能取券。登录、会话属性变更、ID 轮换、超时设置变更仍由原仓库保存。设置该属性为 `false` 并重启可切回响应阶段。

Spring Session 首次提交时清空对请求会话的缓存，过滤器退出时会重新解析 Cookie。只在当前同步请求已经提交 202、会话号相同且续期后无变更时，复用当前请求的会话，省去最后一次 HGETALL。请求退出即清除引用，后续查券仍重新认证。开场按 `sessionReads.opening.all.operations.RECEIPT_READ` 核对实际二次读取，方法调用次数 `findById` 包含在请求内复用的结果。

**逐笔核对**使用 `inboxBatchTimings.receipts`。在热门 API 的同一 JVM 内，`VF_INBOX_HTTP` 依次记录续期起止、JDBC 提交返回、通知、HTTP 等待返回、首次会话哈希写操作开始、Lettuce 命令开始、Future 回调、同步操作返回、是否超时、首次 202 刷新起止。时间为单调时钟纳秒，缺失用 0。命令开始不代表 Redis 已收到请求。回调可能来自失败或取消，返回前未观测到的回调不补算。HTTP 刷新完成与客户端收到完整回执分别核对。

- 仅在领取号和提交时刻同时匹配一次成功批次时配对。重复路由、同一领取号与提交时刻匹配多次、缺失 JDBC 时刻均不猜测。查看 `acceptedUnpaired`、`duplicates`、`unmatchedCommits` 和原始首次回执一致性。无对应提交的拒绝不进入批次统计。
- `opening`、`later` 按计划发起时间对有效首次回执分组。缺失回执单列 `missing`，`affectedBatches` 通过从 0 开始的 `attemptIndex` 指向 `writerDiagnostics.attempts`，同批列出 `acknowledged` 和 `missing`。分位数单位为毫秒，各段独立计样本。前置模式看 `renew` 和刷新前后实际命令次数。过滤器仍调用两次保存方法，未变会话两次都没有 Redis 命令。

#### 响应阶段的原子续期对照

比较 `-SaveSessionOnResponse` 和 `-HotApiAtomicSessionTouch`。`start.cmd` 默认开启 `voucherflow.redis-session-atomic-touch`，独立应用未配置时关闭，仅适用于 Redis 会话。

当现有会话仅更新访问时间时，一次 Lua 调用检查会话是否仍存在、比较空闲超时设置和绝对过期时间，再更新访问时间与到期时间。脚本依赖 Redis 7 的 `PEXPIRETIME`、项目当前的 Spring Session 哈希字段、序列化和默认保存模式。较早请求晚到不会缩短有效期，超时策略已变时保留新设置。过滤器退出时保留存在性检查。新会话、属性变更、ID 轮换和主动调整超时沿用原仓库。关闭开关并重启即可切回。

查看 `ingressTraceTimings.receiptTimings` 各组内的 `sessionOperations`。先检查 `samples` 是否覆盖相应回执，再分别看 `beforeFlush` 与 `afterFlush` 的 `saves`、`calls`、`stages` 和 `longestStage`。仅对实际调用的请求计算耗时分位数。未观察到脚本调用的开启轮不能证明优化生效。

- `acquire` 是获取 Spring Data Redis 连接对象的时间。`exists`、`hashWrite`、`expire`、`script` 计客户端调用耗时，包含排队、网络和调度。`other` 为同一请求的保存时间扣除这些子项的余量。
- 每笔成功回执的会话保存请求数等于两段的 `exists + hashWrite + expire + script` 次数除以有效样本数。脚本缓存未命中时可观察到两次调用。连接获取、Lua 内部操作、会话读取、轮询、限流和门店请求不计入此值。
- `VF_SESSION_NS` 位于 `VF_RECEIPT_NS` 之前，两组各 11 列。每组依次为保存次数、上面五项累计纳秒数和对应的调用次数。子项加总超过父段、次数不符或缺项时只舍弃子项。

按相同资源预算摸底更高负载时，独立运行 `mixed`、`-Rounds 1 -BurstSeconds 60 -MixedSeconds 100`，只改变 `-BurstRate`。同时记录实际发送分布、入口拒绝原因、轮询峰值、开场和后 50 秒回执、中段确认提交和未完成量。每秒 1,000 人申请意味着 60,000 份独立申请，中间 40 秒须确认提交至少 40,000 张。单次摸底不能作为稳定吞吐结论。

</details>

<details>
<summary>队满回查、连接分配与受理提交</summary>

### 队满回查和连接分配

使用独立热门 API 和 `-SqlInbox -UnitPool -IngressDiagnostics`。保持其他参数相同，分别不带和带 `-InboxBatchLookup` 独立启动，核对 `environment.inboxBatchLookup` 与应用包校验值。`start.cmd` 默认开启 `VF_CLAIM_INBOX_BATCH_LOOKUP`，独立应用未配置时关闭。开启后每个受理实例用一个线程处理主库回查，最多排队 256 项，每次取出不超过 64 项，按活动分组并去重用户。只合并已有积压，不额外等待凑批。原有四个写线程、写队列、持久名额和数据库总连接预算不变。

开启时，等待受理超时的调用会尝试从本地写队列移除原待写项。只有成功移除才停止这次待写，仍要查主库确认此前是否已有同人同活动的领取号。已出队的事务可能稍后提交，绝不能因一次未查到而改判为限流。`inboxAdmissionMetrics.withdrawn` 只统计本地成功移除的项数，不代表拒绝数或避免晚提交的数量。回查等待也有独立上限，实际端到端耗时包含两段等待。

对照时查看 `inboxAdmissionMetrics`，各项均扣除预热前后的累积差异。

- `lookupRows.count` 是请求侧主库回查 SQL 次数，`total` 是查询覆盖的用户数之和，包含队满、重试和超时回查，不含写事务内的防重与事务失败后的恢复。两者相除可见平均每次回查人数。回查队列饱和和等待超时另记入 `lookupOverloaded` 和 `lookupTimeouts`，均保留结果未知语义。
- `writerBorrowMs`、`writerBorrowFailedMs`、`lookupBorrowMs`、`lookupBorrowFailedMs` 分别给出写事务及回查成功、失败的借连接次数和累计毫秒数。仅独立热门 API 的诊断探针记录。批量模式在独立线程借连接，单笔入口日志保留回查总耗时，不能把一批的连接耗时重复记在每位用户上。
- `inbox503Outcomes` 按客户端 503 原因核对决定、订单和券。SQL 待办出现 `decidedWithoutReceipt > 0` 时一致性检查失败。未知结果按本人和活动查询恢复，禁止把后续查到的券计为首次 202。

固定独立热门 API、`-SqlInbox -UnitPool -IngressDiagnostics`、受理上限 16 笔和窗口 5 ms。保持 `-ApiConnections 10`，将 `-HotApiConnections` 和 `-WorkerConnections` 成对设为 6 / 24、9 / 21、6 / 24，每次独立启动。对照轮只改变连接分配，核销仍预留 2 个连接。

- `ingressTraceTimings.notAccepted.stageTimingsMs.queueFullLookup` 记录本地入队失败后，向主库核实原申请的整段时间。`queueFullBorrow` 是其中首次调用连接池 `getConnection()` 到成功返回的时间，仅独立热门 API 的测试探针采集。两项按同一请求的毫秒时间戳计算，分位数不能直接相减。借连接失败或未触发回查时，对应样本缺失。
- 在 `accepted` 中单独查看队满后成功重放的样本。共享同一次回查的等待者没有额外借连接记录。比较 `queue_full` 拒绝数与回查样本数时，应核对成功重放、重复用户和查询异常。旧日志仍可解析，缺少的分段不记为零。
- `openingResourceSamples` 按进程日志文件和连接池名区分。用前 10 秒的采样点统计活跃和等待线程峰值。用起点前最后一次与终点后首次采样的 `acquire.totalMs` 差值除以 `acquire.count` 差值估算平均借用耗时，保留两端相对时间。无借用时均值留空。合并多台 Worker 时先分别累加耗时和次数，再相除。瞬时采样可能漏掉短时等待。

### SQL 受理提交与连接归还

使用独立热门 API（`-HotApiConnections` 大于 0）并开启 `-SqlInbox -UnitPool -IngressDiagnostics`。固定 `-InboxAdmissionBatchWindowMs 5`，按 16、8、1、16 分别设置 `-InboxAdmissionBatchSize`，每轮独立启动。上限为 1 时首笔即满批，无额外收集等待。测试探针只包装当前受理事务借出的连接。嵌入式 API 和旧版日志仍可看整体 `finish`，缺失的子项不会按零耗时处理。

| `stages` 子项 | 单批计时范围 |
| --- | --- |
| `jdbcCommit` | 调用池连接的 `commit()` 至正常返回，包含驱动、网络、数据库提交和线程调度 |
| `restoreAutoCommit` | Spring 在提交后调用 `setAutoCommit(true)` 恢复连接状态，可能发生额外往返 |
| `connectionClose` | 池连接的 `close()` 调用，即把连接交还 Hikari 的耗时 |
| `finishOther` | 逐批从 `finish` 扣除上述三项的剩余时间，含框架回调和其他清理 |

比较前检查 `inboxFinishBreakdownComplete`。只有日志批次、行数和计量器一致，至少一批成功，且每个成功批次的三项均已采到、非负、合计不超过该批收尾时间时才为真。分位数各自独立计算，不可相加或相减。对照组均开启同一诊断，避免将探针开销解释为业务参数的影响。

</details>

<details>
<summary>两秒取券、合并结果与持久受理回执分段</summary>

本节保留 2026-12-09 的本地运行编号。逐笔数据未随仓库发布，原机报告路径为 `.local/perf/queued-capacity-<运行编号>/adaptive-3x250/result.json`。

### 本人取券两秒口径的 Broker 对照

同一构建分别运行一轮旧轮询和一轮 `-WaitForResult`。两轮均从门店混合负载第 20 秒开始，以 600/s 发起 10 秒热门首领，使用同网热门 API 和 Worker、40 个 MySQL 连接、24 笔发券批次，并在另一个活动以 600/s 预热 200 笔。提交时钟经过 Redis `TIME` 校准。发压客户端与门店 API 共用测试 JVM。

| 客户端 | 全量受理且本人有效券核对通过 | 两秒内本人取到券 | 202 P95 | 发券提交 P95 | 本人取券 P95 | 全程核销 P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 整秒轮询后取详情 | 6,000/6,000 | 207/6,000（3.45%） | 1,417 ms | 1,826 ms | 4,706 ms | 127 ms |
| 有界等待后取详情 | 6,000/6,000 | 121/6,000（2.02%） | 2,108 ms | 2,567 ms | 6,813 ms | 98 ms |

时延从计划发起计，两秒人数要求实际与计划两个起点同时满足。两轮热门均无 429，普通首领分别有 5 笔和 2 笔 429。状态 GET 分别为 6,018 次和 6,328 次，响应 P95 分别为 1,297 ms 和 3,515 ms。从本人首次查到 `FULFILLED` 到收完券详情的逐笔耗时 P95 分别为 1,286 ms 和 1,966 ms。两种方式均未达到 200 ms 受理和两秒见券门槛。两轮的领券 POST、结果 GET 与详情 GET 共用热门 API 进程，后续需隔离结果读取资源，再验证合并返回详情的收益。整秒轮询报告 `20261209T153245242Z` · 有界等待报告 `20261209T153709370Z`

单独启动门店 API JVM 后，用同一构建和 40 个连接复测旧轮询持续档。40 个连接分为发压和对账 1 个、门店常规 7 个、核销 2 个、热门 API 6 个、Worker 24 个。36,000 笔全部发出，35,998 笔受理并由本人取到正确的券，2 笔热门请求返回 429。全轮 26,776 人在两秒内取券（74.38%），按计划到达分组的六段人数依次为 51、2,725、6,000、6,000、6,000、6,000。按计划发起计算，202、提交、本人取券和全程核销 P95 分别为 1,393、1,712、4,769 和 90 ms。

持续窗口第 10 至 50 秒实际提交 25,071 张，超过 24,000 张要求。段初已受理未提交 228 笔，段末 25 笔。整个热门窗口完成 579 次真实补货。全轮核销 1,000 笔全部成功，普通首领有 3 笔 429，供应商首领有 1 笔 429。开场前两个 10 秒段的见券量、热门回执时延与零拒绝要求仍未达标。独立门店 JVM 持续轮报告 `20261209T154543784Z`

### 合并领取结果与券详情的 600/s 突发诊断

各轮均保持 40 个数据库连接、每秒 600 笔持续 10 秒、60 秒门店混合流量。合并响应从本人收到 `FULFILLED` 的同一个响应校验券详情，独立详情请求数均为零。

| 结果路径 | 结果池连接 | 最终核对正确的券 | 两秒内本人取券 | 取券 P95 | 202 P95 | 热门 429 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 独立结果进程、合并轮询 | 2 | 5,871 | 164 / 6,000 | 9,436 ms | 1,864 ms | 129 |
| 独立结果进程、合并等待、完整取券预热 | 4 | 4,528 | 661 / 6,000 | 10,309 ms | 3,089 ms | 1,472 |
| 共用热门 API、合并轮询、券详情批读上限 16 | 热门 API 共用 6 | 6,000 | 4,695 / 6,000 | 2,177 ms | 826 ms | 0 |
| 上述批读配置加完整取券预热 | 热门 API 共用 6 | 6,000 | 5,985 / 6,000 | 1,549 ms | 382 ms | 0 |

第一轮结果请求发生 4,357 次 503，领取状态仅回源 335 次，仍需为每张券读取本人详情。第二轮的 200 笔预热全部核对成功，正式窗口结果请求没有 503，收到 5,597 次待处理响应，入口反馈份额拒绝 1,472 笔。在这组资源配置下，合并响应节省了一次客户端往返，开场排队仍主导尾延迟。两连接合并轮询 `20261209T161014646Z` · 四连接合并等待 `20261209T161455356Z`

第三轮复用了原整秒轮询基线的入口、Worker 和连接配置，增加 `-IncludeVoucher -ResultVoucherBatchSize 16`。1,349 次 SQL 读回 6,000 张券详情，平均每次 4.45 张。全量券归属核对通过，门店普通首领、查券、核销和供应商首领全部成功，核销 P95 为 76 ms。与旧轮询基线相比，取券 P95 降低 53.7%，两秒取券率从 3.45% 升到 78.25%。受理 P95 仍超过 200 ms，两秒取券率仍低于 95%。合并轮询与批量读取 `20261209T162251843Z`

第四轮用同一构建、同一资源与到达率加入 `-WarmupResults`，复用原有 200 位预热用户，发券提交后按本轮协议查结果并核对券详情。6,000 张券全部正确，1,366 次 SQL 读完详情。结果 GET P95 从 699 ms 降至 211 ms，核销 P95 为 66 ms。该轮两秒取券率达到 99.75%，热门 202 P95 为 382 ms，仍超过 200 ms。增加完整取券预热 `20261209T162746095Z`

同一构建随后以 `-SeparateStoreApi -IncludeVoucher -ResultVoucherBatchSize 16 -WarmupResults` 复测 600/s × 60 秒，连接预算仍为 40。36,000 笔全部受理，均由本人取到正确的券。35,999 人在两秒内取券，前 10 秒段为 5,999 人，后五段各 6,000 人。计划发起至 202、提交、取券和全程核销 P95 分别为 295、648、1,484 和 62 ms。热门与各项门店业务全部成功。7,847 次详情 SQL 查询读回 36,000 张券，独立详情请求数为零。

该轮中间 40 秒提交 24,087 张，已受理未提交从 50 笔降至 26 笔，全窗真实补货 604 次。停发后 131 ms 完成最后一笔提交。全轮受理 P95 为 295 ms，开场 10 秒段为 476 ms，受理目标仍为 200 ms。这是一轮持续诊断，正式重复验收仍待验证。优化后的独立门店 JVM 持续轮 `20261209T163142895Z`

### 持久受理回执的 600/s 分段对照

Broker 同步确认与 SQL 首轮使用同一应用制品。随后用入口直接取批的版本复测。三轮均使用 40 个数据库连接，热门负载为 600 笔/秒、持续 10 秒，叠加在 60 秒的门店混合流量上。三轮均用 200 笔完整取券预热、合并轮询和 16 条上限的券详情批查，使用校准后的入口分段耗时。

| 受理路径 | 已持久受理 | 受理 202 P95 | 两秒内本人取券 | 待办或消息峰值 |
| --- | ---: | ---: | ---: | ---: |
| Broker 同步确认 | 6,000 / 6,000 | 398 ms | 5,506 / 6,000 | 561 |
| MySQL 持久待办首轮 | 5,649 / 6,000 | 107 ms | 5,649 / 6,000 | 45 |
| MySQL 持久待办改为直接取批 | 5,995 / 6,000 | 106 ms | 5,995 / 6,000 | 67 |

Broker 确认段 P95 为 171 ms，最慢 5% 回执中该段的 P95 为 218 ms。Broker 确认后到 Servlet 完成的 P95 为 102 ms。SQL 路径由名额与待办记录在同一事务持久提交后发 202，包含排队、合批与 SQL 提交的受理段 P95 为 74 ms。首轮 351 笔 429 都发生在进入持久待办处理之后，所见待办峰值低于 512 个名额。随后取消写线程前的第二个小队列，让空闲的写线程直接在有界入口队列取批，等待请求较多时尽量合并已有申请。Broker 分段报告 `20261209T171849708Z` · SQL 持久待办首轮 `20261209T171452759Z`

直接取批后，6,000 笔申请平均每批 5.37 笔，热门 429 归零。MySQL 死锁终止一个批次事务，5 笔收到 `503 RESULT_UNKNOWN`，数据库中没有对应待办或名额残留。入口随后为数据库明确回滚的死锁批次增加一次同编号重试，其他提交不明的结果继续以主库中的领取编号判定。直接取批与死锁诊断 `20261209T172341094Z`

SQL 持久待办的 60 秒持续诊断以 600 笔/秒叠加在本地门店混合负载上，沿用优化后的 Broker 持续轮所用的 40 个数据库连接、独立门店 JVM、200 笔完整取券预热、合并轮询和券详情批查。两个候选构建的计划发起至收到完整 202 的 P95 分别为 **295 ms（Broker）和 63 ms（SQL）**。SQL 轮首个 10 秒段的受理 P95 为 146 ms，整轮发券提交和本人取券 P95 分别为 113 和 1,102 ms。36,000 笔全量受理，每位用户均从计划发起和实际发送两个起点计、在两秒内收到本人有效券详情和核销码。门店各项业务全量成功，1,000 笔扫码核销的 P95 为 65 ms。

36,000 笔申请由 8,626 个受理批提交，持续轮结束后待办、占用名额和缺失领取决定均为零。已提交待办峰值为 77。校准后的中段 40 秒提交 23,997 张，距 24,000 张门槛差 3 张，段初和段末已受理未提交量分别为 0 和 10。该持续轮的受理、两秒见券和核销数据达到各自门槛。由于中段吞吐与积压条件尚未通过，报告的联合判定 `twoSecondTargetMet` 与 `targetMet` 均为 `false`。SQL 持久待办持续轮 `20261209T173110068Z`

</details>

<details>
<summary>库存单元引擎与按活动合批</summary>

本节保留 2026-12-09 的本地运行编号。逐笔数据未随仓库发布，原机报告路径为 `.local/perf/queued-capacity-<运行编号>/adaptive-3x250/result.json`。

### 库存单元引擎 200/s 对照

两版使用同一个应用包、开启反馈准入、各自独立启动并在另一活动预热 200 笔。MySQL 连接额度为门店 10 个（含 2 个核销专用）、热门 API 6 个及三个 Worker 共 24 个。每版先跑 60 秒门店混合流量，再用已热进程运行纯热门突发。四轮各在 10 秒内完整发送 2,000 笔；每位受理用户均得到归属正确的券。

| 场景与引擎 | 10 秒内提交 | 最终发券 / 429 | 实发至提交 P95 | 实发至受理 P95 | 抢券窗口核销 P95 | MySQL 全实例行锁等待 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 混合 · 计数桶 | 1,120 | 1,959 / 41 | 4,876 ms | 288 ms | 294 ms | 68.023 s |
| 混合 · 单元池 | 1,185 | 1,490 / 510 | 4,447 ms | 566 ms | 422 ms | 2.065 s |
| 纯热门 · 计数桶 | 1,976 | 2,000 / 0 | 580 ms | 110 ms | — | 35.413 s |
| 纯热门 · 单元池 | 1,970 | 2,000 / 0 | 860 ms | 142 ms | — | 0 s |

两轮纯热门均通过 3 秒验收。混合轮的 429 全由反馈准入的活动份额触发，两版都未通过联合验收。单元池完成 16 次窗口内补货。行锁等待是全实例等待时间的总和，计数桶锁快照捕获 `campaign_stock_buckets` 主键等待。单元池混合轮也捕获该表的等待，来自仍使用计数桶的背景业务。新版另通过 1,000 人抢 100 张券的核对，发放 100 张唯一券，900 人查到售罄决定。

```powershell
$case = @{
    MavenOffline=$true; Cases='adaptive-3x250'; Rounds=1; Scenarios=@('mixed','burst')
    ApiConnections=10; HotApiConnections=6; WorkerConnections=24; BurstRate=200
    BurstSeconds=10; MixedSeconds=60; Buckets=16; Inflight=4096; BucketGroups=$true
    WriteIsolation=$true; StatusCache=$true; SingleLedger=$true; InitialPollBackoff=$true
    WorkerBatchSize=2; WorkerReceiveBatchSize=24; ConsumerThreads=10; LockSamples=$true
    FeedbackMode='enforce'; FeedbackMaxRate=1100; ServiceRate=500; QueueBudgetSeconds=7
    QueuedRate=1300; QueuedBurst=1300
}
.\scripts\measure-queue-capacity.ps1 @case
.\scripts\measure-queue-capacity.ps1 @case -UnitPool
```

### 库存单元引擎 600/s 混合诊断

同一发布包启用入口和 Worker 逐笔诊断，仍分配 40 个数据库连接。Docker 可见 24 个逻辑 CPU、约 15.5 GiB 内存。MySQL 8.4.13 使用 `innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`、`O_DIRECT`，RocketMQ 使用 `SYNC_FLUSH`。

6,000 笔均在 10 秒内发出，1,219 张券在窗口内提交，最终 1,806 张券全部由本人查到。3 秒内提交 285 张。4,194 次 429 中，2,837 次触发活动反馈份额，1,357 次触发活动队龄保护。实际发送至提交 P95 为 9,089 ms，至本人首次查到券为 11,268 ms。停止热门发压后 2,474 ms 内提交完已受理申请。抢券窗口内核销 P95 为 479 ms，全程核销 P95 为 363 ms。窗口内补货 16 次，库存与订单归属核对通过。

对齐 1,806 笔成功申请的记录后，实际发送至 API 开始预约 P95 为 2,819 ms，Redis 预约、等待 Broker 回执、确认预约分别为 107、178、73 ms。实际发送至 Worker 首次取件 P95 为 6,012 ms，首次取件至提交为 4,639 ms。各阶段按同一笔请求配对，分位数分别计算。MySQL 全实例行锁等待合计 1.634 s，逐秒锁快照未捕获持续等待。当前窗口内约 122 张/秒，入口排队与消费耗时均需继续定位，联合验收未通过。

复跑时在上方参数表设置 `BurstRate=600`、`Scenarios=@('mixed')`，并传入 `-UnitPool -WorkerDiagnostics`。每轮原始报告、逐用户证据与日志都在脚本打印的 `.local/perf` 目录。此次诊断目录为 `.local/perf/queued-capacity-20261209T123619595Z`。

### 同构建对照 · 按活动合批

单元池 Worker 按活动合并同次拉取的新消息，提交后一次清理整批 Redis 积压，再逐条确认 MQ。热门 API 合并准入和活动详情的 Redis 读取。以下两轮使用同一个 jar，门店、热门入口和 Worker 的 MySQL 连接合计 40，三个 Worker 各 4 条消费线程，单事务最多 16 笔。热门 JVM 和每个 Worker 的 `ActiveProcessorCount` 分别为 6 和 4。

| 热门到达率与窗口 | 实发 | 窗内提交 | 最终出券 | 3 秒内获券 | 实发至提交 P95 | 全程核销 P95（验收口径） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 200/s × 10 秒 | 2,000 | 1,979 | 2,000 | 2,000 | 415 ms | 95 ms |
| 600/s × 10 秒 | 6,000 | 2,501 | 2,538 | 1,097 | 5,150 ms | 534 ms |

600 档所有已受理用户均拿到正确归属的券。3,462 笔热门请求触发反馈份额限流。热门受理 P95 为 1,595 ms，普通首领和供应商首领分别有 74 次和 7 次限流。热门窗口内 Windows 宿主机 CPU 采样为 98.98%–100%，MySQL redo 等待计数保持为零。正式 600/s 门槛未通过。200/s 报告 `20261209T131319828Z` · 600/s 报告 `20261209T134517433Z`

`-DockerPeers` 将热门 API、Worker、MySQL、Redis 和 RocketMQ 放在同一临时 Docker 网络，保留 Windows 侧的发压机和门店 API。它需要 `-HotApiConnections` 并使用本机 `eclipse-temurin:21-jre` 镜像。与 `-RequireMilestone` 联用时，必须在发压前、热门窗口内及发压后通过同网 Redis `TIME` 采样建立提交时钟的误差区间。两秒和排空判定采用最晚可能提交时刻。历史的 600/s × 10 秒轮使用了未校准的时钟，6,000 笔均发出，3,499 人取得并查到归属正确的券，2,501 笔触发反馈份额。全程核销 P95 为 144 ms，普通首领有 17 笔 429。按两端记录的时钟直接计算，2,551 人在 3 秒内获券，提交 P95 为 3,992 ms。容器网络诊断 `20261209T140254021Z`

在同一容器网络将事务批大小从 16 改为 24，与拉取上限一致。以下两轮使用同一 jar，镜像、连接额度、持久化、预热数量与速率相同。3 秒列按未经校准的两端时钟直接计算，两轮都完成逐用户归属和库存核对。

| 600/s 窗口 | 窗内实发 | 全量出券并由本人查到 | 3 秒内获券 | 热门 429 | 热门受理 P95 | 全程核销 P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 秒 | 6,000 | 6,000 | 3,609 | 0 | 1,792 ms | 165 ms |
| 60 秒 | 36,000 | 32,687 | 31,317 | 3,313 | 1,858 ms | 164 ms |

持续轮的前两个 10 秒到达分段分别有 2,211 和 5,106 人准时出券，随后四段均为 6,000 人。中间 40 秒提交 23,503 张，已受理未提交数从 104 降到 19，窗口内共完成 531 次库存单元补货。所有热门 429 集中在前 20 秒，普通首领和供应商首领分别有 34 笔和 2 笔 429。600/s 联合门槛仍未达到。10 秒逐用户报告 `20261209T140720928Z` · 60 秒逐用户报告 `20261209T141129821Z`

保留独立活动预热 200 笔，将预热发压速率由 40/s 提到 600/s 后，用同一 jar 复跑 10 秒诊断。6,000 人全部受理、出券并由本人查到，5,969 人在 3 秒内发券，提交 P95 为 2,439 ms。窗口内提交 4,934 张，入队 P95 为 1,785 ms，全程核销 P95 为 113 ms，普通首领还有 1 笔 429。这轮使用 `-WarmupRate 600 -WorkerBatchSize 24 -WorkerReceiveBatchSize 24 -DockerPeers`，其余参数与同网候选一致。预热参数需要在持续负载下复测。正式门槛仍要求入队 P95 ≤ 200 ms 且普通业务零限流。高到达率预热对照 `20261209T141655498Z`

</details>

### 门店混合负载与 Broker 消费

<details>
<summary>早期 Broker 场景、流量与验收口径</summary>

### 早期 Broker 压测配置

下表的 `burst`、`soldout`、`mixed` 是早期场景。`QueuedClaimLoadCheck` 启动独立 MySQL、Redis 和 RocketMQ，支持在 API 内消费或启动独立消费 JVM。该容量对照为 API 16 个连接、消费者合计 6 个连接，每个 Worker 4 条消费线程，目标 80 条/秒，按 80 × 40 秒估算 3,200 笔积压。供应商端使用按请求号去重的内存服务。另见[双库供应商实验](README.md#供应商端到端领取压测)。

| 场景 | 每轮流量 | 验收目标 |
| --- | --- | --- |
| `burst` | 200 个独立用户/秒，10 秒，一场 2,000 张券 | 全量受理并由本人取券，入队 P95 ≤ 200 ms |
| `soldout` | 同一到达率，1,000 人抢 100 张 | 100 张唯一券、100 对预留/确认流水，其余 900 个领取结果为售罄 |
| `mixed` | 连续 60 秒，每秒 30 次普通首领、20 次本人查券、10 次同店核销、2 次供应商首领。第 20 秒叠加完整热门突发 | 全量成功，热门入队和查券 P95 ≤ 200 ms、普通领券 ≤ 500 ms、核销 ≤ 300 ms、供应商请求至出券 ≤ 2 秒。核对订单、库存、券和核销回执 |

`-RequireMilestone` 按新版两秒见券口径判定。每轮和每个 10 秒到达段的分母都是全部计划用户。整轮与各段均要求至少 95% 的用户从计划发起及实际发送两种起点计，都在两秒内取得本人可出示的券。两种起点至提交及本人详情的 P95 均须 ≤ 2,000 ms，同时要求全量闭环、热门 202 P95 ≤ 200 ms 和停发后 5 秒内全部提交。使用 `hotDelivery` 和 `hotArrivalCohorts` 查看分段汇总，逐用户 JSONL 保存脱敏时间线和详情校验结论。

默认按原回执提示轮询，拿到 `FULFILLED` 后用本人会话读取单券详情。用相同制品、拓扑、流量和预热参数加 `-WaitForResult` 复跑，可对照收到 202 后立即发起有界等待的效果。两条路径都计入详情实际收完的耗时，报告中的 `resultProtocol` 分别为 `poll` 和 `wait`。

`-IncludeVoucher` 可用于轮询和等待模式，请求在终态响应内附带本人券详情。对应报告协议为 `poll-with-voucher` 与 `wait-with-voucher`，详情校验及两秒门槛一致。`-ResultApiConnections` 可为结果与本人券详情启动独立 API，连接数从 `-HotApiConnections` 划拨。例如，分配 6 个热门连接，其中 2 个用于独立结果 API 时，热门领取入口使用其余 4 个。

使用 `-IncludeVoucher` 对照券详情查询时，可传入 `-ResultVoucherBatchSize`，将同一批查询的券详情数量上限设为 1 至 32。默认单笔查询。同一配置下分别测试默认单笔与合批，比较本人取券时延及详情回源量。

默认预热覆盖另一个活动的受理和发券。加 `-WarmupResults` 后，这批预热用户还按本轮协议查询结果并取本人券详情，可用于比较读取路径预热对开场的影响。双窗口验收各轮须采用相同的预热速率及预热配置。

</details>

<details>
<summary>V21 · Broker 受理清单与门店混流</summary>

#### V21 与门店混流对照

用 `.\scripts\verify.ps1 -Suite BrokerLoad` 分别跑正常和过载两档。报告位于 `target/broker-store-load/`，放量与停用条件见[运行手册](../docs/operations.md#v21-与门店混流对照)。

[混合回归](../src/test/java/com/example/voucherflow/BrokerStoreLoadCheck.java)在隔离容器内以真实 HTTP、Redis、RocketMQ 和 MySQL 比较。仅测试用 A 组跳过清单登记、确认与主库回查，B 组走完整 V21。无生产开关。每档两组各预热 3 秒，再按 ABBA 各跑 4 秒。每秒 80 次申请配 120 次额度，过载档为 240 次配 60 次额度。每轮同时执行 24 次核销、4 次店员登录、40 次本人查询、32 次 SQL 新申请和 12 笔到期待办。

- 对照 `ledger` 中的写入、借连接次数、绑定连接和回查批数，`pool.peakWaiting` 是共享池 2 毫秒采样峰值，`pool.acquisitions` 是 HTTP 窗口全部 Hikari 池的借用计数。耗时按成功响应及 429 分开，`scheduledP95Us` 还计入发压晚点。另看旧单从到期到决定的时间和 HTTP 后的排空时间。

</details>

<a id="store-concurrency"></a>

<details>
<summary>门店并发、售罄与过载</summary>

## 门店高并发配置与复测

门店配置使用 16 个 API 数据库连接，其中 2 个专供核销。两个 Worker 各用 3 个连接，分别以每秒 100 笔为调度上限。同一批拉取的消息按活动与首选库存桶分组，每个事务最多办理同桶 2 人。新建本地活动使用一条含实际桶号的发放流水，顾客在同一事务提交后即可查券、核销并看到站内通知。

在项目根目录执行以下 PowerShell 命令。首次启动后的第一轮和同进程热轮分别计数，再独立执行一次可复测冷启动。超额场景在相同门店流量上叠加每秒 400 个热门请求，限流的请求必须获得明确的 429，压测端未发出的请求计为失败。

```powershell
.\scripts\measure-queue-capacity.ps1 -Cases adaptive-2x100 -Rounds 2 -Scenarios mixed -BucketGroups -WriteIsolation -StatusCache -SingleLedger -FeedbackMode enforce -RequireMilestone
.\scripts\measure-queue-capacity.ps1 -Cases adaptive-2x100 -Rounds 1 -Scenarios mixed,soldout,overload -BucketGroups -WriteIsolation -StatusCache -SingleLedger -FeedbackMode enforce -RequireMilestone
```

可分别省略 `-BucketGroups`、`-WriteIsolation`、`-StatusCache`、`-SingleLedger` 作对照。`-FeedbackMode observe` 记录建议额度，`enforce` 在隔离测试库对本轮活动执行限流。`-ConnectionAttribution -LockSamples` 额外记录各业务借用连接的等待与占用，并每秒采样 MySQL 当前锁等待的表、索引、阻塞事务及 SQL 摘要。快照中的事务年龄按事务开始时间估算，精度受 MySQL 时间字段限制。短暂锁等待可能只体现在全局计数中。[运行与回退配置](../docs/operations.md#将抢券消费与-http-分进程)

### 本机 Docker 验收

每次独立启动 MySQL、Redis、RocketMQ、API 和两个 Worker，预热 200 笔，再执行 60 秒门店混合负载。提交耗时从计划到达计至 Worker 收到数据库提交返回，顾客可见耗时计至本人轮询取得终态。每轮的 `hotTotals` 分列计划、发出、受理、数据库提交、顾客查到、客户端未发出、服务端限流及售罄数量。[逐轮原始数据和构建指纹](results/store-concurrency.json)

同机逐笔基线的首轮提交 P95 为 6.323 秒，停压后 4.951 秒排空，核销 P95 为 51 毫秒。原同活动最多四笔的独立首轮为 4.313 秒、3.878 秒和 48 毫秒。仅换成同桶最多两笔、每实例 80 笔/秒时，相应结果为 5.212 秒、3.978 秒和 53 毫秒。三轮均发出、受理、提交并观察到 2,000 笔。

固定同桶策略、核销预留和每实例 80 笔/秒，在开启连接归因的独立首轮对照 Redis 读取。关闭缓存时，3,488 次状态 GET 全部回源，累计占用数据库连接 7.010 秒。开启后，3,961 次 GET 中 1,733 次回源，占用降到 3.873 秒。两轮分别有 509 和 510 个同桶双笔事务。顾客可见 P95 分别为 6.051 和 6.131 秒。两轮各有 3 次锁快照因测试账号的已有连接缺少 PROCESS 权限而失败，连接归因及全实例锁计数正常。后续复测在授予诊断权限后、预热前重建连接。

重建诊断连接后，以观察模式开启完整采样，锁快照失败 0 次。全实例累计 279 次行锁等待，其中一次快照捕获了 `campaign_stock_buckets` 主键上的排他记录锁，等待方正在扣减库存，阻塞连接正在提交。核销 600 次，借连接等待 P95 为 0.021 毫秒。这轮 2,000 笔热门请求全部出券，提交 P95 为 4.014 秒，停压后 2.433 秒排空。热门入队 P95 为 609 毫秒，普通领取和供应商领取分别有 9 次和 1 次返回 429，因此整轮未通过混合负载验收。

第一次组合测试遇到 28 次状态 GET 返回 503，全部顾客在重试后读到正确结果。最终配置维持每实例最多 4 个不同领取的并发回源，对短时突发最多等待 150 毫秒。缓存丢失会使旧回源的临时写入失效，已提交的结果仍可按本人身份从 MySQL 恢复。

最终构建以每实例 100 笔/秒运行，灰度活动执行反馈准入。以下两次独立启动均关闭连接归因，保留 API 诊断。两轮各有 2,000 笔热门请求全部发出、受理、提交并由本人查到，另有 600 次核销全部成功。

| 轮次 | 出券提交 P95 | 停压后全部提交 | 顾客查到券 P95 | 核销 P95 |
| --- | ---: | ---: | ---: | ---: |
| 独立启动 A 首轮 | 4.380 秒 | 3.489 秒 | 6.104 秒 | 58 ms |
| 独立启动 B 首轮 | 3.733 秒 | 2.749 秒 | 5.169 秒 | 49 ms |
| B 同进程热轮 | 2.536 秒 | 1.640 秒 | 3.107 秒 | 41 ms |

启动 A 的售罄场景有 1,000 人领取 100 张券，100 人出券，900 人查到售罄。随后将热门到达率提高到每秒 400 笔，4,000 笔全部发出，2,561 笔受理并出券，1,439 笔收到 429。所有受理人均查到本人终态。普通领券、查券、核销和供应商首领分别完成 1,800、1,200、600 和 120 笔，核销 P95 为 42 ms，供应商请求至出券 P95 为 556 ms。该轮建议全局放行额度最低为 129 笔/秒。

</details>

<a id="local-batch"></a>

<details>
<summary>本地券小批量与数据库连接占用</summary>

## 本地券小批量与数据库连接占用

`VF_CLAIM_WORKER_BATCH_SIZE` 默认 1，范围为 1–4。Worker 只合并同一次拉取中相邻的同活动新申请，收到几笔就处理几笔。每笔申请仍占一个消费速率额度。对 `QUEUED + LOCAL` 的新领取，一次事务插入领取记录、按库存桶扣减、批量写入订单、每单的两笔流水、可核销券和站内通知。订单和券按业务唯一键关联。遇到已有记录、库存边界或写操作锁冲突时，整批回滚后逐笔办理。数据库提交结果未知时留下消息供重投。每条消息在确认 Redis 额度清理成功后才向 Broker 确认。

在项目根目录分别运行以下两条命令，可在同样的两个 Worker 和 6 个消费端数据库连接下，对照两种策略：

```powershell
.\scripts\measure-queue-capacity.ps1 -Cases adaptive-2x80 -Rounds 2 -WorkerBatchSize 1 -ConnectionAttribution
.\scripts\measure-queue-capacity.ps1 -Cases adaptive-2x80 -Rounds 2 -WorkerBatchSize 4 -ConnectionAttribution
```

`connectionAttribution.byFlow` 按业务记录成功借连接次数、累计占用连接毫秒、单次占用 P95、成功借出前等待 P95，以及借用失败次数。每次占用从 Hikari 借出计至归还，跨秒的占用时长按实际覆盖时间拆入 `heldMsBySecond`。例如一秒内累计 2,000 连接毫秒，表示平均占用 2 个连接。正式窗口仅计窗口内完成的借还。API 将普通领取、用户查券、门店核销、热门入队、状态 GET 和供应商领取分开，后台任务和未匹配操作归入其他。Worker 单列领取消费线程。对照各组的预热和事后逐张核验不计入连接归因。`workerTimeline[].committedTransactionsByBatchSize` 按真实提交事务计数，4 张券一起提交计 1 次事务和 4 个决定。诊断开关用于压测，正式应用包不加载计时探针。

### 本机 Docker 对照

两种配置各独立启动三次。每次预热 200 人，再在 60 秒的门店混合流量中叠加 2,000 人抢券。前两对开启连接归因，第二对先跑小批、再跑逐笔。第三对关闭 Worker 探针和连接归因，保留 API 原有的 Hikari/JFR 诊断。各组固定 API 16 个连接、两个 Worker 各 3 个连接和每实例 80 笔/秒。每对使用同一个应用包。下文的「首轮」均指标准预热后的第一次混合压测。[原始逐轮数据与构建指纹](results/queued-local-batch.json)

| 首轮混合负载 | 逐笔提交 P95 | 小批提交 P95 | 逐笔停压后排空 | 小批停压后排空 |
| --- | ---: | ---: | ---: | ---: |
| 第一对，开探针 | 6.553 s | 5.650 s | 7.596 s | 4.259 s |
| 第二对，开探针，反序 | 8.480 s | 12.769 s | 6.122 s | 11.192 s |
| 第三对，关 Worker 探针及连接归因 | 6.715 s | 4.487 s | 6.031 s | 3.357 s |

同时达到全量出券提交 P95 ≤ 5 秒、突发结束后 5 秒内全部提交的首轮，逐笔为 0/3，小批为 1/3。关闭 Worker 探针和连接归因时，小批首轮从计划到达到顾客实际查到券的 P95 为 6.054 秒。两组同进程第二轮均完整发出 2,000 张券，逐笔和小批的提交 P95 分别为 3.614 和 3.394 秒，顾客查到券的 P95 分别为 4.092 和 4.088 秒。

下表是开启归因的首轮结果。「占用」为两台 Worker 办理热门领取时持有数据库连接的累计时长，包含锁等待和提交等待。单次占用 P95 按真实借还计时。

| 对照 | 批上限 | 已受理并出券 | Worker 借连接次数 | 累计占用 | 单次占用 P95 | 门店核销 P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 第一对 | 1 | 2,000 | 2,000 | 77.37 连接秒 | 75 ms | 88 ms |
| 第一对 | 4 | 2,000 | 522 | 54.97 连接秒 | 290 ms | 51 ms |
| 第二对 | 4 | 1,897 | 480 | 110.15 连接秒 | 685 ms | 743 ms |
| 第二对 | 1 | 2,000 | 2,000 | 83.54 连接秒 | 74 ms | 58 ms |

第一对有 484 个事务各发了 4 张券。第二对的小批模式达到压测端 256 个在途请求的上限，103 笔计划热门请求未发出，已受理的 1,897 笔均出券。该轮 MySQL 全实例累计行锁等待为 75.04 秒，同对逐笔模式为 8.77 秒。定位到具体库存桶还需要锁级别的证据。四个带归因的首轮里，API 连接池累计占用最多的业务都是普通直领（30.85–73.73 连接秒）。第二对的小批首轮还记录到状态查询占用 32.54 连接秒，门店核销占用 18.42 连接秒。四轮均未记录到连接借用失败。

123 项功能回归通过。十轮 Docker 压测均通过业务一致性核对，九轮达到各场景原有验收门槛。两轮售罄各受理 1,000 笔，每轮签发 100 张唯一券，另外 900 笔返回售罄。小批可以显著减少提交次数，但第二对出现了更长的连接占用和门店延迟，保留默认逐笔提交。需要继续定位尾延迟时，可先检查长事务同时持有多个库存桶的情况，再对批上限 2 做同口径对照。

</details>

<a id="cold-worker"></a>

<details>
<summary>冷启动与首次查询退避</summary>

## 独立启动后的首轮混合负载

对比旧版和事务改动版，每笔首次领取少执行一次 `SELECT … FOR UPDATE`。新插入的决定行在当前事务内已加锁。遇到重复键时，消费者先结束插入事务，再加锁读取已存在的决定。首次成功、首次售罄都省一次查询，重投会多结束一次短事务。

在固定每个 Worker 3 个连接、后续 GET 动态轮询的条件下，关闭 Worker 探针分别独立启动，旧版和事务改动版首轮提交 P95 为 8.831 和 8.857 秒。开启探针并反序测试，两个版本在热门到达的 10 秒内，首轮借连接 P95 为 22.2 和 20.0 毫秒，事务体为 62.8 和 62.2 毫秒，提交为 13.8 和 13.3 毫秒。热轮事务体分别降至 31.6 和 39.0 毫秒。首轮多个阶段同时变慢，单次锁读的消除尚未带来稳定的端到端提速。[逐秒数据、轮次顺序和构建指纹](results/queued-claim-cold-worker.json)

单独测试首次轮询时，使用同一个发布包，各组重新启动进程，后续 GET 的 1–5 秒策略保持一致。下表按业务策略列出，实际先测开启，再测关闭。两轮各有 2,000 笔热门申请和 600 次核销，均完成逐笔核对。

| 202 首查策略 | 状态 GET 总数 | 其中仍在排队 | 入队 P95 | 出券提交 P95 | 顾客查到券 P95 | 门店核销 P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 固定 1 秒（默认） | 4,178 | 2,178 | 62 ms | 6.043 s | 6.159 s | 59 ms |
| 按排位提示 1–3 秒 | 3,594 | 1,594 | 65 ms | 6.342 s | 7.092 s | 51 ms |

开启后，250、918、832 位顾客分别收到 1、2、3 秒的首次提示。该轮少了 584 次 GET（14.0%），顾客查到券的 P95 多了 933 毫秒。两次独立启动都超过 5 秒提交目标，首查退避保留为可选项。另一次开启首查退避和 Worker 探针的独立启动，首轮出券提交 P95 为 4.690 秒，停压后最后一笔在 5.711 秒提交。七次独立启动中，首轮同时满足两项 5 秒目标的次数为 0。

全部十轮实际受理、出券并由顾客查询到的热门申请共 20,000 笔，完成 6,000 次门店核销，业务核对全部通过。混合场景原有延迟门槛通过 9/10 轮。单独改动 SQL 且未启用 Worker 探针的首轮，入队和查券 P95 分别为 752、233 毫秒，超过 200 毫秒门槛。三个同进程热轮都同时通过两项 5 秒目标。

本轮 112 项功能回归全部通过，包含 16 路并发重投、历史未决记录续办、唯一键冲突后库存回滚、Redis 确认代次与 Broker 重投。测试入口也校验了 Maven 连续运行后清除临时注入的速率变量，后续 Spring 进程可以使用配置中的默认值。[分套件结果](results/queued-claim-cold-worker.json)

在项目根目录运行以下命令，可复现首轮和同进程热轮的逐秒对照。加上 `-InitialPollBackoff` 可单独开启首次状态查询退避。

```powershell
.\scripts\measure-queue-capacity.ps1 -Cases adaptive-2x80 -Rounds 2 -Scenarios mixed -WorkerDiagnostics
```

每次重新执行脚本都会重新启动测试环境。每个进程先按 40 人/秒预热 200 笔；首轮指随后第一次运行完整混合负载。报告的 `workerTimeline` 以正式轮次开始为第 0 秒，第 20–29 秒有热门请求到达。每行同时记录计划到达、实际受理回执、回执 P95、状态 GET 和新决定提交数。Worker 耗时按提交返回时间分桶，合并两台实例的原始样本再取 P95，单位为微秒。采样按 MySQL 的活动和用户逐笔校验。连接池的活跃数与等待数取各实例借连接**之前**的最大观测值。事务体从 Spring 开启事务之后计到提交前，提交耗时包含 Spring 提交回调，分项 P95 分别计算。

</details>

<a id="queue-capacity"></a>

<details>
<summary>真实轮询下的五组 Worker 容量对照</summary>

## 带真实轮询的 Worker 容量对照

容量脚本为固定间隔组设置 `voucherflow.messaging.status-poll-optimization=false`。如需核对双实例部署，按[分进程步骤](../docs/operations.md#将抢券消费与-http-分进程)准备 `$stack`，设置 `VF_WORKER_DB_CONNECTIONS=3`，用 `docker compose @stack up -d --no-build --scale claim-worker=2 app claim-worker` 启动。API 连接上限为 16，全局预算按每秒 80 笔、40 秒估算。首轮与后续轮次分开核对。

2026-12-07 在同一台 Docker 主机运行五组混合负载，每组三轮，每轮 2,000 位热门活动顾客按服务端的 `Retry-After` 查询本人票据。每次 GET 都先向 MySQL 查询当前结果。固定策略每秒查询，动态策略只对尚未形成决定且凭据有效的申请，按 Redis 队列位置和每秒 80 条的估算速率提示 1–5 秒。三轮 P95 分别计算后取中位数。所有配置依次执行，每组使用独立的数据库和 Broker，组内复用已预热的进程。[逐轮结果、连接池和锁等待采样](results/queued-claim-worker-capacity.json)

| 消费配置 | 轮询 | 每轮状态 GET 中位数 | 入队 P95 | 请求至提交 P95 | 请求至用户查到券 P95 | 核销 P95 | 同时通过混合验收和两项 5 秒目标 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 × 80/s | 固定 | 16,304 | 330 ms | 16.203 s | 16.691 s | 59 ms | 0/3 |
| 1 × 80/s | 动态 | 7,545 | 44 ms | 15.382 s | 16.122 s | 35 ms | 0/3 |
| 2 × 40/s | 动态 | 7,724 | 83 ms | 16.414 s | 17.187 s | 75 ms | 0/3 |
| 2 × 60/s | 动态 | 5,541 | 87 ms | 9.559 s | 11.068 s | 76 ms | 0/3 |
| 2 × 80/s | 动态 | 3,529 | 53 ms | 4.312 s | 6.060 s | 41 ms | 2/3 |

表中每组的 API 连接上限为 16，所有领券 Worker 合计 6 个连接。总积压上限固定为 3,200。两项新增目标分别检查每轮的足额出券提交 P95 和停压至全部决定提交的时间是否都 ≤ 5 秒。原混合验收还核对每个计划请求的结果、订单、库存、券、核销回执、用户观察到的终态及各接口的延迟要求。15 轮的 30,000 笔热门申请均实际受理、提交并由本人查到终态。

加上后文的连接池、预热和售罄复测，原始报告的 `groups` 共 24 轮，受理的 45,000 笔申请对应 42,300 张券和 2,700 个售罄决定，用户查到的终态逐笔一致。下文单列的售罄预检和脚本冒烟另计。单元与 Redis、Broker 回归合计通过 78 项，其中跨活动用例验证了 A 活动因超龄返回 429 时，B 活动仍能完成领券和核销。[分组数据与回归清单](results/queued-claim-worker-capacity.json)

在 2 × 80/s 的首轮，中间 80% 的决定实际每秒提交 114.7 笔，出券 P95 为 9.082 秒。后两轮为每秒 150、153 笔，出券 P95 为 4.312、3.641 秒。三轮 API 连接池逐秒采样均未见借连接等待者。每组的四个消费线程是**每实例**配置，双实例共八个线程。锁等待计数来自整个隔离 MySQL，JFR 的慢提交套接字采样仅覆盖 API。顾客查到券还受轮询间隔影响，按用户可见时刻单列验收。

从项目根目录运行 `.\scripts\measure-queue-capacity.ps1` 可复现五组对照。脚本使用项目内 Maven 缓存并逐档写入 `.local/perf/queued-capacity-*/`，各轮报告保留未发送、拒绝、失败与未观察到终态的数量。单组测量可传 `-Cases adaptive-2x80`。业务数据一致但延迟超限时，脚本保留结果并报告达标轮数。

补充实验保持 2 × 80/s，将每个 Worker 的连接从 3 个增加到 4 个。三轮出券 P95 为 8.828、4.229、4.427 秒，仍有一轮超过 5 秒，核销 P95 为 89、40、41 毫秒。随后连续三轮每轮 1,000 人抢 100 张券，顾客均查到 100 张券和 900 个售罄决定，入队 P95 为 35、35、36 毫秒。可用 `.\scripts\measure-queue-capacity.ps1 -Cases adaptive-2x80 -WorkerConnections 8 -Scenarios mixed,soldout` 复测。此前一次与其他功能验证重叠的售罄预检，入队 P95 为 768 毫秒，数据核对正确，严格延迟断言失败；该轮在原始报告中单列。

另一次复测使用原来的 6 个消费连接和同一个 Worker 发布包，以 120 人/秒在独立活动预热 1,200 单，12.965 秒后确认全部出券且队列排空。随后混合三轮出券 P95 为 12.198、3.666、5.882 秒。首轮入队 P95 为 689 毫秒，API 连接池采样最多有 4 个等待者，观测到最长约 243 毫秒的 MySQL 提交套接字等待。仅增加预热量仍未稳定达到 5 秒。复测参数为 `-Cases adaptive-2x80 -WarmupCount 1200 -WarmupRate 120`。

另从项目根目录直接运行交付脚本，采用 6 个消费连接，在默认预热后立即开始售罄场景。1,000 个计划请求中，133 个因压测客户端达到在途上限未发出。867 个已受理用户均查到终态，其中 100 张券、767 个售罄结果；成功入队 P95 为 1,798 毫秒。脚本报告场景达标 0/1。该轮与在三轮混合流量后执行的售罄场景分开记录。

</details>

<a id="shared-consumer-pacing"></a>

<details>
<summary>每秒 80 条的消费调度</summary>

## 固定 80 条/秒时，热门券要等多久

2026-12-07 在本机隔离环境用相同的发压程序对照了两种消费调度。每组先跑三轮纯突发，再跑三轮门店混合负载。热门请求均为每秒 200 人、持续 10 秒、库存 2,000 张；两组使用同样的 4 条消费线程、每批最多 8 条、消费连接池 6、API 连接池 16，全局积压预算均为 80 × 40 秒。两个 Worker 发布包中只有 `RocketMqRuntime.class` 的应用内容不同。表中每个数是一轮从顾客计划到达到数据库提交返回的 P95，最后一列比较三轮 P95 的中位数。[逐轮报告与提交样本](results/queued-claim-shared-pacing.json)

| 场景 | 按线程分别限速，三轮出券 P95 | 全实例共享时隙，三轮出券 P95 | 中位数变化 |
| --- | --- | --- | --- |
| 纯热门突发 | 20.559 / 21.507 / 16.123 秒 | 15.625 / 15.593 / 15.084 秒 | 20.559 → 15.593 秒，缩短 24.2% |
| 同时有普通领取、查券、核销及供应商履约 | 17.276 / 20.846 / 19.955 秒 | 15.704 / 14.694 / 14.896 秒 | 19.955 → 14.896 秒，缩短 25.4% |

原实现给每条线程约 50 ms 一个开始办理的机会。某条线程正在等待拉取、事务或消息确认时，其他线程仍受各自的间隔约束。当前实现让已拉到消息的线程共享约 12.5 ms 一个的时隙，只在分配时隙时串行，后续事务仍可并发。比较每轮第 200 至第 1,800 次提交的实际速度，原六轮为 64.9–76.8 笔/秒，优化后为 79.6–80.1 笔/秒。若实际放行比计划晚两个时隙及以上，调度器会从恢复时刻重新计时，避免集中补发。[消费循环](../src/main/java/com/example/voucherflow/infrastructure/RocketMqRuntime.java)

两组共 12 轮，24,000 个热门请求全部受理并拿到券。混合场景每轮核对 600 笔首次核销，核销 P95 从 45 / 40 / 38 ms 变为 37 / 37 / 37 ms。优化后三轮普通领取 P95 为 48 / 50 / 48 ms，查券均为 22 ms，供应商请求至出券为 558 / 550 / 556 ms。各轮均通过原有验收。这是单机、单消费实例、足额库存下的结果。开抢前就选定 `QUEUED` 的活动可以直接使用这项改动；流量触发的普通活动模式切换有单独的对照实验。[自动切换对照](results/auto-queue-value.json)

同一版还复测了售罄和消息重投。1,000 人抢 100 张券，100 人成功、900 人得到可查询的售罄决定，100 位成功用户的出券 P95 为 0.869 秒，停压后 7.624 秒全部办理完毕。Broker 回归覆盖提交后重投、消费者重启和 Broker 故障期间普通直领。[售罄轮逐项结果](results/queued-claim-shared-pacing.json) · [Broker 回归用例](../src/test/java/com/example/voucherflow/infrastructure/QueuedClaimBrokerCheck.java)

</details>

<a id="current-run"></a>

<details>
<summary>令牌桶、固定窗口与本地订单写入对照</summary>

## 历史基线：热门入口使用令牌桶的九轮压测

压测按 `burst → soldout → mixed` 顺序各跑三轮，使用 Redis 会话和独立消费 JVM。普通活动按固定窗口限流，热门活动的令牌桶容量为 1,000，每秒补充 1,000 个令牌。热门请求通过活动限流后，再预约全局积压名额。应用启动时读入预约所用的 Lua 脚本。首次发送获得 Broker 确认后，API 返回 `202` 和领取凭据。[入口配置与压测代码](../src/test/java/com/example/voucherflow/QueuedClaimLoadCheck.java) · [积压预算](../src/main/java/com/example/voucherflow/queue/ClaimQueueBudget.java) · [入队回执](../src/main/java/com/example/voucherflow/queue/ClaimQueueGateway.java)

**九轮数据一致性检查全部通过，六轮达到完整验收目标。** 纯热门突发三轮入队 P95 为 141、65、45 ms，请求至出券 P95 为 26.853、23.979、26.655 秒。售罄三轮入队 P95 为 31、36、30 ms，每轮均产生 100 张券和 900 个可查询的售罄结果。[九轮原始结果](results/queued-claim-token-bucket.json)

| 混合轮次 | 普通领券响应 | 查券响应 | 核销响应 | 供应商请求至出券 | 热门入队回执 | 热门请求至出券 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 第一轮 | 51 ms | 22 ms | 38 ms | 574 ms | 575 ms | 22.563 秒 |
| 第二轮 | 52 ms | 21 ms | 36 ms | 562 ms | 397 ms | 22.553 秒 |
| 第三轮 | 1,091 ms | 687 ms | 898 ms | 1,880 ms | 577 ms | 31.765 秒 |

三轮混合负载的热门入队 P95 均超过 200 ms。第一轮有 30 个请求因压测客户端达到在途上限而未发送，其中热门 23 个、普通 4 个、查券 2 个、核销 1 个。第二、三轮各 5,720 个计划请求全部成功。第三轮普通领券、查券和核销也超过各自目标，热门窗口结束后 32.264 秒排空。

<a id="tail-diagnosis"></a>

### 混合负载的长尾诊断

独立诊断沿用相同负载顺序，在 API JVM 开启 JFR，并每秒采样连接池和 MySQL。混合第二轮的热门突发期间，一个采样窗口内普通领券、查券、核销的 P95 分别为 1,044、685、985 ms。紧接着的采样显示，API 的 16 个数据库连接全部占用，另有 5 个线程在等连接。

该轮录得单次 MySQL 提交最长约 1,002 ms，获取连接最长约 712 ms，热门请求等待 RocketMQ 发送确认最长约 514 ms。混合第三轮普通领券和热门入队的整轮 P95 分别为 46、34 ms。[逐秒样本与 JFR 等待记录](results/queued-claim-mixed-diagnosis.json) · [运行手册](../docs/operations.md#mixed-latency)

<a id="consumer-rate-comparison"></a>

## 本地订单一次写入与消费者调速实验

普通直领和热门消费者共用本地发券事务。本地订单一次插入 `FULFILLED`、版本 1 和完成时间，随库存流水、券和通知一起提交。供应商订单以 `PENDING` 提交，由后续回执推进终态。对每轮 1,800 笔普通本地首领和 2,000 笔热门本地首领，全部发券时合计省去 3,800 条订单更新。[订单 SQL](../src/main/resources/mapper/issuance/OrderMapper.xml) · [终态处理](../src/main/java/com/example/voucherflow/fulfillment/FulfillmentFinalizer.java)

单独运行 `mixed` 三轮。旧事务和新事务均使用 4 条消费线程、API 连接池 16、消费连接池 6 和相同的观测配置。用 `-Dvf.load.workerRate=65` 或 `80` 显式设置每实例消费速率，用 `-Dvf.load.apiDiagnostics=true` 记录 API 连接池与 MySQL 提交期间超出 10 ms 的套接字读取。三组实验使用相同的活动令牌桶，全局积压预算均按当时的 65 条/秒 × 40 秒计算，上限为 2,600 条申请。

每轮的 `apiStageTimingsMs` 分别记录热门准入、积压预约、Broker 确认和 Redis 确认登记的样本数、P95 和 P99。出券对照使用 `requestToVoucherCommittedP95Ms`，从计划到达计到消费线程收到数据库事务提交成功的返回，按活动和用户逐笔匹配。`requestToVoucherP95Ms` 仍按订单行的 `completed_at` 计算。一次写入使这个字段的赋值提前，所以两种口径分别报告。压测单独开启提交日志，常规运行默认关闭。

| 混合场景（每组 3 轮） | 热门入队 P95（ms） | 普通领取 P95（ms） | 热门请求至提交返回 P95（s） | 停压至最后提交返回（s） |
| --- | --- | --- | --- | --- |
| 旧事务，65 条/秒 | 55 / 35 / 38 | 65 / 49 / 55 | 21.078 / 20.894 / 20.628 | 21.666 / 21.389 / 21.367 |
| 一次写入，65 条/秒 | 43 / 32 / 35 | 48 / 39 / 44 | 26.386 / 26.676 / 25.028 | 27.141 / 27.344 / 25.744 |
| 一次写入，80 条/秒 | 48 / 44 / 44 | 59 / 45 / 47 | 16.107 / 15.754 / 15.308 | 16.035 / 15.858 / 15.711 |

九轮各计划 5,720 个请求，均发出并成功，通过门店业务与账券核对。新事务 65 条/秒组三轮从第 200 到第 1,800 次提交的实际吞吐为 53.7–56.6 条/秒，旧事务对应约 64 条/秒。单独合并 SQL 未观察到热门出券提速。新事务 80 条/秒组对应约 78 条/秒，三轮全部达到新增的 20 秒出券 P95 目标。分组顺序固定，本次各轮的热门入队 P95 均低于 200 ms，历史入队长尾仍需在复现时单独分析。[逐轮结果、提交校验与诊断](results/queued-claim-first-optimization.json)

80 条/秒组的混合轮中，Broker 确认 P95 为 8.4–11.2 ms，Redis 准入为 6.4–7.2 ms，容量预约和确认登记均低于 4 ms。API 连接池逐秒采样均未观察到借连接等待者。补测一轮纯热门突发时，2,000 张券全部发出，请求至提交返回 P95 为 20.307 秒，入队 P95 为 37 ms。售罄轮 1,000 人抢 100 张券，100 张券和 900 个售罄决定全部核对成功。

## 热门入口使用固定窗口的基线

基线机器为 i7-14650HX，Docker 配额为 24 vCPU、约 15.5 GiB。API 使用 Redis 会话，单活动入口为每秒 1,000 次的固定窗口，独立消费实例的目标处理速率为每秒 65 条。九轮中八轮达到全部门槛。15,000 次热门领取全部受理并得到终态，三个场景均通过库存、券与回执核对。[基线逐轮数据](results/queued-claim.json)

| 场景 | 每轮结果 | 分轮延迟 |
| --- | --- | --- |
| 热门突发 | 2,000 人全部受理并出券 | 入队 P95 依次为 **636、82、63 ms**。请求至出券 P95 为 26.58–28.54 秒，停压后 27.22–29.00 秒排空 |
| 限量售罄 | 1,000 人全部受理，100 张券、900 个可查询的售罄结果 | 入队 P95 为 40–48 ms，停压后 13.55–13.78 秒处理完毕 |
| 门店混合 | 2,000 张热门券、1,800 张普通券、1,200 次查券、600 次核销、120 张供应商券 | 普通领取 P95 为 44–88 ms，查券均为 21 ms，核销为 31–68 ms，供应商请求至出券为 547–567 ms。热门领取入队为 48–113 ms |

纯热门突发首轮的入队 P95 超过 200 ms，严格模式判定该轮失败。三轮发压调度 P95 均为 15 ms，应用发送消息至 Broker 回执的平均时间分别为 4.73、3.88、3.47 ms。从开始发压到最后出券，三轮平均吞吐为 51.28–53.74 张/秒。

同机测试中，API 与消费者同进程并使用 JDBC 会话时，5/9 轮达标。拆分消费进程后，JDBC 会话达到 8/9 轮，超出门槛的混合轮出现 API 连接池耗尽。加入消费限速后、引入预约代次校验前的版本达到 9/9 轮，其中混合第三轮独立复测。

## 令牌桶功能回归

短时 `mixed` 回归同时发起普通直领和热门排队申请。混合流量持续 2 秒，其中 1 秒叠加 20 次热门申请。60 次普通直领成功，20 笔热门申请全部受理并出券，数据一致性检查通过。

</details>

<details>
<summary>复现早期 Broker 负载与解读报告字段</summary>

## 复现

在项目根目录用 PowerShell 运行。以下是 `QueuedClaimLoadCheck` 的 Broker 对照，未覆盖参数时消费目标和全局积压估算均为每秒 80 条。三个场景各跑三轮，每轮使用不同活动。`start.cmd` 的 Broker 积压预算另按每秒 500 条和 7 秒计算。

```powershell
. ./scripts/lib/project-runtime.ps1
Invoke-ProjectMaven -MavenArguments @('-DskipTests','clean','package')
Invoke-ProjectMaven -MavenArguments @('-Dtest=QueuedClaimLoadCheck','-Dvf.load.workerJar=target/voucherflow.jar','-Dvf.load.strict=true','surefire:test')
```

要复测当前代码在历史 2,600 条积压上限下的混合负载，沿用上一步的 JAR。以下命令为 API 指定预算估算速率 65 条/秒，为独立消费进程指定目标 80 条/秒，并单独保存报告。将 `vf.load.workerRate` 改为 65 可对照同一实现的消费速率；旧事务组的数据见[原始对照记录](results/queued-claim-first-optimization.json)。

```powershell
Invoke-ProjectMaven -Environment @{ VF_CLAIM_SERVICE_RATE = '65' } -MavenArguments @(
    '-Dtest=QueuedClaimLoadCheck', '-Dvf.load.workerJar=target/voucherflow.jar',
    '-Dvf.load.scenarios=mixed', '-Dvf.load.rounds=3', '-Dvf.load.workerRate=80',
    '-Dvf.load.apiDiagnostics=true', '-Dvf.load.output=target/mixed-worker80-budget65.json',
    'surefire:test'
)
```

缩短联调使用以下参数。计划用户数随到达率和窗口一起缩放，混合场景的突发提前到能容纳整个突发窗口的时刻。

```powershell
Invoke-ProjectMaven -MavenArguments @('test-compile','-Dtest=QueuedClaimLoadCheck','-Dvf.load.scenarios=burst,soldout,mixed','-Dvf.load.rounds=1','-Dvf.load.burstRate=20','-Dvf.load.burstSeconds=1','-Dvf.load.mixedSeconds=2','surefire:test')
```

报告逐轮写入 `target/queued-claim-load.json`，可用 `-Dvf.load.output` 指定项目内的独立路径。账号和 CSRF 会话在计时前准备；查券与核销使用独立活动中的预置有效券，包括真实门店、券码和店员。到达速率保持固定，同时在途默认最多 256 个，超过时记为 `NOT_SENT`。这组 Broker 压测对排队活动使用容量 1,000、每秒补充 1,000 个令牌的桶，直领活动使用默认的固定窗口额度。

- 正式窗口前用独立活动按 40 请求/秒发出最多 200 个领取，等到全部出券。省略 `vf.load.workerJar` 即在 API 进程运行消费者。分进程默认使用 Redis 会话，加 `-Dvf.load.sessionStore=jdbc` 可复测 JDBC 会话。
- 各接口 `successfulP95Ms` 从计划到达时刻计到成功 HTTP 响应。`dispatchP95Ms` 为计划到达到发压线程开始执行的时间。`meanBrokerAckMs` 单列应用发消息到 Broker 返回的平均耗时。失败响应、拒绝与未发送分别统计。
- 热门入队 P95 取成功收到入队回执的请求，从计划到达计到 HTTP 响应。`requestToVoucherP95Ms` 取实际获得热门券的请求，从各自计划到达计到数据库订单的 `completed_at`；售罄轮只有拿到券的 100 人进入该指标。每项 P95 都在本轮内排序后取第 ⌈0.95 × 样本数⌉ 项。
- `issued` 由领取决定、订单和券的关联查询得到。`issuedPerSecondIncludingDrain` 使用从首个计划到达到最后决定的总时长。`drainMs` 从热门到达窗口结束计到最后一个落库决定。
- `peakAcceptedPerSecond` 为按本轮开始时刻对齐的一秒内最多确认数。`peakTrackedPending` 和 `maxObservedOldestAgeMs` 每 250 ms 采样一次 Redis 中已确认、待消费反馈的领取集合。
- 每张已确认收据在收尾时经本人会话与数据库核对。开启 `vf.load.poll=true` 还会在顾客收到回执后按提示发起查询。`livePolling.requests` 只统计这一阶段的 GET，`planToVisibleVoucherP95Ms` 从计划到达计至顾客读到已发券终态。
- `committedDecisionSamples` 同时包含成功和售罄。`committedDrainMs` 从热门到达窗口结束计至最后一个决定提交返回。`consistent` 检查业务数据一致性，`targetMet` 另检查各接口延迟、样本完整性与排空目标。历史调度对照单列 20 秒出券目标。容量对照分别报告 `voucherCommittedP95Within5s` 和 `allDecisionsDrainedWithin5s`，两者均通过且 `targetMet` 为真才计入上表最后一列。[容量对照](#queue-capacity)
- 直接运行 Maven 测量时，`-Dvf.load.strict=true` 会在逐轮结果保存后为未通过 `targetMet` 的轮次报错。容量脚本逐组打印达标轮数，读报告时可同时看到业务核对结果和时延未达标的场景。

</details>
