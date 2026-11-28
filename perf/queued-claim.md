# 热门抢券与门店混合压测

`QueuedClaimLoadCheck` 启动独立 MySQL、Redis 和 RocketMQ。可用单进程或单独的领取消费 JVM。分进程时 API 使用 16 个数据库连接，消费端使用 6 个连接和 4 条消费线程。部署默认把每个消费者实例的处理速率限制在 65 条/秒，API 的受理速度单独计量。供应商流量经过真实 HTTP、订单 Worker 和回执处理，远端使用按请求号去重的内存服务。[双库供应商实验](supplier-load.md)

| 场景 | 每轮流量 | 验收目标 |
| --- | --- | --- |
| `burst` | 200 个独立用户/秒，10 秒，一场 2,000 张券 | 全量受理，入队 P95 ≤ 200 ms。停止发压后 40 秒内全部出券 |
| `soldout` | 同一到达率，1,000 人抢 100 张 | 100 张唯一券、100 对预留/确认流水，其余 900 个领取结果为售罄 |
| `mixed` | 连续 60 秒，每秒 30 次普通首领、20 次本人查券、10 次同店核销、2 次供应商首领。第 20 秒叠加完整热门突发 | 普通领券 P95 ≤ 500 ms、查券 ≤ 200 ms、核销 ≤ 300 ms、供应商请求至出券 ≤ 2 秒。查券核对券号，核销核对首次回执，每笔供应商券号与远端凭证吻合 |

## 2026-11-28 实测

本机为 i7-14650HX，Docker 配额为 24 vCPU、约 15.5 GiB。API 使用 Redis 会话，独立消费实例的目标处理速率为每秒 65 条。最终构建按顺序执行九轮，八轮达到全部门槛。15,000 次热门领取全部受理并得到终态，三个场景均通过库存、券与回执核对。[最终构建、逐轮数据与历史对照](results/queued-claim.json)

| 场景 | 每轮结果 | 分轮延迟 |
| --- | --- | --- |
| 热门突发 | 2,000 人全部受理并出券 | 入队 P95 依次为 **636、82、63 ms**。请求至出券 P95 为 26.58–28.54 秒，停压后 27.22–29.00 秒排空 |
| 限量售罄 | 1,000 人全部受理，100 张券、900 个可查询的售罄结果 | 入队 P95 为 40–48 ms，停压后 13.55–13.78 秒处理完毕 |
| 门店混合 | 2,000 张热门券、1,800 张普通券、1,200 次查券、600 次核销、120 张供应商券 | 普通领取 P95 为 44–88 ms，查券均为 21 ms，核销为 31–68 ms，供应商请求至出券为 547–567 ms。热门领取入队为 48–113 ms |

首次突发超过入队 P95 ≤ 200 ms 的目标，因此严格模式返回失败。三轮发压线程的调度 P95 均为 15 ms，应用发消息至 Broker 回执的平均时间分别为 4.73、3.88、3.47 ms。现有分段数据不能确定首轮延迟的原因。三轮从开始发压至最后出券的平均吞吐为 51.28–53.74 张/秒。

同机对照中，API 与消费者同进程并使用 JDBC 会话时通过 5/9 轮。拆分消费进程后，JDBC 会话通过 8/9 轮，未通过的混合轮出现 API 数据库连接池耗尽。开启消费限速且尚未加入预约代次校验的版本通过 9/9 轮，其中第三轮混合负载独立复测。原始数据保留各版本的失败响应、未发送数、逐轮 P95 和验证结果。

## 复现

在项目根目录用 PowerShell 运行。每组缺省三轮，每轮使用不同活动。单独运行某组可将 `vf.load.scenarios` 设为对应名称。

```powershell
. ./scripts/project-runtime.ps1
Invoke-ProjectMaven -MavenArguments @('-DskipTests','clean','package')
Invoke-ProjectMaven -MavenArguments @('-Dtest=QueuedClaimLoadCheck','-Dvf.load.workerJar=target/voucherflow.jar','-Dvf.load.strict=true','surefire:test')
```

缩短联调使用以下参数。计划用户数随到达率和窗口一起缩放，混合场景的突发提前到能容纳整个突发窗口的时刻。

```powershell
Invoke-ProjectMaven -MavenArguments @('test-compile','-Dtest=QueuedClaimLoadCheck','-Dvf.load.scenarios=burst,soldout,mixed','-Dvf.load.rounds=1','-Dvf.load.burstRate=20','-Dvf.load.burstSeconds=1','-Dvf.load.mixedSeconds=2','surefire:test')
```

报告逐轮写入 `target/queued-claim-load.json`，可用 `-Dvf.load.output` 指定项目内的独立路径。账号和 CSRF 会话在计时前准备；查券与核销使用独立活动中的预置有效券，包括真实门店、券码和店员。到达速率保持固定，同时在途默认最多 256 个，超过时记为 `NOT_SENT`。测量环境启用 Redis 限流，将单活动额度设为 1,000/秒，以观察 200/秒下应用与 Broker 的处理能力。生产额度按业务活动设置。

- 正式窗口前用独立活动按 40 请求/秒发出最多 200 个领取，等到全部出券。省略 `vf.load.workerJar` 即在 API 进程运行消费者。分进程默认使用 Redis 会话，加 `-Dvf.load.sessionStore=jdbc` 可复测 JDBC 会话。
- 各接口 `successfulP95Ms` 从计划到达时刻计到成功 HTTP 响应。`dispatchP95Ms` 为计划到达到发压线程开始执行的时间。`meanBrokerAckMs` 单列应用发消息到 Broker 返回的平均耗时。失败响应、拒绝与未发送分别统计。
- `issued` 由领取决定、订单和券的关联查询得到。`issuedPerSecondIncludingDrain` 使用从首个计划到达到最后决定的总时长。`drainMs` 从热门到达窗口结束计到最后一个落库决定。
- `peakAcceptedPerSecond` 为按本轮开始时刻对齐的一秒内最多确认数。`peakTrackedPending` 和 `maxObservedOldestAgeMs` 每 250 ms 采样一次 Redis 中已确认、待消费反馈的领取集合。
- 每一张已确认收据在收尾时经本人会话查询并与数据库核对。报告保留限流数、未决数和校验差异。`consistent` 检查库存、订单、流水、券与核销回执；`targetMet` 还要求达到各场景的数量、延迟和排空目标。`vf.load.strict=true` 使任一轮未达标在报告保存后导致测试失败。
