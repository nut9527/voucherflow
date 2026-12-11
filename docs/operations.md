# 运行手册

## 启停与环境

`start.cmd` 自动初始化 `.env`、打包主应用和供应商模拟器，再启动完整容器链路。再次运行会应用代码变更，保留已有凭证、数据库和消息存储。`stop.cmd` 停止项目容器，保留数据。

启停入口共用 `scripts/launch.cmd` 和 `scripts/app.ps1`，使用 Windows 自带的 PowerShell 5.1；演示、测试与运维脚本使用 PowerShell 7。

入口仅对子进程设置 `ExecutionPolicy Bypass`，不修改全局策略。双击执行后会等待按键；自动化调用设置进程环境变量 `VF_NO_PAUSE=1` 可跳过等待。组织组策略强制签名时仍需使用认可的签名脚本。

常规启动启用直接领取、Broker 排队与供应商履约。SQL 持久待办和有界等待由对应进程单独启用。`start.cmd -Faults` 额外开放故障演示接口，重新运行 `start.cmd` 可关闭。启动前释放宿主机的 `8080`、`8090` 端口。

```powershell
docker compose --env-file .env -f compose.yaml -f deploy/compose.container.yaml --profile linux logs -f --tail 100 app supplier
```

| 配置 | 用途 |
| --- | --- |
| `VF_DB_*`、`VF_SUPPLIER_DB_*` | 主库与供应商独立数据库 |
| `VF_REDIS_HOST/PORT` | 缓存与限流 |
| `VF_CACHE_ENABLED`、`VF_RATE_LIMIT_ENABLED` | 缓存和入口保护开关 |
| `VF_CLAIM_CAMPAIGN_LIMIT` | 普通直领（DIRECT）单活动固定窗口额度，默认每秒 100 次 |
| `VF_CLAIM_QUEUED_RATE`、`VF_CLAIM_QUEUED_BURST` | 热门排队（QUEUED）每个活动使用独立令牌桶，分别设置每秒补充的令牌数和桶容量。常规部署默认 100 个/秒、容量 100 个，分进程部署默认 1,000 个/秒、容量 1,000 个 |
| `VF_MESSAGING_ENABLED`、`VF_CLAIM_CONSUMER_ENABLED` | 启用 RocketMQ 领取链路、运行本实例的 Broker 消费端。常规 Compose 启动默认开启 |
| `VF_CLAIM_TICKET_SECRET` | 启用排队领取时设置，所有实例共用至少 32 字节的签名密钥 |
| `VF_CLAIM_SERVICE_RATE`、`VF_CLAIM_QUEUE_BUDGET` | Broker 路径以可持续消费速率乘等待预算计算全局上限，默认 3,200 个发送中及已确认名额。全局占用低于 2,400 时允许借用，达到该水位后，已占用至少 1,600 个名额的活动暂停新入队，为其他活动留出空间。小预算按整数向下取整，阈值至少为 1 |
| `VF_CLAIM_CONSUMER_THREADS` | 每个消费实例的并发数，默认 4 |
| `VF_CLAIM_WORKER_BATCH_SIZE` | 同一活动的排队本地券每个事务最多处理几笔，范围 1–4，默认 1（逐笔提交）。Worker 只合并同次拉取中相邻的首次投递，按消息数取得速率额度，库存不足或领取重复时回到逐笔处理 |
| `VF_CLAIM_WORKER_BUCKET_GROUPS` | 开启后按活动和首选库存桶分组，每批最多 2 笔，每实例并行事务数受消费线程数和连接池共同约束。关闭后使用原批大小 |
| `VF_WRITE_ISOLATION_ENABLED`、`VF_REDEEM_CONNECTIONS`、`VF_DIRECT_CONCURRENCY` | 在 API 实例开启核销隔离，默认从原有连接中划出 2 个供核销事务使用。直领事务默认最多 8 个在途，超额返回 429。独立 Worker 使用自己的连接池 |
| `VF_CLAIM_STATUS_CACHE_ENABLED`、`VF_CLAIM_STATUS_DB_CONCURRENCY` | API 和 Worker 同时开启后，状态查询优先读本人领取结果缓存。临时状态有效 2 秒，终态 10 分钟。每台 API 默认允许 4 个并发回源，同一领取合并查询 |
| `VF_CLAIM_RESULT_WAIT_ENABLED`、`VF_CLAIM_RESULT_WAIT_SUBSCRIBE_ENABLED` | 默认关闭等待协议。领取入口和结果 API 启用后可签发并受理等待地址，发券 Worker 启用后在提交完成时发出唤醒信号。提供等待接口的 API 保留订阅，纯 Worker 可关闭订阅 |
| `VF_CLAIM_RESULT_VOUCHER_BATCH_SIZE` | `includeVoucher=true` 的本人券详情读取，范围 1–32，默认单笔。容器部署在实际提供结果查询的服务环境中设置 |
| `VF_LOCAL_SINGLE_LEDGER` | 开启后新创建的本地活动使用版本 2，每次发券在同一事务写入一条含实际桶号的 `LOCAL_ISSUE`。关闭后新活动使用版本 1。在途与历史数据按各自活动版本处理 |
| `VF_CLAIM_FEEDBACK_MODE`、`VF_CLAIM_FEEDBACK_CAMPAIGNS`、`VF_CLAIM_FEEDBACK_MAX_RATE` | 默认为 `observe`，用近 3 秒实际提交、最老未决等待时间和耗时超过 300 ms 的核销占比计算建议额度。设为 `enforce` 后只对填写的活动 ID（逗号分隔）执行，灰度活动共享每秒额度，单场上限为其 75%。设为 `fixed` 回到固定预算。多实例使用相同配置 |
| `VF_CLAIM_WORKER_RATE` | 每个消费实例的目标启动速率。单进程和独立消费进程默认均为 80 条/秒，默认 4 条线程共享约 12.5 ms 一个的时隙。线程拿到消息后轮流取得时隙，随后可并发办理事务。短暂迟醒可补一个时隙，长时间停顿后重新计时。各实例额度按数据库可用容量分配 |
| `VF_MQ_ENDPOINTS` | RocketMQ gRPC Proxy 地址 |
| `VF_SUPPLIER_ENABLED`、`VF_SUPPLIER_URL` | 供应商履约开关与地址 |
| `VF_SUPPLIER_API_TOKEN`、`VF_SUPPLIER_CALLBACK_SECRET` | 请求凭证与回调签名密钥 |
| `VF_RECONCILIATION_BATCH_SIZE` | 对账批次大小，默认 200，范围 1–1000 |

两种领取方式都按固定窗口限制同一用户在同一活动的请求，默认每秒 2 次。Broker 请求通过用户与活动限流后，还要检查全局待处理量、该活动的占用份额和最老已确认申请的等待时间。SQL 待办请求通过相同的用户及活动限流，再用数据库名额约束已受理未完结的申请数。

领取进度查询默认启用动态间隔。Broker 申请处于 `QUEUED` 时，API 用 Redis 已确认集合中的排名和 `VF_CLAIM_SERVICE_RATE` 估算下次查询时间，并按领取编号分散同批请求。队首、查不到排名或读取排名失败时提示 1 秒。SQL 待办使用 1 秒轮询提示，有界等待接入见查询协议。复现固定间隔对照时，容量脚本为 API 设置 Spring 属性 `voucherflow.messaging.status-poll-optimization=false`。[轮询实现](../src/main/java/com/example/voucherflow/queue/ClaimPollDelay.java) · [查询协议](api.md#领取与查询)

例如，将 `VF_CLAIM_QUEUED_RATE=80`、`VF_CLAIM_QUEUED_BURST=200` 写入项目的 `.env` 并重新创建 API 容器后，每个排队活动的满桶可供 200 次请求取用，用掉的令牌按每秒 80 个补回。直领活动继续使用 `VF_CLAIM_CAMPAIGN_LIMIT`。从旧配置升级时，如曾专门为热门流量调高该变量，将热门额度分别填入速率和容量，并为直领设置所需的固定窗口额度。

容器配置位于 `deploy/compose.container.yaml`，通过环境变量启用完整能力。主应用访问容器内 MySQL、Redis、Broker 和供应商，回调访问 `app:8080`。宿主机调试时使用 `deploy/rocketmq/broker.conf`；容器路由使用 `broker-container.conf`，不能混用。`local` profile 允许 HTTP Cookie，生产使用 HTTPS 与密钥注入。

### 将抢券消费与 HTTP 分进程

先用 `start.cmd` 完成建库、镜像构建和主题初始化。在项目根目录执行以下 PowerShell 命令，API 承接普通业务和入队请求，领取消费者独立运行。默认 API 连接池为 16，消费实例为 6。扩容时将各实例的连接数和领取速率相加，结合门店业务占用核算数据库预算。

常规部署用 JDBC 保存会话。分进程配置使用 `VF_SESSION_STORE=redis`，登录与 CSRF 会话保存在 Redis 的 `vf:session` 命名空间，排队入口的身份校验不占用业务库连接。该部署下所有需登录的操作依赖 Redis 可用性。切换时统一更新所有 HTTP 实例，顾客和店员需重新登录。已有订单、券和核销回执继续按原用户查询。[Spring Session Redis 配置](https://docs.spring.io/spring-session/reference/configuration/redis.html)

```powershell
$stack = @('-p','voucherflow-local','--profile','linux','-f','compose.yaml','-f','deploy/compose.container.yaml','-f','deploy/compose.claim-workers.yaml')
docker compose @stack up -d --no-build app claim-worker
docker compose @stack ps
```

启用最多 4 笔合并提交时，将项目 `.env` 中的 `VF_CLAIM_WORKER_BATCH_SIZE` 设为 `4`，并用上面的 Compose 配置重新创建消费实例。例如双实例部署执行 `docker compose @stack up -d --no-deps --no-build --scale claim-worker=2 claim-worker`。切回逐笔模式时改为 `1`，再执行同一命令。比较两种模式时，容量脚本可用 `-ConnectionAttribution` 记录各业务借连接的等待和占用时间。[小批发券与连接诊断](../perf/queued-claim.md#local-batch)

退出这套部署时执行 `docker compose @stack down`。

要使用门店混合负载的优化配置，在上述 `$stack` 后追加 `-f deploy/compose.claim-optimized.yaml`。它启用双 Worker、同桶最多两笔、API 核销预留、状态缓存和新建本地活动的单流水。先将本次代码构建到 API 镜像，Worker 共用该镜像。

```powershell
$stack += @('-f','deploy/compose.claim-optimized.yaml')
docker compose @stack build app
docker compose @stack up -d app claim-worker
docker compose @stack ps
```

动态准入默认观察。核对 `vf.claim.feedback.recommended.rate` 后，在项目 `.env` 填入 `VF_CLAIM_FEEDBACK_MODE=enforce` 和 `VF_CLAIM_FEEDBACK_CAMPAIGNS=活动ID列表`，重新创建 API 和 Worker。按需关闭对应开关即可回退。已创建的版本 2 活动仍需要支持 V15 的应用与 Worker 办理和对账。[本机验收数据](../perf/queued-claim.md#store-concurrency)

本机混合压测的双实例候选配置为每个 Worker 每秒 80 笔、3 个数据库连接。沿用上面的分进程 Compose 配置，将 `VF_WORKER_DB_CONNECTIONS` 设为 `3`，用 `docker compose @stack up -d --no-build --scale claim-worker=2 app claim-worker` 启动。API 连接上限为 16，全局预算仍按 80 笔/秒 × 40 秒估算。标准预热下三轮出券 P95 为 9.082、4.312、3.641 秒，门店核销 P95 为 84、41、38 毫秒。新实例首轮与后续轮次应分别验收。[容量对照](../perf/queued-claim.md#带真实轮询的-worker-容量对照)

要单独验证首次状态查询的退避，可给 API 设置 `VF_CLAIM_INITIAL_POLL_BACKOFF=true`。默认关闭时，排队受理回执提示 1 秒后查询；启用后，根据刚确认的队列位置提示 1–3 秒。两种情况下，后续未决 GET 均可按 1–5 秒动态提示。用同一发布包分别运行容量脚本，第二次加 `-InitialPollBackoff`，比较状态 GET 总数、顾客看到券的 P95 和门店核销 P95。[首轮逐秒测量](../perf/queued-claim.md#cold-worker)

### 库存单元引擎试运行

在隔离环境完成 Flyway 迁移，库存单元池由 V16 创建。试运行 Broker 路径时，将 `deploy/compose.claim-unit-pool.yaml` 叠加在 `deploy/compose.claim-workers.yaml` 之后。Broker 启动后用相同的 Compose 文件和项目名运行 `scripts/mq-bootstrap.ps1 -UnitPool`，初始化 `vf_claim_unit_requests` 和 `vf_claim_unit_workers`。`claim-hot-api` 默认监听本机 8082，`claim-unit-worker` 使用自己的数据库连接池。接入层按试运行活动 ID 将领券 POST 和领取状态 GET 转到热门 API，继续用同一 Redis 会话库和领取票据密钥。试运行时在管理 API 启用 `VF_CLAIM_UNIT_POOL_PUBLICATION_ENABLED=true`，并为排队本地活动草稿设置 `claimEngineVersion: 2`。

发布事务在每个逻辑桶准备最多 96 个单元。Worker 默认每轮间隔 250 毫秒检查低于 48 个单元的桶，按剩余配额补至 96 个。可用 Spring 配置 `voucherflow.inventory.unit-pool-low-water`、`voucherflow.inventory.unit-pool-target`、`voucherflow.inventory.unit-pool-refill-ms` 调整。观察 `vf.stock.unit.pool.shortages`、`vf.stock.unit.replenishment.time` 和 `vf.stock.unit.replenished`。需要逐笔排查时，临时将 `vf.load.claimIngress`、`vf.load.claimDelivery` 与 `vf.load.claimCommit` 设为 DEBUG，按活动号和用户号关联预约、Broker 回执、取件及提交时刻。

单元池 Worker 使用独立的 `VF_UNIT_WORKER_BATCH_SIZE`（1–32）、`VF_UNIT_WORKER_RECEIVE_BATCH_SIZE`、`VF_UNIT_WORKER_THREADS` 和 `VF_UNIT_WORKER_RATE`。只在隔离环境使用候选参数。用实得批大小、取件后等待办理、事务提交和门店核销确认候选的收益，联合验收通过后再按验证过的资源配置放量。

暂停放量时关闭 `VF_CLAIM_UNIT_POOL_PUBLICATION_ENABLED`。已发布活动继续由匹配的 Worker 办理，保留热门 API 与新消费组至已受理指令全部排空。活动已发券仍按原券号查券与核销，对账按未生成的配额、池内未发单元及已发券数核对总量。[容量验收与复现](../perf/queued-claim.md)

### SQL 持久待办试运行

先在隔离环境完成 V17 迁移，并升级领取入口、查询 API 和 Worker。V17 将既有活动保留在 `BROKER` 分发路径。SQL 入口和 SQL Worker 默认关闭。试点时，在领取入口启用 `VF_CLAIM_INBOX_PRODUCER_ENABLED=true`，在处理待办的进程启用 `VF_CLAIM_INBOX_WORKER_ENABLED=true`。入口与查询 API 共用领取票据密钥；使用 Redis 会话时也共用同一会话配置。现有 Compose 叠加文件部署的是 Broker 库存单元链路。试点容器需通过部署覆盖配置把 SQL 开关和参数传入相应服务的运行环境。

管理 API 启用库存单元引擎发布开关后，给试点草稿设置 `claimMode=QUEUED`、`fulfillmentMode=LOCAL`、`claimEngineVersion=2` 和 `claimDispatch=SQL_INBOX`。发布事务读取 `VF_CLAIM_INBOX_CAPACITY_PER_CAMPAIGN`，默认分配 512 个名额，范围 1–8192。修改配置只影响后续发布的活动。入口按 `VF_CLAIM_INBOX_ADMISSION_BATCH_SIZE`（默认 16，范围 1–16）和 `VF_CLAIM_INBOX_ADMISSION_BATCH_WINDOW_MS`（默认 5，范围 0–5 ms）准备受理批次，名额与待办提交后返回 202。SQL Worker 的并发和批大小分别由 `VF_CLAIM_INBOX_WORKER_PARALLELISM` 和 `VF_CLAIM_INBOX_WORKER_BATCH_SIZE` 配置，默认 2 和 24，均为 1–32。

暂停新受理时关闭入口的 `VF_CLAIM_INBOX_PRODUCER_ENABLED`，保持 SQL Worker 和结果查询运行。按活动核对 `claim_inbox` 的 `PENDING` 条数、`claim_inbox_slots` 的占用数和 `claim_results` 的决定，排空后核对库存、订单、券及核销。已发布活动沿用 SQL 路由。后续准备回到 Broker 时，为新活动选择 `BROKER`。当前 600/s 混合压测是原型诊断，正式多轮容量与长稳尚待完成。[试点压测结果](../perf/queued-claim.md#持久受理回执的-600s-分段对照)

## 健康与故障

`/actuator/health/liveness` 检查进程存活，`/actuator/health/readiness` 检查主库就绪。供应商探针为 `:8090/actuator/health`。探针不代表完整业务链路通过；使用 `demo-flow.ps1`、`demo-supplier.ps1` 验证领取、发放、核销及对账。

管理员通过 `/actuator/metrics` 查看指标：

| 指标 | 检查内容 |
| --- | --- |
| `voucherflow.admission.requests` | 领取入口出现 429 时查看 `outcome=rejected`。`scope=claim_user` 表示用户窗口超限，`scope=claim_campaign` 表示活动额度用尽。Broker 积压导致的拒绝另计入 `vf.claim.queue.throttled`。SQL 路径同时查看受理队列及活动可用名额 |
| `vf.claim.queue.pending`、`vf.claim.queue.oldest.pending.seconds` | Redis 已记录 Broker 确认且消费端尚未清除的唯一申请数与最长等待秒数，每 15 秒采样 |
| `vf.claim.queue.accepted`、`vf.claim.queue.throttled`、`vf.claim.queue.decision.time` | 前两项分别记录 Broker 发送确认和队列拒绝。决定时延以 Broker 指令创建或 SQL 待办受理为起点，计至 Worker 提交领取决定。首次决定也可能是售罄，Broker 重发可产生多次发送确认 |
| `vf.claim.queue.throttled.reason` | `reason=global-full` 表示全局名额已满，`campaign-share` 表示当前活动在高水位时已用完份额，`campaign-age` 表示当前活动最老的已确认申请超龄 |
| `vf.claim.queue.admission.time`、`vf.claim.queue.reserve.time` | 热门请求执行 Redis 用户与活动限流检查、向 Redis 预约全局积压名额的耗时，分别计量 |
| `vf.claim.queue.broker.ack.time`、`vf.claim.queue.confirm.time` | 发送至 Broker 返回的耗时（含发送失败或超时），以及成功确认后向 Redis 登记的耗时 |
| `vf.claim.inbox.admission.queue.depth`、`vf.claim.inbox.admission.queue.time`、`vf.claim.inbox.admission.commit.time`、`vf.claim.inbox.admission.batch.rows` | SQL 入口的队列深度、排队耗时、提交耗时及受理批大小。已持久化待办的积压以 MySQL 为准 |
| `vf.fulfillment.paused`、`vf.fulfillment.oldest.reservation.seconds` | 暂停任务与最老预留年龄 |
| `vf.reconciliation.open` | 待处理差异 |
| `vf.metrics.last.refresh.epoch.seconds` | 指标是否仍在刷新；默认每 15 秒更新 |

- Redis 故障时，详情查询可以有界回源。依赖 Redis 的登录会话和领取限流可能不可用。
- RocketMQ 故障影响 Broker 排队领取。发送超时可重试同一活动，消费者提交领取结果和业务事务后才确认消息。启动时若 Broker 或主题初始化失败，标准启动脚本以直接履约模式开放门店服务。修复 Broker 后再次运行 `start.cmd` 恢复默认排队入口。
- SQL 待办提交结果不明时，使用本人按活动查询接口或管理领取编号查询核对主库记录。发券事务回滚会保留待办和占用名额，启用 SQL Worker 的进程重新取件后继续处理。
- 供应商结果未知时保留预留，优先查单；超出幂等期限后不重新发起 ISSUE。
- 进程恢复后依靠数据库租约和游标继续任务。回执应用失败后延迟 30 秒重试。

`mq-bootstrap.ps1` 创建主题和消费组，保留既有消费位置。使用 `mqadmin consumerProgress -n namesrv:9876 -g vf_claim_workers` 查看消费组积压。

Broker 在 `127.0.0.1:5557/metrics` 提供原生消费组指标。按 `topic="vf_claim_requests"`、`consumer_group="vf_claim_workers"` 筛选 ready 和 inflight 消息数、最老未确认消息延迟，排查重投及死信。[RocketMQ 指标定义](https://rocketmq.apache.org/docs/observability/01metrics/)

<a id="mixed-latency"></a>

### 混合压测时怎样定位延迟

1. 按轮核对计划数、成功数、`NOT_SENT`、429 和发压调度延迟。`hotDelivery` 与 `hotArrivalCohorts` 分别记录整轮和每个 10 秒段的完整 202、发券提交、领取终态及本人券详情耗时。两秒见券以本人有效券详情完整收到为终点，并用计划发起和实际发送两个起点核对。对跨主机的提交、持续中段和排空指标先查看 `commitClock`、`databaseClock` 的校准结果。[测试口径与逐轮结果](../perf/queued-claim.md)
2. 若受理慢，用 `-IngressDiagnostics` 查看分段报告。Broker 关注预约、发送确认和 Redis 登记，SQL 关注 `inboxAdmissionMetrics` 及 MySQL 待办、名额和受理批大小。普通领取和查券也变慢时，对照 API 连接池逐秒占用、等待线程数以及 MySQL 提交期间的套接字读取。按逐请求的完整耗时判断分位数。[压测诊断实现](../src/test/java/com/example/voucherflow/QueuedLoadDiagnostics.java)
3. 如果提交与 Broker 确认同步变慢，再对照宿主机的磁盘写延迟。若打算调整 `VF_CLAIM_CONSUMER_THREADS`，固定输入负载、消费者目标速率及 API/消费端的连接池配置，每次只改线程数，同时核对普通接口 P95、热门出券 P95 和停压后的排空时间。

## 对账与修复

收到排队领取编号时先查 `GET /api/admin/claims/{claimId}`，取得订单编号后用 `GET /api/admin/fulfillments/{id}/timeline` 按订单查看申请、供应商尝试、回执和出券时间。批量查积压用 `GET /api/admin/fulfillments/overdue?ageSeconds=300`，可加 `campaignId` 缩小范围，按 `nextAction` 进入对账、修复预览或人工核查。[运营接口](api.md)

先核对活动本地账本，再创建持久对账任务。扫描冻结订单 ID 上界，按批记录差异；持续业务期间需要复扫，最终核对前停止新增申请并等待在途事务结束。

修复先调用 `repair-preview`，再提交 `expectedRevision`、固定 `commandId` 和原因。版本冲突需重新取证；重复命令返回原审计回执。矛盾回执与终态冲突进入 `REVIEW_ONLY`，不覆盖已有事实。

```powershell
.\scripts\verify.ps1 -Suite Repair
```

该验证使用隔离测试库，结果写入 `target/repair-demo/result.json`。本地库存按活动分桶扣减，供应商按活动限制预留量。

## 备份与恢复

```powershell
.\scripts\backup-local.ps1
.\scripts\backup-local.ps1 -Service supplier-db
.\scripts\restore-local.ps1 -Backup .local/backups/<备份文件>.sql -Database vf_restore_check
```

单库备份保存在 `.local/backups`，附带 SHA-256。`restore-local.ps1` 用临时账户将数据导入新的 `vf_restore_` 数据库并检查迁移历史。库存汇总视图按 V13 在目标库重建，查询使用调用者的权限。

成对恢复演练使用以下四步。快照会短暂停止应用、领取消费者与供应商，归档双库、Broker 存储和消费位点，同时记录 Redis 中已确认且尚未清除的领取编号与受理时间。源环境需运行应用、供应商、两个数据库及 Redis。保留票据签名密钥和快照时使用的应用镜像。

```powershell
.\scripts\snapshot-pair.ps1 -Run drill-01
.\scripts\restore-pair.ps1 -Run drill-01 -Action Prepare
.\scripts\restore-pair.ps1 -Run drill-01 -Action Start
.\scripts\restore-pair.ps1 -Run drill-01 -Action Verify
```

`Prepare` 校验摘要与逐表数据，并恢复队列等待时间。`Start` 在独立环境启用消费者。`Verify` 按快照记录的每个领取编号核对拒绝决定或对应用户、活动的订单，并核对供应商旧单与一笔新单。完整结果保存在 `.local/recovery/<run>/verification.json`，其中 `undecidedClaimsAtSnapshot` 是停写时已获确认、尚待决定的数量。演练积压恢复时，先在分进程部署执行 `docker compose @stack stop claim-worker`，通过 API 受理一笔热门领取。快照结束后用 `docker compose @stack start claim-worker` 恢复源消费者。可选参数 `-PreparePending` 会额外创建一笔待履约供应商订单。

此前的完整恢复演练使用两个独立的 Compose 项目。恢复后主库 18 张表和供应商库 4 张表的行数与校验值全部吻合。停写时有 1 笔 Broker 已确认、领取决定尚未落库的申请，恢复后持原票据查到了已发放的券。原供应商订单和恢复后新增的订单均与远端券号一致，源端双库未出现恢复环境的新订单。SQL 试点的主库切换与在途待办恢复另待演练，恢复验证须核对 MySQL 待办、占用名额和原领取编号。

活动积压索引另在两个独立 Redis 实例间做了往返验证。将有活动归属的新记录和缺少归属的旧记录一同导出、恢复，两笔均计入全局积压，新记录同时计入所属活动，两笔的原始确认时间都得到保留。[恢复实测记录](../perf/results/queued-claim-worker-capacity.json)

<a id="v12-upgrade-notes"></a>

已部署环境会用 Flyway 历史表中的校验和验证版本化 SQL。V12 原文件中的三处英文注释对应下面的停写顺序、终态通知补写和删表前核对。维护这段操作说明时在本手册更新中文释义，已执行的迁移保留原文。[V12 迁移脚本](../src/main/resources/db/migration/V12__retire_outbox.sql) · [迁移历史校验用例](../src/test/java/com/example/voucherflow/MigrationIT.java)

从 V11 升级时，先在旧库副本演练 V12–V17。切换窗口内停写，停止旧应用及消息处理进程，保存主库、供应商库和 Broker 配对快照。V12 迁移遗留履约任务、补齐终态通知并删除旧事件表。V13 将既有库存与订单归到 0 号桶，V14 将既有活动设为 `DIRECT`。V15 将既有活动标记为流水版本 1，并为本地单次发放流水增加实际库存桶。V16 将既有活动设为发放引擎版本 1，并新增库存单元池和补货台账。V17 增加 SQL 待办和名额表，为既有活动写入 `BROKER` 分发配置。

执行 V12 前，在旧主库运行以下两条只读查询。第一条检查新通知唯一键，第二条检查补写通知所依赖的券与订单终态。正常结果均为空。若查到记录，按原订单和供应商凭证核实处理，在修正记录中保留已有通知 ID。

```sql
SELECT order_id, channel, COUNT(*) AS copies
FROM notifications
GROUP BY order_id, channel HAVING COUNT(*) > 1;

SELECT o.id AS order_id, o.status, v.id AS voucher_id
FROM fulfillment_orders o LEFT JOIN user_vouchers v ON v.order_id = o.id
WHERE (o.status = 'FULFILLED' AND v.id IS NULL)
   OR (o.status = 'FAILED' AND v.id IS NOT NULL);
```

启用 Broker 或 SQL 待办入口的部署须在启动前配置 `VF_CLAIM_TICKET_SECRET`。所有领取和查询实例使用同一个至少 32 字节的随机密钥，重启和恢复时沿用。`start.cmd` 会给本地已有的 `.env` 补充缺失项。仅使用 `DIRECT` 的部署可关闭消息开关。

V12 在删除事件表前，逐活动比对库存余额与流水，并核对终态订单的站内通知、所属用户和券。检查失败时，保留旧表及快照，按 Flyway 报出的约束在旧库副本定位并修正事实，重新演练。恢复流量前核对供应商未结订单的任务状态，初始化领取主题和消费组后再开放热门活动。停写期间可以从配对快照回退。已有新单或新的消费位点时，保留记录并按订单与领取编号前向修复。

退役旧消费组时，归档 `vf_fulfillment_worker`、`vf_notification_worker` 的订阅、位点与死信。按旧消息中的 `data.orderId` 核对未消费和死信样本，供应商未结订单应有可继续的任务，已终态订单应有唯一站内通知。确认旧应用全数下线并结束快照回退窗口后，由 Broker 管理员下线这两个组与专用旧主题 `vf_fulfillment`、`vf_notification`。保留 `vf_claim_workers` 与 `vf_claim_requests`。

## 死信与性能采样

```powershell
.\scripts\mq-dlq.ps1 -Action Export -Archive .local/dlq/claims.json
.\scripts\mq-dlq.ps1 -Action Replay -Archive .local/dlq/claims.json
```

死信导出按 Broker 入库时间筛选，包含起始毫秒，截止毫秒归入下一窗口。读取保留原消费位点。每次导出 1–1000 条，可在归档中选择要处理的记录。重放按原 Broker、消息编号和正文核对后，发送到对应引擎的主题。库存单元引擎导出和重放均传入 `-UnitPool`，并使用独立归档路径。

进入死信的受理记录仍计入全局和所属活动的积压。该活动最老的已确认申请超过等待预算时，该活动的新申请返回 429。其他活动仍可使用剩余容量。活动按引擎版本共用相应的消费组。处理消费失败原因后重放原消息，决定提交并清理积压后，入口按当前水位恢复受理。

滚动升级时优先更新 claim-worker，再更新 API。旧版 API 在过渡期仍执行全局超龄检查。旧申请和旧配对快照继续占用全局名额，顾客重试时按原确认时间补入活动索引。新快照同时保存确认时间和已知的活动归属。

新旧消费者混部时，旧消费者可能清除全局名额后留下活动索引。新版入口发现活动队首超龄时，以全局记录校正最多八个索引项。活动达到高水位份额时，按游标再核对最多八项。积存较多时，后续请求会继续推进，期间可能短暂收到 429。真实的超龄申请仍需消费或死信重放。

在隔离的 RocketMQ 5.3.2 Broker 中写入两条测试死信，按时间窗导出其中一条并重放。目标主题实收一条，JSON 正文与原消息逐字符一致。

性能入口为 `measure-detail.ps1`、`measure-claim.ps1`，结果位于 `.local/perf`。详情采样记录缓存回源增量；领取采样保留响应丢失、结果未知及未启动输入，随后补查订单和账本。`collect-diagnostics.ps1` 收集健康探针、容器资源及指定 JVM 的诊断信息。

本地抢券对照实验记录 HTTP、MySQL 事务和库存流水。供应商实验用 k6 固定速率进单，由独立观察器跟踪终态和故障恢复。两者的计时终点分别是领取响应与平台出券。[本地抢券复现](../perf/local-claim.md) · [供应商故障与压测](../perf/supplier-load.md)
