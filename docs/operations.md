# 运行手册

## 启停与环境

从项目根目录运行 `.\start.cmd`。脚本初始化 `.env`，打包主应用和供应商模拟器，按顺序合并 `compose.yaml`、`deploy/compose.container.yaml` 和 [compose.claim-default.yaml](../deploy/compose.claim-default.yaml)，使用项目名 `voucherflow-local`、配置组 `linux` 启动并等待就绪。`.\start.cmd -Faults` 额外开放供应商故障演示接口。再次运行时省略 `-Faults` 可关闭。

| 角色 | 宿主机默认地址 | 职责 | 主库连接上限 |
| --- | --- | --- | --- |
| `gateway` | [127.0.0.1:8080](http://127.0.0.1:8080/actuator/health/readiness) | 同域入口、活动路由、故障时的查询回流控制 | 0 |
| `app` | 仅容器网络 `app:8080` | 登录、管理、门店、履约、对账、统计、Broker 计数桶与 SQL 兼容路径 | 10，含核销专用 2 |
| `claim-hot-api` | [127.0.0.1:8082](http://127.0.0.1:8082/actuator/health/readiness) | SQL 活动申请和结果查询，端口可用 `VF_HOT_API_PORT` 修改 | 6 |
| `claim-inbox-worker` | 无宿主机端口 | 3 个实例批量处理 SQL 待办、补充库存单元 | 每实例 8 |
| `supplier` | [127.0.0.1:8090](http://127.0.0.1:8090/actuator/health) | 供应商模拟器 | 使用独立数据库 |

三个应用角色共用 `voucherflow:local` 镜像，主库连接池上限合计 40。两类 API 共享 Redis 会话、限流键和领取票据密钥。网关使用 Node 22 容器和只读挂载的 [server.mjs](../deploy/gateway/server.mjs)，无需在宿主机安装依赖。首次升级要让旧 `app` 释放 8080，使用启动脚本整体更新。

### 如何识别当前运行配置

| 对照项 | 默认 `start.cmd` | [多活动过载复测](../perf/queued-claim.md#p4-results) |
| --- | --- | --- |
| 入口和结果读取 | Node 根据活动分流，热门 API 兼办 SQL 结果读取 | Nginx 静态分流，独立结果 API |
| 40 条主库连接 | 普通 API 10（含核销 2），热门 API 6，三个 Worker 各 8 | 门店通用 7、核销 2、驱动核账 1，热门 4、结果 2，三个 Worker 各 8 |
| SQL 全局准入和反馈 | `observe` 与 `legacy` | `enforce` 与 `balanced` |
| 直领突发额外等待配置 | `VF_DIRECT_BURST_WAIT_MS=0` | `-DirectBurstWaitMs 150` |

`-Legacy` 决定新草稿默认通道及部分批处理设置，`VF_SQL_FEEDBACK_POLICY=legacy` 选择 SQL 反馈算法，`-DirectEntry` 控制入口映射。三者互相独立。排查配置时先查启动参数及 Compose 覆盖文件，再看活动发布后保存的引擎和分发方式。

**首次切换前**，检查旧部署是否有 [Broker 库存单元活动](#库存单元引擎试运行)，为容器重建预留维护时间。主库启动参数变化可能导致 MySQL 容器重建，现有 `.local/mysql` 绑定挂载、Redis、消息存储与供应商库路径保持不变。主库缓冲池和 redo 容量各 512 MiB，关闭独立日志写线程，binlog 组提交延迟 2,000 微秒。`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1` 保持同步刷盘。切换前可按[备份与恢复](#备份与恢复)保存数据。

原基础容器配置使用 JDBC 会话。升级到默认部署后，顾客、店员和管理员需重新登录并刷新 CSRF。两个入口使用 Redis 的 `vf:session` 命名空间，登录态依赖 Redis 可用性。之后在默认与 `-Legacy` 之间切换继续使用同一会话库。订单、券和核销回执仍按原账号查询。

### 入口分流与故障恢复

默认网关把原有 96 个热门短请求连接分成 92 个申请连接和 4 个回查连接。申请池排满时，按活动找回和按领取号查询仍有独立额度。热门长等待、普通请求和普通长等待分别保留 96、128、64 个连接。各池最多再排队两倍连接数，等连接最多 1 秒。连接热门 API 超过 500 毫秒时按故障处理。上游排队过载直接返回 503，客户端应先查原回执。

`VF_GATEWAY_WORKERS` 可设 1–8，保留默认 1。Linux 多线程监听同一端口时，上游连接额度按线程拆分向上取整，回流并发、速率和故障冷却由全部线程共享。用 `-Window Routing -Entry gateway -GatewayWorkers 4` 做诊断。仅压测回传接收时刻、请求序号和线程号。宿主机网关仅供压测脚本用 `-GatewayPath native` 对照，正常部署继续使用容器网关。

默认 `VF_GATEWAY_ROUTING=true`。网关按公开活动详情中的已发布通道选择上游，合并同一活动的并发查询，最多缓存 4,096 条路由。缓存不包含库存和用户凭据。登录、直领、门店、管理和 Broker 走普通 API。SQL 领券、按活动找回回执及回执内的 `/hot/` 结果地址走热门 API。旧结果地址优先按最近 65,536 个 SQL 领取号分流，未命中时仍可由普通 API 查询。鉴权、票据验证、CSRF 和库存校验均由应用执行。

- **热门实例失联。** 网关不会重放领券 POST。连接失败后短暂限制新申请，客户端遇到 503 或丢失响应应先[按活动找回本人结果](api.md#领取与查询)。热门查询可回流到普通 API，每个网关最多并发 4 个，令牌桶默认每秒补 12 个、最多积累 12 个，`VF_GATEWAY_RECOVERY_RATE=0` 关闭回流。超额返回 503 和 `Retry-After`。普通上游返回的业务错误原样传递。
- **主动回退。** 先将热门流量降至普通 API 可承担的水平，再设置 `VF_GATEWAY_ROUTING=false`，使用下方 Compose 参数重建网关。此时所有请求经网关直达普通 API，旧前缀仍可用。恢复时撤销该覆盖并重建网关。这个开关不改活动通道，Broker 灰度另见下一节。
- **完全绕过网关。** 如需恢复原来的双入口部署，在维护窗口先降流并让客户端切回原查询地址，再运行 `.\start.cmd -DirectEntry`。8080 直接连接普通 API，客户端将 SQL 申请、结果和等待请求显式送至 8082。原网关回执中的 `/hot/api/...` 要改用 `/api/...`，领取号、会话和票据保持不变。可组合 `-Legacy`。重新运行 `.\start.cmd` 恢复统一入口。此次切换会重建普通 API，安排短暂中断。
- **角色隔离。** 仅普通 API 运行全局统计和对账。热门和 SQL Worker 设置 `VOUCHERFLOW_METRICS_ENABLED=false`、`VOUCHERFLOW_RECONCILIATION_WORKERENABLED=false`，各自请求和提交计数仍保留。无供应商能力的实例不接供应商对账。多实例接管要保证至少还有一个有供应商能力且开启调度的实例，生产租期 120 秒。履约每实例总并发 4，重试与查单最多占 2 个，分别用 `VOUCHERFLOW_FULFILLMENT_CONCURRENCY` 和 `VOUCHERFLOW_FULFILLMENT_RETRYCONCURRENCY` 配置。

在项目根目录 PowerShell 执行网关重建。已有活动仍由原引擎处理，切换后用原会话和旧回执抽查一次。

```powershell
. .\scripts\compose-context.ps1
$files = @('compose.yaml', 'deploy/compose.container.yaml', 'deploy/compose.claim-default.yaml')
$argsGateway = @(Get-ProjectComposeArguments -ComposeFiles $files) + @('--profile','linux')
docker @argsGateway up -d --no-deps --force-recreate --wait gateway
```

### 请求时间线与通道指标

用管理员会话查询 `/actuator/metrics/{指标名}`。8080 展示普通 API 的指标，8082 展示热门 API。Worker 计数由容器网络内的采集端获取。每个实例单独统计，百分位不能跨进程取平均。网关每 15 秒按路由和通道输出 `VF_GATEWAY` 请求量、错误数、P95 和 P99（微秒），包括未到应用的拒绝。网关就绪检查覆盖普通入口，需另查热门 API 的就绪状态。

每个网关线程按路由和通道组合，每 15 秒最多记录 20 条 `VF_GATEWAY_REQUEST` 慢请求（≥1 秒）或错误明细，快速 409、429 仅在该组前 5 次错误内采样。聚合指标仍计入全部请求。

| 指标或字段 | 读法 |
| --- | --- |
| `vf.http.requests`、`vf.http.failures` | 按 `entry`、`route`、`role`、`channel`、`operation` 过滤。统计周期内失败增量除以请求增量得到失败率。简单注册表的 `vf.http.requests.percentile` 按 `phi=0.95` 或 `0.99` 查时延，单位秒 |
| `vf.claim.channel.committed` | 每实例按 `dispatch=SQL_INBOX` 或 `BROKER` 记录首次提交的决定，含业务拒绝。按通道汇总单位时间增量计算完成速率，发券成功量另查业务账 |
| `vf.claim.channel.pending`、`vf.claim.channel.oldest.pending.seconds` | 普通 API 每 15 秒采集 Broker。SQL 开启容量反馈时约每秒采集，关闭时恢复 15 秒。按首次受理时间计龄，含延期重试。不可用时按未知处理 |
| `X-VF-Request-Id` | 关联网关与应用的 `VF_HTTP` 慢请求和错误日志。网关响应还带 `X-VF-Gateway-At`、`X-VF-App-At`（时间戳，毫秒）和 `X-VF-App-Timing`（会话、许可、借连接、提交，依次为微秒，-1 表示无样本）。批次共享耗时不可逐人累加 |

### SQL 全局容量与售罄

普通和热门 API 共用一份 Redis 预算。Compose 默认 `VF_SQL_ADMISSION_MODE=observe`，仅计算放行和预计拒绝。独立启动 Java 默认 `off`。切换时让两个 API 和全部 Worker 使用同一组配置，重新部署后先验证各实例的指标。观察和执行的令牌桶相互独立，混跑期间无法保证总量上限。

| 设置 | 运行行为 |
| --- | --- |
| `VF_SQL_ADMISSION_MODE=enforce` | 在原有用户、活动限速之后，按全局预算限制 SQL 申请。关回 `observe` 停止实际拒绝，`off` 同时停止反馈和令牌计算。Broker、直领、查询和核销不扣额度 |
| `VF_SQL_FEEDBACK_POLICY=legacy` | 默认按滚动 3 秒窗口判断。切到 `balanced` 可区分瞬态与持续压力，改回 `legacy` 恢复原策略。切换策略不改变准入模式 |
| `VF_SQL_ADMISSION_MAX_RATE=720`、`VF_SQL_ADMISSION_BURST=144` | 上限为每秒 720 笔，最多突发 144 笔。最近一秒请求过的活动平分补充量，余额足够时可以借用，最后四分之一突发量留给尚有份额的活动。单活动持久待办名额仍生效 |
| `VF_CLAIM_INBOX_SELLOUT_ENABLED=true` | 发券批次遇到空库存时在活动排他锁下复核库存单元和剩余配额，随决定提交 V18 封存记录。新用户收到 409，已受理用户重放原领取号 |
| `VF_HOT_CLAIM_CONCURRENCY=160` | 仅热门 API 的执行模式生效。先于 Redis 会话读取排队，最多等 200 ms。超时后仍鉴权并检查本人回执，不允许占新 SQL 名额。查询、等待和普通 API 不排这条队。设为 0 可单独关闭 |
| `VF_SESSION_REQUEST_REUSE=true` | 在同一次 Servlet 派发内复用已保存且保持只读的会话，响应提交后省去重复读取。异步恢复重新鉴权，修改、注销仍走原流程。可设置 false 单独回退 |

**升级时**，历史 V17 写入进程共存期间先关闭售罄开关，完成 V18 迁移、升级所有入口和发券进程后再启用。关闭开关可以停止新增封存，已提交的封存记录继续生效。保留数据和 V18 兼容的二进制，勿回滚到不识别封存的写入进程。

单主 Redis 会将用户和活动限速、读取活动快照及 SQL 预算合并到一次 Lua 执行。Redis Cluster 和缺少活动详情键的路径仍分步执行。在热门 API 关注 `vf.claim.ingress.active`、`vf.claim.ingress.waiting` 和 `vf.claim.ingress.saturated`。最后一项记录等候超时次数，其中可能含成功取回原回执的请求，不能直接当成最终拒绝数。

普通 API 每秒读取主库积压，结合全局 SQL 决定提交速度、连接等待、门店错误和入口超时调整额度。`legacy` 遇到连接等待、借连接均值达到 10 ms、门店容量错误或待办积压时降额，同一信号可能影响连续三轮。健康时逐步恢复。反馈 4 秒未续期时各入口共用上限的四分之一，按默认值为每秒 180 笔、突发 36 笔。原有鉴权和用户限速的 Redis 依赖仍然存在。

`balanced` 与 `enforce` 同时启用时，热门 API 在取得处理名额后检查余量。默认 160 个名额中，超过 80 个在用时发出压力信号。只有超过 120 个在用，且本次取得名额耗时达到 50 ms，才升级为重压。等满 200 ms 未取得名额时仍走原回执找回。`vf.claim.ingress.early` 统计全部压力信号，`vf.claim.ingress.severe` 是其中的重压次数。两者都与超时数、HTTP 429 数分别统计。

最近一秒有多个活动竞争时，两个入口通过同一 Redis 令牌桶共享压力状态。压力期间停止借用，按活动平分的每秒补充量合计最多为配置上限的 75%，重压时为 25%，均不超过当前反馈速率。已积累的余额仍可用。普通信号不会提前解除重压，最后一次信号后至多 200 ms 恢复正常分配。单活动不受该分配规则影响。按活动找回和已受理重试沿用原有路径。

`balanced` 的全局反馈仍按以下优先级决策，每秒最多降额一次。入口超时取上一完整秒的新增次数，百分比阈值以 `VF_SQL_ADMISSION_MAX_RATE` 为基准。

1. 新增门店容量错误或最老待办达到 1 秒立即降额。一般积压需最近 3 秒每秒都有提交、最老待办达到 250 ms 且待办量超过这 3 秒提交量的四分之一。
2. 入口超时超过上限的 50% 且当前额度高于半额时，直接降至上限的一半，持续超时不会重复折半。
3. 有连接等待者或平均借连接耗时达到 10 ms，每连续两秒降额 20%，同一秒只计一次。仅当上一秒只有 1 名等待者、有提交、全局平均借用低于 2.5 ms，等待者所在进程有借用完成且平均低于 10 ms，当前队龄低于 250 ms、上一秒无入口超时且三秒内无门店容量错误时，记为 `isolatedWait=true`。这类采样保留原始等待计数，清零连续拥塞秒数，允许按正常规则恢复额度。
4. 入口超时超过上限的 10% 且当前额度高于上限的 60% 时，降额 20%，最低降至上限的 60%。其余入口超时、单秒连接压力、窗口内旧门店错误或尚未满足采样条件的积压只暂停提额。

Redis 列表 `vf:{sql-admission}:history` 保留最近 300 条全局决策，最后一次写入 10 分钟后过期。按 `atMs`（Redis 毫秒时间戳）、`policy`、`reason`、`before`、`rate`、`ingressSaturatedLast` 和 `isolatedWait` 核对降额原因及入口超时。

- 先看 `vf.claim.sql.feedback.recommended.rate`、`commit.rate`、`pending`、`oldest.millis`、`connection.waiters`、`connection.millis` 和 `store.errors`（均使用相同前缀）。再合计两个入口的 `vf.claim.sql.admission`，按 `outcome` 区分放行、预计拒绝和实际拒绝，按 `reason` 区分基础份额、借用、全局不足、活动不足和不可用。
- 限流回查合并同一申请，读队列每实例最多 256 项，每批最多 64 项。默认跨活动合批，一条主库 SQL 同查本人回执和售罄标记，优先返回本人原领取号。回查无法确定时返回 503，客户端先按活动查询。每实例最多缓存 32 个已封存活动，单活动超过 8,192 份收据时按用户回查主库。观察 `vf.claim.inbox.admission.lookup.depth`、`overloaded` 和 `timeouts`，核对 `vf.claim.inbox.sellout.confirmed`、`rejected` 和 `replayed`。

### 按活动灰度与回退

| 目标 | 操作 | 生效范围 |
| --- | --- | --- |
| 默认启用 SQL | 运行 `.\start.cmd` | 新建 `QUEUED` + `LOCAL` 草稿且同时省略引擎和通道时，采用 `claimEngineVersion=2`、`claimDispatch=SQL_INBOX` |
| 仅指定活动走 SQL | 在项目 `.env` 设置 `VF_CLAIM_SQL_DEFAULT=false` 后启动，给选中的排队本地券草稿显式设置引擎 2 和 `SQL_INBOX` | 其余新建排队草稿省略两字段时沿用引擎 1 和 `BROKER`。也可反向灰度，显式指定引擎 1 和 `BROKER` |
| 回退默认通道和批量写入 | 运行 `.\start.cmd -Legacy`，额外叠加 [compose.claim-legacy.yaml](../deploy/compose.claim-legacy.yaml) | 令 `VF_CLAIM_SQL_DEFAULT`、`VF_ISSUE_VALUES`、`VF_INTEGRATED_CLAIM_FLOW` 为 `false`，SQL 受理批量上限降至 16。新活动默认走 Broker。存量 SQL 仍可受理、查券、消费和补池 |
| 恢复默认配置 | 撤销为灰度添加的环境变量覆盖，再运行 `.\start.cmd` | 应用默认配置，保留已创建草稿、已发布活动、在途申请和历史流水版本 |

部署切换不改写活动记录。编辑草稿时省略分发字段会保留已有选择，发布后按活动记录路由。回退前确认 Broker 可用，回退后检查新草稿的引擎和通道，并用已有 SQL 领取编号验证结果查询。待办排空检查见 [SQL 持久待办](#sql-持久待办试运行)。`-Legacy` 沿用 MySQL 参数、共享会话、库存单元发布能力和三个 SQL Worker，不涉及数据库降级。

默认通道为 Broker 时，若消息服务被禁用或 Broker 初始化失败，启动脚本会报错退出。`-Legacy` 先启动供应商和门店 API，等门店就绪再启动热门入口和三个 SQL Worker，避免门店建立订阅时所有 JVM 同时启动。回退配置按原计数桶消费者每秒 80 笔、40 秒预算估算积压，保留 SQL 活动共用的入口限流。先降低热门流量再切换，回退验证只覆盖两条通道的业务闭环，不能据此推断 Broker 可承接每秒 600 人。

### 状态、日志与停止

以下命令在项目根目录执行。查看回退配置时可追加注释中的文件。

```powershell
$defaultStack = @('--env-file','.env','-p','voucherflow-local','--profile','linux',
    '-f','compose.yaml','-f','deploy/compose.container.yaml','-f','deploy/compose.claim-default.yaml')
# $defaultStack += @('-f','deploy/compose.claim-legacy.yaml')
docker compose @defaultStack ps
docker compose @defaultStack logs -f --tail 100 app claim-hot-api claim-inbox-worker supplier
```

`.\stop.cmd` 使用 `stop --timeout 45` 停止该项目容器，保留数据。停止时同时加载历史独立消费者的服务定义，覆盖默认的三个角色和旧 `claim-worker`、`claim-unit-worker`。若多个配置共用 `voucherflow-local`，会一起停止其公共依赖。另用其他项目名部署时，需按原项目名和服务组合管理。

启停入口共用 `scripts/launch.cmd` 和 `scripts/app.ps1`，使用 Windows 自带的 PowerShell 5.1。入口只对子进程设置 `ExecutionPolicy Bypass`。双击执行后会等待按键，自动化调用可设置进程环境变量 `VF_NO_PAUSE=1` 跳过等待。演示、测试与运维脚本使用 PowerShell 7。

### 配置与限流

下表按启动脚本的部署说明。仅使用基础 Compose 文件或直接运行应用时，角色开关和参数可能不同。固定在角色环境中的配置需通过 Compose 覆盖文件调整，可替换的环境变量见 [示例](../.env.example)。

| 配置 | 用途 |
| --- | --- |
| `VF_DB_*`、`VF_SUPPLIER_DB_*` | 主库与供应商独立数据库 |
| `VF_REDIS_HOST/PORT` | 会话、缓存、限流与结果唤醒 |
| `VF_CACHE_ENABLED`、`VF_RATE_LIMIT_ENABLED` | 缓存和入口保护开关 |
| `VF_CLAIM_CAMPAIGN_LIMIT` | 普通直领（DIRECT）单活动固定窗口额度，默认每秒 100 次 |
| `VF_CLAIM_QUEUED_RATE`、`VF_CLAIM_QUEUED_BURST` | 每个排队活动使用独立令牌桶。默认每秒补充 1,300 个，容量 1,300 个。两个入口共用该额度 |
| `VF_MESSAGING_ENABLED`、`VF_CLAIM_CONSUMER_ENABLED` | 启用 RocketMQ 领取链路、运行本实例的 Broker 消费端。常规 Compose 启动默认开启 |
| `VF_CLAIM_TICKET_SECRET` | 启用排队领取时设置，所有实例共用至少 32 字节的签名密钥 |
| `VF_CLAIM_SERVICE_RATE`、`VF_CLAIM_QUEUE_BUDGET` | Broker 路径按 500 × 7 秒计算全局上限，共 3,500 个发送中及已确认名额。占用达到 75% 后，已占一半名额的活动暂停新入队。这是准入配置，实际消费能力需另行测量 |
| `VF_CLAIM_CONSUMER_THREADS` | 每个 Broker 消费实例的并发数，默认 4 |
| `VF_CLAIM_WORKER_BATCH_SIZE` | Broker 计数桶每个事务最多处理的笔数，范围 1–4，默认 1。只合并同次拉取中相邻的首次投递，按消息数取得速率额度，库存不足或领取重复时回到逐笔处理 |
| `VF_CLAIM_WORKER_BUCKET_GROUPS` | 开启后按活动和首选库存桶分组，每批最多 2 笔，每实例并行事务数受消费线程数和连接池共同约束。关闭后使用原批大小 |
| `VF_WRITE_ISOLATION_ENABLED`、`VF_REDEEM_CONNECTIONS`、`VF_DIRECT_CONCURRENCY` | 主应用从连接池划出 2 个供核销使用。直领事务默认最多 8 个在途。独立 Worker 使用自己的连接池 |
| `VF_DIRECT_BURST_WAIT_MS=0` | 默认保留 Compose 原有的 5 ms 等待。设为 1–200 ms 后，直领事务前按先到先得排队，最多 `min(VF_DIRECT_CONCURRENCY, 6)` 人等候，队满或超时返回 429。回查仍用原时限。启用时需同时开启写隔离。观察 `vf.claim.direct.waiting` |
| `VF_CLAIM_STATUS_CACHE_ENABLED`、`VF_CLAIM_STATUS_DB_CONCURRENCY` | API 和 Worker 同时开启后，状态查询优先读本人领取结果缓存。临时状态有效 2 秒，终态 10 分钟。每台 API 默认允许 4 个并发回源，同一领取合并查询 |
| `VF_CLAIM_RESULT_WAIT_ENABLED`、`VF_CLAIM_RESULT_WAIT_SUBSCRIBE_ENABLED` | 默认开启有界等待。两个 HTTP 入口订阅结果通知。SQL Worker 在提交后发出唤醒信号，自身关闭订阅 |
| `VF_CLAIM_RESULT_VOUCHER_BATCH_SIZE` | `includeVoucher=true` 的本人券详情读取，两个入口每批最多 32 笔 |
| `VF_LOCAL_SINGLE_LEDGER` | 默认开启，新建本地活动使用版本 2，每次发券在同一事务写入一条含实际桶号的 `LOCAL_ISSUE`。关闭后新活动使用版本 1。在途与历史数据按各自活动版本处理 |
| `VF_CLAIM_FEEDBACK_MODE`、`VF_CLAIM_FEEDBACK_CAMPAIGNS`、`VF_CLAIM_FEEDBACK_MAX_RATE` | 默认 `enforce`，最大建议额度 1,100。只对列表中的 Broker 活动执行动态准入，默认列表为空。灰度活动共享每秒额度，单场上限为其 75%。设为 `observe` 仅观察，`fixed` 回到固定预算 |
| `VF_CLAIM_WORKER_RATE` | Broker 计数桶消费者默认每秒启动 80 笔，4 条线程共享时隙。SQL Worker 的并发与批量由独立的待办参数控制 |
| `VF_MQ_ENDPOINTS` | RocketMQ gRPC Proxy 地址 |
| `VF_SUPPLIER_ENABLED`、`VF_SUPPLIER_URL` | 供应商履约开关与地址 |
| `VF_SUPPLIER_API_TOKEN`、`VF_SUPPLIER_CALLBACK_SECRET` | 请求凭证与回调签名密钥 |
| `VF_RECONCILIATION_BATCH_SIZE` | 对账批次大小，默认 200，范围 1–1000 |

两种领取方式都按固定窗口限制同一用户在同一活动的请求，默认每秒 2 次。Broker 请求通过用户与活动限流后，还要检查全局待处理量、该活动的占用份额和最老已确认申请的等待时间。SQL 待办请求通过相同的用户及活动限流，再用数据库名额约束已受理未完结的申请数。

领取进度查询默认启用动态间隔。Broker 申请处于 `QUEUED` 时，API 用 Redis 已确认集合中的排名和 `VF_CLAIM_SERVICE_RATE` 估算下次查询时间，并按领取编号分散同批请求。队首、查不到排名或读取排名失败时提示 1 秒。SQL 待办使用 1 秒轮询提示，有界等待接入见查询协议。复现固定间隔对照时，容量脚本为 API 设置 Spring 属性 `voucherflow.messaging.status-poll-optimization=false`。[轮询实现](../src/main/java/com/example/voucherflow/queue/ClaimPollDelay.java) · [查询协议](api.md#领取与查询)

例如，将 `VF_CLAIM_QUEUED_RATE=80`、`VF_CLAIM_QUEUED_BURST=200` 写入项目的 `.env` 并重新创建 API 容器后，每个排队活动的满桶可供 200 次请求取用，用掉的令牌按每秒 80 个补回。直领活动继续使用 `VF_CLAIM_CAMPAIGN_LIMIT`。从旧配置升级时，如曾专门为热门流量调高该变量，将热门额度分别填入速率和容量，并为直领设置所需的固定窗口额度。

基础容器配置位于 `deploy/compose.container.yaml`，主应用访问容器内 MySQL、Redis、Broker 和供应商，回调访问 `app:8080`。宿主机调试使用 `deploy/rocketmq/broker.conf`，容器路由使用 `broker-container.conf`。`local` profile 允许 HTTP Cookie，生产使用 HTTPS 与密钥注入。

### 将抢券消费与 HTTP 分进程

本节仅适用于原有独立 Broker 计数桶消费者。该组合使用 Redis 会话，API 连接池为 16，消费实例为 6。下面的命令假定原环境的依赖、主题、数据库和应用镜像已就绪。请沿用原项目名。若在同一项目下使用默认部署，切换前先处理存量 SQL 活动，两套配置会重建同名的 `app`，且旧配置不会启动 SQL Worker。

```powershell
$stack = @('-p','voucherflow-local','--profile','linux','-f','compose.yaml','-f','deploy/compose.container.yaml','-f','deploy/compose.claim-workers.yaml')
docker compose @stack up -d --no-deps --no-build app claim-worker
docker compose @stack ps
```

启用最多 4 笔合并提交时，将项目 `.env` 中的 `VF_CLAIM_WORKER_BATCH_SIZE` 设为 `4`，并用上面的 Compose 配置重新创建消费实例。例如双实例部署执行 `docker compose @stack up -d --no-deps --no-build --scale claim-worker=2 claim-worker`。切回逐笔模式时改为 `1`，再执行同一命令。比较两种模式时，容量脚本可用 `-ConnectionAttribution` 记录各业务借连接的等待和占用时间。[小批发券与连接诊断](../perf/queued-claim.md#local-batch)

退出独立消费部署前，确认对应活动已停止接收新申请且积压已处理。使用 `docker compose @stack stop claim-worker` 停止旧消费者，避免切换后与主应用重复占用连接。

要使用门店混合负载的优化配置，在上述 `$stack` 后追加 `-f deploy/compose.claim-optimized.yaml`。它启用双 Worker、同桶最多两笔、API 核销预留、状态缓存和新建本地活动的单流水。先将本次代码构建到 API 镜像，Worker 共用该镜像。

```powershell
$stack += @('-f','deploy/compose.claim-optimized.yaml')
docker compose @stack build app
docker compose @stack up -d app claim-worker
docker compose @stack ps
```

这套独立 Broker 编排的动态准入默认观察。`start.cmd` 的 Broker 反馈仅对配置列表中的活动执行，SQL 准入模式由 `VF_SQL_ADMISSION_MODE` 另行控制。核对 `vf.claim.feedback.recommended.rate` 后，在项目 `.env` 填入 `VF_CLAIM_FEEDBACK_MODE=enforce` 和 `VF_CLAIM_FEEDBACK_CAMPAIGNS=活动ID列表`，重新创建 API 和 Worker。按需关闭对应开关即可回退。已创建的版本 2 活动仍需要支持 V15 的应用与 Worker 办理和对账。[本机验收数据](../perf/queued-claim.md#store-concurrency)

本机混合压测的双实例候选配置为每个 Worker 每秒 80 笔、3 个数据库连接。沿用上面的分进程 Compose 配置，将 `VF_WORKER_DB_CONNECTIONS` 设为 `3`，用 `docker compose @stack up -d --no-build --scale claim-worker=2 app claim-worker` 启动。API 连接上限为 16，全局预算仍按 80 笔/秒 × 40 秒估算。标准预热下三轮出券 P95 为 9.082、4.312、3.641 秒，门店核销 P95 为 84、41、38 毫秒。新实例首轮与后续轮次应分别验收。[容量对照](../perf/queued-claim.md#带真实轮询的-worker-容量对照)

要单独验证首次状态查询的退避，可给 API 设置 `VF_CLAIM_INITIAL_POLL_BACKOFF=true`。默认关闭时，排队受理回执提示 1 秒后查询；启用后，根据刚确认的队列位置提示 1–3 秒。两种情况下，后续未决 GET 均可按 1–5 秒动态提示。用同一发布包分别运行容量脚本，第二次加 `-InitialPollBackoff`，比较状态 GET 总数、顾客看到券的 P95 和门店核销 P95。[首轮逐秒测量](../perf/queued-claim.md#cold-worker)

### 库存单元引擎试运行

**历史 Broker 单元池活动**使用 `claimEngineVersion=2` 和 `claimDispatch=BROKER`。默认部署与 `-Legacy` 都保留 Broker 计数桶消费者，历史单元池仍需要独立的 Broker 生产端和 `claim-unit-worker`。这套旧配置与默认配置共用 `claim-hot-api` 服务名和 8082 端口。若还有此类活动接收申请或存在积压，请先保留原部署。直接切换会替换原热门入口，旧单元池主题将失去生产端。

以下命令在原独立部署中使用，假定同版本镜像和依赖已就绪，库存单元池已完成 V16 迁移。沿用原项目名，初始化专用主题 `vf_claim_unit_requests` 和消费组 `vf_claim_unit_workers`。

```powershell
$unitFiles = @('compose.yaml', 'deploy/compose.container.yaml',
    'deploy/compose.claim-workers.yaml', 'deploy/compose.claim-unit-pool.yaml')
.\scripts\mq-bootstrap.ps1 -ComposeFiles $unitFiles -Project voucherflow-local -UnitPool
$unitStack = @('--env-file','.env','-p','voucherflow-local','--profile','linux')
foreach ($file in $unitFiles) { $unitStack += @('-f', $file) }
docker compose @unitStack up -d --no-deps --no-build app claim-worker claim-hot-api claim-unit-worker
```

按活动 ID 把此类领取和状态查询送到原 8082 入口。只在这套独立部署中创建 Broker 单元池活动，发布时需要 `VF_CLAIM_UNIT_POOL_PUBLICATION_ENABLED=true`。切换前先结束新申请，核对已受理领取的决定、专用消费组待消费和处理中数量以及死信。确认没有未处理申请后，用 `docker compose @unitStack stop claim-hot-api claim-unit-worker claim-worker` 停止旧入口和消费者，再启动默认部署。切换期间安排 Broker 计数桶活动的维护窗口。

发布事务在每个逻辑桶准备最多 96 个单元。Worker 默认每轮间隔 250 毫秒检查低于 48 个单元的桶，按剩余配额补至 96 个。可用 Spring 配置 `voucherflow.inventory.unit-pool-low-water`、`voucherflow.inventory.unit-pool-target`、`voucherflow.inventory.unit-pool-refill-ms` 调整。观察 `vf.stock.unit.pool.shortages`、`vf.stock.unit.replenishment.time` 和 `vf.stock.unit.replenished`。需要逐笔排查时，临时将 `vf.load.claimIngress`、`vf.load.claimDelivery` 与 `vf.load.claimCommit` 设为 DEBUG，按活动号和用户号关联预约、Broker 回执、取件及提交时刻。

Broker 单元池 Worker 使用独立的 `VF_UNIT_WORKER_BATCH_SIZE`（1–32）、`VF_UNIT_WORKER_RECEIVE_BATCH_SIZE`、`VF_UNIT_WORKER_THREADS` 和 `VF_UNIT_WORKER_RATE`。这些参数只适用于该独立消费者。

关闭 `VF_CLAIM_UNIT_POOL_PUBLICATION_ENABLED` 会一并阻止发布新的 SQL 单元池活动。改回默认部署前检查并撤销临时覆盖。已发布活动继续由匹配的 Worker 办理。对账按未生成的配额、池内未发单元及已发券数核对总量。[容量验收与复现](../perf/queued-claim.md)

### SQL 持久待办试运行

V17 迁移保留既有活动的 `BROKER` 通道。默认部署和 `-Legacy` 都在两个入口设置 `VF_CLAIM_INBOX_PRODUCER_ENABLED=true`，在独立消费者设置 `VF_CLAIM_INBOX_WORKER_ENABLED=true`。单独使用基础容器文件时没有这层配置。SQL 只允许 `QUEUED` + `LOCAL` + 引擎 2。创建时只传引擎 2、漏传 `claimDispatch` 会选择 Broker 单元池，因此显式选择 SQL 时务必同时传 `claimDispatch=SQL_INBOX`。

发布事务读取 `VF_CLAIM_INBOX_CAPACITY_PER_CAMPAIGN`，默认分配 512 个待办名额，范围 1–8192。修改配置只影响后续发布的活动。入口默认收集窗口为 5 ms，正常批量最多 16 笔，积压时最多 32 笔。名额与待办提交后返回 202。若手动设置 `VF_INTEGRATED_CLAIM_FLOW=false`，需同时将 `VF_CLAIM_INBOX_ADMISSION_BATCH_SIZE` 调至 1–16。`-Legacy` 已配对设置。每个 SQL Worker 默认 4 条线程，每批最多 32 笔。

**计划下线 SQL 处理时**，先阻止两个入口新增该活动的申请，保留查询、发券和补池。若需要继续为已受理申请发券，避免提前停用活动。Worker 会复核活动是否仍允许领取，停用后会为未决申请写入拒绝决定。用目标活动 ID 替换示例中的 `123`，在主库只读核对待办、席位和结果归属。

```sql
SELECT c.id,
       (SELECT COUNT(*) FROM claim_inbox i
        WHERE i.campaign_id=c.id AND i.status='PENDING') AS pending,
       (SELECT COUNT(*) FROM claim_inbox_slots s
        WHERE s.campaign_id=c.id AND s.occupied=TRUE) AS occupied,
       (SELECT COUNT(*) FROM claim_inbox i
        LEFT JOIN claim_results r ON r.claim_id=i.claim_id
            AND r.campaign_id=i.campaign_id AND r.user_id=i.user_id
        WHERE i.campaign_id=c.id AND r.claim_id IS NULL) AS missing_decisions
FROM campaigns c WHERE c.id=123 AND c.claim_dispatch='SQL_INBOX';
```

确认返回对应活动，三项均为零，再核对库存、订单、券、通知和核销。所有 SQL 活动停止受理并排空后，才能撤下对应消费者。仅切换新活动默认通道时，保留这些进程即可。[多活动及售罄实测](../perf/queued-claim.md#p4-results)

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
- RocketMQ 故障影响 Broker 排队领取。发送超时可重试同一活动，消费者提交领取结果和业务事务后才确认消息。启动时若 Broker 或主题初始化失败，脚本关闭 Broker 链路，继续启动 SQL 待办、直接履约与核销。修复后按原启动参数重新运行脚本。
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

**成对恢复演练前，先排空 SQL 待办和历史 Broker 单元池积压。** 隔离恢复环境的消费者处理 Broker 计数桶消息。普通单库导出不要求排空。成对演练需要源端运行主应用、供应商、两个数据库和 Redis，保留票据签名密钥和快照时使用的应用镜像。

`snapshot-pair.ps1` 暂停 `app` 和 `supplier`，同时按项目标签记录并停止运行中的 `claim-hot-api`、`claim-inbox-worker`、`claim-worker` 和 `claim-unit-worker`。脚本复核停写后检查主库的 SQL 待办与名额。若仍有待处理申请或被占用的名额，本次演练中止，脚本会尝试恢复原运行实例。先按[排空步骤](#sql-持久待办试运行)处理，再重新演练。

成功时脚本归档双库、Broker 存储和消费位点，记录 Redis 中已确认且尚未清除的 Broker 领取编号与受理时间。清单的 `writersStopped` 记录参与停写的角色，`claimWorkersStopped` 统计独立消费者实例数。含 V17 表的快照另记 `sqlInbox.pending` 和 `sqlInbox.occupied`，两项均应为零。源端根据原实例 ID 重启独立入口与消费者，先前已停止的实例保持原状态。

```powershell
.\scripts\snapshot-pair.ps1 -Run drill-01
.\scripts\restore-pair.ps1 -Run drill-01 -Action Prepare
.\scripts\restore-pair.ps1 -Run drill-01 -Action Start
.\scripts\restore-pair.ps1 -Run drill-01 -Action Verify
```

`Prepare` 校验摘要和各表行数、校验值，覆盖已有的 `claim_inbox` 和 `claim_inbox_slots`，并恢复 Broker 等待时间。`Start` 在独立环境启用计数桶消费者。`Verify` 依据 `acceptedClaims` 核对 Broker 领取决定，并核对供应商旧单与一笔新单。`sqlInbox` 仅记录停写时的检查结果，不参与积压重放。完整结果保存在 `.local/recovery/<run>/verification.json`，其中 `undecidedClaimsAtSnapshot` 是停写时已获 Broker 确认、尚待决定的数量。

演练 Broker 积压恢复时，在原分进程部署执行 `docker compose @stack stop claim-worker`，通过 API 受理一笔 Broker 计数桶领取。快照结束后用 `docker compose @stack start claim-worker` 恢复源消费者。可选参数 `-PreparePending` 会额外创建一笔待履约供应商订单。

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
