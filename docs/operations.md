# 运行手册

[启停与环境](#启停与环境) · [通道回退](#按活动灰度与回退) · [日常验证](#日常验证) · [健康与故障](#健康与故障) · [对账与修复](#对账与修复) · [专项演练](#两店营业日和恢复演练) · [备份与恢复](#备份与恢复) · [死信与性能采样](#死信与性能采样)

## 启停与环境

在 Windows 上准备 JDK 21 和 Docker Desktop（Linux 容器），从项目根目录运行 `.\start.cmd`。脚本初始化 `.env`，打包主应用和供应商模拟器，按顺序合并 `compose.yaml`、`deploy/compose.container.yaml` 和 [compose.claim-default.yaml](../deploy/compose.claim-default.yaml)，使用项目名 `voucherflow-local`、配置组 `linux` 启动并等待就绪。`.\start.cmd -Faults` 额外开放供应商故障演示接口。再次运行时省略 `-Faults` 可关闭。

| 角色 | 宿主机默认地址 | 职责 | 主库连接上限 |
| --- | --- | --- | --- |
| `gateway` | [127.0.0.1:8080](http://127.0.0.1:8080/actuator/health/readiness) | 同域入口、活动路由、故障时的查询回流控制 | 0 |
| `app` | 仅容器网络 `app:8080` | 登录、管理、门店、履约、对账、统计、Broker 计数桶与 SQL 兼容路径 | 10，含核销专用 2 |
| `claim-hot-api` | [127.0.0.1:8082](http://127.0.0.1:8082/actuator/health/readiness) | SQL 活动申请和结果查询，端口可用 `VF_HOT_API_PORT` 修改 | 6 |
| `claim-inbox-worker` | 无宿主机端口 | 3 个实例批量处理 SQL 待办、补充库存单元 | 每实例 8 |
| `supplier` | [127.0.0.1:8090](http://127.0.0.1:8090/actuator/health) | 供应商模拟器 | 使用独立数据库 |

三个应用角色共用 `voucherflow:local` 镜像，主库连接池上限合计 40。两类 API 共享 Redis 会话、限流键和领取票据密钥。网关使用 Node 22 容器和只读挂载的 [server.mjs](../deploy/gateway/server.mjs)，无需在宿主机安装依赖。首次升级要让旧 `app` 释放 8080，使用启动脚本整体更新。

### 如何识别当前运行配置

默认启动时，Node 网关按活动分流，热门 API 同时处理 SQL 申请和结果查询。SQL 全局准入为 `observe`，反馈策略为 `legacy`，直领额外等待 `VF_DIRECT_BURST_WAIT_MS=0`。核对压测环境时，分别查阅[统一入口六轮](../perf/queued-claim.md#多实例唤醒与批次复测)和[多活动过载配置](../perf/queued-claim.md#两档多活动过载)。

`-Legacy` 决定新草稿默认通道及部分批处理设置，`VF_SQL_FEEDBACK_POLICY=legacy` 选择 SQL 反馈算法，`-DirectEntry` 控制入口映射。三者互相独立。排查配置时先查启动参数及 Compose 覆盖文件，再看活动发布后保存的引擎和分发方式。

**首次切换前**，检查旧部署是否有 [Broker 库存单元活动](#库存单元引擎试运行)，为容器重建预留维护时间。主库启动参数变化可能导致 MySQL 容器重建，现有 `.local/mysql` 绑定挂载、Redis、消息存储与供应商库路径保持不变。主库缓冲池和 redo 容量各 512 MiB，关闭独立日志写线程，binlog 组提交延迟 2,000 微秒。`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1` 保持同步刷盘。切换前可按[备份与恢复](#备份与恢复)保存数据。

原基础容器配置使用 JDBC 会话。升级到默认部署后，顾客、店员和管理员需重新登录并刷新 CSRF。两个入口使用 Redis 的 `vf:session` 命名空间，登录态依赖 Redis 可用性。之后在默认与 `-Legacy` 之间切换继续使用同一会话库。订单、券和核销回执仍按原账号查询。

### 入口分流与故障恢复

默认网关把原有 96 个热门短请求连接分成 92 个申请连接和 4 个回查连接。申请池排满时，按活动找回和按领取号查询仍有独立额度。热门长等待、普通请求和普通长等待分别保留 96、128、64 个连接。各池最多再排队两倍连接数，等连接最多 1 秒。连接热门 API 超过 500 毫秒时按故障处理。上游排队过载直接返回 503，客户端应先查原回执。

`VF_GATEWAY_WORKERS` 可设 1–8，保留默认 1。Linux 多线程监听同一端口时，上游连接额度按线程拆分向上取整，回流并发、速率和故障冷却由全部线程共享。正常部署使用容器网关。线程和网络路径的压测入口见[统一入口对照与故障验证](../perf/queued-claim.md#统一入口对照与故障验证)。

默认 `VF_GATEWAY_ROUTING=true`。网关按公开活动详情中的已发布通道选择上游，合并同一活动的并发查询，最多缓存 4,096 条路由。缓存不包含库存和用户凭据。登录、直领、门店、管理和 Broker 走普通 API。SQL 领券、按活动找回回执及回执内的 `/hot/` 结果地址走热门 API。旧结果地址优先按最近 65,536 个 SQL 领取号分流，未命中时仍可由普通 API 查询。鉴权、票据验证、CSRF 和库存校验均由应用执行。

- **热门实例失联。** 网关不会重放领券 POST。连接失败后短暂限制新申请，客户端遇到 503 或丢失响应应先[按活动找回本人结果](api.md#领取与查询)。热门查询可回流到普通 API，每个网关最多并发 4 个，令牌桶默认每秒补 12 个、最多积累 12 个，`VF_GATEWAY_RECOVERY_RATE=0` 关闭回流。超额返回 503 和 `Retry-After`。普通上游返回的业务错误原样传递。
- **主动回退。** 先将热门流量降至普通 API 可承担的水平，再设置 `VF_GATEWAY_ROUTING=false`，使用下方 Compose 参数重建网关。此时所有请求经网关直达普通 API，旧前缀仍可用。恢复时撤销该覆盖并重建网关。这个开关不改活动通道，Broker 灰度另见下一节。
- **完全绕过网关。** 如需恢复原来的双入口部署，在维护窗口先降流并让客户端切回原查询地址，再运行 `.\start.cmd -DirectEntry`。8080 直接连接普通 API，客户端将 SQL 申请、结果和等待请求显式送至 8082。原网关回执中的 `/hot/api/...` 要改用 `/api/...`，领取号、会话和票据保持不变。可组合 `-Legacy`。重新运行 `.\start.cmd` 恢复统一入口。此次切换会重建普通 API，安排短暂中断。
- **角色隔离。** 仅普通 API 运行全局统计和对账。热门和 SQL Worker 设置 `VOUCHERFLOW_METRICS_ENABLED=false`、`VOUCHERFLOW_RECONCILIATION_WORKERENABLED=false`，各自请求和提交计数仍保留。无供应商能力的实例不接供应商对账。多实例接管要保证至少还有一个有供应商能力且开启调度的实例，生产租期 120 秒。履约每实例总并发 4，重试与查单最多占 2 个，分别用 `VOUCHERFLOW_FULFILLMENT_CONCURRENCY` 和 `VOUCHERFLOW_FULFILLMENT_RETRYCONCURRENCY` 配置。

在项目根目录 PowerShell 执行网关重建。已有活动仍由原引擎处理，切换后用原会话和旧回执抽查一次。

```powershell
. .\scripts\lib\project-runtime.ps1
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

### 发布前的通道检查

从管理端的 `GET /api/admin/campaigns` 或单个活动详情核对 `claimMode`、`claimEngineVersion`、`claimDispatch` 和 `claimRouteIssue`。首次发布时校验部署是否提供所选通道。缺少通道返回 409，草稿可继续修改。检查只读取配置，Broker 短暂离线或 Worker 正在重启不会改变已发布的路由，服务可用性仍需单独监测。

| 领取通道 | 未声明跨进程能力时的本机要求 | 多进程部署的声明 |
| --- | --- | --- |
| 计数桶 Broker | 启用消息服务和生产、消费，消费引擎为 `COUNTER` | `VF_CLAIM_COUNTER_ROUTE_ENABLED`，独立消费者编排已声明 |
| 库存单元 Broker | 启用消息服务和生产、消费，开启专用生产，消费引擎为 `UNIT_POOL` | `VF_CLAIM_UNIT_POOL_ROUTE_ENABLED`，仅[专用编排](../deploy/compose.claim-unit-pool.yaml)为独立入口声明 |
| SQL 持久待办 | 启用 SQL 受理和 SQL Worker | `VF_CLAIM_INBOX_ROUTE_ENABLED`，默认和 Legacy 编排均声明 |

自定义分进程部署应在提供管理 API 的进程声明整条通道。显式 `false` 禁止发布该通道的新活动，显式 `true` 前应核对入口、结果查询、消费端及所需的 Broker 主题和消费组。声明本身不会创建资源。引擎 2 还需开启 `VF_CLAIM_UNIT_POOL_PUBLICATION_ENABLED`。直领不依赖排队通道，供应商活动仍需满足供应商配置要求。

切换部署前，分页检查已发布活动的 `claimRouteIssue`。发现缺项时先恢复原通道，抽查旧领取号并核对积压。若尚在草稿阶段，默认部署下只填引擎 2 会选中未提供的专用 Broker 通道。需要 SQL 时，将草稿明确改为 `2 + SQL_INBOX` 后再发布。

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
| `VF_LOGIN_LIMIT` | 登录来源 IP 每分钟总额度，默认 30。按共用出口的开场规模和重试量设置 |
| `VF_LOGIN_ACCOUNT_LIMIT` | 同一 IP 内单个账号每分钟额度，默认 10。不同来源独立计数 |
| `VF_CACHE_ENABLED`、`VF_RATE_LIMIT_ENABLED` | 缓存和入口保护开关 |
| `VF_CLAIM_CAMPAIGN_LIMIT` | 普通直领（DIRECT）单活动固定窗口额度，默认每秒 100 次 |
| `VF_CLAIM_QUEUED_RATE`、`VF_CLAIM_QUEUED_BURST` | 每个排队活动使用独立令牌桶。默认每秒补充 1,300 个，容量 1,300 个。两个入口共用该额度 |
| `VF_MESSAGING_ENABLED`、`VF_CLAIM_CONSUMER_ENABLED` | 启用 RocketMQ 领取链路、运行本实例的 Broker 消费端。常规 Compose 启动默认开启 |
| `VF_CLAIM_TICKET_SECRET` | 启用排队领取时设置，所有实例共用至少 32 字节的签名密钥 |
| `VF_CLAIM_SERVICE_RATE`、`VF_CLAIM_QUEUE_BUDGET` | Broker 路径按 500 × 7 秒计算全局上限，共 3,500 个发送中及已确认名额。占用达到 75% 后，已占一半名额的活动暂停新入队。这是准入配置，实际消费能力需另行测量 |
| `VF_CLAIM_CONSUMER_THREADS` | 每个 Broker 消费实例的并发数，默认 4 |
| `VF_CLAIM_WORKER_BATCH_SIZE` | Broker 计数桶每个事务最多处理的笔数，范围 1–4，默认 1。只合并同次拉取中相邻的首次投递，按消息数取得速率额度，库存不足或领取重复时回到逐笔处理 |
| `VF_CLAIM_WORKER_BUCKET_GROUPS` | 开启后按活动和首选库存桶分组，每批最多 2 笔，每实例并行事务数受消费线程数和连接池共同约束。关闭后使用原批大小 |
| `VF_MYSQL_GROUP_NO_DELAY_COUNT=0` | 主库 binlog 组提交等待保持 2,000 微秒。0 禁用按事务数提前结束等待，设为 4 则组内达到 4 笔时结束等待，不降低双 1 持久化级别。修改后需重建主库容器才生效。参见[隔离对照与限制](../perf/queued-claim.md#mysql-提交与连接池复测) |
| `VF_WRITE_ISOLATION_ENABLED`、`VF_REDEEM_CONNECTIONS`、`VF_DIRECT_CONCURRENCY` | 主应用默认划出 2 条核销连接，直领配置上限为 8。开启写隔离、事务级许可且突发等待大于 0 时，实际直领上限取配置值和 `max(1, 通用池大小 − 1)` 的较小值，查看 `vf.claim.direct.limit`。例如总池 9 条、核销 2 条，直领最多 6 笔并行，给查券和后台履约留出余量。通用池只有 1 条时仍可直领。队列容量按配置上限计算。独立 Worker 使用自己的连接池 |
| `VF_DIRECT_BURST_WAIT_MS=0` | 0 保留 Compose 原有的 5 ms 等待。启用写隔离后，1–200 ms 最多允许 `min(VF_DIRECT_CONCURRENCY, 6)` 人排队，201–500 ms 允许 `2 × min(VF_DIRECT_CONCURRENCY, 8)` 人。每次写事务开始前公平排队，队满或超时返回 429。重试另计，回查仍用原时限。观察 `vf.claim.direct.waiting` 和 `vf.claim.direct.wait.granted` |
| `VF_CLAIM_STATUS_CACHE_ENABLED`、`VF_CLAIM_STATUS_DB_CONCURRENCY` | API 和 Worker 同时开启后，状态查询优先读本人领取结果缓存。临时状态有效 2 秒，终态 10 分钟。每台 API 默认允许 4 个并发回源，同一领取合并查询 |
| `VF_CLAIM_INBOX_WAKEUP_ROWS=0` | 集成受理按活动合并提示，从首笔成功提交起计时 24 ms。0 仅定时触发，正数表示累计新增待办达到该值可提前提示，回放和回滚不计入。多活动各自计时。观察热门 API 的 `vf.claim.inbox.wakeup.rows`（生效值）、`vf.claim.inbox.wakeup.early`（提前发布尝试）及 `vf.claim.inbox.wakeup.errors`（发布异常）。消息丢失由 Worker 每 100 ms 扫描主库兜底。调整后重建受理 API。 |
| `VF_CLAIM_RESULT_WAIT_ENABLED`、`VF_CLAIM_RESULT_WAIT_SUBSCRIBE_ENABLED` | 默认开启有界等待。两个 HTTP 入口订阅结果通知。SQL Worker 在提交后发出唤醒信号，自身关闭订阅 |
| `VF_CLAIM_RESULT_VOUCHER_BATCH_SIZE` | `includeVoucher=true` 的本人券详情读取，两个入口每批最多 32 笔 |
| `VF_LOCAL_SINGLE_LEDGER` | 默认开启，新建本地活动使用版本 2，每次发券在同一事务写入一条含实际桶号的 `LOCAL_ISSUE`。关闭后新活动使用版本 1。在途与历史数据按各自活动版本处理 |
| `VF_CLAIM_FEEDBACK_MODE`、`VF_CLAIM_FEEDBACK_CAMPAIGNS`、`VF_CLAIM_FEEDBACK_MAX_RATE` | 默认 `enforce`，最大建议额度 1,100。只对列表中的 Broker 活动执行动态准入，默认列表为空。灰度活动共享每秒额度，单场上限为其 75%。设为 `observe` 仅观察，`fixed` 回到固定预算 |
| `VF_CLAIM_WORKER_RATE` | Broker 计数桶消费者默认每秒启动 80 笔，4 条线程共享时隙。SQL Worker 的并发与批量由独立的待办参数控制 |
| `VF_MQ_ENDPOINTS` | RocketMQ gRPC Proxy 地址 |
| `VF_SUPPLIER_ENABLED`、`VF_SUPPLIER_URL` | 供应商履约开关与地址 |
| `VF_SUPPLIER_API_TOKEN`、`VF_SUPPLIER_CALLBACK_SECRET` | 请求凭证与回调签名密钥 |
| `VF_RECONCILIATION_BATCH_SIZE` | 对账批次大小，默认 200，范围 1–1000 |

容器部署启用 `VF_RATE_LIMIT_ENABLED`。登录在认证前用 Redis 原子检查两项额度，只有同时放行才扣减。认证失败计数，限流拒绝不续期。账号与登录查询使用相同的去空格、转小写规则。两项同时超限时按较晚恢复的窗口返回 `Retry-After`。监测拒绝时区分 `login` 和 `login_account`。Redis 不可用时登录限流返回 503。滚动更新期间旧实例仍可能按原来源上限拒绝，所有处理登录的实例应使用同一配置。

两种领取方式都按固定窗口限制同一用户在同一活动的请求，默认每秒 2 次。Broker 请求通过用户与活动限流后，还要检查全局待处理量、该活动的占用份额和最老已确认申请的等待时间。SQL 待办请求通过相同的用户及活动限流，再用数据库名额约束已受理未完结的申请数。

领取进度查询默认启用动态间隔。Broker 申请处于 `QUEUED` 时，API 用 Redis 已确认集合中的排名和 `VF_CLAIM_SERVICE_RATE` 估算下次查询时间，并按领取编号分散同批请求。队首、查不到排名或读取排名失败时提示 1 秒。SQL 待办使用 1 秒轮询提示，有界等待接入见查询协议。[轮询实现](../src/main/java/com/example/voucherflow/queue/ClaimPollDelay.java) · [查询协议](api.md#领取与查询)

例如，将 `VF_CLAIM_QUEUED_RATE=80`、`VF_CLAIM_QUEUED_BURST=200` 写入项目的 `.env` 并重新创建 API 容器后，每个排队活动的满桶可供 200 次请求取用，用掉的令牌按每秒 80 个补回。直领活动继续使用 `VF_CLAIM_CAMPAIGN_LIMIT`。从旧配置升级时，如曾专门为热门流量调高该变量，将热门额度分别填入速率和容量，并为直领设置所需的固定窗口额度。

基础容器配置位于 `deploy/compose.container.yaml`，主应用访问容器内 MySQL、Redis、Broker 和供应商，回调访问 `app:8080`。宿主机调试使用 `deploy/rocketmq/broker.conf`，容器路由使用 `broker-container.conf`。`local` profile 允许 HTTP Cookie，生产使用 HTTPS 与密钥注入。

### 将抢券消费与 HTTP 分进程

本节仅适用于原有独立 Broker 计数桶消费者。该组合使用 Redis 会话，API 连接池为 16，消费实例为 6。下面的命令假定原环境的依赖、主题、数据库和应用镜像已就绪。请沿用原项目名。若在同一项目下使用默认部署，切换前先处理存量 SQL 活动，两套配置会重建同名的 `app`，且旧配置不会启动 SQL Worker。

```powershell
$stack = @('-p','voucherflow-local','--profile','linux','-f','compose.yaml','-f','deploy/compose.container.yaml','-f','deploy/compose.claim-workers.yaml')
docker compose @stack up -d --no-deps --no-build app claim-worker
docker compose @stack ps
```

启用最多 4 笔合并提交时，将项目 `.env` 中的 `VF_CLAIM_WORKER_BATCH_SIZE` 设为 `4`，并用上面的 Compose 配置重新创建消费实例。例如双实例部署执行 `docker compose @stack up -d --no-deps --no-build --scale claim-worker=2 claim-worker`。切回逐笔模式时改为 `1`，再执行同一命令。[小批发券与连接诊断](../perf/queued-claim.md#local-batch)

退出独立消费部署前，确认对应活动已停止接收新申请且积压已处理。使用 `docker compose @stack stop claim-worker` 停止旧消费者，避免切换后与主应用重复占用连接。

要使用门店混合负载的优化配置，在上述 `$stack` 后追加 `-f deploy/compose.claim-optimized.yaml`。它启用双 Worker、同桶最多两笔、API 核销预留、状态缓存和新建本地活动的单流水。先将本次代码构建到 API 镜像，Worker 共用该镜像。

```powershell
$stack += @('-f','deploy/compose.claim-optimized.yaml')
docker compose @stack build app
docker compose @stack up -d app claim-worker
docker compose @stack ps
```

这套独立 Broker 编排的动态准入默认观察。`start.cmd` 的 Broker 反馈仅对配置列表中的活动执行，SQL 准入模式由 `VF_SQL_ADMISSION_MODE` 另行控制。核对 `vf.claim.feedback.recommended.rate` 后，在项目 `.env` 填入 `VF_CLAIM_FEEDBACK_MODE=enforce` 和 `VF_CLAIM_FEEDBACK_CAMPAIGNS=活动ID列表`，重新创建 API 和 Worker。按需关闭对应开关即可回退。已创建的版本 2 活动仍需要支持 V15 的应用与 Worker 办理和对账。[本机验收数据](../perf/queued-claim.md#store-concurrency)

部署多个 Broker 消费实例时，用 `VF_WORKER_DB_CONNECTIONS` 限制单实例的连接数，按实例数核算数据库连接总量。复测时分开观察新实例首轮和后续轮次，见[带真实轮询的容量对照](../perf/queued-claim.md#queue-capacity)。

要单独验证首次状态查询的退避，可给 API 设置 `VF_CLAIM_INITIAL_POLL_BACKOFF=true`。默认关闭时，排队受理回执提示 1 秒后查询；启用后，根据刚确认的队列位置提示 1–3 秒。两种情况下，后续未决 GET 均可按 1–5 秒动态提示。[首轮逐秒测量](../perf/queued-claim.md#cold-worker)

### 库存单元引擎试运行

**历史 Broker 单元池活动**使用 `claimEngineVersion=2` 和 `claimDispatch=BROKER`。默认部署与 `-Legacy` 都保留 Broker 计数桶消费者，历史单元池仍需要独立的 Broker 生产端和 `claim-unit-worker`。这套旧配置与默认配置共用 `claim-hot-api` 服务名和 8082 端口。若还有此类活动接收申请或存在积压，请先保留原部署。直接切换会替换原热门入口，旧单元池主题将失去生产端。

以下命令在原独立部署中使用，假定同版本镜像和依赖已就绪，库存单元池已完成 V16 迁移。沿用原项目名，初始化专用主题 `vf_claim_unit_requests` 和消费组 `vf_claim_unit_workers`。

```powershell
$unitFiles = @('compose.yaml', 'deploy/compose.container.yaml',
    'deploy/compose.claim-workers.yaml', 'deploy/compose.claim-unit-pool.yaml')
.\scripts\ops\mq-bootstrap.ps1 -ComposeFiles $unitFiles -Project voucherflow-local -UnitPool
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

## 日常验证

在项目根目录使用 PowerShell 7。演示会通过 HTTP 在本地服务创建业务数据。先按[启停说明](#启停与环境)启动，门店和店员由管理 API 创建。三个场景都支持 `-BaseUrl`、`-AdminPassword` 和 `-UserPassword`。`Supplier` 还支持 `-SupplierUrl` 和 `-SupplierToken`。脚本优先使用显式传入的凭证，其次读取进程环境变量，缺少时再从本地 `.env` 补齐。

| 命令 | 核对结果 |
| --- | --- |
| `.\scripts\demo.ps1 -Scenario Flow` | 跨店核销遭拒，同店并发核销共用首次回执，`ClaimReplay` 和 `Consistent` 均为 `true` |
| `.\scripts\demo.ps1 -Scenario Queued` | 根据受理凭据查回本人券，核对 `ClaimId`、`OrderId`、`VoucherId` 和 `Consistent` |
| `.\scripts\demo.ps1 -Scenario Supplier` | 先用 `.\start.cmd -Faults` 启动。模拟响应丢失和明确拒绝，分别核对 `Confirmed` 和 `Released`，完成后重新运行 `.\start.cmd` 关闭故障接口 |

下列检查按需独立运行。`Core` 和 `Recovery` 会清理构建目录，先保存需要保留的 `target/` 报告。

| 命令 | 检查范围 |
| --- | --- |
| `.\scripts\verify.ps1 -Suite Core` | 默认套件。先检查压测输入归并，再对主应用和供应商模拟器执行 Maven `clean verify`，核对单元和集成测试报告 |
| `.\scripts\verify.ps1 -Suite Messaging` | 消息重投、积压限流及 Broker 故障期间的直接领取与核销 |
| `.\scripts\verify.ps1 -Suite Recovery` | 进程中断恢复与跨进程协作 |
| `.\scripts\verify.ps1 -Suite Repair` | [HTTP 对账修复与幂等回放](#对账与修复) |
| `.\scripts\format.ps1 -Check` | 仅检查格式，去掉 `-Check` 会格式化文件 |

登录、交班、数据库升级与恢复见[专项演练](#两店营业日和恢复演练)。需要复现性能结果时，按[压测指南](../perf/README.md)选择独立场景。

## 健康与故障

`/actuator/health/liveness` 检查进程存活，`/actuator/health/readiness` 检查主库就绪。供应商探针为 `:8090/actuator/health`。探针只反映服务状态。领取、发放、核销和对账需要通过[业务演示](#日常验证)验证。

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
| `vf.claim.inbox.admission.combined`、`vf.claim.inbox.admission.fresh` | 集成受理路径中，前者计活动加锁与旧申请探测的合并查询尝试，后者计确认整批均为新申请、跳过单独领取号查询的次数。按相同时间段取增量，含重试，不代表成功提交数。部分回放仍须逐笔核对原领取号。 |
| `vf.fulfillment.paused`、`vf.fulfillment.oldest.reservation.seconds` | 暂停任务与最老预留年龄 |
| `vf.reconciliation.open` | 存在 OPEN、NEEDS_RECHECK 或 REVIEW_ONLY 差异的订单数，同一订单多次扫描只计一次 |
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

1. 先核对计划数、实发数、限流与技术错误，再检查客户端调度延迟和跨主机校时。按[验收口径](../perf/queued-claim.md#统一网关六轮)分开看受理、提交和本人见券时间。
2. 受理慢时，Broker 路径依次检查预约、发送确认和 Redis 登记，SQL 路径检查待办写入、名额和批大小。详见[入口分段诊断](../perf/queued-claim.md#开场定位与门店拒绝)。
3. 如果普通领取和查券也变慢，对照 API 连接池占用、等待线程数和 MySQL 提交耗时。若提交与 Broker 确认同步变慢，再检查宿主机磁盘写延迟。

## 对账与修复

需要发现供应商单边订单、重复行或凭证错配时，使用[双向对账单](supplier-contract.md#双向对账单)。按账期创建 UUID 批次，重复调用推进接口，进入宽限期后按 `checkAfter` 续跑。只有具备 `repairDiffId` 的差异才可接入下面的修复流程。

先在副本验证 [V20](../src/main/resources/db/migration/V20__reconciliation_run_queue.sql) 的建索引时间，迁移完成后更新所有扫描进程。旧任务和旧版新写入的 READY 行按 `cutoff_at` 入队。新任务和未完成批次使用 `queued_at`，租约到期的任务按 `lease_until` 参与同一排序，同一时刻按任务号排序。多实例跳过已锁定行。混用旧扫描进程时仍可能优先领取小编号任务，回退应用保留新增列和索引。

默认一次调度处理一个批次，结束后等 3 秒。轮转只影响先后顺序，未改变单批规模、续租和差异提交条件。排查等待时核对可处理的活动类型、`claimable_at`、最近已提交游标、租约和供应商请求耗时。禁止通过清空游标或强改租约抢占运行中的任务。

收到排队领取编号时先查 `GET /api/admin/claims/{claimId}`，取得订单编号后用 `GET /api/admin/fulfillments/{id}/timeline` 按订单查看申请、供应商尝试、回执和出券时间。批量查积压用 `GET /api/admin/fulfillments/overdue?ageSeconds=300`，可加 `campaignId` 缩小范围，按 `nextAction` 进入对账、修复预览或人工核查。[运营接口](api.md)

先核对活动本地账本，再创建持久对账任务。普通 `stats` 包含门店归属检查。结算或调查时可用管理员身份调用[按活动深度诊断](api.md#活动对账)，核对通知、SQL 待办、决定和名额。优先按返回的定位编号查证，诊断不会修改记录。扫描冻结订单 ID 上界，按批记录差异。持续业务期间需要复扫，最终核对前停止新增申请并等待在途事务结束。

升级后，按活动对存量待复查订单发起新一轮对账。供应商新终态提交时会复核存量差异，后续扫描可补查终态之后才记录的差异。核实 `resolvedAt`、差异证据、订单时间线和当前待办订单数。原命令回执保留执行时的结果。若历史成功观察缺少券号指纹，或存在相反终态、不同券号、已过期才出券等风险，转人工核查。不要因重复扫描或重放命令重复发券、释放库存。

修复先调用 `repair-preview`，再提交 `expectedRevision`、固定 `commandId` 和原因。版本冲突需重新取证；重复命令返回原审计回执。矛盾回执与终态冲突进入 `REVIEW_ONLY`，不覆盖已有事实。

```powershell
.\scripts\verify.ps1 -Suite Repair
```

该验证使用隔离测试库，结果写入 `target/repair-demo/result.json`。本地库存按活动分桶扣减，供应商按活动限制预留量。

## 两店营业日和恢复演练

在仓库根目录用 PowerShell 7.2+ 分项运行 [verify.ps1](../scripts/verify.ps1)。需要项目 JDK、可用的本机 Docker 和对应镜像，登录演练还需要宿主 Node。各项在临时环境创建测试数据，报告在主应用 `target` 下。登录和对账专项会先打包当前应用。重新运行同一专项会更新其报告，执行清理构建前保留需要对照的脱敏结果。

| 命令 | 模拟的业务事件 | 结果位置 |
| --- | --- | --- |
| `./scripts/verify.ps1 -Suite BusinessDay` | 甲店直领、排队、供应商晚到，乙店核销和跨店拒绝。两店交班、调店与撤权，分别验证停用和领取截止 | `business-day/result.json` |
| `./scripts/verify.ps1 -Suite Login` | 两个应用进程和 Node 网关，真实店员共用出口登录、两级限流、CSRF、续期、登出和按活动找回 | `login-recovery/result.json` |
| `./scripts/verify.ps1 -Suite SqlRecovery` | 复制切换、仅快照、快照加多段归档日志，另执行下方三个真实命令并验证截止点 | `sql-inbox-recovery/result.json` 和同目录 `commands.json` |
| `./scripts/verify.ps1 -Suite BrokerRecovery` | 暂停确认、租约到期接管、真实 Broker 发送、Redis 拒写、重投和死信，另断开 Redis 验证清单合并与重建 | `broker-recovery/clients.json`、`broker-recovery/result.json`、`broker-inventory.json`、`broker-send-contention/` |
| `./scripts/verify.ps1 -Suite BrokerLoad` | [V21 与门店混流对照](#v21-与门店混流对照)，分别跑正常与过载两档 | `broker-store-load/normal.json`、`broker-store-load/stress.json` |
| `./scripts/verify.ps1 -Suite SqlArchive` | 时效、留存、三个位点、归档重启与轮转、只读目录发现与独立离线恢复，需要 Node 22+ 与本机缓存的网关镜像 | `sql-archive.json` |
| `./scripts/verify.ps1 -Suite StoredUpgrade` | V17 至 V21 逐版升级，停写快照还原和接新单后的网关与草稿策略回退，需要宿主 Node | `stored-data-upgrade/result.json` |
| `./scripts/verify.ps1 -Suite SupplierBacklog` | 慢受理、查单 429、重复回调、恢复后接新单，按原请求号核对两个数据库 | `supplier-backlog/*-clients.json`、`supplier-backlog/result.json` |
| `./scripts/verify.ps1 -Suite Reconciliation` | 迁移与旧版写入、单进程轮转、持续到达、并行核销、过期租约拒写和独立 Docker 内网 JVM 接管 | `reconciliation-contention/result.json` 和 `reconciliation-takeover.json` |

**开店和交班。** 升级到 V19 后，管理员为两店分别创建店员。按[班次查询](api.md#店员撤权与交班)固定起止时间，按唯一核销回执交班，重扫不能再次计数。比较两店时沿用同一 `asOf`，按门店和活动核对有效未用、已用、过期未用和未决订单。历史账本若有异常，结合活动诊断定位，禁止直接补发。停用账号在下次核销或查班次时被拒，已有登录会话不会被批量删除。滚动升级时先确保所有承接核销的实例都已支持停用判断，再执行撤权。

**找回。** 排队的 202 使用同站回执地址和原会话查询。响应丢失后找回本人原申请，直领供应商券则按活动查订单。查询临时 404、限流或服务繁忙要遵守重试提示，不自动重复领取。用管理端领取追踪的 `includeUnconfirmed=true` 查看待证状态。消费决定尚未出现时，保留客户端回执并复查 Broker 和积压。登录演练只在隔离环境信任回环代理，实际部署要核实代理来源和直连边界，不能信任客户端自填的转发头。

**恢复核账。** 分开记录允许新单、原号全部可查和账实核清三个时刻。以发送清单核对已收到的 202，再从已提交的记录反查丢响应的请求。区分缺少 Redis 索引和缺少消息。恢复供应商业务时优先核对原请求号和已存回调，查单受限不释放预留。对账接管需保持截止范围、已提交游标和原账目快照，旧租约不得写回。

SQL 专项包含预期的负例。快照后的申请不会出现在只恢复快照的数据库，`recoveredAll=false` 和逐笔缺口是正确检测结果。停止受影响活动新受理，保留现场，先核实源库、日志位点和回执，再决定补齐范围。其他活动可以接单不代表旧单已经恢复。此演练不改变日常配对快照的排空条件。

## 备份与恢复

### 主库快照与日志补齐

[sql-log-recovery.ps1](../scripts/recovery/sql-log-recovery.ps1) 适用于项目 MySQL 8.4 主库 `voucherflow`，使用 ROW 日志、关闭 GTID 和默认数据目录。先确保本地已有 Compose 固定版本的 MySQL 镜像。默认从 `voucherflow-local` 项目的唯一运行中 `mysql` 服务导出。使用其他项目名时，在前两步传相同的 `-Project`。每轮使用新编号，旧的普通 SQL 备份没有起始位点，不能用于此流程。

```powershell
# 1. 源库正常运行时，导出 InnoDB 一致性快照并记录日志起点
.\scripts\recovery\sql-log-recovery.ps1 -Action Snapshot -Run day01
# 2. 在源库可用、所需日志尚未清理时，封存至当前已提交位点
.\scripts\recovery\sql-log-recovery.ps1 -Action Archive -Run day01
# 3. 可在源库离线后执行，只创建全新无网络的核账容器
$result = .\scripts\recovery\sql-log-recovery.ps1 -Action Restore -Run day01
$result
docker exec $result.container sh -ec 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -D voucherflow -e "SELECT COUNT(*) FROM claim_inbox"'
```

从快照至归档期间避免 DDL、重置日志或更换主库。需要严格截止时，归档前暂停所有写入并等在途事务提交。上面的 `Archive` 命令每轮只封存一次。定期封存见[自动归档与异地取回](#自动归档与异地取回)。源库损坏前未归档的写入和归档截止点以后的写入均无法由本轮恢复。保护好 `.local/recovery/<Run>/sql-log/` 下的 SQL、日志和清单，其中包含业务数据，只使用可信来源的完整归档。校验失败应保留现场查找原始文件，不要重算清单跳过检查。

还原时先校验快照和连续日志段的 SHA-256，再用容器内临时 MySQL 读取归档副本，限定主库和结束位点。确认执行位点、移除复制通道并核验迁移历史后返回 `AWAITING_RECONCILIATION`。脚本不开放端口、不启动业务、不切换流量。上面的计数只验证连接。按客户端清单和原用户逐笔核实已受理与丢响应申请，检查决定、占用名额、库存、售罄标记和核销回执。对缺口活动保持停写，外部供应商、Broker 和 Redis 另行核对。

成功后容器仅供临时核账，停止时会自动销毁。确认已保存所需结果且无需保留临时库后，用 `docker stop $result.container` 结束本轮。宿主归档仍保留。配对演练继续使用下方原流程。

### 自动归档与异地取回

先按上节执行一次 `Snapshot`。同一轮选择单次 `Archive` 或 `AutoArchive`，后者按顺序保存多个可独立选择的位点，共用一份快照。以下命令从仓库根目录执行。

```powershell
# 只在本地封存，先跑两轮检查。常驻运行省略 -Cycles
.\scripts\recovery\sql-log-recovery.ps1 -Action AutoArchive -Run day01 -IntervalSeconds 60 -Cycles 2
# 按输出选择已封存的位点。示例编号应换成本轮真实值
$point = '000003-0000000451'
.\scripts\recovery\sql-log-recovery.ps1 -Action Verify -Run day01 -Checkpoint $point
$result = .\scripts\recovery\sql-log-recovery.ps1 -Action Restore -Run day01 -Checkpoint $point
```

- 定时进程每轮结束后再等 `IntervalSeconds`（默认 60 秒）。`-Cycles 0` 持续运行，同一轮次只允许一个进程持锁。可由已有任务管理器守护，或定时执行 `-Cycles 1`。常驻模式遇错告警并重试，有界模式遇错退出。未安装系统定时任务。
- 每轮核对主库身份、已归档前缀、连续段、末段长度和摘要，封存后才发布到 `sql-log/checkpoints/<位点>/`。起点之后缺段或发现日志回退时保留最后可用位点，暂停自动切换，查原段和源库身份。未发布的临时目录不能用于恢复。不要以新快照覆盖存在缺口的一轮。
- 每轮记录 `state`、`checkpoint`、采样前的 `observedAt`、封存时间 `archivedAt` 和轮询结束时间 `checkedAt`。仅异地块和索引回读成功才记录 `verifiedAt`。无新写入时再次观察到相同位点，更新可覆盖的时间，保留原封存时间。移交失败会留下 `DELIVERY_FAILED`，仅有本地成功无法证明异地可用。
- 每个位点在本地保留完整日志集，重复核验和存储随日志增长。建议每日新建快照轮次，按写入量缩短，保留上一轮至新轮本地和异地均验证成功。按业务留存期规划不可变存储、容量和密钥版本。脚本不自动删除历史备份。每月及版本切换前，从异地独立取回并做一次离线核账。

**异地端配置。** [传输脚本](../scripts/recovery/sql-offsite.ps1)需要 PowerShell 7.2+ 和 Node 22+。选用异地独立账户下的 HTTPS 对象服务或代理。要求按对象名支持 GET、带 `If-None-Match: *` 的 PUT、读后写入可见、缺失返回 404，已存在拒绝覆盖。给写端授予读取与新建权限，恢复端只读，禁删和留存锁由存储端实施。部署时通过受控运行环境注入下表参数，勿将凭据写入仓库、脚本、命令行或演练报告。

| 变量 | 用途 |
| --- | --- |
| `VF_SQL_BACKUP_URL` | 专属 HTTPS 前缀，无尾斜杠、用户信息、参数或片段 |
| `VF_SQL_BACKUP_TOKEN` | 该端点的 Bearer 访问令牌 |
| `VF_SQL_BACKUP_KEY` | 独立随机 32 字节密钥的标准 Base64 值，另库存放并演练取回。换密钥时换轮次，保留旧密钥至对应留存期结束 |
| `VF_SQL_BACKUP_KEY_VERSION` | 可选，1～64 位字母、数字、点、下划线或短横线。新索引默认 `default`，指定后仅接受同版本的认证索引。轮换时换轮次和存储前缀，保留旧映射 |
| `VF_SQL_BACKUP_CA_PEM` | 可选，私有 CA 的 PEM 内容。仍校验证书与主机名 |

```powershell
# 归档成功后移交。先确认上面的本地轮询进程已退出
$send = {
    param($runId,$checkpointId)
    .\scripts\recovery\sql-offsite.ps1 -Action Publish -Run $runId -Checkpoint $checkpointId
}
.\scripts\recovery\sql-log-recovery.ps1 -Action AutoArchive -Run day01 -OnCheckpoint $send -Cycles 1
# 也可按明确位点补传。取回时用全新目录，源主库可以离线
.\scripts\recovery\sql-offsite.ps1 -Action Publish -Run day01 -Checkpoint $point
.\scripts\recovery\sql-offsite.ps1 -Action Fetch -Run day01 -Checkpoint $point -ToRun recovered01
$copy = .\scripts\recovery\sql-log-recovery.ps1 -Action Restore -Run recovered01 -Checkpoint $point
```

[传输端](../scripts/recovery/sql-offsite.mjs)按最多 4 MiB 分块，使用 AES-256-GCM 加密并绑定对象名。每块回读校验后才发布加密清单。重复发布会读取并复核已有对象，需预留回读带宽。移交失败时本地归档仍可用，下一轮重传当前最新位点。若要求每个位点都留存，按交付回执补传未交付位点。另保存可访问的轮次、位点和密钥版本目录。取回会先验证认证标签、块摘要、快照和位点清单，再移入新目录。加密仅覆盖传输到对象库的内容，本地 SQL 和日志仍需受控保管。

#### 时效和留存检查

```powershell
# 传入同一主库的轮次，按从旧到新排列。只有一轮时用 -Runs day01
$check = .\scripts\recovery\backup-policy.ps1 -Runs day01,day02 -IntervalSeconds 60 -MaxLagSeconds 180 -KeepHours 24 -DailyDays 7
$check | ConvertTo-Json -Depth 6
if ($check.state -ne 'HEALTHY') { throw ($check.alerts -join ',') }
```

- [检查脚本](../scripts/recovery/backup-policy.ps1)对每个位点重新核验快照、日志和回执摘要。默认两倍轮询间隔未见心跳、本地或已移交的采样超过 180 秒、最新回读过期、交付落后、文件异常均告警并冻结回收。参数按业务允许的损失窗口和实际移交成本调整。接入独立监控，并监测主机失联、主库日志到期与剩余空间。检查会读取全部所选归档，先测开销再设频率。
- 最近 24 小时全留，含今天在内的 7 个 UTC 日每天保留末个已验证点。另保留每轮末点及无回执的点。旧点若已超过回读期限会标为 `RECHECK`，按原轮次和位点重新执行 `Publish` 再检查。`candidates` 仅供审核，脚本不执行删除。人工回收前核对存储端留存锁及独立还原结果，保留仍被引用的快照、块和解密密钥。生产对象过期策略需在存储端配置。

#### 从独立目录恢复

恢复端只需要项目脚本、所需镜像、读凭据和独立保管的密钥。目录接口使用 `GET <前缀>/?indexes=1&cursor=`，返回 `{"indexes":["day01-000003-0000000451.index"],"next":null}`。下一页用非空游标，末页为 `null`。每页只列索引文件名。先验索引再按源观测时间排序，损坏、缺失或版本不符的条目在 `rejected` 中单列。目录无可用项会报错。旧索引缺少时间或版本，需用独立清册核对，未指定版本时仍可按已知位点取回。

```powershell
$catalog = .\scripts\recovery\sql-offsite.ps1 -Action Catalog
$catalog.rejected
$catalog.indexes | Format-Table run,checkpoint,observedAt,archivedAt,keyVersion
# 根据独立清册核实来源、时间和允许的截止点，再明确指定。每次恢复用新目录
$point = $catalog.indexes | Where-Object { $_.run -ceq 'day01' -and $_.checkpoint -ceq '000003-0000000451' }
if (!$point) { throw 'Requested checkpoint is unavailable' }
.\scripts\recovery\sql-offsite.ps1 -Action Fetch -Run $point.run -Checkpoint $point.checkpoint -ToRun drill01
$copy = .\scripts\recovery\sql-log-recovery.ps1 -Action Restore -Run drill01 -Checkpoint $point.checkpoint
```

核对快照源身份、回执、异步任务和截止后缺口，再决定是否切换。目录可读仅证明索引可用，异地服务漏列或隐藏最新备份须由独立监控发现。取回失败时保留错误和目标位点，改选较早位点须重新评估可能损失的区间。没有目录接口时仍可凭离线清册显式取回。

本机 `SqlArchive` 用 Docker HTTPS 回环服务模拟移交，清理本轮源副本后由新进程以只读凭据取回并恢复。报告的 `ageAtStopMs` 从读取截止位点前算到发起停源，`recoveryMs` 包含目录发现、取回、校验、建库、回放和查验，扣除故意注入的错版本测试。真实跨地域网络、中断时长、对象留存锁与密钥托管需在目标环境另验。

### Broker 受理清单与回退

先在副本演练 [V21](../src/main/resources/db/migration/V21__broker_claim_admissions.sql)，再迁移主库并更新所有入口。Broker 计数桶和单元池共享 `broker_claim_admissions`。升级前只在 Redis 或消息存储中的历史申请不会被推断为已经落库。核对旧生产者退出时间、各消费组位点和死信，保留原路由、票据密钥和旧受理索引。

1. 发送前在主库登记同一活动与用户的领取号和发送租约。登记失败不发消息。在事务及事务同步外提交，等待 Broker 应答时释放主库连接。进程内同号在租期内返回结果未知，租约到期或跨进程仍由主库决定是否允许发送。
2. 收到 Broker 确认后持久化 `confirmed_at`，再维护 Redis 积压。确认写库失败时保留待核查记录，返回 `503 RESULT_UNKNOWN`。发送未确认且没有决定时不得当作已收件，也不得据此批量重发。
3. 已有决定时以 `claim_results` 和原订单为准。跟踪未决定申请时分别检查确认时间、消费位点、重试、死信和客户端凭据。Redis 仍用于准入、队龄和会话，其计数可能小于真实已确认数。清单没有替代消息存储。
4. 监控每次新发送的两次主库写入、重复请求回查开销和连接池等待。按下列只读查询与 Redis 索引及客户端回执逐笔比对，尤其关注长时间没有确认、没有决定的记录。确认记录暂不自动清理。

```sql
SELECT a.claim_id, a.campaign_id, a.engine_version, a.submitted_at, a.confirmed_at
FROM broker_claim_admissions a
LEFT JOIN claim_results r ON r.claim_id = a.claim_id
WHERE r.claim_id IS NULL
ORDER BY a.submitted_at, a.claim_id;
```

#### V21 与门店混流对照

运行 `.\scripts\verify.ps1 -Suite BrokerLoad`，按[混流对照说明](../perf/queued-claim.md#v21-与门店混流对照)核对受理、门店请求和存量待办。

- 限流或队满后 Redis 未命中时，按活动批查主库已确认的本人回执。每实例一条回查线程、至多排队 256 项，每批至多 64 项，空队列首项通常等待 6 毫秒收集同批请求。关注 `vf.claim.broker.lookup` 下的 `depth`、`rows`、`joined`、`overloaded` 和 `timeouts`。查库不确定时保留原号重试。
- 任一确认前成功、受理与最终订单归属不符、门店业务失败、旧单未完成或占位未清均停止放量。对照当前环境同负载和延迟目标判断是否降入口额度，保留 V21 已确认数据并继续消费。短时单机对照不代表长期容量。

#### 存量升级

**带数据升级和回退。** `StoredUpgrade` 专项先在 V17 保留未消费 Broker 消息、已占名额的 SQL 待办、历史通用券和仅允许查单的未决供应商订单，逐版核验至 V21。停写且没有新业务时，另在空库还原 V17 快照，核对旧记录，不启动第二套消费者和回调。该步骤只验证主库副本。

已接收新单后保留 V21 数据和实例兼容能力。先关闭入口分流，让普通入口接管旧地址和 `/hot/` 回执，再将新草稿默认切回 Broker。保持原 SQL Worker、原 Broker 主题与消费组，存量活动按原通道完成。核对旧会话、旧票据、核销回执、供应商请求号、售罄与占用名额，禁止用旧库覆盖新订单。生产切换还须另验外部供应商与消息位点。

### 普通单库备份与配对恢复

```powershell
.\scripts\recovery\backup-local.ps1
.\scripts\recovery\backup-local.ps1 -Service supplier-db
.\scripts\recovery\restore-local.ps1 -Backup .local/backups/<备份文件>.sql -Database vf_restore_check
```

单库备份保存在 `.local/backups`，附带 SHA-256。`restore-local.ps1` 用临时账户将数据导入新的 `vf_restore_` 数据库并检查迁移历史。库存汇总视图按 V13 在目标库重建，查询使用调用者的权限。

**成对恢复演练前，先排空 SQL 待办和历史 Broker 单元池积压。** 隔离恢复环境的消费者处理 Broker 计数桶消息。普通单库导出不要求排空。成对演练需要源端运行主应用、供应商、两个数据库和 Redis，保留票据签名密钥和快照时使用的应用镜像。

`snapshot-pair.ps1` 暂停 `app` 和 `supplier`，同时按项目标签记录并停止运行中的 `claim-hot-api`、`claim-inbox-worker`、`claim-worker` 和 `claim-unit-worker`。脚本复核停写后检查主库的 SQL 待办与名额。若仍有待处理申请或被占用的名额，本次演练中止，脚本会尝试恢复原运行实例。先按[排空步骤](#sql-持久待办试运行)处理，再重新演练。

成功时脚本归档双库、Broker 存储和消费位点，默认合并主库已确认未决清单和旧 Redis 索引，剔除已有决定的滞留项。`brokerInventory` 中的 `ledgerPending`、`redisEntries`、`missingFromRedis` 分别记录主库未决确认数、缓存条目数和缓存漏记数。`unconfirmedClaims` 单列未确认发送，禁止自动补投。清单的 `writersStopped` 记录参与停写的角色，`claimWorkersStopped` 统计独立消费者实例数。含 V17 表的快照另记 `sqlInbox.pending` 和 `sqlInbox.occupied`，两项均应为零。源端根据原实例 ID 重启独立入口与消费者，先前已停止的实例保持原状态。

确认所有写入口均已升级且 V21 前积压和死信已核清后，可给 `snapshot-pair.ps1` 传 `-BrokerLedgerOnly`，只从主库导出受理清单。此时 Redis 统计为空。该选项仅免除源端清单对 Redis 的依赖，登录会话、配对环境健康检查等依赖保持不变。旧库必须保留 Redis 清单。

```powershell
.\scripts\recovery\snapshot-pair.ps1 -Run drill-01
.\scripts\recovery\restore-pair.ps1 -Run drill-01 -Action Prepare
.\scripts\recovery\restore-pair.ps1 -Run drill-01 -Action Start
.\scripts\recovery\restore-pair.ps1 -Run drill-01 -Action Verify
```

`Prepare` 校验摘要和各表行数、校验值，覆盖已有的 `claim_inbox` 和 `claim_inbox_slots`，并按还原库复核 V21 对应的用户、活动和确认时间。只有已确认未决申请会重建全局与已知活动的等待索引。`Start` 在独立环境启用计数桶消费者。`Verify` 分别核对 `acceptedClaims` 和 `unconfirmedClaims` 的最终决定，仍有不确定发送时阻止通过，并核对供应商旧单与一笔新单。`sqlInbox` 仅记录停写时的检查结果，不参与积压重放。完整结果保存在 `.local/recovery/<run>/verification.json`，其中 `undecidedClaimsAtSnapshot` 是停写时已获 Broker 确认、尚待决定的数量。

演练 Broker 积压恢复时，在原分进程部署执行 `docker compose @stack stop claim-worker`，通过 API 受理一笔 Broker 计数桶领取。快照结束后用 `docker compose @stack start claim-worker` 恢复源消费者。可选参数 `-PreparePending` 会额外创建一笔待履约供应商订单。

此前的完整恢复演练使用两个独立的 Compose 项目。恢复后主库 18 张表和供应商库 4 张表的行数与校验值全部吻合。停写时有 1 笔 Broker 已确认、领取决定尚未落库的申请，恢复后持原票据查到了已发放的券。原供应商订单和恢复后新增的订单均与远端券号一致，源端双库未出现恢复环境的新订单。SQL 主库切换与在途待办恢复另见 `SqlRecovery` 专项，恢复验证须核对 MySQL 待办、占用名额和原领取编号。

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
.\scripts\ops\mq-dlq.ps1 -Action Export -Archive .local/dlq/claims.json
.\scripts\ops\mq-dlq.ps1 -Action Replay -Archive .local/dlq/claims.json
```

死信导出按 Broker 入库时间筛选，包含起始毫秒，截止毫秒归入下一窗口。读取保留原消费位点。每次导出 1–1000 条，可在归档中选择要处理的记录。重放按原 Broker、消息编号和正文核对后，发送到对应引擎的主题。库存单元引擎导出和重放均传入 `-UnitPool`，并使用独立归档路径。

进入死信的受理记录仍计入全局和所属活动的积压。该活动最老的已确认申请超过等待预算时，该活动的新申请返回 429。其他活动仍可使用剩余容量。活动按引擎版本共用相应的消费组。处理消费失败原因后重放原消息，决定提交并清理积压后，入口按当前水位恢复受理。

滚动升级时优先更新 claim-worker，再更新 API。旧版 API 在过渡期仍执行全局超龄检查。旧申请和旧配对快照继续占用全局名额，顾客重试时按原确认时间补入活动索引。新快照同时保存确认时间和已知的活动归属。

新旧消费者混部时，旧消费者可能清除全局名额后留下活动索引。新版入口发现活动队首超龄时，以全局记录校正最多八个索引项。活动达到高水位份额时，按游标再核对最多八项。积存较多时，后续请求会继续推进，期间可能短暂收到 429。真实的超龄申请仍需消费或死信重放。

在隔离的 RocketMQ 5.3.2 Broker 中写入两条测试死信，按时间窗导出其中一条并重放。目标主题实收一条，JSON 正文与原消息逐字符一致。

[详情采样](../scripts/bench/measure-detail.ps1)和[领取采样](../scripts/bench/measure-claim.ps1)的结果保存在 `.local/perf/`。[诊断脚本](../scripts/ops/collect-diagnostics.ps1)收集健康探针、容器资源及指定 JVM 的诊断信息。

[本地直领](../perf/README.md#本地门店抢券压测) · [供应商出券与故障恢复](../perf/README.md#供应商端到端领取压测) · [热门抢券与门店混合压测](../perf/queued-claim.md)
