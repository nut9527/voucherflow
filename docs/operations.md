# 运行手册

## 启停与环境

`start.cmd` 自动初始化 `.env`、打包主应用和供应商模拟器，再启动完整容器链路。再次运行会应用代码变更，保留已有凭证、数据库和消息存储。`stop.cmd` 停止项目容器，保留数据。

启停入口共用 `scripts/launch.cmd` 和 `scripts/app.ps1`，使用 Windows 自带的 PowerShell 5.1；演示、测试与运维脚本使用 PowerShell 7。

入口仅对子进程设置 `ExecutionPolicy Bypass`，不修改全局策略。双击执行后会等待按键；自动化调用设置进程环境变量 `VF_NO_PAUSE=1` 可跳过等待。组织组策略强制签名时仍需使用认可的签名脚本。

默认启用所有业务能力；`start.cmd -Faults` 额外开放故障演示接口，重新运行 `start.cmd` 可关闭。启动前释放宿主机的 `8080`、`8090` 端口。

```powershell
docker compose --env-file .env -f compose.yaml -f deploy/compose.container.yaml --profile linux logs -f --tail 100 app supplier
```

| 配置 | 用途 |
| --- | --- |
| `VF_DB_*`、`VF_SUPPLIER_DB_*` | 主库与供应商独立数据库 |
| `VF_REDIS_HOST/PORT` | 缓存与限流 |
| `VF_CACHE_ENABLED`、`VF_RATE_LIMIT_ENABLED` | 缓存和入口保护开关 |
| `VF_CLAIM_CAMPAIGN_LIMIT` | 单活动每秒领取请求额度，常规部署默认 100，分进程部署默认 1,000。队列仍按待处理量和最长等待时间限制新请求 |
| `VF_MESSAGING_ENABLED`、`VF_CLAIM_CONSUMER_ENABLED` | 启用排队领取、运行本实例的消费端（默认开启） |
| `VF_CLAIM_TICKET_SECRET` | 启用排队领取时设置，所有实例共用至少 32 字节的签名密钥 |
| `VF_CLAIM_SERVICE_RATE`、`VF_CLAIM_QUEUE_BUDGET` | 用实测的可持续消费速率和允许等待时长计算入队上限，默认 65 单/秒、40 秒 |
| `VF_CLAIM_CONSUMER_THREADS` | 每个消费实例的并发数，默认 4 |
| `VF_CLAIM_WORKER_RATE` | 每个消费实例的持续处理速率，默认 65 条/秒。线程各自按间隔处理下一条指令，多条指令可以同时开始，单个一秒窗口可能略高于设定值。各实例额度按数据库可用容量分配 |
| `VF_MQ_ENDPOINTS` | RocketMQ gRPC Proxy 地址 |
| `VF_SUPPLIER_ENABLED`、`VF_SUPPLIER_URL` | 供应商履约开关与地址 |
| `VF_SUPPLIER_API_TOKEN`、`VF_SUPPLIER_CALLBACK_SECRET` | 请求凭证与回调签名密钥 |
| `VF_RECONCILIATION_BATCH_SIZE` | 对账批次大小，默认 200，范围 1–1000 |

容器配置位于 `deploy/compose.container.yaml`，通过环境变量启用完整能力。主应用访问容器内 MySQL、Redis、Broker 和供应商，回调访问 `app:8080`。宿主机调试时使用 `deploy/rocketmq/broker.conf`；容器路由使用 `broker-container.conf`，不能混用。`local` profile 允许 HTTP Cookie，生产使用 HTTPS 与密钥注入。

### 将抢券消费与 HTTP 分进程

先用 `start.cmd` 完成建库、镜像构建和主题初始化。在项目根目录执行以下 PowerShell 命令，API 承接普通业务和入队请求，领取消费者独立运行。默认 API 连接池为 16，消费实例为 6。扩容时将各实例的连接数和领取速率相加，结合门店业务占用核算数据库预算。

常规部署用 JDBC 保存会话。分进程配置使用 `VF_SESSION_STORE=redis`，登录与 CSRF 会话保存在 Redis 的 `vf:session` 命名空间，排队入口的身份校验不占用业务库连接。该部署下所有需登录的操作依赖 Redis 可用性。切换时统一更新所有 HTTP 实例，顾客和店员需重新登录。已有订单、券和核销回执继续按原用户查询。[Spring Session Redis 配置](https://docs.spring.io/spring-session/reference/configuration/redis.html)

```powershell
$stack = @('-p','voucherflow-local','--profile','linux','-f','compose.yaml','-f','deploy/compose.container.yaml','-f','deploy/compose.claim-workers.yaml')
docker compose @stack up -d --no-build app claim-worker
docker compose @stack ps
```

退出这套部署时执行 `docker compose @stack down`。

## 健康与故障

`/actuator/health/liveness` 检查进程存活，`/actuator/health/readiness` 检查主库就绪。供应商探针为 `:8090/actuator/health`。探针不代表完整业务链路通过；使用 `demo-flow.ps1`、`demo-supplier.ps1` 验证领取、发放、核销及对账。

管理员通过 `/actuator/metrics` 查看指标：

| 指标 | 检查内容 |
| --- | --- |
| `vf.claim.queue.pending`、`vf.claim.queue.oldest.pending.seconds` | Redis 已记录 Broker 确认且消费端尚未清除的唯一申请数与最长等待秒数，每 15 秒采样 |
| `vf.claim.queue.accepted`、`vf.claim.queue.throttled`、`vf.claim.queue.decision.time` | Broker 确认发送次数、积压超预算的拒绝次数、从提交到首次领取决定的耗时。重发可产生多次发送确认 |
| `vf.claim.queue.broker.ack.time` | API 等待 Broker 确认的耗时，包含发送失败及超时 |
| `vf.fulfillment.paused`、`vf.fulfillment.oldest.reservation.seconds` | 暂停任务与最老预留年龄 |
| `vf.reconciliation.open` | 待处理差异 |
| `vf.metrics.last.refresh.epoch.seconds` | 指标是否仍在刷新；默认每 15 秒更新 |

- Redis 故障时，详情查询有界回源；登录和领取限流返回 503。
- RocketMQ 故障只影响排队领取。发送超时可重试同一活动，消费者提交领取结果和业务事务后才确认消息。启动时若 Broker 或主题初始化失败，启动脚本以直接履约模式开放门店服务；修复 Broker 后再次运行 `start.cmd` 恢复排队入口。
- 供应商结果未知时保留预留，优先查单；超出幂等期限后不重新发起 ISSUE。
- 进程恢复后依靠数据库租约和游标继续任务。回执应用失败后延迟 30 秒重试。

`mq-bootstrap.ps1` 创建主题和消费组，保留既有消费位置。使用 `mqadmin consumerProgress -n namesrv:9876 -g vf_claim_workers` 查看消费组积压。

Broker 在 `127.0.0.1:5557/metrics` 提供原生消费组指标。按 `topic="vf_claim_requests"`、`consumer_group="vf_claim_workers"` 筛选 ready 和 inflight 消息数、最老未确认消息延迟，排查重投及死信。[RocketMQ 指标定义](https://rocketmq.apache.org/docs/observability/01metrics/)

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

2026-11-28 在两个独立 Compose 项目演练。恢复后主库 18 张表和供应商库 4 张表的行数与校验值全部吻合。停写时有 1 笔已入队、尚未落库的领取，恢复后持原票据查到了已发放的券。原供应商订单和恢复后新增的订单均与远端券号一致，源端双库未出现恢复环境的新订单。

从 V11 升级时，先在旧库副本演练 V12–V14。切换窗口内停写，停止旧应用及消息处理进程，保存主库、供应商库和 Broker 配对快照。V12 迁移遗留履约任务、补齐终态通知并删除旧事件表。V13 将既有库存与订单归到 0 号桶，V14 将既有活动设为 `DIRECT`。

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

开启 `VF_MESSAGING_ENABLED=true` 的部署须在启动新版前配置 `VF_CLAIM_TICKET_SECRET`。所有实例使用同一个至少 32 字节的随机密钥，重启和恢复时沿用。`start.cmd` 会给本地已有的 `.env` 补充缺失项。仅使用 `DIRECT` 的部署可关闭消息开关。

V12 在删除事件表前，逐活动比对库存余额与流水，并核对终态订单的站内通知、所属用户和券。检查失败时，保留旧表及快照，按 Flyway 报出的约束在旧库副本定位并修正事实，重新演练。恢复流量前核对供应商未结订单的任务状态，初始化领取主题和消费组后再开放热门活动。停写期间可以从配对快照回退。已有新单或新的消费位点时，保留记录并按订单与领取编号前向修复。

退役旧消费组时，归档 `vf_fulfillment_worker`、`vf_notification_worker` 的订阅、位点与死信。按旧消息中的 `data.orderId` 核对未消费和死信样本，供应商未结订单应有可继续的任务，已终态订单应有唯一站内通知。确认旧应用全数下线并结束快照回退窗口后，由 Broker 管理员下线这两个组与专用旧主题 `vf_fulfillment`、`vf_notification`。保留 `vf_claim_workers` 与 `vf_claim_requests`。

## 死信与性能采样

```powershell
.\scripts\mq-dlq.ps1 -Action Export -Archive .local/dlq/claims.json
.\scripts\mq-dlq.ps1 -Action Replay -Archive .local/dlq/claims.json
```

死信导出按 Broker 入库时间筛选，包含起始毫秒，截止毫秒归入下一窗口。读取保留原消费位点。每次导出 1–1000 条，可在归档中选择要处理的记录。重放时按消息编号向原 Broker 读取领取死信，逐条核对正文，再发送至 `vf_claim_requests`。

进入死信的受理记录仍计入积压。若它成为最老记录且超过排队预算，热门入口会返回 429。处理消费失败的原因后重放原消息。领取决定落库、积压回到预算以内后，入口自动恢复受理。

在隔离的 RocketMQ 5.3.2 Broker 中写入两条测试死信，按时间窗导出其中一条并重放。目标主题实收一条，JSON 正文与原消息逐字符一致。

性能入口为 `measure-detail.ps1`、`measure-claim.ps1`，结果位于 `.local/perf`。详情采样记录缓存回源增量；领取采样保留响应丢失、结果未知及未启动输入，随后补查订单和账本。`collect-diagnostics.ps1` 收集健康探针、容器资源及指定 JVM 的诊断信息。

本地抢券对照实验记录 HTTP、MySQL 事务和库存流水。供应商实验用 k6 固定速率进单，由独立观察器跟踪终态和故障恢复。两者的计时终点分别是领取响应与平台出券。[本地抢券复现](../perf/local-claim.md) · [供应商故障与压测](../perf/supplier-load.md)
