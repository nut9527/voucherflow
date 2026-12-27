# API 参考

接口基址为应用地址下的 `/api`。HTTP 客户端通过 Cookie 携带会话，管理员与普通用户分别维护自己的 Cookie 和 CSRF token。

## 通用约定

- 普通接口返回 `{ "code": "OK", "message": "成功", "data": ..., "traceId": "..." }`；错误的 `data` 为 `null`，HTTP 状态与错误码同时表达结果。
- `X-Trace-Id` 响应头与普通响应体中的 `traceId` 一致，由服务端为每个请求生成。
- 实体 ID 在 JSON 中使用字符串，路径 ID 使用正整数。时间使用 ISO 8601 UTC 字符串，以 `Z` 结尾，数据库精度为毫秒。
- 列表使用 `afterId` 和 `size`，默认值分别为 `0`、`20`。`afterId >= 0`，`1 <= size <= 100`，按 ID 升序返回。
- 分页结构为 `{ "items": [...], "nextCursor": "..." }`。下一次请求将 `nextCursor` 传入 `afterId`；`nextCursor=null` 表示没有后续页。
- 写请求必须携带当前会话的 CSRF token，包括登录与登出。

## 身份与会话

| 方法 | 路径 | 访问条件 | 返回数据 |
| --- | --- | --- | --- |
| GET | `/auth/csrf` | 公开 | `headerName`、`parameterName`、`token` |
| POST | `/auth/login` | 公开，需要 CSRF | `userId`、`username`、`role` |
| GET | `/auth/me` | 已登录 | `userId`、`username`、`role` |
| POST | `/auth/logout` | 当前会话，需要 CSRF | `null` |

登录顺序：

1. 请求 `GET /api/auth/csrf`，保存响应 Cookie 与 `data.token`。
2. 使用同一 Cookie 会话提交 `POST /api/auth/login`，内容类型为 `application/x-www-form-urlencoded`，表单字段为 `username`、`password`。将 token 放入 `data.headerName` 指定的请求头。
3. 登录成功后重新请求 `/api/auth/csrf`，保存更新后的 token；后续写请求使用它。
4. 登出后旧会话失效；再次登录前重新获取 CSRF token。

启用限流时，登录默认在一分钟固定窗口内按来源 IP 最多放行 30 次，同一来源内的同一账号最多放行 10 次。用户名去除首尾空格并转为小写。放行后认证失败也计数。收到 429 时按 `Retry-After` 指示的秒数等待，限流服务不可用时返回 503。

会话空闲期限为 30 分钟。普通用户（`USER`）领取和查询本人记录，店员（`CLERK`）凭码核销本店券，管理员（`ADMIN`）管理活动、门店、店员和对账，并可核销升级前的通用券。

## 门店与店员

管理员以已登录的会话和 CSRF token 调用以下接口。每次成功创建返回 HTTP 201 及 `data.id`。

| 方法 | 路径 | JSON 字段 |
| --- | --- | --- |
| POST | `/admin/stores` | `name`，1～128 字符的门店名称 |
| POST | `/admin/stores/{storeId}/clerks` | `username`、`password`。账号名为 4～50 个 ASCII 字母、数字、点、下划线或短横线，保存时转为小写。密码至少 8 个字符，UTF-8 编码至多 72 字节 |

店员使用通常的登录流程。账号名重复返回 `409 USERNAME_TAKEN`。每个店员绑定一家门店，核销请求只接受券码，所属店由服务端读取。

### 店员撤权与交班

下列接口沿用 `/api` 前缀。管理员变更店员时必须传入当前门店，原因必填，最多 200 字。调店与停用和审计记录同事务提交。原门店已变更或店员已停用时返回 409。停用后不能再登录，已有会话在核销和调阅回执时也会重新核对权限。

| 方法 | 路径 | 权限与用途 |
| --- | --- | --- |
| POST | `/admin/stores/{storeId}/clerks/{clerkId}/transfer` | ADMIN，提交 `targetStoreId` 和 `reason`，目标须为另一家门店 |
| POST | `/admin/stores/{storeId}/clerks/{clerkId}/disable` | ADMIN，提交 `reason`，停用该店员 |
| GET | `/admin/clerks/{clerkId}/audit` | ADMIN，按编号查变更、原门店、目标门店、操作人、原因和时间 |
| GET | `/clerk/redemptions?storeId=…&from=…&until=…` | CLERK，只能查当前所属门店的核销回执 |
| GET | `/admin/stores/{storeId}/redemptions?from=…&until=…` | ADMIN，查指定门店同一班次的回执 |
| GET | `/admin/stores/{storeId}/settlement` | ADMIN，可选 `campaignId` 和 `asOf`，按截止时点核账 |

班次按 UTC 时间 `[from, until)` 查询，例如 `from=2026-12-26T00:00:00Z&until=2026-12-26T08:00:00Z`。审计和班次均使用 `afterId`、`size` 和 `nextCursor`。班次的 `total` 是整个区间的唯一回执数。明细只包含回执、券、活动、门店、首次操作人编号和核销时间。调店不会移动历史回执。门店归属损坏的记录由管理员从活动诊断定位。

结算返回毫秒精度的截止时点 `asOf`，不传则取数据库当前时间。用同一时点分别核对门店和活动，跨店活动返回 404。从成功订单独立计算的累计发放数 `issued` 应等于有效未用 `available`、已用 `used` 和过期未用 `expiredUnused` 之和。已用券应逐笔匹配 `receipts`，缺券或门店错配会令 `consistent=false`。已建单未完成数 `pending` 另列。排队尚未建单的申请按领取号追踪。该接口按业务时间重算，结算前仍需等待在途事务提交并复查活动账本。

## 活动

| 方法 | 路径 | 权限 | 成功状态 / 返回数据 |
| --- | --- | --- | --- |
| GET | `/campaigns` | 公开 | 200，公开活动分页 |
| GET | `/campaigns/{id}` | 公开 | 200，公开活动详情 |
| GET | `/admin/campaigns` | ADMIN | 200，管理活动分页 |
| GET | `/admin/campaigns/{id}` | ADMIN | 200，管理活动详情 |
| POST | `/admin/campaigns` | ADMIN | 201，`{ "id": "..." }` |
| PUT | `/admin/campaigns/{id}` | ADMIN | 200，更新后的管理详情 |
| POST | `/admin/campaigns/{id}/publish` | ADMIN | 200，发布后的管理详情 |
| POST | `/admin/campaigns/{id}/disable` | ADMIN | 200，停用后的管理详情 |

创建与编辑使用相同的 JSON 字段：

| 字段 | 类型 | 约束 |
| --- | --- | --- |
| `name` | string | 必填，非空白，最多 128 字符 |
| `description` | string / null | 最多 2000 字符；空值保存为空字符串 |
| `storeId` | ID | 必填，已创建的门店 ID |
| `redeemableItem` | string | 必填，可兑换的商品，最多 128 字符 |
| `usageRules` | string | 必填，门店使用规则，最多 1000 字符 |
| `totalStock` | integer | 1～1,000,000,000 |
| `startAt` | UTC Instant | 必填，领取开始，包含此时刻 |
| `endAt` | UTC Instant | 必填，领取结束，不包含此时刻 |
| `redeemEndAt` | UTC Instant | 必填，核销截止，不包含此时刻 |
| `claimMode` | string | 可选，`DIRECT`（默认）或 `QUEUED`，发布后固定 |
| `claimEngineVersion` | integer | 可选，`1` 为计数桶，`2` 为库存单元池。仅排队本地券可用 `2` |
| `claimDispatch` | string | 可选，`BROKER` 或 `SQL_INBOX`。`SQL_INBOX` 要求 `QUEUED`、`LOCAL` 和引擎 `2` |
| `fulfillmentMode` | string | `LOCAL` 或 `SUPPLIER` |
| `supplierId`、`productCode`、`contractVersion` | string / null | `LOCAL` 必须为空；`SUPPLIER` 必须完整配置 |

窗口满足 `startAt < endAt <= redeemEndAt`。`SUPPLIER` 发布需要启用供应商能力，并匹配服务端登记的供应商与协议。模拟器对应 `supplierId=simulator`、`contractVersion=v1`，商品代码由活动指定。

使用 `start.cmd` 默认部署时，**新建排队本地券默认走 SQL 持久待办**（`VF_CLAIM_SQL_DEFAULT=true`）。直接运行应用且未配置该开关、将它设为 `false` 或使用 `start.cmd -Legacy` 时，默认走计数桶和 Broker。直领及供应商履约不受该开关影响。

下表假设创建请求已指定 `"claimMode":"QUEUED"` 和 `"fulfillmentMode":"LOCAL"`。旧客户端若要固定走原通道，可显式传入 `{"claimEngineVersion":1,"claimDispatch":"BROKER"}`。

| 请求中的路由字段 | 开关开启 | 开关关闭 |
| --- | --- | --- |
| 两个字段都省略 | `2` + `SQL_INBOX` | `1` + `BROKER` |
| 仅传 `{"claimEngineVersion":1}` 或 `{"claimDispatch":"BROKER"}` | `1` + `BROKER` | `1` + `BROKER` |
| 仅传 `{"claimEngineVersion":2}` | `2` + `BROKER` | `2` + `BROKER` |
| `{"claimEngineVersion":2,"claimDispatch":"SQL_INBOX"}` | `2` + `SQL_INBOX` | `2` + `SQL_INBOX` |
| 显式传 `SQL_INBOX`，引擎省略或为 `1` | `400 VALIDATION_ERROR` | `400 VALIDATION_ERROR` |

切换开关只影响新建活动。编辑排队本地券草稿时省略两个字段会保留原路由。发布后引擎与派发方式固定，可在活动详情中核对。已发布的 SQL 活动在回退后继续通过 SQL 待办处理。

管理详情和管理列表中的 `claimRouteIssue` 提示当前部署缺少的领取通道或库存单元发布限制。值为 `null` 表示通道检查通过，发布时仍需满足门店、时间窗口和供应商协议等条件。该字段不出现在公开详情中。

首次发布时，若[部署未配置所选通道](operations.md#发布前的通道检查)，返回 `409 INVALID_CAMPAIGN_STATE`，活动仍是草稿，不初始化库存或待办名额。例如默认部署下，仅指定引擎 2 会选中专用 Broker 通道。要用 SQL，请在草稿中明确设置 `claimEngineVersion=2` 和 `claimDispatch=SQL_INBOX` 后再发布。已发布活动缺少通道时，管理端仍可查看提示，重复发布返回原活动，不会改道。

公开列表支持可选正整数查询参数 `storeId`，按门店筛选后再按游标分页。列表项包含 `id`、`name`、`storeId`、`totalStock`、`status`、`phase`、`startAt`、`endAt`。详情增加 `description`、`redeemEndAt`、`claimMode`、`claimEngineVersion`、`claimDispatch`、`fulfillmentMode`、`redeemableItem`、`usageRules`。发布后门店、商品和规则均冻结。`phase` 为 `NOT_STARTED`、`CLAIMABLE`、`ENDED` 或 `DISABLED`。

管理详情包含 `id`、`name`、`description`、`totalStock`、`availableStock`、`reservedStock`、`issuedStock`、`status`、三个窗口时间、领取与履约配置（含 `claimEngineVersion` 和 `claimDispatch`）、`createdBy`、`createdAt`、`updatedAt`。公开接口不返回剩余库存与管理信息。

创建产生 `DRAFT`，草稿仅管理入口可见。只有草稿可以编辑。升级前的草稿须先补全门店、兑换商品和规则才能首次发布。发布变为 `ACTIVE` 并冻结配置。重复发布 `ACTIVE` 活动返回原资源。停用将 `ACTIVE` 变为 `DISABLED`，重复停用返回原资源；停用不删除历史订单、券或流水。

## 领取与查询

默认部署对 SQL 全局预算只做观察。切换到 [`enforce`](operations.md#sql-全局容量与售罄) 后，两个入口共享新申请额度。按活动找回、查询结果和等待取券不扣新申请额度。

`POST /api/campaigns/{id}/claim` 由 USER 携带会话和 CSRF token 调用，无请求体。服务端从会话读取用户身份。

开启领取限流后，同一用户在同一活动先受固定窗口限制。直领再检查活动固定窗口，排队再检查活动令牌桶。Broker 另有积压、活动份额和队龄保护。SQL 路径还受[全局预算、入口队列与持久名额](operations.md#sql-全局容量与售罄)限制。

| 排队本地券的 SQL 申请结果 | 客户端处理 |
| --- | --- |
| `202`，包括重复申请找回原领取号 | 保存领取号、票据与回执内的相对查询地址。受理不保证有库存，以最终决定为准 |
| `429 RATE_LIMITED` | 本次申请被限流。已有回执时继续查询原号。需要重新申请时按 `Retry-After` 等待 |
| `409 OUT_OF_STOCK` | 主库已确认售罄，停止新申请。此前已受理的用户仍可查询自己的最终决定 |
| `503 RESULT_UNKNOWN`、连接中断或响应不完整 | 用原账号按活动查询。暂时未查到时按提示复查，避免把未确认的结果当成明确拒绝 |

SQL 准入拒绝后，服务会先尝试找回本人的原回执。同进程若有相同申请正在写入，重试可短暂等待该事务完成。跨进程以主库已提交记录为准。已受理用户可能最终得到 `REJECTED`，与首次申请被直接拒绝分开统计。

| 领取方式 | HTTP | data |
| --- | --- | --- |
| DIRECT + LOCAL | 首次完成 201 | `orderId`、`campaignId`、`fulfillmentStatus=FULFILLED`、`voucherId`、`replayed=false` |
| DIRECT + SUPPLIER | 首次受理 202 | 已预留库存，返回 `orderId`、`campaignId`、`fulfillmentStatus=PENDING`、`voucherId=null`、`replayed=false` |
| DIRECT 重复领取 | 200 | 同一订单的当前状态，`replayed=true` |
| QUEUED | 202 | Broker 已确认且受理记录已持久化，或 MySQL 持久待办事务已提交，返回 `claimId`、`status=QUEUED`、`ticket` |
| QUEUED 活动结束或停用，且已有领取决定 | 200 | 返回该用户已持久化的领取决定。已受理且仍待处理时可返回原 202 凭据 |

排队入口按用户与活动确定 `claimId`。轮询客户端收到 `202` 后，按 `Retry-After` 等待，再用原会话查询，将 `data.ticket` 放入请求头。默认首次等待 1 秒。Broker 路径启用 `VF_CLAIM_INITIAL_POLL_BACKOFF=true` 后，新确认的申请按队列位置提示 1–3 秒，无法取得位置或重放受理回执时提示 1 秒。后续状态为 `QUEUED` 时，Broker 路径可按 1–5 秒动态提示，SQL 路径提示 1 秒。开启状态缓存时，组件按当前用户和领取编号读取 Redis，缓存失效后合并同一领取的回源查询。已提交终态缓存 10 分钟，排队及供应商处理中状态最多缓存 2 秒。`PROCESSING` 可转查订单，收到 `FULFILLED`、`REJECTED` 或 `FAILED` 即结束轮询。

默认部署使用同域入口 8080。发布后通道为 `SQL_INBOX` 的申请与按活动找回回执会自动转给热门 API。直领和计数桶 Broker 活动由普通 API 处理。现有 SQL 客户端仍可直连 8082。两个入口共享 Redis 会话。使用引擎 `2` 的 Broker 活动须按[库存单元引擎部署步骤](operations.md#库存单元引擎试运行)配置专用生产者和消费者。

**按回执取券。** 网关分流的 SQL 202 响应增加 `data.statusUrl`，例如 `/hot/api/me/claims/{claimId}`。启用等待时，`data.resultWaitUrl` 使用同一前缀。客户端在原站点按返回地址发起 GET，保留会话和 `X-Claim-Ticket`，按需附加 `?includeVoucher=true`。旧回执没有 `statusUrl` 时继续使用下方原地址。网关故障响应或申请结果不明时先按活动找回，遵守 `Retry-After`，不要自动重发申请。

`SQL_INBOX` 活动在发布时分配持久待办名额。受理事务一次写入占用名额和待办，提交后才返回 202。相同用户重复申请沿用同一领取编号。停用活动后，Worker 继续为已受理的待办写入决定。[SQL 入口、Worker 与回退](operations.md#sql-持久待办试运行)

```http
GET /api/me/claims/{claimId}
Cookie: SESSION=<session>
X-Claim-Ticket: <ticket>
```

| status | 含义 |
| --- | --- |
| `QUEUED` | 已受理申请，等待消费者决定。此时尚无订单号或库存承诺。 |
| `PROCESSING` | 已创建供应商订单并预留库存，可按 `orderId` 查履约详情。 |
| `FULFILLED` | 券已到账，返回 `orderId` 和 `voucherId`。 |
| `FAILED` | 供应商明确拒绝，返回 `orderId`，预留库存已释放。 |
| `REJECTED` | 申请未建单，`reason` 返回业务原因，例如 `OUT_OF_STOCK`、`CAMPAIGN_ENDED`。 |

排队决定以 Worker 取得库存时的活动状态和时间窗口为准。若排队期间活动结束或停用，申请可进入 `REJECTED`。

首次申请遇到 HTTP 500、`503 RESULT_UNKNOWN`、响应丢失或正文不完整时，先用原账号请求 `GET /api/me/claims/by-campaign/{campaignId}?includeVoucher=true`，无需领取编号和票据。会话失效返回 401 时，重新登录原账号后再查。接口只读本人已提交的决定、已受理的 SQL 待办或 V21 起已落库的 Broker 确认，禁止缓存。返回 `FULFILLED` 时可直接取 `data.voucher`，省略 `includeVoucher` 时仍只返回领取结果。

返回 `QUEUED` 或 `404 NOT_FOUND` 时按 `Retry-After` 提示稍后再查。404 表示此时尚未查到，原申请仍可能提交。查询不会补发。需要重新申请时使用同一账号和活动，并携带当前会话的 CSRF 令牌，数据库按活动与用户去重。

启用 `VF_CLAIM_RESULT_WAIT_ENABLED=true` 的入口 API 在 `202` 回执中提供 `data.resultWaitUrl`。客户端可立即使用原会话和 `X-Claim-Ticket` 请求 `GET /api/me/claims/{claimId}/wait`，服务端异步等待最多 1.5 秒。收到 `QUEUED` 或 `PROCESSING` 时，按这次响应的 `Retry-After` 继续查询同一笔。等待 API 和处理该活动的 Worker 同时开启此配置时，Worker 可在提交后通知等待者。收到 `FULFILLED` 后可调用本人单券详情取核销码。

普通查询和等待地址均接受 `?includeVoucher=true`。领取状态为 `FULFILLED` 时，这次响应同时返回 `data.voucher`，字段与本人单券详情一致，包含核销码。服务端用当前登录身份核对券、订单与领取编号，响应使用 `Cache-Control: no-store, private`。

## 履约订单

| 方法 | 路径 | 权限 | 返回数据 |
| --- | --- | --- | --- |
| GET | `/me/fulfillments` | USER | 本人订单分页 |
| GET | `/me/fulfillments/{id}` | USER | 本人订单详情 |
| GET | `/me/fulfillments/by-campaign/{campaignId}` | USER | 本人在该活动的订单 |
| GET | `/admin/fulfillments/{id}` | ADMIN | 订单详情 |
| GET | `/admin/fulfillments/overdue` | ADMIN | 未决供应商订单，支持 `ageSeconds`（默认 300）、`campaignId` 和游标分页 |
| GET | `/admin/claims/{claimId}` | ADMIN | 排队领取的活动、订单、拒绝原因、券与核销回执 |
| GET | `/admin/fulfillments/{id}/timeline` | ADMIN | 订单摘要与最近 200 条履约记录 |

订单包含 `orderId`、`campaignId`、`campaignName`、`fulfillmentStatus`、`voucherId`、`expiresAt`、`createdAt`、`completedAt`。本地券在领取事务提交后可查，订单和券一起生效；`completedAt` 由插入已完成订单的 SQL 赋值，可能早于事务提交返回。供应商订单的 `PENDING` 和 `UNKNOWN` 均表示尚无可核销券。查询他人订单返回 404。

管理员凭 `claimId` 查询持久结果。未决定的 SQL 待办和已持久确认的 Broker 申请返回 `QUEUED`，此时 `orderId` 为空。`REJECTED` 时返回拒绝原因，已建单时可按 `orderId` 查询履约时间线。出券后返回 `voucherId`，核销后 `redemption` 包含回执编号、门店、操作人和时间。未确认的发送默认返回 404。升级前只有 Broker 消息或 Redis 索引的未决申请仍可能暂时查不到。

运营可按 `waitSeconds` 和 `lastStep` 定位停滞阶段，在时间线上查看任务执行、供应商回执、券和修复命令。`nextAction=START_RECONCILIATION` 时按活动创建对账任务，`PREVIEW_REPAIR` 时按 `diffId` 查看可执行操作，`REVIEW_MANUALLY` 时查看对应 `diffRunId` 的差异证据。`NONE` 表示当前无需处理。

按领取号查询时可选 `?includeUnconfirmed=true`。未决且只有发送登记时返回 `UNCONFIRMED` 和 `BROKER_CONFIRMATION_PENDING`，本地暂无证据时返回 `UNCONFIRMED` 和 `NO_LOCAL_EVIDENCE`。两类均保留待查，不能直接补单或认定 Broker 已收件。省略该参数仍返回 404。时间线和逾期摘要增加 `lastConfirmedAt`（本地最近订单、回执或券记录时间）、`missingEvidence`（缺少的终态或需复核的原因）和 `nextCheckAt`（仅 READY 任务返回下次计划执行时间）。时间线的 `REDEEMED` 事件关联首次核销回执。

## 券包与核销

| 方法 | 路径 | 权限 | 成功状态 / 返回数据 |
| --- | --- | --- | --- |
| GET | `/me/vouchers` | USER | 200，本人券分页 |
| GET | `/me/vouchers/{id}` | USER | 200，本人券详情 |
| GET | `/admin/vouchers/{id}` | ADMIN | 200，券详情 |
| POST | `/vouchers/{id}/redeem` | ADMIN | 核销历史通用券，200，核销回执 |
| POST | `/clerk/redemptions` | CLERK | 核销本店券，200，核销回执 |

券详情及列表项包含 `id`、`orderId`、`campaignId`、`campaignName`、`status`、`issuedAt`、`expiresAt`、`usedAt`。展示状态为 `UNUSED`、`USED` 或 `EXPIRED`，`usedAt` 在未核销时为 `null`。

门店券详情提供 `storeId`、`storeName`、`redeemableItem` 和 `usageRules`。仅本人单券详情返回 `redemptionCode`，为随机生成的 32 位小写十六进制字符串。店员传入 `{"code":"…"}`，异店券返回 `403 FORBIDDEN`，包括已经核销的券。格式正确但未找到的码返回 `404 NOT_FOUND`。管理员按 ID 的旧入口无需请求体，仅适用于历史通用券。升级前已发布且未绑定门店的活动沿用原规则，该活动在升级后签发的券仍为通用券，由管理员按 ID 核销。

回执包含 `id`、`voucherId`、`operatorId`、`storeId`、`createdAt`、`replayed`。首次核销要求券未使用且未到期，同店重复核销返回首次回执，保留原操作人、门店和时间，`replayed=true`。未核销的过期券返回 `409 VOUCHER_EXPIRED`。历史通用券的门店、券码和回执门店为 `null`。

出券时已越过核销截止时间的券显示为 `EXPIRED`，`reviewHint` 和新站内通知会提示联系门店复核。到账记录不延长有效期。顾客查看未决进展请使用订单或排队查询。

## 活动对账

`GET /api/admin/campaigns/{id}/stats`，仅限 ADMIN。

返回 `campaignId`、四项库存、`pendingCount`、`unknownCount`、`fulfilledCount`、`failedCount`、`voucherCount`、`usedCount`、`redemptionCount`、`reserveCount`、`confirmCount`、`releaseCount`、`brokenLinks`、`differences`、`consistent`、`observedAt`。

`differences` 核对库存守恒、订单状态、券数、库存流水累计值和已用券回执数。`brokenLinks` 也检查活动、券和核销回执的门店是否一致，历史通用券允许三者均为空。核销后店员调店不影响历史判断。所有差额为零且 `brokenLinks=0` 时，`consistent=true`。

`GET /api/admin/campaigns/{id}/stats/diagnostics` 仅限 ADMIN，适合结算或排查异常时按需调用。返回 `stats`、`findings` 和 `consistent`。普通统计与扩展检查共用独立只读快照，不修改业务记录。仅当 `stats.consistent=true` 且 `findings` 为空时，最外层 `consistent` 才为真。

`findings` 只列异常类型，每类返回 `type`、数量 `count` 和一个字符串定位编号 `sampleId`。各类可能指向同一笔业务，不能相加当作受影响人数。样例不含用户资料、票据或核销码。

| type | 核对内容 | sampleId |
| --- | --- | --- |
| `VOUCHER_STORE` | 活动与券的门店 | 券 ID |
| `REDEMPTION_STORE` | 券与核销回执的门店 | 核销回执 ID |
| `NOTIFICATION` | 终态订单、站内通知与所属用户、券的关联，失败通知允许无券 | 订单 ID |
| `INBOX_DECISION` | SQL 待办是否存在与其状态、领取号相符的决定 | 领取号 |
| `ORPHAN_DECISION` | SQL 决定能否追溯至待办 | 领取号 |
| `INBOX_SLOT` | 名额占用是否对应当前待处理记录，忽略历史完成记录的复用 | 活动内的名额编号 |

## 通知

`GET /api/me/notifications` 仅 USER 可用，使用通用游标分页。每项包含 `id`、`orderId`、可空 `voucherId`、`channel=IN_APP`、`content` 和 `createdAt`。结果只属于当前用户，发放失败的通知没有券 ID。通知与订单终态在同一事务提交，每笔订单最多产生一条站内通知。

## 跨系统对账与修复

以下接口均为 ADMIN，写操作必须携带 CSRF token。

| 方法 | 路径 | 结果 |
| --- | --- | --- |
| POST | `/admin/reconciliation/runs` | 请求 `{ "campaignId": 1 }`，202 返回持久任务 |
| GET | `/admin/reconciliation/runs/{id}` | 扫描状态、截止范围、游标及已扫描数量 |
| GET | `/admin/reconciliation/runs/{id}/diffs` | 通用分页查询差异及脱敏证据 |
| POST | `/admin/reconciliation/statements` | 提交 UUID `batchId`、UTC 毫秒 `fromMs` 和 `untilMs`，200 返回冻结的本地批次 |
| POST | `/admin/reconciliation/statements/{batchId}/advance` | 无请求体，按服务端游标推进一页导入或核对 |
| GET | `/admin/reconciliation/statements/{batchId}` | 查询状态、校验值、进度和宽限期截止时间 |
| GET | `/admin/reconciliation/statements/{batchId}/diffs` | 按 `afterId` 与 `size` 分页，只有 `repairDiffId` 可以作为下方修复接口的 ID |
| GET | `/admin/reconciliation/diffs/{id}/repair-preview` | 重新取证后的订单版本、远端结果及允许操作 |
| POST | `/admin/reconciliation/diffs/{id}/repair` | 提交修复命令，200 返回固定回执 |

按账期执行的 [供应商双向对账](supplier-contract.md#双向对账单) 使用 `statements` 路径，需由调用方按状态继续推进。以下扫描范围和队列规则适用于按活动创建的 `runs`。

创建扫描时短暂锁定活动，等待该活动已经受理的领取事务提交，并冻结当时最大的订单 ID 为 `upperOrderId`。任务只分页观察该范围内的订单；随后创建的订单属于下一次扫描。`cutoffAt` 记录观察开始时刻，扫描过程持续保存进度，不构成跨数据库或跨供应商的统一快照。升级时已有扫描的上界由该活动现存订单回填，恢复后按此固定范围继续。

任务状态为 `READY`、`RUNNING`、`COMPLETED`。完成扫描不意味着差异已解决。差异状态为 `OBSERVING`、`OPEN`、`NEEDS_RECHECK`、`RESOLVED` 或 `REVIEW_ONLY`。

未完成的任务每次提交一批后回到队尾，状态可从 `RUNNING` 回到 `READY`。查看进度时以已提交游标和扫描数量为准。不同任务可能交替推进，完成顺序与创建顺序可能不同。

供应商终态入账时，系统复核该订单已有的未决差异。新一轮活动对账也可复核历史遗留项。终态证据和本地记录相符且无冲突时，对应差异转为 `RESOLVED`，差异详情的 `resolvedAt` 记录结案时间，`evidence` 保留原观察及复核依据。过期后才出券、终态冲突或券号不一致需人工核查。有多种未结差异时，运营时间线优先提示 `REVIEW_MANUALLY`。

修复请求：

```json
{
  "commandId": "2e6a292d-73a3-4c48-80e8-86ce7640c7c8",
  "expectedRevision": 7,
  "operation": "REQUERY",
  "reason": "供应商连接恢复，重新查询原申请"
}
```

`commandId` 是本次操作意图的 UUID，原请求重试必须保留全部参数。`CONFIRM` 和 `RELEASE` 需要新查单所得、与原订单关联一致的成功或明确拒绝证据。`REQUERY` 只给暂停的未决订单增加一次查询额度，累计最多三次。重查返回 `NEEDS_RECHECK`，随后由新证据确认差异状态。

回执包含 `commandId`、`diffId`、`orderId`、`operation`、结果 `revision` 和 `diffState`。相同命令同参数返回原回执，参数变化、旧版本或不允许的状态返回 409。回执中的 `diffState` 是命令执行时的状态。即使后续复核已结案，重放原 `REQUERY` 仍返回当时的 `NEEDS_RECHECK`。当前状态以差异详情和订单时间线为准。

## 状态与错误码

| HTTP | code | 含义 |
| --- | --- | --- |
| 400 | `VALIDATION_ERROR` | 参数、分页或窗口不合法 |
| 401 | `UNAUTHENTICATED` / `BAD_CREDENTIALS` | 未登录或登录凭证错误 |
| 403 | `FORBIDDEN` / `CSRF_INVALID` | 角色不符或 CSRF 凭证无效 |
| 404 | `NOT_FOUND` | 资源不存在，或本人接口无权查看该资源 |
| 405 | `METHOD_NOT_ALLOWED` | 请求方法不受支持 |
| 409 | `INVALID_CAMPAIGN_STATE` | 活动状态不允许当前操作，或首次发布缺少对应通道 |
| 409 | `CAMPAIGN_NOT_STARTED` / `CAMPAIGN_ENDED` / `CAMPAIGN_DISABLED` | 新领取不满足活动条件 |
| 409 | `OUT_OF_STOCK` / `VOUCHER_EXPIRED` | 无可领取库存或券已过期 |
| 409 | `REVISION_CONFLICT` / `COMMAND_CONFLICT` / `REPAIR_NOT_ALLOWED` | 修复版本、命令身份或证据不满足条件 |
| 409 | `SUPPLIER_EVIDENCE_CONFLICT` | 同一供应商回执标识出现不同内容 |
| 429 | `RATE_LIMITED` | 达到入口额度，按 `Retry-After` 重试 |
| 503 | `RATE_LIMIT_UNAVAILABLE` | 限流依赖不可用，按 `Retry-After` 重试 |
| 503 | `SYSTEM_BUSY` | 暂时无法执行或供应商已停止接单 |
| 503 | `SUPPLIER_CAPACITY` | 供应商活动的预留容量已满 |
| 503 | `RESULT_UNKNOWN` | 提交结果待确认，按活动查询原领取。直领可查询原订单，排队可查询本人领取编号或原决定 |
| 500 | `INTERNAL_ERROR` | 未预期的服务异常，可用 traceId 定位 |

`GET /actuator/health/liveness` 与 `GET /actuator/health/readiness` 为公开探针，使用 Actuator 响应结构；正常返回 `{"status":"UP"}`。`GET /actuator/health` 仅管理员可访问。
