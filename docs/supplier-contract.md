# 供应商协议

供应商模拟器是独立 HTTP 服务，使用独立 MySQL 数据库。主服务仅通过公开协议发放和查询，不读取供应商数据库。

### 领取受理和供应商确认

直接领取供应商券时，`202` 表示本地已创建待履约订单并预留库存。排队领取供应商券时，`202` 表示 Broker 已收件，顾客先用领取号查询建单结果。两种路径都在建单后由履约 Worker 按原请求号发放和查单。客户端按[领取与查询协议](api.md#领取与查询)操作。

供应商调用超时后保留预留库存。先核对原请求号下的响应、查单结果和签名回调，再决定确认或释放。运营修复需要复核订单版本与最新证据，见[对账与修复](operations.md#对账与修复)。可用[独立双库压测](../perf/README.md#供应商端到端领取压测)区分 Broker 暂停和履约 Worker 暂停的影响。

## 请求与结果

业务请求使用 `Authorization: Bearer <token>`。令牌来自服务端配置，不接受活动请求提供任意供应商地址。

| 接口 | 输入 | 语义 |
| --- | --- | --- |
| `POST /supplier/fulfillments` | `requestNo`、`productCode`、`subjectRef` | 同号同参数返回持久结果；不同参数返回 409 |
| `GET /supplier/fulfillments/{requestNo}` | 原始请求号 | 查询原业务，不产生新发放 |

结果字段为 `requestNo`、`productCode`、`subjectRef`、`status`、`resultVersion`、`voucherRef`。所有结果使用 HTTP 200；通信错误使用相应 HTTP 错误码。

| status | 版本与凭证 | 平台处理 |
| --- | --- | --- |
| `NOT_FOUND` | 版本、凭证均为空 | 保留预留，按冻结窗口决定原号重发或继续查询 |
| `ACCEPTED` | 正整数版本，无凭证 | 保留预留并查询 |
| `SUCCEEDED` | 正整数版本，非空凭证 | 确认库存并生成一张券 |
| `REJECTED` | 正整数版本，无凭证 | 供应商承诺未发放且不会再发放，释放预留 |

超时、5xx、响应格式错误及重试耗尽都不代表 `REJECTED`。发放结果未知时保留预留。已尝试的任务耗尽自动预算后暂停，可通过对账重查或迟到回调确认。

平台在预留库存的事务内创建 `READY` 订单。多实例 Worker 通过 `ix_job_ready(job_state,next_run_at,id)` 挑选到期订单，并用 `FOR UPDATE SKIP LOCKED` 分摊任务。Worker 检查历史尝试、供应商证据、幂等窗口和券有效期，登记 `ISSUE` 与租约，提交后调用供应商。租约过期先查单。供应商查无记录且仍满足两个期限时，可用原请求号重试。

队列积压可能让订单在第一次执行前就超过自动时间预算。恢复 Worker 后，剩余尝试次数充足且符合首次发放条件的订单可用原请求号登记一次首次发放。已过允许期限的订单保留预留，运营可用订单时间线查看证据并发起对账。

升级前停止旧版主应用、消息消费者和供应商 Worker。Flyway V11 恢复仍可首次发放、尚未尝试的历史暂停订单，V12 将等待登记的未决订单转为 `READY`，按订单终态补齐站内通知。升级后由新版 Worker 领取任务，供应商回执与历史尝试继续使用原请求号。[运行手册](operations.md)

主服务冻结供应商标识、协议、商品、主体引用、请求指纹及幂等截止。自动和人工操作均不得越过冻结截止再次 ISSUE。模拟器保留幂等记录，窗口之后仍可查询。人工重查只提供额外 QUERY 信用，不重置自动尝试历史，也不授权 ISSUE。

请求指纹依次编码 `productCode` 和 `subjectRef`：每项先写四字节大端 UTF-8 字节长度，再写 UTF-8 内容，最终取 SHA-256 小写十六进制。`课程` 和 `user:1` 的指纹为 `c67cfc039fefc1f573be4f0f875a2da522bbfd0c2f6f66f133c3d5112076b62f`。

所有结果必须带回本次原请求号。`NOT_FOUND` 允许商品和主体为空，返回非空值时必须匹配。缺号、错号或业务字段不符按技术失败处理，保留预留并继续查单。

## 双向对账单

平台使用 V23，模拟器使用 V2。启动时配置当前供应商和合同，开启供应商接入。平台按已保存的供应商和合同匹配原请求号，不跨合同对账。模拟器实例代表单个供应商及合同。两端各自以请求或订单创建时间划定 UTC 账期 `[fromMs, untilMs)`，最长 31 天，结束时间不得晚于当前时间。

### 供应商导出

`GET /supplier/statements/{batchId}?fromMs=...&untilMs=...&afterLine=0&limit=100` 沿用业务接口 Bearer 认证。批次号是 UUID。首次读取按原请求号排序，一次性冻结请求与凭证。后续按行号升序取快照，不受后续状态推进影响。同一批次更改账期返回 409。

返回 `batchId`、`fromMs`、`untilMs`、`totalRows`、`checksum`、`rows`。每行含从 1 开始的连续 `lineNo` 和前述结果字段，状态为 `ACCEPTED`、`SUCCEEDED` 或 `REJECTED`。同一个请求号可对应多行。下一页的 `afterLine` 等于最后已提交的行号，`limit` 取 1–100。平台核对页标识、总数、行序、字段和整批摘要。

`fingerprint` 对每个字段依次写入 4 字节大端有符号长度和 UTF-8 内容。空值长度为 -1，空串为 0，整数按十进制字符串编码。计算 SHA-256 并输出小写十六进制。首值为 `fingerprint(batchId, fromMs, untilMs)`，逐行更新为 `fingerprint(上次摘要, lineNo, requestNo, productCode, subjectRef, status, resultVersion, voucherRef)`。空账单使用首值。摘要用于完整性核对，接口仍需鉴权。

### 平台操作

以下路径以 `/api/admin/reconciliation/statements` 为前缀，需要管理员会话，写请求沿用 CSRF 校验。

| 操作 | 行为 |
| --- | --- |
| `POST` 根路径 | JSON 提交 `batchId`、`fromMs`、`untilMs`。固化本地订单、版本和凭证。原参数重试返回原批次，修改账期或合同返回 409 |
| `GET /{batchId}` | 查看状态、本地笔数、远端行数、已提交行号、摘要、最早复查时间、已核对数和差异数 |
| `POST /{batchId}/advance` | 无请求体。每次推进一个导入页或一批比对。重复调用到 `COMPLETED`，调用方无需保存游标 |
| `GET /{batchId}/diffs?afterId=0&size=20` | 按差异 ID 分页。返回原请求号、分类、冻结行号与份数等证据，以及可选的 `repairDiffId` |

- `IMPORTING` 按页提交原始明细、匹配集合、摘要和进度。供应商页面不可用或页格式不合法时返回 503，重试同批次。跨页元数据漂移或最终摘要不符时进入 `INVALID`，不派发差异。核实来源后改用新批次。
- `WAITING` 等到 `checkAfter` 再推进。默认宽限期 300,000 ms，配置项 `voucherflow.reconciliation.statement-grace-ms` 支持 0–86,400,000。默认页长 100，`voucherflow.reconciliation.statement-page-size` 支持 1–100。
- `CHECKING` 按两侧原号的并集检查。疑点和未决结果每次最多额外查 3 单，查单后再读取本地当前值。已追平的跨期订单和已生效回调不派发差异。单笔无法查证记为 `UNVERIFIED` 并转人工。导入和查单均不直接发券、释放预留或触发重发。
- `COMPLETED` 重放不重采样。需查看之后的变动时，创建新批次。相同批次、相同原号只产生一条差异，重复明细仍按原行号留存。

仅当本地订单仍未决且版本未变、账单终态与补查一致时，才提供 `repairDiffId`。用它访问现有[修复预览和幂等命令](operations.md#对账与修复)。执行时再次核对版本、终态、凭证及待应用的冲突证据。缺本地订单、重复行、凭证或终态冲突一律人工复核。原始记录含领取主体与券凭证，保留在受限数据库中，接口提供凭证摘要。

## 回调

平台接收 `POST /api/supplier/callbacks`，body 为结果字段加 `eventId`。供应商在发放事务内持久化回调任务。重投保留 eventId、版本和 body，只更新签名时间戳。

- `X-Supplier-Timestamp`：Unix 秒数，允许与平台时钟相差五分钟。
- `X-Supplier-Signature`：`HMAC-SHA256(secret, timestamp + "." + rawBody)`，小写十六进制。
- 回调密钥独立于 API 令牌；平台对原始 body 验签，再验证订单、商品、主体和结果形状。
- 平台成功响应表示证据已经持久化，后台独立应用。相同回执键换内容被拒绝；同版本矛盾或终态反转保留冲突，不修改库存。

## 模拟器故障控制

仅在 `VF_SUPPLIER_FAULTS_ENABLED=true` 时开放 `PUT /supplier/faults`，沿用供应商 API 令牌鉴权。body 为 `{"dropNextResponse":true,"pauseCallbacks":true}`：下一次发放在提交后返回 503，并暂停回调，用于验证查询恢复。发送两个 false 恢复正常行为。商品 `reject` 产生明确拒绝，其余商品产生成功凭证。

对外业务采用本地平台核销。模拟器并不实现真实商业供应商结算或第三方核销。
