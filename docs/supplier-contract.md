# 供应商协议

供应商模拟器是独立 HTTP 服务，使用独立 MySQL 数据库。主服务仅通过公开协议发放和查询，不读取供应商数据库。

### 领取受理和供应商确认

直接领取供应商券时，`202` 表示本地已创建待履约订单并预留库存。排队领取供应商券时，`202` 表示 Broker 已收件，顾客先用领取号查询建单结果。两种路径都在建单后由履约 Worker 按原请求号发放和查单。客户端按[领取与查询协议](api.md#领取与查询)操作。

供应商调用超时后保留预留库存。先核对原请求号下的响应、查单结果和签名回调，再决定确认或释放。运营修复需要复核订单版本与最新证据，见[对账与修复](operations.md#对账与修复)。可用[独立双库压测](../perf/supplier-load.md)区分 Broker 暂停和履约 Worker 暂停的影响。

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

## 回调

平台接收 `POST /api/supplier/callbacks`，body 为结果字段加 `eventId`。供应商在发放事务内持久化回调任务。重投保留 eventId、版本和 body，只更新签名时间戳。

- `X-Supplier-Timestamp`：Unix 秒数，允许与平台时钟相差五分钟。
- `X-Supplier-Signature`：`HMAC-SHA256(secret, timestamp + "." + rawBody)`，小写十六进制。
- 回调密钥独立于 API 令牌；平台对原始 body 验签，再验证订单、商品、主体和结果形状。
- 平台成功响应表示证据已经持久化，后台独立应用。相同回执键换内容被拒绝；同版本矛盾或终态反转保留冲突，不修改库存。

## 模拟器故障控制

仅在 `VF_SUPPLIER_FAULTS_ENABLED=true` 时开放 `PUT /supplier/faults`，沿用供应商 API 令牌鉴权。body 为 `{"dropNextResponse":true,"pauseCallbacks":true}`：下一次发放在提交后返回 503，并暂停回调，用于验证查询恢复。发送两个 false 恢复正常行为。商品 `reject` 产生明确拒绝，其余商品产生成功凭证。

对外业务采用本地平台核销。模拟器并不实现真实商业供应商结算或第三方核销。
