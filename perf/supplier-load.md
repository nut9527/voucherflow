# 供应商端到端领取压测

每轮创建一个 `DIRECT + SUPPLIER` 门店活动，为每个计划到达的请求准备独立用户。k6 收到已预留库存的订单号后释放虚拟用户。独立管理员会话持续通过 HTTP 查单，最终用两个数据库的请求号、券与供应商凭证逐笔核验。

本实验的首个成功响应是已预留库存的订单。排队供应商券先经 RocketMQ 受理，再由消费者决定是否建单。两种路径从不同位置开始计时。多活动过载中的供应商请求和门店核销并行，详见[门店混合场景](queued-claim.md#p4-results)。

## 运行

需要 Python 3.10+、支持 `!override` 的 Docker Compose v2、项目的两个可执行 JAR。实验使用本机已有的 MySQL 8.4、Redis 7.4.2-alpine、RocketMQ 5.3.2、Temurin 21 JRE 和 k6 0.57.0 镜像。镜像名与摘要见 [压测 Compose](supplier-load.compose.yaml) 和[基础 Compose](../compose.yaml)。

从项目根目录构建当前代码，然后启动三轮实验。每轮 36 个请求，以每秒 2 个请求持续 18 秒。

```powershell
. ./scripts/project-runtime.ps1
foreach ($module in @('pom.xml', 'supplier-simulator/pom.xml')) {
    if ((Invoke-ProjectMaven -MavenArguments @('-f', $module, '-DskipTests', 'clean', 'package')) -ne 0) {
        throw "构建失败 $module"
    }
}
python -B perf/supplier_load.py --rate 2 --seconds 18 --pause-seconds 5
```

脚本创建独立 Compose 项目、测试账号、临时卷和两个回环 HTTP 端口。API 在受理事务内登记履约任务，独立 Worker 执行发放。后两轮分别在第一笔领取前暂停 Broker 或 Worker，第一单入库约 5 秒后恢复，期间持续进单。加 `--run-demos` 可在测量后依次核验门店核销、热门领取和供应商查单恢复。结束后脚本清理容器、卷及临时凭证。

`--rate` 和 `--seconds` 决定每轮预备的独立用户数，两者相乘即为计划请求数。`--pause-seconds` 应小于到达窗口。`--vus`、`--max-vus` 可分别设置预分配和最多虚拟用户数，默认 10 和 50。隔离 API 调高登录额度以便在计时前建立会话。脚本创建的是 `DIRECT + SUPPLIER` 活动，因此领取入口使用用户固定窗口和直领活动固定窗口，活动额度由 `VF_CLAIM_CAMPAIGN_LIMIT` 控制。提高负载时关注预留库存上限、终态查询开销及 k6 丢弃迭代数。

## 读数与验收

- `accepted` 统计业务码正确、携带订单号的 HTTP 202。按输入序号逐条核对本轮标识、活动、START 与 RESULT 的顺序和唯一性。`notStarted` 是缺少 START 的计划输入数，`missingResults` 是开始后缺少合法结果的数量，`dropped` 单独取自 k6 的丢弃迭代指标。k6 退出后最多再观察 35 秒，未决单和缺失样本保留在结果中。
- `requestToIssueP95Ms` 从 k6 发出请求的时间算到业务库写入成功终态的时间，在成功出券样本上取第 ⌈0.95 × 数量⌉ 个值。数据库时间为 UTC，发压端与数据库使用同一 Docker 主机时钟。
- `pendingAtArrivalCutoff` 统计到达窗口结束时已建单但仍未到终态的订单。`issuedPerSecondInArrivalWindow` 只计算窗口内完成的单。`issuedPerSecondIncludingDrain` 把窗口结束后等待最后一张券的时间也算入分母。
- `pendingAtResume` 固定恢复时刻仍未决的订单集合。`recoveryCohortDrainMs` 从发出恢复命令算至该集合最后一单到达终态，包括恢复命令本身的时间。另列同期新受理单数，以核对清积压时新单仍在到达。
- 每轮要求全部请求各生成一单一券，API 终态与数据库一致，同一请求号对应的本地供应商券号与远端凭证一致。核对供应商凭证总数的当轮增量、预留和确认流水、剩余库存和账本差异。暂停 Broker 时要求供应商仍有订单完成。暂停 Worker 时要求恢复后追平积压，期间持续受理新单。

每次运行创建新的 `.local/perf/supplier-load-*/`，其中 `report.json` 记录 JAR 摘要与三轮结果，每个场景还保存 k6 汇总、开始和响应记录以及可复算 P95 的逐单时间。结果仅覆盖本次固定到达率、单个 Worker 实例、模拟供应商和本机同步刷盘 Broker。

## 2026-11-28 新版实测

Docker 分配 24 个逻辑 CPU、约 15.5 GiB 内存。每个场景各测一次，共 108 笔独立请求。108 笔均返回 202，最终全部出券。主库与供应商库的凭证逐笔一致，三个场景的预留余额均回到零，无丢弃迭代或缺失响应。[原始统计与 108 笔样本](results/supplier-direct-20261128.json)

| 场景 | 出券数/秒（含收尾） | 请求至出券 P95 | 窗口结束时未决 | 恢复时未决 | 恢复时未决订单全部完成耗时 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 正常 | 1.999 | 508 ms | 1 | — | — |
| 暂停 Broker 后恢复 | 2.000 | 473 ms | 0 | 1 | 44 ms |
| 暂停 Worker 后恢复 | 2.000 | 5,701 ms | 0 | 12 | 1,453 ms |

正常轮 P95 低于本实验的 1,500 ms 验收线。Broker 恢复前已观测到 11 笔订单完成，普通供应商领取可在 Broker 暂停期间继续出券。Worker 恢复时的 12 笔积压在 1.453 秒内完成，期间又受理了 3 单。每秒 2 单是设定的到达率，本实验衡量发券延迟与故障恢复。

## 2026-11-28 改造前基线

在每秒 2 个请求、每轮 18 秒的配置下，三轮各受理 36 单、出券 36 张。三轮各验证 36 份相符的供应商凭证、36 条预留流水及 36 条确认流水。

| 场景 | 出券数/秒（含收尾） | 请求至出券 P95 | 到达窗口结束时未决 | 恢复时积压 | 清空这批单耗时 | 清空期间新受理 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 正常 | 1.942 | 1,416 毫秒 | 1 | — | — | — |
| 暂停 Broker 后恢复 | 1.951 | 11,797 毫秒 | 1 | 11 | 8,615 毫秒 | 17 |
| 暂停 Worker 后恢复 | 1.934 | 5,897 毫秒 | 1 | 12 | 1,543 毫秒 | 3 |

[JAR 摘要、三轮结果与 108 笔订单的时间样本](results/supplier-e2e-20261128.json)
