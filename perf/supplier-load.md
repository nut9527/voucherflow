# 供应商端到端领取压测

每轮创建一个门店活动，为每个计划到达的请求准备独立用户。k6 按固定速率提交 `SUPPLIER` 订单，收到受理响应后即可释放虚拟用户。另一个管理员会话持续通过 HTTP 查单，最终用两个数据库中的订单号、券与供应商凭证逐一核验。

## 运行

需要 Python 3.10+、支持 `!override` 的 Docker Compose v2、项目的两个可执行 JAR。实验使用本机已有的 MySQL 8.4、Redis 7.4.2-alpine、RocketMQ 5.3.2、Temurin 21 JRE 和 k6 0.57.0 镜像。镜像名与摘要见 [压测 Compose](supplier-load.compose.yaml) 和[基础 Compose](../compose.yaml)。

从项目根目录构建当前代码，然后启动三轮实验。每轮 36 个请求，以每秒 2 个请求持续 18 秒。

```powershell
. ./scripts/project-runtime.ps1
foreach ($module in @('pom.xml', 'supplier-simulator/pom.xml')) {
    if ((Invoke-ProjectMaven -MavenArguments @('-f', $module, '-DskipTests', 'package')) -ne 0) {
        throw "构建失败 $module"
    }
}
python -B perf/supplier_load.py --rate 2 --seconds 18 --pause-seconds 5
```

脚本创建独立 Compose 项目、测试账号、临时卷、两个回环 HTTP 端口。API 实例受理订单并把消费结果登记为持久任务，独立 Worker 实例执行发放。正常轮不注入故障。后两轮分别在第一笔领取前暂停本次实验的 Broker 或 Worker，第一笔订单入库约 5 秒后恢复组件，k6 继续按原速率进单。三轮结束后脚本清理该项目容器、卷和临时凭证。加 `--run-demos` 可在清理前于同一环境执行门店核销与供应商故障演示。

`--rate` 和 `--seconds` 决定每轮预备的独立用户数，两者相乘即为计划请求数。`--pause-seconds` 应小于到达窗口。`--vus`、`--max-vus` 可分别设置预分配和最多虚拟用户数，默认 10 和 50。隔离 API 调高登录额度以便在计时前建立会话，活动与用户领取限流沿用应用配置。提高负载时关注预留库存上限、终态查询开销及 k6 丢弃迭代数。

## 读数与验收

- `accepted` 统计业务码正确、携带订单号的 HTTP 202。按输入序号逐条核对本轮标识、活动、START 与 RESULT 的顺序和唯一性。`notStarted` 是缺少 START 的计划输入数，`missingResults` 是开始后缺少合法结果的数量，`dropped` 单独取自 k6 的丢弃迭代指标。k6 退出后最多再观察 35 秒，未决单和缺失样本保留在结果中。
- `requestToIssueP95Ms` 从 k6 发出请求的时间算到业务库写入成功终态的时间，在成功出券样本上取第 ⌈0.95 × 数量⌉ 个值。数据库时间为 UTC，发压端与数据库使用同一 Docker 主机时钟。
- `pendingAtArrivalCutoff` 统计到达窗口结束时已建单但仍未到终态的订单。`issuedPerSecondInArrivalWindow` 只计算窗口内完成的单。`issuedPerSecondIncludingDrain` 把窗口结束后等待最后一张券的时间也算入分母。
- `pendingAtResume` 固定恢复时刻仍未决的订单集合。`recoveryCohortDrainMs` 从发出恢复命令算至该集合最后一单到达终态，包括恢复命令本身的时间。另列同期新受理单数，以核对清积压时新单仍在到达。
- 每轮要求全部请求各生成一单一券，API 终态与数据库一致，同一请求号对应的本地供应商券号与远端凭证一致。核对供应商凭证总数的当轮增量、预留和确认流水、剩余库存和账本差异。故障轮还要求恢复时确有积压且在仍有新单到达时清空。

每次运行创建新的 `.local/perf/supplier-load-*/`，其中 `report.json` 记录 JAR 摘要与三轮结果，每个场景还保存 k6 汇总、开始和响应记录以及可复算 P95 的逐单时间。结果仅覆盖本次固定到达率、单个 Worker 实例、模拟供应商和本机同步刷盘 Broker。

## 2026-11-28 实测

在每秒 2 个请求、每轮 18 秒的配置下，三轮各受理 36 单、出券 36 张。三轮各验证 36 份相符的供应商凭证、36 条预留流水及 36 条确认流水。

| 场景 | 出券数/秒（含收尾） | 请求至出券 P95 | 到达窗口结束时未决 | 恢复时积压 | 清空这批单耗时 | 清空期间新受理 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 正常 | 1.942 | 1,416 毫秒 | 1 | — | — | — |
| 暂停 Broker 后恢复 | 1.951 | 11,797 毫秒 | 1 | 11 | 8,615 毫秒 | 17 |
| 暂停 Worker 后恢复 | 1.934 | 5,897 毫秒 | 1 | 12 | 1,543 毫秒 | 3 |

[JAR 摘要、三轮结果与 108 笔订单的时间样本](results/supplier-e2e-20261128.json)
