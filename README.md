<h1 align="center">VoucherFlow</h1>

<p align="center">
  门店优惠券发放、核销与履约对账服务
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Java-21-ED8B00?style=flat-square" alt="Java 21">
  <img src="https://img.shields.io/badge/Spring_Boot-4.1.2-6DB33F?style=flat-square" alt="Spring Boot 4.1.2">
  <img src="https://img.shields.io/badge/MySQL-8.4-4479A1?style=flat-square" alt="MySQL 8.4">
  <img src="https://img.shields.io/badge/Redis-7.4.2-DC382D?style=flat-square" alt="Redis 7.4.2">
  <img src="https://img.shields.io/badge/RocketMQ-5.3.2-D77310?style=flat-square" alt="RocketMQ 5.3.2">
</p>

<p align="center">
  <a href="#功能特性">功能特性</a> ·
  <a href="#项目架构">项目架构</a> ·
  <a href="#技术栈">技术栈</a> ·
  <a href="#项目结构">项目结构</a> ·
  <a href="#快速开始">快速开始</a> ·
  <a href="#测试验证">测试验证</a> ·
  <a href="#实测">实测</a> ·
  <a href="#文档">文档</a> ·
  <a href="#开源协议">开源协议</a>
</p>

一家咖啡店限量发放 100 张兑换券。顾客按门店查活动并领券，店员凭码核销，运营按订单追查未到账的券。VoucherFlow 提供这条业务链的 HTTP API，支持本地即时发券和供应商异步发放。日常活动可以直接领取，限量活动开场时可通过 RocketMQ 排队，顾客持领取编号和凭据查询结果。

在 Windows 上安装 JDK 21、Docker Desktop 和 PowerShell 7 后，从项目根目录运行：

```powershell
.\start.cmd -Faults
.\scripts\demo-flow.ps1       # 两店三名店员。异店拒绝，同店并发核销只生成一张回执
.\scripts\demo-queued.ps1     # 限量活动排队领取，凭受理回执查券并核对库存
.\scripts\demo-supplier.ps1   # 供应商已受理但响应丢失，通过查单确认发券
```

管理员 `admin-demo` 和顾客 `user-demo` 的密码由启动脚本写入本地 `.env`。演示脚本通过管理 API 创建门店和独立店员账号。

## 功能特性

| 功能           | 实现                                                                                                               |
| -------------- | ------------------------------------------------------------------------------------------------------------------ |
| **活动与门店** | 按门店查询活动，发布后固定兑换商品和使用规则。店员只能凭码核销本店券。                                             |
| **库存与幂等** | 本地活动按桶扣减库存，每次变更都有流水。同一用户重复领取可查回原订单，同一张券重复核销返回首次回执。               |
| **双模式发放** | 本地履约在领取事务中出券。供应商履约先预留库存，通过幂等请求、主动查单和签名回调确认结果。                         |
| **热门抢券**   | RocketMQ 确认收件后返回领取编号和查询凭据。消费者按实时库存处理。积压超过预算时，入口返回 HTTP 429 和重试间隔。    |
| **运营查单**   | 按领取编号追踪出券与核销，按等待时长筛选未完成订单。运营可查看供应商尝试与回执，按对账差异预览修复并留存审计回执。 |
| **访问保护**   | 角色授权、CSRF、Redis Lua 限流、活动缓存与有界回源。常规部署使用数据库会话，高并发部署使用 Redis 会话。            |
| **运行观测**   | 请求追踪、健康探针、队列积压与业务指标、故障演练和 k6 性能采样。                                                   |

## 项目架构

主应用采用按业务域分包的 **模块化单体**，Controller → Service → Mapper / Store 分层，由 ArchUnit 校验依赖边界。供应商模拟器独立运行，拥有自己的数据库。

```mermaid
flowchart TB
    Client["顾客 / 店员 / 运营"] --> API["HTTP API · 认证与限流"]
    API -->|直接领取 / 核销| Core["活动 · 库存 · 订单 · 券包 · 核销"]
    API --> Redis[("Redis · 缓存与限流")]
    API -->|排队领取| MQ["RocketMQ · 领取指令"]
    MQ --> Consumer["领取消费者"]
    Consumer --> Core
    Core --> DB[("MySQL · 库存、订单、券与通知")]
    DB --> Worker["供应商履约 Worker"]
    Worker -->|"发放 / 查单"| Supplier["供应商模拟器"]
    Supplier --> SupplierDB[("供应商 MySQL")]
    Supplier -->|"响应 / 签名回调"| Evidence["结果存证与终态确认"]
    Evidence --> DB
```

### 两种履约模式

活动草稿分别设置领取方式和履约方式，发布后固定。默认的 `DIRECT` 在请求内提交订单，`QUEUED` 在 Broker 确认后返回 `202` 和查询凭据。两种领取方式都支持下列履约模式。

| 模式       | 处理链路                                                                                        |
| ---------- | ----------------------------------------------------------------------------------------------- |
| `LOCAL`    | 同一事务内将可用库存转为已发库存，写入预留与确认流水、券和站内通知。                            |
| `SUPPLIER` | 预留库存并创建待履约订单 → Worker 发起供应商请求 → 根据响应、查单或签名回调确认出券或释放预留。 |

### 核心设计

- **库存有账可查** `总库存 = 可用库存 + 预留库存 + 已发放库存`。新建本地活动默认配置 8 个库存桶，首桶耗尽后从仍有余额的桶扣减。对账在同一快照内核对库存、订单、流水和券。
- **排队有据可查** 每位顾客在同一活动使用固定的领取编号。消费者在一个事务中写入领取结果和业务记录，提交后确认消息。重投沿用原结果，顾客也可查到售罄结果。
- **履约可恢复** 供应商 Worker 按租约领取任务。调用超时后保留预留，用原请求号查单。订单终态和站内通知同事务提交。Broker 暂停期间，门店仍能直接领券和核销，供应商 Worker 也可继续出券。
- **修复可追溯** 扫描进度与差异持久化。确认或释放前重新查单取证，修复命令通过版本校验与幂等回执记录执行结果。

## 技术栈

| 层面       | 技术                                                       |
| ---------- | ---------------------------------------------------------- |
| 应用       | Java 21 · Spring Boot 4.1.2 · Spring MVC · Bean Validation |
| 数据       | MySQL 8.4 · MyBatis-Plus 3.5.18 · Spring JDBC · Flyway     |
| 缓存与消息 | Redis 7.4.2 · Lua · RocketMQ 5.3.2 / Java Client 5.2.2     |
| 安全       | Spring Security · Spring Session（JDBC / Redis）           |
| 监控       | Spring Boot Actuator · Micrometer                          |
| 测试       | JUnit Jupiter · Testcontainers · ArchUnit · k6             |
| 构建与部署 | Maven Wrapper · Docker Compose · PowerShell 7              |

## 项目结构

```text
VoucherFlow/
├── src/main/
│   ├── java/com/example/voucherflow/
│   │   ├── campaign/          # 活动管理与缓存
│   │   ├── inventory/         # 库存与流水
│   │   ├── issuance/          # 领取与订单
│   │   ├── fulfillment/       # 履约任务与供应商接入
│   │   ├── redemption/        # 券包与核销
│   │   ├── queue/             # 排队准入、领取指令与结果查询
│   │   ├── notification/      # 站内通知
│   │   ├── reconciliation/    # 对账与修复
│   │   ├── identity/          # 身份与权限
│   │   ├── protection/        # 限流与准入
│   │   ├── common/            # 响应、错误、分页与追踪
│   │   └── infrastructure/    # 调度、消息运行时与指标
│   └── resources/
│       ├── db/migration/      # Flyway 数据迁移
│       ├── mapper/            # MyBatis XML
│       └── redis/             # Lua 脚本
├── src/test/                  # 单元、集成、架构与恢复测试
├── supplier-simulator/        # 独立供应商服务与协议测试
├── scripts/                   # 启动、演示、验证、诊断与备份
├── perf/                      # 领取压测、故障实验与逐轮数据
├── deploy/                    # 容器与 RocketMQ 配置
├── docs/                      # API、运行手册与供应商协议
├── compose.yaml               # 本地依赖编排
├── Dockerfile                 # 主应用镜像
├── .env.example               # 环境变量模板
└── pom.xml                    # 主应用构建与依赖
```

## 快速开始

启动需要 Windows、JDK 21 和 Docker Desktop（Linux 容器）。启停入口使用 Windows 自带的 PowerShell 5.1，无需安装 PowerShell 7；演示、测试与运维脚本使用 PowerShell 7。

```powershell
.\start.cmd           # 构建并启动全部服务
.\start.cmd -Faults   # 同时开放供应商故障演示接口
.\stop.cmd            # 停止服务，保留数据
```

入口自动生成 `.env`、打包两个应用、启动依赖并等待就绪。默认启用缓存、限流、排队领取和供应商履约。支持双击，执行结束后按键关闭窗口；服务在后台运行。

- 主应用：[就绪检查](http://localhost:8080/actuator/health/readiness)
- 供应商：[健康检查](http://localhost:8090/actuator/health)
- 演示账号：`admin-demo`、`user-demo`，密码见 `.env`。

运行环境配置与日志命令见[运行手册](docs/operations.md)。

## 测试验证

在 PowerShell 7 中执行；若脚本受签名策略限制，使用 `pwsh -NoProfile -ExecutionPolicy Bypass -File <脚本> <参数>`。

```powershell
.\scripts\verify.ps1                  # 编译、单元/集成测试、格式检查、打包
.\scripts\verify.ps1 -Suite Messaging # 消息重投、积压限流和 Broker 故障期间的直接领取与核销
.\scripts\verify.ps1 -Suite Recovery  # 进程中断恢复及跨进程协作
.\scripts\verify.ps1 -Suite Repair    # HTTP 对账修复与幂等回放
.\scripts\format.ps1 -Check           # 格式检查；不加 -Check 则格式化
.\scripts\demo-flow.ps1               # 本地领取、核销、库存对账
.\scripts\demo-queued.ps1             # 排队受理、凭据查询、券包与库存核对
.\scripts\demo-supplier.ps1           # 供应商故障恢复；启动时需 -Faults
```

库存并发用例覆盖多人争抢末张券、重复领取和同店并发核销。[并发验收](src/test/java/com/example/voucherflow/LocalFlowIT.java)

Java 排版使用 Spotless 和 google-java-format。V11 环境升级时，先停写并保存双库与 Broker 的配对快照，再执行 V12–V14 迁移。已有活动沿用直接领取。[升级与恢复步骤](docs/operations.md)

## 实测

| 路径       | 本机实验                                                               | 结果                                                                                                                                                                                              |
| ---------- | ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 直接领取   | 同一活动，70 请求/秒，40 秒 × 3 轮                                     | 默认 8 桶共发出 8,400 张券。按三轮中位数，成功出券从 58.19 增至 69.98 张/秒，成功响应 P95 从 2,866 ms 降至 42 ms。75 请求/秒时，9,000 次请求中有 29 次限流。[对照与逐轮数据](perf/local-claim.md) |
| 热门抢券   | 每秒 200 人到达，持续 10 秒，每轮 2,000 张券                           | 三轮均全部出券，停压后 29 秒内排空。入队 P95 依次为 **636、82、63 ms**，首轮超过 200 ms 目标。[热门领取实验](perf/queued-claim.md)                                                                |
| 门店混合   | 普通领券、查券、核销和供应商领券并行，持续 60 秒，第 20 秒叠加热门抢券 | 三轮普通领取 P95 为 44–88 ms，查券均为 21 ms，核销为 31–68 ms，供应商请求至出券为 547–567 ms。[混合负载数据](perf/queued-claim.md)                                                                |
| 供应商出券 | 每秒 2 个请求，正常、暂停 Broker、暂停 Worker 各测 18 秒               | 三轮各发出 36 张券，与远端凭证逐笔一致。请求至出券 P95 分别为 508 ms、473 ms、5,701 ms。[双库故障实验](perf/supplier-load.md)                                                                     |

热门突发、售罄与混合负载共测九轮，八轮达到全部门槛，15,000 次热门领取均得到最终结果。在 1,000 人抢 100 张券的三轮实验中，每轮均产生 100 张券、100 对库存流水和 900 个可查询的售罄结果。[逐轮原始数据](perf/results/queued-claim.json)

## 文档

- [API 参考](docs/api.md)：认证、接口、状态与错误码。
- [供应商协议](docs/supplier-contract.md)：幂等请求、查单、签名回调与故障控制。
- [运行手册](docs/operations.md)：环境配置、监控、备份恢复、死信重放与性能采样。

## 开源协议

本项目原创内容采用 [MIT License](LICENSE)，版权署名为 `2026 VoucherFlow contributors`。

Maven Wrapper 等第三方组件遵循各自的许可证和版权声明。
