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
  <a href="#文档">文档</a> ·
  <a href="#开源协议">开源协议</a>
</p>

一家咖啡店限量发放 100 张兑换券。顾客按门店查活动并领券，店员凭码核销，运营按订单追查未到账的券。VoucherFlow 提供这条业务链的 HTTP API，支持本地即时发券和供应商异步发放。

在 Windows 上安装 JDK 21、Docker Desktop 和 PowerShell 7 后，从项目根目录运行：

```powershell
.\start.cmd -Faults
.\scripts\demo-flow.ps1       # 两店三名店员。异店拒绝，同店并发核销只生成一张回执
.\scripts\demo-supplier.ps1   # 供应商已受理但响应丢失，通过查单确认发券
```

管理员 `admin-demo` 和顾客 `user-demo` 的密码由启动脚本写入本地 `.env`。演示脚本通过管理 API 创建门店和独立店员账号。

## 功能特性

| 功能           | 实现                                                                                                 |
| -------------- | ---------------------------------------------------------------------------------------------------- |
| **活动与门店** | 按门店查询活动，发布后固定兑换商品和使用规则。店员只能凭码核销本店券。                               |
| **库存与幂等** | 事务预留与唯一流水维护库存守恒；重复领取返回原订单，重复核销返回原回执                               |
| **双模式发放** | 本地事务直接生成券；供应商模式支持幂等请求、主动查单与签名回调                                       |
| **可靠消息**   | Transactional Outbox、消费去重、租约恢复、重试与死信重放，驱动履约和站内通知                         |
| **运营查单**   | 按等待时长筛选未完成订单，查看单笔事件、供应商尝试和回执的时间线，按对账差异预览修复并留存审计回执。 |
| **访问保护**   | 数据库会话、角色授权、CSRF、Redis Lua 限流、活动缓存与有界回源                                       |
| **运行观测**   | 请求追踪、健康探针、业务指标、故障演练与 k6 性能采样                                                 |

## 项目架构

主应用采用按业务域分包的 **模块化单体**，Controller → Service → Mapper / Store 分层，由 ArchUnit 校验依赖边界。供应商模拟器独立运行，拥有自己的数据库。

```mermaid
flowchart TB
    Client["顾客 / 店员 / 运营"] --> API["HTTP API · 认证与限流"]
    API --> Core["活动 · 库存 · 订单 · 券包 · 核销"]
    API --> Redis[("Redis · 缓存与限流")]
    Core --> DB[("MySQL · 业务数据与 Outbox")]
    DB --> Publisher["Outbox 发布器"]
    Publisher --> MQ["RocketMQ"]
    MQ --> Worker["持久履约任务"]
    MQ --> Notice["站内通知"]
    Notice --> DB
    Worker -->|"发放 / 查单"| Supplier["供应商模拟器"]
    Supplier --> SupplierDB[("供应商 MySQL")]
    Supplier -->|"响应 / 签名回调"| Evidence["结果存证与终态确认"]
    Evidence --> DB
```

### 两种履约模式

| 模式       | 处理链路                                                                                 |
| ---------- | ---------------------------------------------------------------------------------------- |
| `LOCAL`    | 同一事务内扣可用库存、记已发库存、写预留与确认流水、生成券和发券事件。                   |
| `SUPPLIER` | 领取与预留 → Outbox → 消息登记持久任务 → 供应商发放 → 查单 / 回调确认 → 生成券或释放预留 |

### 核心设计

- **库存有账可查**：`总库存 = 可用库存 + 预留库存 + 已发放库存`。活动行锁串行化库存变更，每次预留、确认和释放都有唯一流水。
- **履约可恢复**：订单、预留与事件同事务提交，消费者先登记持久任务再 ACK，执行器通过租约续跑。结果未知时保留预留，由查单和回调确认终态。
- **修复可追溯**：扫描进度与差异持久化；确认、释放前重新查单取证，修复命令通过版本校验与幂等回执记录执行结果。

## 技术栈

| 层面       | 技术                                                       |
| ---------- | ---------------------------------------------------------- |
| 应用       | Java 21 · Spring Boot 4.1.2 · Spring MVC · Bean Validation |
| 数据       | MySQL 8.4 · MyBatis-Plus 3.5.18 · Spring JDBC · Flyway     |
| 缓存与消息 | Redis 7.4.2 · Lua · RocketMQ 5.3.2 / Java Client 5.2.2     |
| 安全       | Spring Security · Spring Session JDBC                      |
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
│   │   ├── outbox/            # 事件发布、消费与重放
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

入口自动生成 `.env`、打包两个应用、启动依赖并等待就绪。默认开启缓存、限流、消息、通知和供应商履约。支持双击，执行结束后按键关闭窗口；服务在后台运行。

- 主应用：[就绪检查](http://localhost:8080/actuator/health/readiness)
- 供应商：[健康检查](http://localhost:8090/actuator/health)
- 演示账号：`admin-demo`、`user-demo`，密码见 `.env`。

运行环境配置与日志命令见[运行手册](docs/operations.md)。

## 测试验证

在 PowerShell 7 中执行；若脚本受签名策略限制，使用 `pwsh -NoProfile -ExecutionPolicy Bypass -File <脚本> <参数>`。

```powershell
.\scripts\verify.ps1                  # 编译、单元/集成测试、格式检查、打包
.\scripts\verify.ps1 -Suite Messaging # RocketMQ 发送、消费和发布故障
.\scripts\verify.ps1 -Suite Recovery  # 进程中断恢复及跨进程协作
.\scripts\verify.ps1 -Suite Repair    # HTTP 对账修复与幂等回放
.\scripts\format.ps1 -Check           # 格式检查；不加 -Check 则格式化
.\scripts\demo-flow.ps1               # 本地领取、核销、库存对账
.\scripts\demo-supplier.ps1           # 供应商故障恢复；启动时需 -Faults
```

Java 排版使用 Spotless 和 google-java-format。存量环境升级前先停旧版履约 Worker，完成 Flyway 迁移再启动新版。[供应商升级说明](docs/supplier-contract.md)

## 实测

| 路径        | 本机实验                                               | 结果                                                                                                                                                                                                                               |
| ----------- | ------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 本地抢券    | 同一热点活动，目标 70 请求/秒，40 秒 × 3 轮            | 领取成功响应从 25.18 增至 35.26 单/秒，成功 P95 从 6.58 降至 4.95 秒（三轮中位数）。每笔提交事务的 MyBatis 语句从 13 条减至 10 条。两个版本在该负载均有请求未发出；75 请求/秒时成功吞吐相近。[对照与逐轮数据](perf/local-claim.md) |
| Outbox 发布 | 单实例 4 个发送槽，预置 48 条待发事件                  | 清空时间由 12.29–12.32 秒降至 1.27–1.31 秒；4 轮均在随后约 6 秒内查询待发事件 6 次。[逐轮数据](perf/results/outbox-refill.json)                                                                                                    |
| 供应商出券  | 每秒 2 个请求，正常、暂停 Broker、暂停 Worker 各 18 秒 | 每轮 36 单全部出券并与供应商凭证核对一致。从请求发起到出券的 P95 分别为 1.42、11.80、5.90 秒。[逐轮数据](perf/results/supplier-e2e-20261128.json)                                                                                  |

库存正确性另用 1,000 个不同账号竞争同一活动的 100 张券，最终核对到 100 张券和 100 对库存流水，获券用户再次领取返回原单。[并发验收](src/test/java/com/example/voucherflow/LocalFlowIT.java)

故障轮各暂停 5 秒。Broker 恢复时有 11 单未决，8.62 秒后这一批全部完成，期间又受理了 17 单。Worker 恢复时有 12 单未决，1.54 秒后全部完成，期间又受理了 3 单。[供应商实验复现](perf/supplier-load.md)

## 文档

- [API 参考](docs/api.md)：认证、接口、状态与错误码。
- [供应商协议](docs/supplier-contract.md)：幂等请求、查单、签名回调与故障控制。
- [运行手册](docs/operations.md)：环境配置、监控、备份恢复、死信重放与性能采样。

## 开源协议

本项目原创内容采用 [MIT License](LICENSE)，版权署名为 `2026 VoucherFlow contributors`。

Maven Wrapper 等第三方组件遵循各自的许可证和版权声明。
