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

VoucherFlow 处理门店优惠券从发放到核销的全过程。顾客可以直接领券或排队抢券，店员凭码核销本店券，运营人员可追查未到账的供应商订单并复核对账差异。排队申请拿到 `202` 后，可凭领取号和票据查询最终结果。

**本机 Docker 压测**　[三轮售罄实验](perf/queued-claim.md#p4-results)每轮 10 万人抢 1,000 张券，均发给 1,000 位不同用户。另在多活动过载实验中，固定 40 个主库连接，两档峰段平均每秒收齐的受理回执从 **353.2 增至 544.8**。两档门店核销 P95 均为 65 ms。详见[测试配置、分母和失败轮](perf/queued-claim.md#p4-results)。

在 Windows 上安装 JDK 21、Docker Desktop 和 PowerShell 7 后，从项目根目录运行以下演示。

```powershell
.\start.cmd -Faults
.\scripts\demo.ps1 -Scenario Flow       # 两店三名店员。异店拒绝，同店并发核销只生成一张回执
.\scripts\demo.ps1 -Scenario Queued     # 限量活动排队领取，凭受理回执查券并核对库存
.\scripts\demo.ps1 -Scenario Supplier   # 供应商已受理但响应丢失，通过查单确认发券
```

管理员 `admin-demo` 和顾客 `user-demo` 的密码由启动脚本写入本地 `.env`。演示脚本通过管理 API 创建门店和独立店员账号。

## 功能特性

| 功能           | 实现                                                                                                                                                |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| **活动与门店** | 按门店查询活动，发布后固定兑换商品和使用规则。店员只能凭码核销本店券。                                                                              |
| **库存与幂等** | 本地活动按桶扣减库存，每次变更都有流水。同一用户重复领取可查回原订单，同一张券重复核销返回首次回执。                                                |
| **双模式发放** | 本地履约在领取事务中出券。供应商履约先预留库存，通过幂等请求、主动查单和签名回调确认结果。                                                          |
| **热门抢券**   | Redis 限制用户和活动的申请速率。按活动配置，在 MySQL 提交待办或 RocketMQ 确认后返回查询凭据。顾客可在领取终态响应中同时取得本人券详情。 |
| **运营查单**   | 按领取编号追踪出券与核销，按等待时长筛选未完成订单。运营可查看供应商尝试与回执，按对账差异预览修复并留存审计回执。                                  |
| **访问保护**   | 角色授权、CSRF、Redis Lua 限流、活动缓存与有界回源。默认部署的主应用和热门入口共享 Redis 会话。 |
| **运行观测**   | 请求追踪、健康探针、队列积压与业务指标、故障演练和 k6 性能采样。                                                                                    |

## 项目架构

主应用采用按业务域分包的 **模块化单体**，由 ArchUnit 校验依赖边界。下图是 `start.cmd` 的默认部署。Node 网关负责分流，普通与热门 API 共享 Redis 会话。三个 SQL Worker 共用业务主库，供应商模拟器有独立数据库。压测中的 Nginx 和独立结果服务仅在指定的[实验部署](perf/queued-claim.md#p4-多活动入口分段)启用。

```mermaid
flowchart TB
    Client["顾客 / 店员 / 运营"] --> Gateway["Node 同域网关 · 8080"]
    Gateway -->|门店 / 直领 / Broker| API["普通 API · 认证与限流"]
    Gateway -->|SQL 申请 / 结果| Hot["热门 API · 认证与限流"]
    Hot --> Redis
    API -->|直接领取 / 核销| Core["活动 · 库存 · 订单 · 券包 · 核销"]
    API --> Redis[("Redis · 缓存与限流")]
    API -->|BROKER| MQ["RocketMQ · 领取指令"]
    MQ --> Consumer["领取消费者"]
    Consumer --> Core
    Core --> DB[("MySQL · 库存、订单、券与通知")]
    Hot -->|SQL_INBOX 持久待办| DB
    DB --> InboxWorker["3 个待办 Worker · 批量发券"]
    InboxWorker --> Core
    DB --> Worker["供应商履约 Worker"]
    Worker -->|"发放 / 查单"| Supplier["供应商模拟器"]
    Supplier --> SupplierDB[("供应商 MySQL")]
    Supplier -->|"响应 / 签名回调"| Evidence["结果存证与终态确认"]
    Evidence --> DB
```

### 两种履约模式

活动草稿分别设置领取方式和履约方式，发布后固定。`DIRECT` 在请求内提交订单。`QUEUED` 在受理成功后返回 `202` 和查询凭据。默认部署创建 `QUEUED` + `LOCAL` 草稿时，同时省略 `claimEngineVersion` 和 `claimDispatch` 会选用库存单元引擎 2 和 `SQL_INBOX`。排队供应商活动仍走 `BROKER`。

| 模式       | 处理链路                                                                                        |
| ---------- | ----------------------------------------------------------------------------------------------- |
| `LOCAL`    | 同一事务内扣减库存、创建已完成订单并写入流水、券和站内通知。默认新活动记一条 `LOCAL_ISSUE`，旧版活动沿用预留与确认流水。 |
| `SUPPLIER` | 预留库存并创建待履约订单 → Worker 发起供应商请求 → 根据响应、查单或签名回调确认出券或释放预留。 |

领取入口先用固定窗口限制同一用户在同一活动的请求。活动级额度按领取方式独立配置。普通直领用固定窗口，热门排队用令牌桶，后者可以分别调整补充速率和突发容量。[限流配置](docs/operations.md#启停与环境)

### 核心设计

- **库存有账可查** `总库存 = 可用库存 + 预留库存 + 已发放库存`。默认部署为新建本地活动配置 16 个库存桶，实际桶数受总库存限制。对账在同一快照内核对库存、订单、流水和券。
- **排队与防重** 每位顾客在同一活动使用固定的领取编号。Broker 路径按 Redis 中的全局积压、活动份额及队龄控制受理，在领取决定与业务事务提交后确认消息。SQL 待办按活动分配容量，Worker 批量取件，发券决定和名额归还在同一事务中提交。[Broker 与 SQL 待办配置](docs/operations.md#sql-持久待办试运行)
- **顾客查询进度** 顾客可按 `Retry-After` 轮询或使用配置开放的等待地址。`includeVoucher=true` 可在 `FULFILLED` 响应中同时返回本人券详情及核销码。开启状态缓存可合并同一领取号的回源。供应商单已建单时可按订单号追踪履约。[查询协议](docs/api.md#领取与查询)
- **排队本地券的批量提交** 计数桶 Worker 默认逐笔发券，可配置同一活动首次投递合批处理。库存单元引擎和 SQL 待办 Worker 各有独立批大小配置。[小批发券与连接诊断](perf/queued-claim.md#local-batch) · [试运行配置](docs/operations.md#库存单元引擎试运行)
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
│   ├── lib/                   # 项目路径、环境、Compose 与 API 会话
│   ├── ops/                   # 本地初始化、诊断与消息运维
│   ├── recovery/              # 备份、恢复与异地归档
│   ├── checks/                # 专项验证
│   ├── bench/                 # 压测执行、判定与报告分析
│   └── p0/、p1/               # 发压端与网关对照工具
├── perf/                      # 领取压测、故障实验与逐轮数据
│   └── scenarios/             # k6 领取、详情采样与供应商端到端压测
├── deploy/                    # 容器与 RocketMQ 配置
│   └── bench/                 # 专用压测 Compose 覆盖文件
├── docs/                      # API、运行手册与供应商协议
├── compose.yaml               # 本地依赖编排
├── Dockerfile                 # 主应用镜像
├── .env.example               # 环境变量模板
└── pom.xml                    # 主应用构建与依赖
```

## 快速开始

启动需要 Windows、JDK 21 和 Docker Desktop（Linux 容器）。启停入口使用 Windows 自带的 PowerShell 5.1，无需安装 PowerShell 7；演示、测试与运维脚本使用 PowerShell 7。

```powershell
.\start.cmd           # 默认启动
.\start.cmd -Faults   # 启动并开放供应商故障演示接口
.\start.cmd -Legacy   # 新排队活动默认走 Broker，保留存量 SQL 受理、查询和消费
.\stop.cmd            # 停止服务，保留数据
```

选择一种启动方式即可。脚本初始化 `.env`、构建镜像并等待服务就绪。首次从旧配置切换时，MySQL 启动参数变化可能触发容器重建，数据仍挂载在 `.local/mysql`。请预留维护时间。原 JDBC 会话切换到 Redis 后需重新登录。

- [统一入口 8080](http://localhost:8080/actuator/health/readiness) 自动把 SQL 活动申请和对应的结果查询送到热门 API，普通业务和 Broker 继续由主应用处理。客户端沿用原会话，按回执的相对地址取券。
- [热门直连 8082](http://localhost:8082/actuator/health/readiness) 保留给已有 SQL 客户端和诊断。三个 SQL Worker 不发布宿主机端口。[分流、故障恢复与观测](docs/operations.md#入口分流与故障恢复)
- 需要沿用旧的双入口端口映射时，使用 `.\start.cmd -DirectEntry` 绕过网关并由客户端分流。当前统一入口尚未通过 600 人/秒整体验收。
- [供应商模拟器 8090](http://localhost:8090/actuator/health) 处理供应商履约请求。

使用过独立 Broker 库存单元 Worker 的部署，请先查阅[兼容与切换步骤](docs/operations.md#库存单元引擎试运行)。按活动灰度、回退及日志命令见[运行手册](docs/operations.md#启停与环境)。

## 测试验证

高并发部署的 [SQL 全局容量与售罄](docs/operations.md#sql-全局容量与售罄) 支持跨入口限流、活动份额借用和已受理回查。默认先观察建议额度。用 [多活动与售罄压测](perf/queued-claim.md#多活动与售罄压测) 核实门店延迟、库存、回执与积压，再决定是否开启执行模式。

在 PowerShell 7 中执行；若脚本受签名策略限制，使用 `pwsh -NoProfile -ExecutionPolicy Bypass -File <脚本> <参数>`。

```powershell
.\scripts\verify.ps1                  # 编译、单元/集成测试、格式检查、打包
.\scripts\verify.ps1 -Suite Messaging # 消息重投、积压限流和 Broker 故障期间的直接领取与核销
.\scripts\verify.ps1 -Suite Recovery  # 进程中断恢复及跨进程协作
.\scripts\verify.ps1 -Suite Repair    # HTTP 对账修复与幂等回放
.\scripts\measure-queue-capacity.ps1  # 对照固定/动态轮询和五档 Worker 配置，每档混合负载三轮
.\scripts\measure-deployment.ps1       # 600/s 双窗口各三轮，压测端分流
.\scripts\measure-deployment.ps1 -Window Legacy  # 回退配置下的 Broker 和 SQL 领券验证
.\scripts\format.ps1 -Check           # 格式检查；不加 -Check 则格式化
.\scripts\demo.ps1 -Scenario Flow       # 本地领取、核销、库存对账
.\scripts\demo.ps1 -Scenario Queued     # 排队受理、凭据查询、券包与库存核对
.\scripts\demo.ps1 -Scenario Supplier   # 供应商故障恢复；启动时需 -Faults
```

库存并发用例覆盖多人争抢末张券、重复领取和同店并发核销。[并发验收](src/test/java/com/example/voucherflow/LocalFlowIT.java)

## 实测

### 多活动过载与门店保护

2026-12-17 的隔离部署经 Nginx 访问真实 API，单独部署结果服务，SQL 全局准入使用 `enforce + balanced`。两轮各有 16 秒峰段，每秒发起 1,240 笔首次申请。下表的速率仅统计峰段内收齐的首次 `202`，不计延迟到恢复段的回执。

| 客户端连接计划 | 原版 → 优化后（笔/秒） | 优化后全程受理 / 实发 | 门店核销 P95 |
| --- | ---: | ---: | ---: |
| 全复用 | 468.2 → 563.1 | 11,295 / 22,080 | 65 ms |
| 每秒新建 30 条 | 238.2 → 526.5 | 10,704 / 22,080 | 65 ms |

两档合计发齐 44,160 笔。21,999 笔受理均在两秒内查到本人券，22,161 笔明确限流，未知结果为零。小活动 1,920 笔和门店 4,464 笔全部成功。[复算 54.3% 增幅与复测步骤](perf/queued-claim.md#p4-results)

### 单活动与其他独立实验

**单活动每秒 600 人仍未通过整体验收。** 12 月 15 日的双入口[双窗口测试](perf/queued-claim.md#默认部署的双窗口验收与回退检查)首组 0/6 通过，同版本复测 2/6 通过。复测中 126,000 人全部两秒内取到券，门店成功 29,754 / 29,760 笔，持续段提交量和积压仍未满足全部条件。

**2026-12-28 统一入口六轮验收已完成，整体未通过。** 每秒 600 人，10 秒突发通过 3/3，60 秒持续通过 0/3，合计 3/6。126,000 人次全部在两秒内见券，29,760 笔门店业务全部成功。三轮持续负载均未同时满足中段提交量与积压要求。[逐轮结果与复跑命令](perf/queued-claim.md#多实例唤醒与批次复测)

| 场景 | 本机压测条件 | 结果 |
| --- | --- | --- |
| [直接领取](perf/README.md#本地门店抢券压测) | 每秒 70 次，40 秒 × 3 轮 | 共发出 8,400 张券，三轮响应 P95 的中位数为 42 ms |
| [门店混合负载](perf/queued-claim.md#store-concurrency) | 两次独立启动，每次叠加 2,000 笔抢券 | 两轮均全部出券，核销 P95 分别为 58 ms 和 49 ms |
| [SQL 待办早期诊断](perf/queued-claim.md#持久受理回执的-600s-分段对照) | 每秒 600 次抢券，持续 60 秒，单轮 | 36,000 人均在 2 秒内取到券，中段吞吐量和积压仍未达标 |
| [供应商出券](perf/README.md#供应商端到端领取压测) | 正常、暂停 Broker、暂停 Worker 各测 18 秒 | 每轮均发出 36 张券，与供应商凭证逐笔一致 |

## 文档

- [API 参考](docs/api.md)：认证、接口、状态与错误码。
- [供应商协议](docs/supplier-contract.md)：幂等请求、查单、签名回调与故障控制。
- [运行手册](docs/operations.md)：环境配置、监控、备份恢复、死信重放与性能采样。
- [压测指南](perf/README.md)：本地直领、供应商履约和混合压测入口。
- [热门抢券与门店混合压测](perf/queued-claim.md)：统一入口验收、历史对照和复跑命令。

## 开源协议

本项目原创内容采用 [MIT License](LICENSE)，版权署名为 `2026 VoucherFlow contributors`。

Maven Wrapper 等第三方组件遵循各自的许可证和版权声明。
