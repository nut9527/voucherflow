# 本地门店抢券压测

`LocalClaimLoadCheck` 通过真实 HTTP 调用单个热门门店活动的领取接口。每次运行启动独立 MySQL 和 Redis，预建用户会话，通过应用接口领取 CSRF token。正式窗口内每个顾客只领取一次，Redis 用户与活动限流均启用。消息发布器关闭，计时终点是本地券、库存流水和 Outbox 事件提交后的 HTTP 响应。

## 2026-11-28 实测

下表按“旧版 → 新版”列出结果。成功响应数/秒和成功 P95 取三轮中位数，未发送和错误取三轮总数。各轮 HTTP 429 均为零。[环境参数及 24 轮完整结果](results/local-claim.json)

| 目标请求/秒 | 成功响应数/秒 | 成功 P95（毫秒） | 未发送 | HTTP 或传输错误 |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 10.01 → 10.01 | 94 → 65 | 0 → 0 | 0 → 0 |
| 30 | 25.28 → 29.97 | 6,156 → 410 | 294 → 74 | 44 → 7 |
| 70 | 25.18 → 35.26 | 6,583 → 4,951 | 5,213 → 3,859 | 130 → 3 |
| 75 | 29.63 → 29.36 | 5,800 → 5,375 | 5,195 → 4,899 | 25 → 120 |

新版将同一活动的两次库存更新合为一次，并复用已锁定的活动和刚写入的订单。本地发券事务每单计数从 13 条 SQL 降至 10 条；在 10 请求/秒时，平均事务耗时的三轮中位数由 31.03 毫秒降至 23.14 毫秒。75 请求/秒下连接池出现等待超时，两版均无法承接全部请求。该档新版错误更多，成功吞吐没有提升。

## 复现

从项目根目录运行。首次运行需要 Maven 依赖和测试容器镜像。

```powershell
. ./scripts/project-runtime.ps1
Invoke-ProjectMaven -MavenArguments @('test-compile','-Dtest=LocalClaimLoadCheck','surefire:test')
Copy-Item target/local-claim-load.json target/local-claim-high-load.json
Invoke-ProjectMaven -MavenArguments @('test-compile','-Dtest=LocalClaimLoadCheck','-Dvf.load.rates=10','surefire:test')
```

每次启动先以 40 请求/秒预热 5 秒。第一组依次以 70、75、30 请求/秒各跑 40 秒，循环三次。第二组独立启动，以 10 请求/秒跑三轮。每轮使用一个全新活动，最多允许 128 个在途请求。每次运行覆盖 `target/local-claim-load.json`。

要对比旧版，在同一提交的独立干净副本中执行 `git apply perf/baselines/local-claim-before.patch`，再跑上述两组。把结果另存后，执行 `git apply -R perf/baselines/local-claim-before.patch` 恢复新版，使用相同参数复跑。补丁只还原本地发券事务中的库存更新和锁内回读。对照期间停止其他数据库测试与压测。[旧事务补丁](baselines/local-claim-before.patch)

| 指标 | 计算口径 |
| --- | --- |
| 成功出券数/秒 | 收到首次发券成功响应的请求数除以本轮实际耗时，包含最后一批请求返回的时间 |
| 成功 P95 | 从计划发起时刻到收到成功响应，包含客户端排队 |
| 限流、漏发、错误 | HTTP 429、到达时已满 128 个在途请求、其他 HTTP 错误或 I/O 失败分别记录 |
| 数据库提交数 | 对照本轮订单、券、两条库存流水及活动已发库存，单独统计已提交但客户端未确认的结果 |
| 每单事务内 SQL 数 | 从取得活动行锁的查询开始计数，统计 MyBatis 发往 JDBC 的语句，按提交单数折算 |
| 平均事务耗时 | 从准备活动加锁查询到事务提交完成，包含所有数据库等待 |
| 数据库行锁等待 | 隔离 MySQL 的 `Innodb_row_lock_time` 在本轮的毫秒增量，多个事务等待时间累加 |
