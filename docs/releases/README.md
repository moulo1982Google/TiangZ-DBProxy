# TiangZ DBProxy 版本发布说明索引

本目录归档 `v0.7.0-rc1` 至 `v0.8.1` 的全部版本发布说明（按版本号由新到旧排列）。返回 [README](../../README.md) 或 [文档索引](../README.md)。

| 版本 | 发布说明 | 摘要 |
| --- | --- | --- |
| `v0.8.1` | [RELEASE-v0.8.1.md](RELEASE-v0.8.1.md) | 首个正式发布的 `0.8.x` GitHub Release（替代未发布标签 `v0.8.0`）；修复迁移 `018`–`020` 后残留的三处旧表数（`18 -> 28`）/迁移数（`15 -> 20`）测试与示例断言，运行时/协议/迁移不变 |
| `v0.8.0`（未发布，已由 `v0.8.1` 替代） | [RELEASE-v0.8.0.md](RELEASE-v0.8.0.md) | 生产者幂等回执水位线（`018`/`P1-N1`/`stream_era`）、不可变事实归档存储 API（`019`）、跨机器租约控制面与同事务凭证校验（`020`/`tiangz-lease-authority`/`P1-B1`）、能力-持久性开关与真实 PG 18.6 15/15 验收 |
| `v0.7.8` | [RELEASE-v0.7.8.md](RELEASE-v0.7.8.md) | 升级 `Cargo.lock` 中 `serde_json` 至 `1.0.157` 修复 `RUSTSEC-2026-0649`/`0650`，无代码/协议/迁移改动 |
| `v0.7.7` | [RELEASE-v0.7.7.md](RELEASE-v0.7.7.md) | 收口全仓审计 P0/P1/P2 修复：Redis backlog 去重排序、客户端故障切换与防御性校验加固，协议与迁移不变 |
| `v0.7.6` | [RELEASE-v0.7.6.md](RELEASE-v0.7.6.md) | 新增多记录事务退休标记的第二级保留期（默认 7 天）与迁移 `017`，协议与 SDK 不变 |
| `v0.7.5` | [RELEASE-v0.7.5.md](RELEASE-v0.7.5.md) | 修复缓存修复批量清理死锁（40P01）与重复请求键排序规则问题，协议与迁移不变 |
| `v0.7.4` | [RELEASE-v0.7.4.md](RELEASE-v0.7.4.md) | 新增崩溃诊断（默认关闭，`diagnostics.crash`），协议、SDK 与迁移不变 |
| `v0.7.3` | [RELEASE-v0.7.3.md](RELEASE-v0.7.3.md) | 新增多记录事务回执退休、迁移 `016` 与错误码 `OPERATION_EXPIRED`（2007），兼容 0.7.0–0.7.2 客户端 |
| `v0.7.2` | [RELEASE-v0.7.2.md](RELEASE-v0.7.2.md) | 套件 `0.7.4` 对齐发版，无运行时/协议/迁移改动 |
| `v0.7.1` | [RELEASE-v0.7.1.md](RELEASE-v0.7.1.md) | 合入索引、读池与普通回执保留期验收分支，引入迁移 `013`–`015` |
| `v0.7.0` | [RELEASE-v0.7.0.md](RELEASE-v0.7.0.md) | TiangZ 六仓库套件 `0.7.0` 正式版对齐发版 |
| `v0.7.0-rc2` | [RELEASE-v0.7.0-rc2.md](RELEASE-v0.7.0-rc2.md) | 套件 `v0.7.0-rc2` 预发行版本对齐 |
| `v0.7.0-rc1` | [RELEASE-v0.7.0-rc1.md](RELEASE-v0.7.0-rc1.md) | 套件 `v0.7.0-rc1` 首个预发行候选版本 |
