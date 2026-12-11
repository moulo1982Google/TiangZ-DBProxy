# 历史与已替代文档归档

本目录保留已被新契约替代的设计方案、早期阶段计划以及从根 README 迁出的历史进度记录；如需现行架构、协议与运维规范，请前往 [文档索引](../README.md) 或 [README](../../README.md)。

| 文档 | 原用途与归档原因 | 现行替代文档 |
| --- | --- | --- |
| [authoritative-recovery-reads.md](authoritative-recovery-reads.md) | 2026-09-17 按 namespace 选择权威读取的早期方案，已被全 namespace 默认权威读取替代 | [默认权威读取契约](../default-read-contract.md) |
| [dbproxy-improvement-roadmap.md](dbproxy-improvement-roadmap.md) | v0.6 / 早期 v0.7 改进路线图与阶段勾选记录，已被当前 v0.7.8 / v0.8 演进文档取代 | [能力清单](../capabilities.md)、[迁移 018–020 与回退限制](../migrations-and-downgrade.md) |
| [generic-persistence-plan.md](generic-persistence-plan.md) | 2026-09-05 `CommitRecords` 与通用持久化阶段交付计划，已完成历史实施并被现行能力文档覆盖 | [能力清单](../capabilities.md)、[Outbox Relay](../outbox-relay.md) |
| [readme-history.md](readme-history.md) | 根 README 历史顶部验收流水、0.7 开发期专题与 v0.6.x 发布摘要 | [README](../../README.md)、[版本发布说明](../releases/README.md) |
