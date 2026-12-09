# v0.7.8

DBProxy 单独发布（GitHub Release，不上架 npm/crates.io）。之前的标签与附件保持不变。本版将 `Cargo.lock` 中的 `serde_json` 从 `1.0.151` 升级至 `1.0.157`，修复安全公告 `RUSTSEC-2026-0649` 与 `RUSTSEC-2026-0650`；服务端、存储、Rust 客户端、TypeScript SDK、wire 协议格式、协议指纹与数据库迁移均无代码改动（仍为迁移 017）。

## 依赖变更

| 依赖 | 原来 | 现在 | 说明 |
|---|---|---|---|
| `serde_json`（`Cargo.lock`） | `1.0.151` | `1.0.157` | 修复 `RUSTSEC-2026-0649`、`RUSTSEC-2026-0650` |

## 兼容、升级与回滚

- **协议与客户端兼容**：wire 协议格式、协议指纹与数据库迁移均无变化（仍为迁移 017），与 `0.7.0–0.7.7` 完全兼容；`0.7.7` 升至 `0.7.8` 无需额外切流或迁移步骤。

## 验证记录

- **本地代码与安全审计**：`cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets --locked -- -D warnings`、`cargo test --workspace --locked`、`npm run test:typescript`、`cargo audit`、`npm audit --audit-level=high` 全部通过。
