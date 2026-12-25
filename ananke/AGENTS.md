# AGENTS.md

ananke 是 SlateDB 的 fork（GitHub `distsystem/ananke`，上游 `slatedb/slatedb`），同时放以对象存储为真相的几个系统（syzygy、axis、git 服务、moirai-history）共用的原语。

## 布局

| 目录 | 内容 |
|---|---|
| 仓库根目录 | 上游的 SlateDB，以上游的发布 tag 为底，现在是 `v0.18.1` |
| `ananke/` | 我们自己的 Cargo workspace，有自己的 `Cargo.lock`，所以上游的 `Cargo.toml` 与 `Cargo.lock` 不动 |
| `ananke/lease` | 对象存储里一个对象上的租约：以 `slatedb-txn-obj` 的 `SimpleTransactionalObject` 做条件写，接管前要观察到版本在 `stale_after` 内没变；协议写在 `src/lib.rs` 的模块文档里。对象存储上的实现 `SingleObjectProtocol` 把值放在一个对象里，按 ETag 条件写 |

## 规则

- 上游已有的文件只放修复，一个 commit 一个修复。回移上游已合并的修复时，commit 正文写上游的 commit；自己的修复先写一个修复前会失败的测试，同时向上游提 PR，commit 正文写 PR。给上游的 PR 与 issue 按根目录 `AGENTS.md` 的写作要求。
- 新功能放在 `ananke/` 下的新 crate 里。新 crate 可以依赖上游的通用 crate（`slatedb-txn-obj`、`slatedb-common`），不依赖 `slatedb` 本身。
- 升级时 rebase 到上游新的发布 tag，删掉上游已经包含的修复，打 tag `v<上游版本>-ananke.<序号>`。
- commit message 用英文 Conventional Commits，不带 AI 署名。push 之前先问用户：GitHub 上 fork 的 `main` 是上游的 main，推本地的 `main` 会改写它。

## 构建与测试

在 `ananke/` 下运行，工具链由根目录的 `rust-toolchain.toml` 决定：

```text
cargo test --all-features
cargo clippy --all-features --all-targets -- -D warnings
cargo check --no-default-features
```

最后一条检查不带 `tokio` feature 的构建：等待由调用方传入的 sleep 完成，核心不需要异步运行时。`ananke-lease` 经 `slatedb-common` 依赖 tokio 与 getrandom，不能编译到 `wasm32-unknown-unknown`，所以 axis 只能在 Worker 以外（`axis` 命令里）使用它。
