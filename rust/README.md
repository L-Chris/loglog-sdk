# loglog-sdk (Rust)

loglog 上报协议 v1 的异步 Rust 客户端，基于 Tokio 和 reqwest（rustls）。
设计见 [SDK 方案](../README.md) 与 [协议](https://github.com/BasixTech/loglog#上报协议-v1)，
请求结构与[共享样例](../examples/batch.json)一致。

## 用法

```rust
use loglog_sdk::Client;
use serde_json::json;

let client = Client::builder()
    .endpoint("https://logs.example.com/v1/logs")
    .write_key(std::env::var("LOGLOG_WRITE_KEY")?)
    .environment("production")
    .release("1.0.0")
    .build()?; // 需在 Tokio 运行时内调用

let log = client.with_user("u_42").with_session("s_71");
log.info("开始保存草稿", json!({ "action": "draft.save" }));
log.error("保存草稿超时", json!({
    "action": "draft.save", "elapsed_ms": 3021, "retryable": true
}));
let report = client.flush().await; // FlushReport { delivered, dropped, pending }
```

- `Client` 可克隆，所有克隆共享一个队列（上限 200 条，含发送中）、一个后台发送任务和累计计数。
- `with_user` / `with_session` 返回只读的 `Logger` 上下文，记录时复制当时的用户与会话，
  派生新上下文不会改动旧上下文或已入队事件。未显式传会话时，构建客户端生成一个会话 ID。
- 提供 `debug / info / warn / error`，上下文传 `serde_json::Value`（`json!({})` 或 `Value::Null` 表示无上下文）。
  记录调用不等待网络；无效事件（空消息、超长字段、嵌套上下文等）单独丢弃并计入 `dropped`。
- 客户端先过滤敏感键（password / authorization / cookie / token，大小写不敏感的子串匹配），再校验长度。
- 每 2 秒或累计 20 条触发发送；单批最多 20 条且序列化后不超过 64 KiB，超出按事件拆批。
- 请求超时 3 秒；网络错误、超时、429、5xx 沿用事件 ID 最多再试 2 次（约 1 秒、2 秒加随机抖动，
  429 至少等待 Retry-After）；其他 4xx 直接丢弃。
- `flush()` 默认最多等 5 秒，返回累计送达数（含去重）、丢弃数和当前待发数；
  超时后后台继续投递。另有 `flush_with_timeout(Duration)` 与即时快照 `report()`。
- 仅内存缓存，不承诺离线补发；写入凭据视为公开，禁止放管理员凭据；自由文本由业务侧先脱敏。

测试/一致性用途可用 `ClientBuilder::session_id / time_source / id_source` 固定会话、时钟与事件 ID。

## 示例

```sh
cargo run --example local_demo   # 自包含：进程内起模拟接收端，无需部署
LOGLOG_ENDPOINT=https://logs.example.com/v1/logs LOGLOG_WRITE_KEY="<rust_write_key>" cargo run --example report  # 对接真实服务
```

## 测试

```sh
cargo fmt --check
cargo test      # 单元测试 + wiremock 模拟服务集成测试
cargo clippy --all-targets -- -D warnings
```

集成测试覆盖：与共享样例逐字段一致（固定时钟/ID）、去重计数、429 重试沿用 ID 且遵守 Retry-After、
5xx 重试耗尽丢弃、4xx 直接丢弃、多字节字符按 64 KiB 拆批、队列溢出（含发送中）、
用户/会话复制语义、敏感键过滤、无效事件单独丢弃、flush 超时后台续传、2 秒定时发送。
