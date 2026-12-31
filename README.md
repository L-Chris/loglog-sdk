# Loglog SDK

> [!IMPORTANT]
> **本项目由 Qwen 4 开发**

Loglog 客户端 SDK：浏览器 JS（`js/`，TypeScript 实现，已可用）与异步 Rust（`rust/`，crate 名 `loglog-sdk`）。两端共用[上报协议 v1](https://github.com/BasixTech/loglog#上报协议-v1) 和[请求样例](examples/batch.json)。调用方主动记录结构化事件，SDK 在后台批量投递；首版不自动拦截 console、全局异常或网络请求。

## 浏览器 JS

位于 `js/`，npm 包名 `loglog-sdk`，零运行时依赖，使用浏览器自带 fetch。输出 ESM（`dist/index.js`）和 TS 类型声明（`dist/index.d.ts`）。每个客户端实例拥有独立的用户和会话状态。

### 安装与构建

```sh
cd js
npm install        # 使用 package-lock.json 锁定依赖
npm run build      # tsc 输出 dist/index.js（ESM）+ dist/index.d.ts
npm test           # vitest：一致性、行为与真实 HTTP 集成测试
npm run typecheck  # 严格类型检查（含测试）
```

项目内可直接以源码或构建产物引入；发布前 `package.json` 的 `exports` 已指向 `dist`。

### 使用

```js
import { createLogger } from "loglog-sdk"

const log = createLogger({
  endpoint: "https://logs.example.com/v1/logs",
  writeKey: "<web_write_key>",
  environment: "production",
  release: "1.0.0",
})

log.setUser("u_42")
log.info("开始保存草稿", { action: "draft.save" })
log.error("保存草稿超时", { action: "draft.save", elapsed_ms: 3021, retryable: true })
await log.flush()
```

普通业务调用无需等待 flush。`debug / info / warn / error(message, context?)` 之外：

- `log.setUser(userId | null)`：设置业务用户（≤128 字节）。从匿名首次登录沿用当前会话；在已登录状态下切换用户或退出（`null`）时轮换会话 ID。非法 ID 忽略。
- `await log.flush({ timeoutMs? })`：立即尝试排空队列，默认最多等 5 秒；返回 `{ delivered, dropped, pending }`——本实例累计送达数（含服务端去重）、累计丢弃数、当前待发数（含发送中）。超时返回后后台继续工作。
- `log.close()`：停止定时器与页面监听；需要送达时先 flush 再 close。

创建选项：`endpoint`、`writeKey`、`environment`（必填，≤32 字节）、`release`（可选，≤64 字节）、`sessionId`（可选，默认每次创建生成新 UUID，即每次页面加载一个新会话）。另有高级覆盖项 `fetch / now / uuid / random / flushIntervalMs / batchMaxEvents / maxBufferedEvents / requestTimeoutMs / maxRetries`，主要供测试与嵌入使用，均做合法性校验（如 `batchMaxEvents` 必须是 1..20 的整数）。

### 行为要点

- 记录时生成 UUID v4 事件 ID 和 RFC 3339 UTC 毫秒时间戳，复制当时的用户、会话与上下文；可选值缺失时省略字段。
- 客户端先过滤敏感键（password、authorization、cookie、token，含大小写与组合词如 `access_token`），再校验：消息非空 ≤4 KiB，上下文为扁平对象、值限字符串/数字/布尔、≤32 键 ≤8 KiB（均按 UTF-8 字节）。无效事件单独丢弃，不影响整批。
- 每实例最多缓存 200 条（含发送中），满时丢弃新事件。每 2 秒或累计 20 条触发发送；单批 ≤20 条且序列化后 ≤64 KiB，超出按事件拆批（按 UTF-8 字节计算，多字节字符安全）。同时只发送一批，业务调用不等待网络。
- 单次请求超时 3 秒，`credentials: "omit"`（写入接口不使用 Cookie）。网络错误、超时、429 或 5xx 沿用事件 ID 最多再试 2 次，等待约 1 秒、2 秒并加最多 +20% 随机抖动；429 至少等到 `Retry-After` 秒数。其他 4xx 直接丢弃。SDK 自身错误不递归上报。
- 页面隐藏（`window` 的 `pagehide`、`visibilitychange` 为 hidden）时不绕开正常发送器：仍是单批串行、同一套计数与重试，仅把后续 fetch 切为 `keepalive: true` 尽力提交（已在途的普通批次保持原样）；页面恢复可见时还原为普通 fetch，避免后续请求受浏览器 keepalive 总体积配额限制。不保证页面关闭时送达。
- 只在内存缓存，不承诺离线补发；允许离线或进程退出时丢失日志。

## Rust

位于 `rust/`，crate 名 `loglog-sdk`，基于 Tokio 和 reqwest 的异步客户端。以配置构建可克隆的客户端，用只读的上下文区分并发用户，避免跨请求串号。

```rust
use loglog_sdk::Client;
use serde_json::json;

let client = Client::builder()
    .endpoint("https://logs.example.com/v1/logs")
    .write_key(std::env::var("LOGLOG_WRITE_KEY")?)
    .environment("production")
    .release("1.0.0")
    .build()?;

let log = client.with_user("u_42").with_session("s_71");
log.info("开始保存草稿", json!({ "action": "draft.save" }));
log.error("保存草稿超时", json!({
    "action": "draft.save", "elapsed_ms": 3021, "retryable": true
}));
let report = client.flush().await;
```

桌面应用可为每次启动生成会话 ID，服务端可由调用方显式传入。进程正常退出前等待 flush。首版不提供同步运行时或 tracing 适配器。

## 两端共同行为

- 提供 `debug / info / warn / error`。记录时生成事件 UUID 和 UTC 时间，复制当时的用户、会话与上下文。客户端先过滤敏感键，再校验字段和长度。无效事件单独丢弃，避免整批失败。默认不拦截 console、全局异常或请求。
- 每个客户端最多缓存 200 条（含发送中）。满时丢弃新事件。每 2 秒或累计 20 条触发发送，单批上限 20 条且序列化后不超过 64 KiB，超出按事件拆批。每个客户端同时只发送一批，业务调用不等待网络。
- 单次请求超时 3 秒。遇网络错误、超时、429 或 5xx，沿用事件 ID，最多再试 2 次，分别等待约 1 秒和 2 秒并加随机抖动。429 至少等到 Retry-After 指定时间。其他 4xx 直接丢弃，不递归上报 SDK 自身错误。
- `flush` 立即尝试排空队列，默认最多等待 5 秒。返回本实例累计送达数（含去重）、丢弃数和当前待发数。超时返回时后台可继续工作。两端都只在内存缓存，不承诺离线补发。
- 写入凭据没有读取权限。禁止把管理员凭据放进 SDK。仅使用非敏感业务标识，消息、错误栈和上下文在传给 SDK 前由业务侧脱敏。

## 一致性测试

`js/test/` 使用固定时钟、事件 ID 和会话 ID，验证生成的 JSON 与共享样例 `examples/batch.json` 深度相等（忽略键顺序）；用模拟服务覆盖多字节字符拆批、重试沿用 ID、429 Retry-After、用户切换与会话轮换、队列溢出、敏感键过滤、flush 超时、页面隐藏 keepalive 与计数不丢事件（`delivered + dropped + pending` 恒等于记录调用数）。另有真实 HTTP 集成测试：用 Node 内置 fetch 向本地模拟服务上报，覆盖 5xx 重试去重、401 丢弃、多实例隔离和 64 KiB 拆批。

```sh
cd js && npm test
```

Rust 端按同一约定执行一致性测试；最后分别在真实浏览器和 Rust 示例程序中向内网服务上报，在同一项目下按用户 ID 查到两个平台的日志（部署阶段验收）。

## 隐私和访问边界

- Web 包中的写入凭据应视为公开：只能追加，不能读取。查询 API（`GET /api/projects`、`GET /api/logs`）由管理员凭据保护，SDK 不访问。
- 只传不含个人信息的业务 ID。默认不采集完整 URL、请求体、邮箱、手机号或设备指纹。自由文本由调用方脱敏。
- 服务端通过写入凭据确定项目和平台（web/rust），客户端不发送 `project_id` 或 `platform`。
