//! 对接真实服务的示例：记录两条事件并等待投递结果。
//!
//! 运行（写入凭据来自部署配置，视为公开，勿放管理员凭据）：
//!
//! ```sh
//! LOGLOG_WRITE_KEY="<rust_write_key>" cargo run --example report
//! # 可选环境变量：
//! #   LOGLOG_ENDPOINT     默认 http://127.0.0.1:8080/v1/logs
//! #   LOGLOG_ENVIRONMENT  默认 development
//! #   LOGLOG_RELEASE      例如 1.0.0
//! #   LOGLOG_USER_ID      默认 u_demo
//! ```

use std::env;

use loglog_sdk::Client;
use serde_json::json;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let endpoint =
        env::var("LOGLOG_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:8080/v1/logs".to_string());
    let write_key = env::var("LOGLOG_WRITE_KEY")
        .map_err(|_| "请先设置 LOGLOG_WRITE_KEY（Rust 平台写入凭据）")?;
    let environment = env::var("LOGLOG_ENVIRONMENT").unwrap_or_else(|_| "development".to_string());
    let user_id = env::var("LOGLOG_USER_ID").unwrap_or_else(|_| "u_demo".to_string());

    let mut builder = Client::builder()
        .endpoint(&endpoint)
        .write_key(write_key)
        .environment(environment);
    if let Ok(release) = env::var("LOGLOG_RELEASE") {
        builder = builder.release(release);
    }
    let client = builder.build()?;

    // 未显式传会话 ID 时，客户端为本次启动生成一个会话。
    let log = client.with_user(user_id);
    log.info("开始保存草稿", json!({ "action": "draft.save" }));
    log.error(
        "保存草稿超时",
        json!({ "action": "draft.save", "elapsed_ms": 3021, "retryable": true }),
    );

    // 进程退出前等待排空队列（默认最多 5 秒）。
    let report = client.flush().await;
    println!(
        "endpoint={endpoint} delivered={} dropped={} pending={}",
        report.delivered, report.dropped, report.pending
    );
    if report.pending > 0 {
        eprintln!("flush 超时，仍有日志在后台尝试投递；服务不可用时业务不受影响。");
        std::process::exit(1);
    }
    Ok(())
}
