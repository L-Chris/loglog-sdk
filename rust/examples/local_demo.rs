//! 完全自包含的可执行示例：在本进程内起一个最小 HTTP 接收端，
//! 用 SDK 上报两条事件并打印服务端收到的 JSON 与投递报告。
//! 无需部署任何服务，直接运行：
//!
//! ```sh
//! cargo run --example local_demo
//! ```

use loglog_sdk::Client;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// 在字节流中查找子串位置。
fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 最小 HTTP/1.1 接收端：解析 Content-Length，回显 accepted 数量。
async fn serve(listener: TcpListener) {
    loop {
        let Ok((mut sock, _)) = listener.accept().await else {
            return;
        };
        tokio::spawn(async move {
            let mut buf: Vec<u8> = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                let Some(header_end) = find(&buf, b"\r\n\r\n") else {
                    match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                    continue;
                };
                let headers = String::from_utf8_lossy(&buf[..header_end]).to_lowercase();
                let content_len: usize = headers
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(0);
                let total = header_end + 4 + content_len;
                while buf.len() < total {
                    match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
                let body = buf[header_end + 4..total].to_vec();
                buf.drain(..total);

                let request: Value = serde_json::from_slice(&body).unwrap();
                let events = request["events"].as_array().unwrap();
                println!("--- 服务端收到 {} 条事件 ---", events.len());
                println!("{}", serde_json::to_string_pretty(&request).unwrap());
                let response = json!({ "accepted": events.len(), "duplicates": 0 }).to_string();
                let head = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
                    response.len()
                );
                if sock.write_all(head.as_bytes()).await.is_err()
                    || sock.write_all(response.as_bytes()).await.is_err()
                {
                    return;
                }
            }
        });
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(serve(listener));

    let client = Client::builder()
        .endpoint(format!("http://{addr}/v1/logs"))
        .write_key("demo-write-key")
        .environment("development")
        .release("1.0.0")
        .build()?;

    let log = client.with_user("u_42").with_session("s_71");
    log.info("开始保存草稿", json!({ "action": "draft.save" }));
    log.error(
        "保存草稿超时",
        json!({ "action": "draft.save", "elapsed_ms": 3021, "retryable": true }),
    );

    let report = client.flush().await;
    println!(
        "投递报告: delivered={} dropped={} pending={}",
        report.delivered, report.dropped, report.pending
    );
    assert_eq!(report.delivered, 2);
    assert_eq!(report.pending, 0);
    Ok(())
}
