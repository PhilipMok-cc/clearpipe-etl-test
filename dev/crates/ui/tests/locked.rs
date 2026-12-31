//! The pages of a machine that only takes packages. Its own program, because the whole machine is set to it.

use std::net::SocketAddr;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn post(addr: SocketAddr, path: &str, body: &str) -> String {
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    out
}

#[tokio::test]
async fn nothing_is_changed_only_installed() {
    std::env::set_var(ir::defaults::DEPLOY_ONLY, "true");
    let t = tempfile::tempdir().unwrap();
    let (addr, server) = ui::start_ui_server(t.path().to_path_buf(), "127.0.0.1:0").await.unwrap();
    for (path, body) in [
        ("/api/new", "{\"kind\":\"subflow\",\"name\":\"x\"}"),
        ("/api/pipeline/save", "{\"file\":\"pipelines/x.pipe.md\",\"raw_md\":\"# X\"}"),
        ("/api/history/restore", "{}"),
        ("/api/baseline", "{\"name\":\"v3\"}"),
    ] {
        let said = post(addr, path, body).await;
        assert!(said.starts_with("HTTP/1.1 400") && said.contains("only takes packages"), "{path} {said}");
    }
    assert!(!t.path().join("pipelines/x.pipe.md").exists());
    server.abort();
}
