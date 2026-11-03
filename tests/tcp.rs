use micro_redis::frame::Frame;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn start() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(micro_redis::serve(listener));
    addr
}


async fn expect(s: &mut TcpStream, parts: &[&str], reply: &[u8]) {
    let req = Frame::Array(parts.iter().map(|p| Frame::bulk(*p)).collect()).to_bytes();
    s.write_all(&req).await.unwrap();
    let mut got = vec![0u8; reply.len()];
    s.read_exact(&mut got).await.unwrap();
    assert_eq!(
        String::from_utf8_lossy(&got),
        String::from_utf8_lossy(reply),
        "command {parts:?}"
    );
}

