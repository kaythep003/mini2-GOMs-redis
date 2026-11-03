use std::net::SocketAddr;
use std::time::Duration;

use micro_redis::frame::{parse, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn start() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(micro_redis::serve(listener));
    addr
}

async fn connect(addr: SocketAddr) -> TcpStream {
    TcpStream::connect(addr).await.unwrap()
}

fn encode(parts: &[&str]) -> Vec<u8> {
    Frame::Array(parts.iter().map(|p| Frame::bulk(*p)).collect()).to_bytes()
}

async fn recv(s: &mut TcpStream) -> Frame {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut buf = Vec::new();
        loop {
            if let Some((f, _)) = parse(&buf).unwrap() {
                return f;
            }
            let n = s.read_buf(&mut buf).await.unwrap();
            assert!(n > 0, "server closed the connection");
        }
    })
        .await
        .expect("timed out waiting for a reply")
}

async fn call(s: &mut TcpStream, parts: &[&str]) -> Frame {
    s.write_all(&encode(parts)).await.unwrap();
    recv(s).await
}

#[tokio::test]
async fn pipelined_commands_are_answered_in_order() {
    let addr = start().await;
    let mut c = connect(addr).await;

    let mut batch = Vec::new();
    for cmd in [
        &["SET", "a", "1"][..],
        &["GET", "a"][..],
        &["INCR", "a"][..],
        &["GET", "a"][..],
        &["PING"][..],
    ] {
        batch.extend(encode(cmd));
    }
    c.write_all(&batch).await.unwrap();

    let expected = b"+OK\r\n$1\r\n1\r\n:2\r\n$1\r\n2\r\n+PONG\r\n";
    let mut got = vec![0u8; expected.len()];
    c.read_exact(&mut got).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&got), String::from_utf8_lossy(expected));
}

#[tokio::test]
async fn commands_pipelined_behind_a_blocking_pop_are_not_lost() {
    let addr = start().await;
    let mut c = connect(addr).await;

    let mut batch = encode(&["BLPOP", "q", "0.2"]);
    batch.extend(encode(&["PING"]));
    batch.extend(encode(&["SET", "k", "v"]));
    c.write_all(&batch).await.unwrap();

  
    let expected = b"*-1\r\n+PONG\r\n+OK\r\n";
    let mut got = vec![0u8; expected.len()];
    tokio::time::timeout(Duration::from_secs(5), c.read_exact(&mut got))
        .await
        .expect("timed out waiting for replies")
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&got), String::from_utf8_lossy(expected));
}

#[tokio::test]
async fn large_pipeline() {
    let addr = start().await;
    let mut c = connect(addr).await;
    let n = 2000;
    let mut batch = Vec::new();
    for _ in 0..n {
        batch.extend(encode(&["INCR", "ctr"]));
    }
    // Write and read concurrently so neither side's socket buffer fills up.
    let (mut rd, mut wr) = c.split();
    let writer = async move { wr.write_all(&batch).await.unwrap() };
    let reader = async {
        let mut buf = Vec::new();
        let mut replies = Vec::new();
        while replies.len() < n {
            while let Some((f, used)) = parse(&buf).unwrap() {
                buf.drain(..used);
                replies.push(f);
            }
            if replies.len() < n {
                assert!(rd.read_buf(&mut buf).await.unwrap() > 0);
            }
        }
        replies
    };
    let (_, replies) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(writer, reader)
    })
        .await
        .expect("pipeline timed out");
    for (i, r) in replies.iter().enumerate() {
        assert_eq!(*r, Frame::Integer(i as i64 + 1)); // strictly in order
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn incr_is_atomic_across_clients() {
    const CLIENTS: usize = 8;
    const PER_CLIENT: usize = 500;
    let addr = start().await;

    let mut tasks = Vec::new();
    for _ in 0..CLIENTS {
        tasks.push(tokio::spawn(async move {
            let mut c = connect(addr).await;
            let mut seen = Vec::new();
            for _ in 0..PER_CLIENT {
                match call(&mut c, &["INCR", "counter"]).await {
                    Frame::Integer(n) => seen.push(n),
                    other => panic!("unexpected {other:?}"),
                }
            }
            seen
        }));
    }
    let mut all = Vec::new();
    for t in tasks {
        all.extend(t.await.unwrap());
    }
    all.sort();
  
    let expected: Vec<i64> = (1..=(CLIENTS * PER_CLIENT) as i64).collect();
    assert_eq!(all, expected);

    let mut c = connect(addr).await;
    assert_eq!(
        call(&mut c, &["GET", "counter"]).await,
        Frame::bulk((CLIENTS * PER_CLIENT).to_string())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sadd_returns_one_to_exactly_one_client() {
    const CLIENTS: usize = 8;
    const ITEMS: usize = 200;
    let addr = start().await;

    let mut tasks = Vec::new();
    for _ in 0..CLIENTS {
        tasks.push(tokio::spawn(async move {
            let mut c = connect(addr).await;
            let mut wins = 0;
            for i in 0..ITEMS {
                let item = format!("url{i}");
                if call(&mut c, &["SADD", "visited", item.as_str()]).await == Frame::Integer(1) {
                    wins += 1;
                }
            }
            wins
        }));
    }
    let mut total = 0;
    for t in tasks {
        total += t.await.unwrap();
    }
   
    assert_eq!(total, ITEMS);
}

#[tokio::test]
async fn sadd_and_incr_errors() {
    let addr = start().await;
    let mut c = connect(addr).await;
    assert_eq!(call(&mut c, &["SADD", "s", "a", "b", "a"]).await, Frame::Integer(2));
    assert_eq!(call(&mut c, &["SADD", "s", "a", "c"]).await, Frame::Integer(1));
    assert_eq!(call(&mut c, &["EXISTS", "s"]).await, Frame::Integer(1));

    let wt = Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value");
    assert_eq!(call(&mut c, &["GET", "s"]).await, wt);
    assert_eq!(call(&mut c, &["INCR", "s"]).await, wt);
    call(&mut c, &["SET", "str", "hello"]).await;
    assert_eq!(call(&mut c, &["SADD", "str", "x"]).await, wt);

    assert_eq!(
        call(&mut c, &["INCR", "str"]).await,
        Frame::error("ERR value is not an integer or out of range")
    );
    call(&mut c, &["SET", "max", "9223372036854775807"]).await;
    assert_eq!(
        call(&mut c, &["INCR", "max"]).await,
        Frame::error("ERR increment or decrement would overflow")
    );
    assert_eq!(call(&mut c, &["INCR", "fresh"]).await, Frame::Integer(1));
    assert_eq!(
        call(&mut c, &["SADD", "s"]).await,
        Frame::error("ERR wrong number of arguments for 'sadd' command")
    );
}