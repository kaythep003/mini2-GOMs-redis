use std::net::SocketAddr;
use std::time::{Duration, Instant};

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

async fn send(s: &mut TcpStream, parts: &[&str]) {
    let req = Frame::Array(parts.iter().map(|p| Frame::bulk(*p)).collect()).to_bytes();
    s.write_all(&req).await.unwrap();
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
    send(s, parts).await;
    recv(s).await
}

fn pair(k: &str, v: &str) -> Frame {
    Frame::Array(vec![Frame::bulk(k), Frame::bulk(v)])
}

async fn pause(ms: u64) {
    tokio::time::sleep(Duration::from_millis(ms)).await;
}

#[tokio::test]
async fn immediate_pop_blpop_and_brpop() {
    let addr = start().await;
    let mut c = connect(addr).await;
    assert_eq!(call(&mut c, &["RPUSH", "l", "a", "b"]).await, Frame::Integer(2));
    assert_eq!(call(&mut c, &["BLPOP", "l", "0"]).await, pair("l", "a"));
    assert_eq!(call(&mut c, &["BRPOP", "l", "0"]).await, pair("l", "b"));
    assert_eq!(call(&mut c, &["EXISTS", "l"]).await, Frame::Integer(0));
}

#[tokio::test]
async fn timeout_returns_null_array() {
    let addr = start().await;
    let mut c = connect(addr).await;
    let t = Instant::now();
    assert_eq!(call(&mut c, &["BLPOP", "l", "0.2"]).await, Frame::NullArray);
    let took = t.elapsed();
    assert!(took >= Duration::from_millis(150), "returned too early: {took:?}");
    assert!(took < Duration::from_secs(3), "returned too late: {took:?}");
    assert_eq!(call(&mut c, &["PING"]).await, Frame::simple("PONG"));
}

#[tokio::test]
async fn timeout_zero_blocks_until_push() {
    let addr = start().await;
    let mut a = connect(addr).await;
    send(&mut a, &["BLPOP", "l", "0"]).await;
    pause(150).await;
    let mut b = connect(addr).await;
    assert_eq!(call(&mut b, &["RPUSH", "l", "x"]).await, Frame::Integer(1));
    assert_eq!(recv(&mut a).await, pair("l", "x"));
}

#[tokio::test]
async fn waiters_are_served_fifo() {
    let addr = start().await;
    let mut a = connect(addr).await;
    send(&mut a, &["BLPOP", "l", "0"]).await;
    pause(80).await;
    let mut b = connect(addr).await;
    send(&mut b, &["BLPOP", "l", "0"]).await;
    pause(80).await;
    let mut c = connect(addr).await;
    assert_eq!(call(&mut c, &["RPUSH", "l", "1", "2"]).await, Frame::Integer(2));
    assert_eq!(recv(&mut a).await, pair("l", "1")); // first in line gets the first element
    assert_eq!(recv(&mut b).await, pair("l", "2"));
}

#[tokio::test]
async fn keys_are_checked_in_order() {
    let addr = start().await;
    let mut c = connect(addr).await;
    call(&mut c, &["RPUSH", "b", "1"]).await;
    call(&mut c, &["RPUSH", "a", "2"]).await;
    assert_eq!(call(&mut c, &["BLPOP", "a", "b", "0"]).await, pair("a", "2"));
    assert_eq!(call(&mut c, &["BLPOP", "a", "b", "0"]).await, pair("b", "1"));
}

#[tokio::test]
async fn multi_key_waiter_is_removed_from_other_keys() {
    let addr = start().await;
    let mut a = connect(addr).await;
    send(&mut a, &["BLPOP", "k1", "k2", "0"]).await;
    pause(100).await;
    let mut c = connect(addr).await;
    assert_eq!(call(&mut c, &["RPUSH", "k2", "v"]).await, Frame::Integer(1));
    assert_eq!(recv(&mut a).await, pair("k2", "v"));
    assert_eq!(call(&mut c, &["RPUSH", "k1", "w"]).await, Frame::Integer(1));
    assert_eq!(call(&mut c, &["EXISTS", "k1"]).await, Frame::Integer(1));
    assert_eq!(call(&mut c, &["BLPOP", "k1", "0"]).await, pair("k1", "w"));
}

#[tokio::test]
async fn disconnected_waiter_does_not_swallow_elements() {
    let addr = start().await;
    let mut a = connect(addr).await;
    send(&mut a, &["BLPOP", "l", "0"]).await;
    pause(100).await;
    drop(a); // client goes away while blocked
    pause(150).await;
    let mut b = connect(addr).await;
    assert_eq!(call(&mut b, &["RPUSH", "l", "x"]).await, Frame::Integer(1));
    assert_eq!(call(&mut b, &["BLPOP", "l", "1"]).await, pair("l", "x"));
}

#[tokio::test]
async fn blocking_is_per_database() {
    let addr = start().await;
    let mut a = connect(addr).await;
    call(&mut a, &["SELECT", "1"]).await;
    send(&mut a, &["BLPOP", "l", "0.3"]).await;
    pause(80).await;
    let mut b = connect(addr).await; // db 0
    assert_eq!(call(&mut b, &["RPUSH", "l", "x"]).await, Frame::Integer(1));
    assert_eq!(recv(&mut a).await, Frame::NullArray);
}

#[tokio::test]
async fn argument_errors() {
    let addr = start().await;
    let mut c = connect(addr).await;
    assert_eq!(
        call(&mut c, &["BLPOP", "l"]).await,
        Frame::error("ERR wrong number of arguments for 'blpop' command")
    );
    assert_eq!(
        call(&mut c, &["BLPOP", "a", "b", "c", "d", "e", "f", "0"]).await,
        Frame::error("ERR a blocking pop can wait on at most 5 keys")
    );
    assert_eq!(
        call(&mut c, &["BLPOP", "a", "b", "c", "d", "e", "0.1"]).await,
        Frame::NullArray // exactly 5 keys is fine
    );
    assert_eq!(
        call(&mut c, &["BLPOP", "l", "-1"]).await,
        Frame::error("ERR timeout is negative")
    );
    assert_eq!(
        call(&mut c, &["BRPOP", "l", "abc"]).await,
        Frame::error("ERR timeout is not a float or out of range")
    );
    assert_eq!(
        call(&mut c, &["BRPOP", "l", "nan"]).await,
        Frame::error("ERR timeout is not a float or out of range")
    );
    call(&mut c, &["SET", "s", "1"]).await;
    assert_eq!(
        call(&mut c, &["BLPOP", "s", "0"]).await,
        Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_lost_or_duplicated_elements() {
    const PRODUCERS: usize = 4;
    const PER_PRODUCER: usize = 250;
    let addr = start().await;

    let mut consumers = Vec::new();
    for _ in 0..4 {
        consumers.push(tokio::spawn(async move {
            let mut c = connect(addr).await;
            let mut got = Vec::new();
            loop {
                match call(&mut c, &["BLPOP", "q", "1"]).await {
                    Frame::Array(items) => match &items[1] {
                        Frame::Bulk(v) => got.push(String::from_utf8(v.clone()).unwrap()),
                        other => panic!("unexpected item {other:?}"),
                    },
                    Frame::NullArray => break, // quiet for 1s: producers are done
                    other => panic!("unexpected reply {other:?}"),
                }
            }
            got
        }));
    }

    let mut producers = Vec::new();
    for p in 0..PRODUCERS {
        producers.push(tokio::spawn(async move {
            let mut c = connect(addr).await;
            for i in 0..PER_PRODUCER {
                let v = (p * PER_PRODUCER + i).to_string();
                let r = call(&mut c, &["RPUSH", "q", v.as_str()]).await;
                assert!(matches!(r, Frame::Integer(_)));
            }
        }));
    }
    for p in producers {
        p.await.unwrap();
    }

    let mut all = Vec::new();
    for c in consumers {
        all.extend(c.await.unwrap());
    }
    all.sort_by_key(|s| s.parse::<usize>().unwrap());
    let expected: Vec<String> = (0..PRODUCERS * PER_PRODUCER).map(|i| i.to_string()).collect();
    assert_eq!(all, expected);
}