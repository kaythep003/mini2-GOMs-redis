use std::time::Duration;

use crate::db::{IncrError, Server, WrongType, NUM_DBS};
use crate::frame::Frame;


const MAX_BLOCKING_KEYS: usize = 5;

pub struct ConnState {
    pub selected: usize,

    pub first_command: bool,
}

impl ConnState {
    pub fn new() -> Self {
        ConnState {
            selected: 0,
            first_command: true,
        }
    }
}

fn arity_err(name: &str) -> Frame {
    Frame::Error(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}

fn wrongtype() -> Frame {
    Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

pub fn parse_command(frame: Frame) -> Result<Vec<Vec<u8>>, Frame> {
    match frame {
        Frame::Array(items) if !items.is_empty() => items
            .into_iter()
            .map(|f| match f {
                Frame::Bulk(b) => Ok(b),
                _ => Err(Frame::error(
                    "ERR Protocol error: expected array of bulk strings",
                )),
            })
            .collect(),
        _ => Err(Frame::error(
            "ERR Protocol error: expected array of bulk strings",
        )),
    }
}

fn parse_timeout(raw: &[u8]) -> Result<Option<Duration>, Frame> {
    let secs = std::str::from_utf8(raw)
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|f| f.is_finite())
        .ok_or_else(|| Frame::error("ERR timeout is not a float or out of range"))?;
    if secs < 0.0 {
        return Err(Frame::error("ERR timeout is negative"));
    }
    if secs == 0.0 || secs > 3.0e8 {
        return Ok(None);
    }
    Ok(Some(Duration::from_secs_f64(secs)))
}


pub async fn execute(args: Vec<Vec<u8>>, server: &Server, conn: &mut ConnState) -> Frame {
    let was_first = std::mem::replace(&mut conn.first_command, false);
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let args = &args[1..];

    match name.as_str() {
        "PING" => match args.len() {
            0 => Frame::simple("PONG"),
            1 => Frame::Bulk(args[0].clone()),
            _ => arity_err(&name),
        },

        "SELECT" => {
            if args.len() != 1 {
                return arity_err(&name);
            }
            if !was_first {
                return Frame::error(
                    "ERR SELECT is only allowed as the first command of a session",
                );
            }
            let idx = std::str::from_utf8(&args[0])
                .ok()
                .and_then(|s| s.parse::<i64>().ok());
            match idx {
                None => Frame::error("ERR value is not an integer or out of range"),
                Some(i) if i < 0 || i >= NUM_DBS as i64 => {
                    Frame::error("ERR DB index is out of range")
                }
                Some(i) => {
                    conn.selected = i as usize;
                    Frame::simple("OK")
                }
            }
        }

        "GET" => {
            if args.len() != 1 {
                return arity_err(&name);
            }
            let result = server.lock(conn.selected).get(&args[0]);
            match result {
                Ok(Some(v)) => Frame::Bulk(v),
                Ok(None) => Frame::Null,
                Err(_) => wrongtype(),
            }
        }

        "SET" => {
            if args.len() != 2 {
                return arity_err(&name);
            }
            server
                .lock(conn.selected)
                .set(args[0].clone(), args[1].clone());
            Frame::simple("OK")
        }

        "EXISTS" => {
            if args.is_empty() {
                return arity_err(&name);
            }
            let db = server.lock(conn.selected);
            let count = args.iter().filter(|k| db.exists(k)).count();
            drop(db);
            Frame::Integer(count as i64)
        }

        "SADD" => {
            if args.len() < 2 {
                return arity_err(&name);
            }
            let result = server
                .lock(conn.selected)
                .sadd(args[0].clone(), args[1..].to_vec());
            match result {
                Ok(added) => Frame::Integer(added as i64),
                Err(_) => wrongtype(),
            }
        }

        "INCR" => {
            if args.len() != 1 {
                return arity_err(&name);
            }
            let result = server.lock(conn.selected).incr(&args[0]);
            match result {
                Ok(n) => Frame::Integer(n),
                Err(IncrError::WrongType) => wrongtype(),
                Err(IncrError::NotInteger) => {
                    Frame::error("ERR value is not an integer or out of range")
                }
                Err(IncrError::Overflow) => {
                    Frame::error("ERR increment or decrement would overflow")
                }
            }
        }

        "LPUSH" | "RPUSH" => {
            if args.len() < 2 {
                return arity_err(&name);
            }
            let front = name == "LPUSH";
            let result = server
                .lock(conn.selected)
                .push(args[0].clone(), args[1..].to_vec(), front);
            match result {
                Ok(len) => Frame::Integer(len as i64),
                Err(_) => wrongtype(),
            }
        }

        "BLPOP" | "BRPOP" => {
            if args.len() < 2 {
                return arity_err(&name);
            }
            let (keys, last) = args.split_at(args.len() - 1);
            if keys.len() > MAX_BLOCKING_KEYS {
                return Frame::error("ERR a blocking pop can wait on at most 5 keys");
            }
            let timeout = match parse_timeout(&last[0]) {
                Ok(t) => t,
                Err(e) => return e,
            };
            let front = name == "BLPOP";
            match server
                .blocking_pop(conn.selected, keys, front, timeout)
                .await
            {
                Ok(Some((key, value))) => Frame::Array(vec![Frame::Bulk(key), Frame::Bulk(value)]),
                Ok(None) => Frame::NullArray,
                Err(WrongType) => wrongtype(),
            }
        }

        _ => Frame::Error(format!(
            "ERR unknown command '{}'",
            name.to_ascii_lowercase()
        )),
    }
}