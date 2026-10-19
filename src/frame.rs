use std::fmt;


const MAX_BULK_LEN: i64 = 512 * 1024 * 1024;
const MAX_ARRAY_LEN: i64 = 1024 * 1024;
const MAX_DEPTH: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Vec<u8>),
    NullBulk,
    Array(Vec<Frame>),
    NullArray,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    InvalidPrefix(u8),
    InvalidInteger,
    InvalidLength,
    MissingCrlf,
    TooDeep,
}

impl fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProtocolError::InvalidPrefix(b) => {
                write!(f, "invalid type byte '{}'", *b as char)
            }
            ProtocolError::InvalidInteger => write!(f, "invalid integer"),
            ProtocolError::InvalidLength => write!(f, "invalid length"),
            ProtocolError::MissingCrlf => write!(f, "expected CRLF"),
            ProtocolError::TooDeep => write!(f, "nesting too deep"),
        }
    }
}

impl std::error::Error for ProtocolError {}

impl Frame {

    pub fn simple(s: &str) -> Frame {
        Frame::Simple(s.to_string())
    }

    pub fn error(s: &str) -> Frame {
        Frame::Error(s.to_string())
    }

    pub fn bulk(b: impl Into<Vec<u8>>) -> Frame {
        Frame::Bulk(b.into())
    }
    pub fn bulk_str(s: &str) -> Frame {
        Frame::Bulk(s.as_bytes().to_vec())
    }
    pub fn null_bulk() -> Frame {
        Frame::NullBulk
    }
    pub fn array(items: Vec<Frame>) -> Frame {
        Frame::Array(items)
    }
    pub fn null_array() -> Frame {
        Frame::NullArray
    }




    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Frame::Simple(s) => {
                out.push(b'+');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Error(s) => {
                out.push(b'-');
                out.extend_from_slice(s.as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Integer(n) => {
                out.push(b':');
                out.extend_from_slice(n.to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
            }
            Frame::Bulk(b) => {
                out.push(b'$');
                out.extend_from_slice(b.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                out.extend_from_slice(b);
                out.extend_from_slice(b"\r\n");
            }
            Frame::NullBulk => out.extend_from_slice(b"$-1\r\n"),
            Frame::Array(items) => {
                out.push(b'*');
                out.extend_from_slice(items.len().to_string().as_bytes());
                out.extend_from_slice(b"\r\n");
                for item in items {
                    item.encode(out);
                }
            }
            Frame::NullArray => out.extend_from_slice(b"*-1\r\n"),
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode(&mut out);
        out
    }
}


pub fn parse(buf: &[u8]) -> Result<Option<(Frame, usize)>, ProtocolError> {
    parse_at(buf, 0, 0)
}


fn read_line(buf: &[u8], pos: usize) -> Option<(&[u8], usize)> {
    let rest = buf.get(pos..)?;
    let idx = rest.windows(2).position(|w| w == b"\r\n")?;
    Some((&rest[..idx], pos + idx + 2))
}

fn parse_int(line: &[u8]) -> Result<i64, ProtocolError> {
    std::str::from_utf8(line)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(ProtocolError::InvalidInteger)
}

fn parse_at(
    buf: &[u8],
    pos: usize,
    depth: usize,
) -> Result<Option<(Frame, usize)>, ProtocolError> {
    if depth > MAX_DEPTH {
        return Err(ProtocolError::TooDeep);
    }
    let prefix = match buf.get(pos) {
        Some(&b) => b,
        None => return Ok(None),
    };
    let (line, after_line) = match read_line(buf, pos + 1) {
        Some(x) => x,
        None => return Ok(None),
    };

    match prefix {
        b'+' => Ok(Some((
            Frame::Simple(String::from_utf8_lossy(line).into_owned()),
            after_line,
        ))),
        b'-' => Ok(Some((
            Frame::Error(String::from_utf8_lossy(line).into_owned()),
            after_line,
        ))),
        b':' => Ok(Some((Frame::Integer(parse_int(line)?), after_line))),
        b'$' => {
            let len = parse_int(line)?;
            if len == -1 {
                return Ok(Some((Frame::NullBulk, after_line)));
            }
            if !(0..=MAX_BULK_LEN).contains(&len) {
                return Err(ProtocolError::InvalidLength);
            }
            let len = len as usize;
            let end = after_line + len;

            if buf.len() < end + 2 {
                return Ok(None);
            }
            if &buf[end..end + 2] != b"\r\n" {
                return Err(ProtocolError::MissingCrlf);
            }
            Ok(Some((Frame::Bulk(buf[after_line..end].to_vec()), end + 2)))
        }
        b'*' => {
            let count = parse_int(line)?;
            if count == -1 {
                return Ok(Some((Frame::NullArray, after_line)));
            }
            if !(0..=MAX_ARRAY_LEN).contains(&count) {
                return Err(ProtocolError::InvalidLength);
            }

            let mut items = Vec::with_capacity((count as usize).min(64));
            let mut cur = after_line;
            for _ in 0..count {
                match parse_at(buf, cur, depth + 1)? {
                    Some((item, next)) => {
                        items.push(item);
                        cur = next;
                    }
                    None => return Ok(None),
                }
            }
            Ok(Some((Frame::Array(items), cur)))
        }
        other => Err(ProtocolError::InvalidPrefix(other)),
    }
}

