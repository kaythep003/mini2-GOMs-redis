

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
    Null,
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
            Frame::Null => out.extend_from_slice(b"$-1\r\n"),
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
                return Ok(Some((Frame::Null, after_line)));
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

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_ok(input: &[u8]) -> (Frame, usize) {
        parse(input).unwrap().expect("expected a complete frame")
    }

    #[test]
    fn parses_simple_error_integer() {
        assert_eq!(parse_ok(b"+OK\r\n"), (Frame::simple("OK"), 5));
        assert_eq!(parse_ok(b"-ERR bad\r\n"), (Frame::error("ERR bad"), 10));
        assert_eq!(parse_ok(b":1000\r\n"), (Frame::Integer(1000), 7));
        assert_eq!(parse_ok(b":-5\r\n"), (Frame::Integer(-5), 5));
    }

    #[test]
    fn parses_bulk_and_nulls() {
        assert_eq!(parse_ok(b"$5\r\nhello\r\n"), (Frame::bulk("hello"), 11));
        assert_eq!(parse_ok(b"$0\r\n\r\n"), (Frame::bulk(""), 6));
        assert_eq!(parse_ok(b"$-1\r\n"), (Frame::Null, 5));
        assert_eq!(parse_ok(b"*-1\r\n"), (Frame::NullArray, 5));
    }

    #[test]
    fn bulk_may_contain_crlf_and_binary() {
        let (f, n) = parse_ok(b"$4\r\na\r\nb\r\n");
        assert_eq!(f, Frame::bulk("a\r\nb"));
        assert_eq!(n, 10);
        let (f, _) = parse_ok(b"$3\r\n\x00\xff\x01\r\n");
        assert_eq!(f, Frame::Bulk(vec![0, 255, 1]));
    }

    #[test]
    fn parses_command_array() {
        let input = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n";
        let (f, n) = parse_ok(input);
        assert_eq!(n, input.len());
        assert_eq!(
            f,
            Frame::Array(vec![Frame::bulk("SET"), Frame::bulk("k"), Frame::bulk("v")])
        );
    }

    #[test]
    fn parses_empty_array() {
        assert_eq!(parse_ok(b"*0\r\n"), (Frame::Array(vec![]), 4));
    }

    #[test]
    fn incomplete_input_returns_none_at_every_split() {
        let input = b"*2\r\n$5\r\nBLPOP\r\n$1\r\nk\r\n";
        for cut in 0..input.len() {
            assert_eq!(parse(&input[..cut]).unwrap(), None, "cut at {cut}");
        }
        assert!(parse(input).unwrap().is_some());
    }

    #[test]
    fn only_consumes_first_frame() {
        let input = b"+OK\r\n+PONG\r\n";
        let (f, n) = parse_ok(input);
        assert_eq!(f, Frame::simple("OK"));
        assert_eq!(n, 5);
        let (f2, _) = parse_ok(&input[n..]);
        assert_eq!(f2, Frame::simple("PONG"));
    }

    #[test]
    fn rejects_garbage() {
        assert_eq!(parse(b"?foo\r\n"), Err(ProtocolError::InvalidPrefix(b'?')));
        assert_eq!(parse(b":abc\r\n"), Err(ProtocolError::InvalidInteger));
        assert_eq!(parse(b"$-2\r\n"), Err(ProtocolError::InvalidLength));
        assert_eq!(parse(b"*-2\r\n"), Err(ProtocolError::InvalidLength));
        assert_eq!(parse(b"$3\r\nabcXY"), Err(ProtocolError::MissingCrlf));
    }

    #[test]
    fn rejects_deep_nesting() {
        let mut input = Vec::new();
        for _ in 0..20 {
            input.extend_from_slice(b"*1\r\n");
        }
        assert_eq!(parse(&input), Err(ProtocolError::TooDeep));
    }

    #[test]
    fn encodes_all_types() {
        assert_eq!(Frame::simple("OK").to_bytes(), b"+OK\r\n");
        assert_eq!(Frame::error("ERR x").to_bytes(), b"-ERR x\r\n");
        assert_eq!(Frame::Integer(-3).to_bytes(), b":-3\r\n");
        assert_eq!(Frame::bulk("hi").to_bytes(), b"$2\r\nhi\r\n");
        assert_eq!(Frame::Null.to_bytes(), b"$-1\r\n");
        assert_eq!(Frame::NullArray.to_bytes(), b"*-1\r\n");
        assert_eq!(
            Frame::Array(vec![Frame::bulk("k"), Frame::bulk("v")]).to_bytes(),
            b"*2\r\n$1\r\nk\r\n$1\r\nv\r\n"
        );
    }

    #[test]
    fn encode_then_parse_roundtrips() {
        let frames = vec![
            Frame::simple("PONG"),
            Frame::error("WRONGTYPE nope"),
            Frame::Integer(42),
            Frame::bulk(vec![0u8, 13, 10, 255]),
            Frame::Null,
            Frame::NullArray,
            Frame::Array(vec![Frame::bulk("a"), Frame::Integer(1), Frame::Null]),
        ];
        for f in frames {
            let bytes = f.to_bytes();
            let (parsed, n) = parse_ok(&bytes);
            assert_eq!(parsed, f);
            assert_eq!(n, bytes.len());
        }
    }
}