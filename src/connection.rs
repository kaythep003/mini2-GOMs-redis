use std::io;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::commands::{execute, parse_command, ConnState};
use crate::db::Server;
use crate::frame::{self, Frame};

pub async fn handle(mut stream: TcpStream, server: Arc<Server>) -> io::Result<()> {
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut out: Vec<u8> = Vec::with_capacity(4096);
    let mut conn = ConnState::new();

    loop {

        loop {
            match frame::parse(&buf) {
                Ok(Some((frame, used))) => {
                    buf.drain(..used);
                    let reply = match parse_command(frame) {
                        Ok(args) => execute(args, &server, &mut conn).await,
                        Err(e) => e,
                    };
                    out.clear();
                    reply.encode(&mut out);
                    stream.write_all(&out).await?;
                }
                Ok(None) => break, 
                Err(e) => {
            
                    out.clear();
                    Frame::Error(format!("ERR Protocol error: {e}")).encode(&mut out);
                    let _ = stream.write_all(&out).await;
                    return Ok(());
                }
            }
        }


        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            return Ok(());
        }
    }
}