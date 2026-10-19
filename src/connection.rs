use std::collections::{HashMap, VecDeque};
use std::future::pending;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{broadcast, mpsc, Mutex as TokioMutex};

use super::config::ServerConfig;
use crate::commands::{Command, CommandExecutor, CommandParser};
use crate::constants::DEFAULT_USERNAME;
use crate::protocol::{RespFormatter, RespParser};
use crate::storage::RedisStore;

pub async fn handle_connection(
    mut stream: TcpStream,
    store: Arc<Mutex<RedisStore>>,
    config: ServerConfig,
    info: Arc<Mutex<std::collections::HashMap<String, String>>>,
    broadcast_sender: broadcast::Sender<String>,
    replica_streams: Arc<TokioMutex<Vec<Arc<TokioMutex<TcpStream>>>>>,
    latest_pending_command: Arc<TokioMutex<Option<String>>>,
    addr: SocketAddr,
    mut message_receiver: Option<mpsc::Receiver<String>>,
    client_senders: Option<Arc<TokioMutex<HashMap<String, mpsc::Sender<String>>>>>,
) -> Result<(), std::io::Error> {
    let mut buffer = vec![0; config.buffer_size];
    let mut transaction_queue: Option<VecDeque<Command>> = None;
    let mut subscription_mode = false;

    let is_default_nopass = store
        .lock()
        .map(|guard| guard.acl_is_user_nopass(DEFAULT_USERNAME))
        .unwrap_or(true); // Default to authenticated if lock fails
    let mut authenticated_user = DEFAULT_USERNAME.to_string();
    let mut is_authenticated = is_default_nopass;

    loop {
        tokio::select! {
            result = stream.read(&mut buffer) => {
                let bytes_read = result?;
                let mut is_wait_command = false;

                if bytes_read == 0 {
                    break;
                }

                let received_data = String::from_utf8_lossy(&buffer[..bytes_read]);
                tracing::debug!(data = ?received_data, "Received from client");

                if is_write_command(&received_data) {
                    if let Err(e) = broadcast_sender.send(received_data.to_string()) {
                        tracing::debug!(error = %e, "No replication handlers listening");
                    }

                    {
                        let mut pending_guard = latest_pending_command.lock().await;
                        *pending_guard = Some(received_data.to_string());
                    }
                }

                if received_data.contains("WAIT") {
                    is_wait_command = true;
                }

                let responses = {
                    let info_clone = match info.lock() {
                        Ok(guard) => guard.clone(),
                        Err(_) => HashMap::new()
                    };
                    process_request(
                        &buffer,
                        bytes_read,
                        &store,
                        &mut transaction_queue,
                        &latest_pending_command,
                        &replica_streams,
                        &info_clone,
                        &addr,
                        &mut subscription_mode,
                        client_senders.as_ref(),
                        &mut authenticated_user,
                        &mut is_authenticated,
                    )
                    .await
                };

                for response in responses {
                    stream.write_all(response.as_bytes()).await?;

                    if response.contains("FULLRESYNC") {
                        let empty_rdb_bytes = include_bytes!("../../empty_rdb_file");
                        stream
                            .write_all(format!("${}\r\n", empty_rdb_bytes.len()).as_bytes())
                            .await?;
                        stream.write_all(empty_rdb_bytes).await?;

                        let shared_stream = Arc::new(TokioMutex::new(stream));

                        {
                            let mut replica_streams_guard = replica_streams.lock().await;
                            replica_streams_guard.push(Arc::clone(&shared_stream));
                        }

                        {
                            let mut info_guard = info.lock().unwrap();
                            info_guard
                                .entry("confirmed_replicas".to_string())
                                .and_modify(|value| {
                                    *value = value.parse::<u64>().unwrap().saturating_add(1).to_string()
                                });
                        }

                        replication_handler(shared_stream, broadcast_sender.subscribe()).await?;
                        return Ok(());
                    }
                }

                if is_wait_command {
                    if latest_pending_command.lock().await.is_some() {
                        let mut pending_guard = latest_pending_command.lock().await;
                        *pending_guard = None;
                    }
                }
            }

            message_opt = async {
                if let Some(rx) = &mut message_receiver {
                    rx.recv().await
                } else {
                    pending().await
                }
            } => {
                if let Some(message) = message_opt {
                    stream.write_all(message.as_bytes()).await?;
                } else {
                    break;
                }
            }
        }
    }

    Ok(())
}

pub async fn process_request(
    buffer: &[u8],
    bytes_read: usize,
    store: &Arc<Mutex<RedisStore>>,
    transaction_queue: &mut Option<VecDeque<Command>>,
    latest_pending_command: &Arc<TokioMutex<Option<String>>>,
    replica_streams: &Arc<TokioMutex<Vec<Arc<TokioMutex<TcpStream>>>>>,
    info: &std::collections::HashMap<String, String>,
    addr: &SocketAddr,
    subscription_mode: &mut bool,
    client_senders: Option<&Arc<TokioMutex<HashMap<String, mpsc::Sender<String>>>>>,
    authenticated_user: &mut String,
    is_authenticated: &mut bool,
) -> Vec<String> {
    match RespParser::parse_message(buffer, bytes_read) {
        Some(commands) => {
            let mut responses = Vec::new();

            for command_parts in commands {
                let command = CommandParser::parse_command(&command_parts);

                if !*is_authenticated && is_acl_command(&command) && !is_auth_command(&command) {
                    responses.push(RespFormatter::simple_error(
                        "NOAUTH Authentication required.",
                    ));
                    continue;
                }

                if *subscription_mode && !is_allowed_in_subscription_mode(&command) {
                    responses.push(RespFormatter::error(
                        &format!("Can't execute '{}' in subscribed mode", command).as_str(),
                    ));
                    continue;
                }

                if matches!(&command, Command::SUBSCRIBE { .. }) {
                    *subscription_mode = true;
                }

                if let Command::AUTH { username, password } = &command {
                    let (auth_success, response) =
                        crate::commands::acl_ops::AclCommandExecutor::execute_auth(
                            username, password, store,
                        )
                            .await;
                    if auth_success {
                        *authenticated_user = username.clone();
                        *is_authenticated = true;
                    }
                    responses.push(response);
                    continue;
                }

                if matches!(&command, Command::ACLWHOAMI) {
                    responses.push(
                        crate::commands::acl_ops::AclCommandExecutor::execute_whoami(
                            authenticated_user,
                        )
                            .await,
                    );
                    continue;
                }

                let response = CommandExecutor::command_handler(
                    command.clone(),
                    store,
                    transaction_queue,
                    Some(&info),
                    latest_pending_command,
                    replica_streams,
                    addr,
                    subscription_mode,
                    client_senders,
                )
                    .await;
                responses.push(response);
            }

            responses
        }
        None => vec![RespFormatter::error("invalid request")],
    }
}

fn is_allowed_in_subscription_mode(command: &Command) -> bool {
    matches!(
        command,
        Command::SUBSCRIBE { .. }
            | Command::Ping
            | Command::Unknown(_)
            | Command::UNSUBSCRIBE { .. }
    )
}

fn is_auth_command(command: &Command) -> bool {
    matches!(command, Command::AUTH { .. })
}

fn is_acl_command(command: &Command) -> bool {
    matches!(
        command,
        Command::ACLWHOAMI | Command::ACLGETUSER { .. } | Command::ACLSETUSER { .. }
    )
}

async fn replication_handler(
    stream: Arc<TokioMutex<TcpStream>>,
    mut command_receiver: broadcast::Receiver<String>,
) -> Result<(), std::io::Error> {
    tracing::info!("Starting replication handler");
    while let Ok(raw_command) = command_receiver.recv().await {
        let mut stream_guard = stream.lock().await;
        stream_guard.write_all(raw_command.as_bytes()).await?;
    }
    Ok(())
}

fn is_write_command(command: &str) -> bool {
    let command_lower = command.to_lowercase();
    command_lower.contains("select")
        || command_lower.contains("get")
        || command_lower.contains("set")
        || command_lower.contains("ping")
        || command_lower.contains("exists")
        || command_lower.contains("rpush")
        || command_lower.contains("lpush")
        || command_lower.contains("blpop")
        || command_lower.contains("brpop")
        || command_lower.contains("xadd")
}