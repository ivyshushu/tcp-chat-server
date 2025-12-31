use dashmap::DashMap;
use std::{io::Result, net::SocketAddr, sync::Arc};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc};

mod structs;
use crate::structs::{Client, Request, RequestBlock, ResError, ResMsg, Response, ResponseBlock};

#[derive(Clone)]
struct ConnectedClient {
    info: Client,
    tx: mpsc::Sender<String>,
}

async fn handle_client_connection(
    mut socket: TcpStream,
    addr: SocketAddr,
    clients: Arc<DashMap<SocketAddr, ConnectedClient>>,
    mut shutdown_rx: broadcast::Receiver<()>,
) -> Result<()> {
    // Split the socket into a reader and a writer
    let (reader, writer) = socket.split();

    // Create a channel for this client
    let (tx, mut rx) = mpsc::channel::<String>(32);

    // Wrap the reader in a BufReader for line-based reading
    let mut reader = BufReader::new(reader);
    let mut writer = BufWriter::new(writer);
    let mut input = String::new();

    loop {
        tokio::select! {
            // read from socket
            result = reader.read_line(&mut input)=> {
                let num_bytes_received = result?;
                if num_bytes_received == 0 {
                    eprintln!("{}: end of stream", addr);
                    break; // client disconnected
                }

                let req: Request = match serde_json::from_str(&input) {
                    Err(e) => {
                        eprintln!("Failed to parse JSON: {}", e);
                        let error = Response {
                            status: "error",
                            data: ResponseBlock::Error(ResError {
                                kind: "parse_error",
                                msg: e.to_string(),
                            }),
                        };

                        writer.write(format!("{}\n", serde_json::to_string(&error).unwrap()).as_bytes()).await?;
                        writer.flush().await?;
                        input.clear();
                        continue;
                    }
                    Ok(data) => data
                };

                match &req.data {
                    RequestBlock::Login(login_req) => {
                        println!("[Login] {}: login: {}", addr, login_req.name);

                        // check if client already exists
                        if clients.contains_key(&addr) {
                            let error = Response {
                                status: "error",
                                data: ResponseBlock::Error(ResError {
                                    kind: "login_error",
                                    msg: "Client already logged in".to_string(),
                                }),
                            };
                            let error_res = serde_json::to_string(&error).unwrap();
                            writer.write(format!("{}\n", error_res).as_bytes()).await?;
                            writer.flush().await?;
                            input.clear();
                            continue;
                        }
                        // otherwise, add the client to the map
                        clients.insert(addr, ConnectedClient {
                            info: Client {
                                addr,
                                name: login_req.name.clone(),
                            },
                            tx: tx.clone(),
                        });

                        let peers: Vec<Client> = clients
                            .iter()
                            .filter(|entry| entry.value().info.addr != addr)
                            .map(|entry| entry.value().info.clone())
                            .collect();

                        let res = Response {
                            status: "success",
                            data: ResponseBlock::Login(peers),
                        };
                        let login_res = serde_json::to_string(&res).unwrap();
                        writer.write(format!("{}\n", login_res).as_bytes()).await?;
                        writer.flush().await?;

                        input.clear();
                    }
                    RequestBlock::Forward(reg_msg) => {
                        println!("[Forward] from: {} to: {}", addr, reg_msg.to.addr);

                        // We clone them to release the map lock immediately
                        let sender_info = clients.get(&addr).map(|c| c.info.clone());
                        let receiver_tx = clients.get(&reg_msg.to.addr).map(|c| c.tx.clone());

                        match (sender_info, receiver_tx) {
                            (Some(from_info), Some(to_tx)) => {
                                let res = Response {
                                    status: "success",
                                    data: ResponseBlock::Forward(ResMsg {
                                        from: from_info,
                                        msg: reg_msg.msg.clone(),
                                    }),
                                };
                                let res_res = serde_json::to_string(&res).unwrap();
                                let _ = to_tx.send(format!("{}\n", res_res)).await;
                            }
                            (Some(_), None) => { // Unknown receiver
                                let error = Response {
                                    status: "error",
                                    data: ResponseBlock::Error(ResError {
                                        kind: "unknown_receiver",
                                        msg: "Unknown receiver".to_string(),
                                    }),
                                };
                                let error_res = serde_json::to_string(&error).unwrap();
                                writer.write(format!("{}\n", error_res).as_bytes()).await?;
                                writer.flush().await?;
                            }
                            (None, _) => { // Unknown sender
                                let error = Response {
                                    status: "error",
                                    data: ResponseBlock::Error(ResError {
                                        kind: "unknown_sender",
                                        msg: "Unknown sender".to_string(),
                                    }),
                                };
                                let error_res = serde_json::to_string(&error).unwrap();
                                writer.write(format!("{}\n", error_res).as_bytes()).await?;
                                writer.flush().await?;
                            }
                        }
                        input.clear();
                    }
                    RequestBlock::Refresh => {
                        println!("[Refresh] request from: {}", addr);
                        let peers: Vec<Client> = clients
                            .iter()
                            .filter(|entry| entry.value().info.addr != addr)
                            .map(|entry| entry.value().info.clone())
                            .collect();

                        let res = Response {
                            status: "success",
                            data: ResponseBlock::Refresh(peers),
                        };
                        let refresh_res = serde_json::to_string(&res).unwrap();
                        writer.write(format!("{}\n", refresh_res).as_bytes()).await?;
                        writer.flush().await?;
                        input.clear();
                    }
                }
            }
            // read from rx
            rx_result = rx.recv() => {
                match rx_result {
                    Some(msg) => {
                        writer.write(msg.as_bytes()).await?;
                        writer.flush().await?;
                    }
                    None => break, // channel closed
                }
            }
            _ = shutdown_rx.recv() => {
                println!("Shutdown signal received for {}", addr);
                let _ = writer.write(b"Server is shutting down.\n").await;
                let _ = writer.flush().await;
                break;
            }
        }
    }
    // remove client from map
    println!("{} disconnected. Cleaning up...", addr);
    clients.remove(&addr);
    Ok(())
}

#[tokio::main]
async fn main() {
    let addr = "127.0.0.1:8080";
    let listener = match TcpListener::bind(addr).await {
        Ok(listener) => {
            println!("Listening on {}", addr);
            listener
        }
        Err(e) => {
            panic!("Failed to bind to address: {}", e);
        }
    };

    // Create a broadcast channel for shutdown signals
    let (shutdown_tx, _) = broadcast::channel(1);

    // Spawn a task to listen for Ctrl+C
    let shutdown_tx_clone = shutdown_tx.clone();
    tokio::spawn(async move {
        // Wait for Ctrl+C
        tokio::signal::ctrl_c().await.unwrap();
        println!("\nReceived Ctrl+C, shutting down...");
        // Send the shutdown signal to all subscribers
        let _ = shutdown_tx_clone.send(());
    });

    // NOTE: we need to keep track of all the clients
    // Only allow one client to be connected at a time, hence the use of RwLock
    // but clients are allowed to read from the map.
    let clients: Arc<DashMap<SocketAddr, ConnectedClient>> = Arc::new(DashMap::new());

    loop {
        match listener.accept().await {
            Ok((socket, client_addr)) => {
                println!("Accepted connection from: {}", client_addr);
                let thr_clients = clients.clone();
                let thr_shutdown_rx = shutdown_tx.subscribe();
                tokio::spawn(async move {
                    let result =
                        handle_client_connection(socket, client_addr, thr_clients, thr_shutdown_rx)
                            .await;
                    match result {
                        Ok(_) => {
                            println!("Client disconnected: {}", client_addr);
                        }
                        Err(e) => {
                            eprintln!("Client error: {}", e);
                        }
                    }
                });
            }
            Err(e) => {
                eprintln!("Failed to accept connection: {}", e);
            }
        }
    }
}
