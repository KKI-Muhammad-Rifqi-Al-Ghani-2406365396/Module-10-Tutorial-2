use futures_util::sink::SinkExt;
use futures_util::stream::StreamExt;
use std::error::Error;
use std::net::SocketAddr;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast::{channel, Sender};
use tokio_websockets::{Message, ServerBuilder, WebSocketStream};

async fn handle_connection(
    addr: SocketAddr,
    mut ws_stream: WebSocketStream<TcpStream>,
    bcast_tx: Sender<String>,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut bcast_rx = bcast_tx.subscribe();

    loop {
        tokio::select! {
            // Receive message from this client
            msg = ws_stream.next() => {
                match msg {
                    Some(Ok(message)) => {
                        if let Some(text) = message.as_text() {
                            println!("From client {addr:?}: {text}");
                            let formatted_msg = format!("{addr}: {text}");
                            let _ = bcast_tx.send(formatted_msg);
                        }
                    }

                    Some(Err(e)) => {
                        eprintln!("WebSocket error from {addr:?}: {e}");
                        break;
                    }

                    None => {
                        println!("Client {addr:?} disconnected");
                        break;
                    }
                }
            }

            // Receive broadcast message and send it to this client
            broadcast_msg = bcast_rx.recv() => {
                match broadcast_msg {
                    Ok(text) => {
                        ws_stream.send(Message::text(text)).await?;
                    }

                    Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                        eprintln!("Client {addr:?} lagged and skipped {skipped} messages");
                    }

                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        println!("Broadcast channel closed");
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error + Send + Sync>> {
    let (bcast_tx, _) = channel(16);

    let listener = TcpListener::bind("127.0.0.1:8080").await?;
    println!("Listening on port 8080");

    loop {
        let (socket, addr) = listener.accept().await?;
        println!("New connection from {addr:?}");

        let bcast_tx = bcast_tx.clone();

        tokio::spawn(async move {
            let (_req, ws_stream) = ServerBuilder::new().accept(socket).await?;

            handle_connection(addr, ws_stream, bcast_tx).await
        });
    }
}