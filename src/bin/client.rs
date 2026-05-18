use futures_util::SinkExt;
use futures_util::stream::StreamExt;
use http::Uri;
use std::error::Error;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_websockets::{ClientBuilder, Message};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let (mut ws_stream, _) =
        ClientBuilder::from_uri(Uri::from_static("ws://127.0.0.1:2000"))
            .connect()
            .await?;

    println!("Connected to server.");
    println!("Type a message and press Enter.");

    let stdin = tokio::io::stdin();
    let mut stdin = BufReader::new(stdin).lines();

    loop {
        tokio::select! {
            // Read user input from terminal
            line = stdin.next_line() => {
                match line {
                    Ok(Some(text)) => {
                        ws_stream.send(Message::text(text)).await?;
                    }

                    Ok(None) => {
                        println!("Input closed");
                        break;
                    }

                    Err(e) => {
                        return Err(e.into());
                    }
                }
            }

            // Receive message from server
            msg = ws_stream.next() => {
                match msg {
                    Some(Ok(message)) => {
                        if let Some(text) = message.as_text() {
                            println!("From server: {text}");
                        }
                    }

                    Some(Err(e)) => {
                        return Err(e.into());
                    }

                    None => {
                        println!("Server disconnected");
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}