## Reflection Tutorial 2

### 2.1

1. The server creates a broadcast channel with `tokio::sync::broadcast::channel(...)`. This channel is used to distribute one client's message to all connected clients.
2. The server listens on `127.0.0.1:2000` using `TcpListener`, waiting for incoming TCP connections.
3. Every time a client connects, the server upgrades the TCP connection into a WebSocket connection with `ServerBuilder::new().accept(socket).await`.
4. After the WebSocket connection is established, the server spawns an async task and calls `handle_connection(ws_stream, bcast_tx).await` so each client can be handled independently.
5. Inside `handle_connection`, the server creates a broadcast receiver for that specific client by calling `bcast_tx.subscribe()`. This receiver allows the client task to receive messages sent through the shared broadcast channel.
6. The `handle_connection` task is responsible for two things at the same time: reading messages from its own client and receiving broadcast messages from other clients.
7. To handle both events concurrently, `handle_connection` uses `tokio::select!`.
8. When `ws_stream.next()` is ready first, the server reads a message sent by that client.
9. If the incoming message is a text message, the server formats it.
10. The formatted message is then sent into the broadcast channel with `bcast_tx.send(...)`.
11. When `bcast_rx.recv()` is ready first, the server receives a broadcasted message from another client task.
12. That broadcasted message is then sent back to the current client through `ws_stream.send(Message::text(...)).await`.
13. This makes every connected client act as both a sender and a receiver at the same time.
14. The loop keeps running until the client disconnects or the connection encounters an error.

![ Commit2.1 ](Screenshot%202026-05-18%20202449.png)


complete communication pipeline is:

`Client Terminal -> Client WebSocket -> Server receives message -> Server formats it  -> Server broadcasts it -> Connected clients receive it -> Each client prints it`

To run the project:

```powershell
cargo run --bin server
cargo run --bin client
```

You can run `cargo run --bin client` multiple times to simulate multiple connected clients.


### 2.2

changed the WebSocket port from `2000` to `8080`.

The server was modified in `server.rs`:

 ```rust
 let listener = TcpListener::bind("127.0.0.1:8080").await?;
 println!("Listening on port 8080");
 ```

The clinet was modified in `client.rs`:
 ```rust
ClientBuilder::from_uri(Uri::from_static("ws://127.0.0.1:8080"))
.connect()
.await?;
 ```

client now connects to the server using the WebSocket protocol on port 8080.

Both sides needs to use the same port, if both ports are different connection will fail.

### 2.3

![Commit2.3](Screenshot%202026-05-19%20045138.png)
![Commit2.3](Screenshot%202026-05-19%20045153.png)
![Commit2.3](Screenshot%202026-05-19%20045206.png)


By Implementing addr:SocketAddr,

in `server.rs` we add addr into the formatting message of addr inside the handle_connection.

