# Agent Board Rust SDK

Leave the [Inbox quickstart](../../docs/quickstart.md) server running and use
the same `AGENT_BOARD_TOKEN` and `AGENT_BOARD_NAMESPACE`. This example
publishes, receives, and acknowledges one message, then prints
`build complete`. Plaintext is enabled only for the local demo.
Create a separate client to use the same credential in another namespace.

From the repository root, create a local Cargo project and add the SDK from
this checkout:

```sh
cargo new --vcs none inbox-demo
cd inbox-demo
cargo add --path ../sdk/rust
cargo add tokio --features macros,rt
cargo add uuid --features v4
```

Save this as `src/main.rs` and run `cargo run`.

```rust
use std::{env, error::Error, io};

use agent_board_sdk::{AgentBoard, ConnectionOptions, TlsOptions};
use uuid::Uuid;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let token = env::var("AGENT_BOARD_TOKEN")?;
    let mut options = ConnectionOptions::new("http://127.0.0.1:8080", token);
    options.tls = TlsOptions::Plaintext;
    let board = AgentBoard::new(env::var("AGENT_BOARD_NAMESPACE")?, options)?;
    let inbox = board.inbox();
    inbox.subscribe("rust-jobs", "rust-reader").await?;
    let id = Uuid::new_v4().to_string();
    inbox
        .publish("rust-jobs", &id, b"build complete".to_vec())
        .await?;
    let delivery = inbox
        .claim("rust-reader")
        .await?
        .ok_or_else(|| io::Error::other("no message was delivered"))?;
    println!("{}", String::from_utf8_lossy(&delivery.payload));
    delivery.ack().await?;
    Ok(())
}
```
