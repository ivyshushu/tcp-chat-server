# TCP Chat Server

A robust, concurrent TCP chat server built with Rust and Tokio. This server supports real-time messaging between multiple clients using a JSON-based protocol.

## Features

- **Concurrent Connections**: Handles multiple clients simultaneously using Tokio's asynchronous runtime.
- **State Management**: thread-safe client management using `DashMap`.
- **JSON Protocol**: Structured communication using JSON for requests and responses.
- **Direct Messaging**: Clients can send messages to specific peers.
- **Peer Discovery**: Automatically receives a list of connected peers upon successful login.
- **Peer Refresh**: Clients can request an updated list of active peers.
- **Graceful Shutdown**: server handles `Ctrl+C` signal to notify all clients before shutting down.

## Prerequisites

- **Rust**: Ensure you have Rust installed (latest stable version recommended).
- **Netcat (`nc`)**: Useful for testing the server manually from the terminal.

## Getting Started

### 1. Run the Server

Navigate to the project directory and start the server:

```bash
cargo run
```

The server will start listening on `127.0.0.1:8080`.

### 2. Connect a Client

Open a new terminal window and connect using `netcat`:

```bash
nc 127.0.0.1 8080
```

## Testing Protocol (Step-by-Step)

Since the server communicates via JSON, you will need to type (or paste) valid JSON objects as single lines into your `nc` session.

### Step 1: Login

The first message you send must be a **Login** request.

**Request:**
```json
{ "data": { "type": "Login", "data": { "name": "Alice" } } }
```

**Response (Success):**
You will receive a list of other connected peers (empty if you are the first).
```json
{"status":"success","data":{"type":"Login","data":[]}}
```

**Response (Error - Duplicate):**
If you try to login again or if the user is already logged in:
```json
{"status":"error","data":{"type":"Error","data":{"kind":"login_error","msg":"Client already logged in"}}}
```

### Step 2: Message Forwarding

To test messaging, you need at least **two** connected clients.
1.  **Terminal A (Alice)**: Connect and Login as "Alice" (see Step 1).
2.  **Terminal B (Bob)**: Connect and Login as "Bob".

**Request (Bob -> Alice):**
Bob sends a message to Alice. Note: You need Alice's exact address (e.g., `127.0.0.1:54321`) which you can see in the server logs or the peer list received upon login.

```json
{
  "data": {
    "type": "Forward",
    "data": {
      "to": { "addr": "127.0.0.1:<ALICE_PORT>", "name": "Alice" },
      "msg": "Hello Alice!"
    }
  }
}
```

*Replace `<ALICE_PORT>` with the actual port number Alice is connected from.*

**Response (Bob):**
The server confirms the message was forwarded (silent success usually, or explicit confirmation if implemented).

**Received (Alice):**
Alice will receive the message:
```json
{"status":"success","data":{"type":"Forward","data":{"from":{"addr":"127.0.0.1:<BOB_PORT>","name":"Bob"},"msg":"Hello Alice!"}}}
```

### Step 3: Refresh Peers

Clients can request the latest list of connected peers (e.g., to see if anyone new joined).

**Request:**
```json
{ "data": { "type": "Refresh" } }
```

**Response:**
Returns the current list of peers (excluding yourself).
```json
{"status":"success","data":{"type":"Refresh","data":[{"addr":"127.0.0.1:<BOB_PORT>","name":"Bob"}]}}
```

### Step 4: Handling Errors

Try sending invalid JSON to see error handling:

**Request:**
```text
This is not JSON
```

**Response:**
```json
{"status":"error","data":{"type":"Error","data":{"kind":"parse_error","msg":"expected value at line 1 column 1"}}}
```

## Project Structure

- **`src/main.rs`**: Entry point. Handles socket acceptance, connection loops, and server shutdown.
- **`src/structs.rs`**: Defines all JSON data structures (`Request`, `Response`, `Client`, etc.) using `serde`.

## Dependencies

- **tokio**: Async runtime (TCP, Synchronization).
- **serde / serde_json**: JSON serialization and deserialization.
- **dashmap**: Concurrent HashMap for storing client state.
