# STOMP Client-Server System

A C++/Java client-server messaging system for publishing and subscribing to sports-event updates. The Java server supports both thread-per-client and Reactor architectures; a separate Python service persists data in SQLite.

## Technical features

- TCP networking and null-terminated STOMP frame encoding and decoding.
- A multithreaded C++ client handling keyboard commands and incoming server messages.
- Topic subscriptions, event publishing, receipts, and per-user event summaries.
- Blocking and non-blocking Java server implementations, with an actor thread pool in the Reactor.
- Concurrent collections and synchronized client state.
- Python/SQLite persistence accessed through a local TCP protocol.

## Layout

| Directory | Responsibility |
| --- | --- |
| `client/` | C++ client, headers, Makefile, and synthetic event example |
| `server/` | Java protocol and server implementations, Maven configuration |
| `data/` | Python SQLite service; the database is initialized at runtime |

## Build and run

Requirements: Linux or WSL, GCC with C++11 support, Make, Boost.Asio/Boost.System, a JDK, Maven, and Python 3. Use an isolated local development environment, not an internet-facing host.

```bash
cd client
mkdir -p bin
make
```

In a second terminal, start the local SQL service (from the repository root):

```bash
cd data
python3 sql_server.py
```

In a third terminal, compile and run the Java server:

```bash
cd server
mvn package
java -cp target/classes bgu.spl.net.impl.stomp.StompServer 7777 tpc
# Replace tpc with reactor to select the non-blocking architecture.
```

Run the client from its directory:

```bash
cd client
./bin/StompWCIClient
```

Example interactive commands (use only disposable demo credentials):

```text
login 127.0.0.1:7777 demo demo-password
join Blue_Orange
report data/demo_events.json
summary Blue_Orange demo data/summary
logout
```

The included synthetic event file is a minimal demonstration input. The original local database, generated logs, and build products are intentionally excluded.

## Limitations

This is a local systems-programming prototype, not a production messaging service. The SQL service accepts raw queries and binds to all interfaces, credentials are not hardened for production, and transport is not encrypted. Keep it isolated and do not use real credentials. The repository includes the original project source (including framework scaffolding and the vendored JSON header with its original notices). Full integration performance has not been benchmarked.
