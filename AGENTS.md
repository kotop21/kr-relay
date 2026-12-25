# kr-relay — Agent & Engineering Guidelines

## 1. Project Overview
`kr-relay` is a federated, community-hostable asynchronous UDP/TCP relay server for *Rise & Fall: Civilizations at War* (`RafKREngine`). It lets players host and join multiplayer games over the internet (including behind `playit.gg` or direct port-forwarding) while keeping the original game LAN protocol intact.

## 2. Modular Architecture
Keep every subsystem isolated behind clean module boundaries under `src/`:
- `config/` — `kr-relay.toml` loading, auto-creation with defaults, and strict validation.
- `logging/` — Pumpkin-MC inspired `tracing` logger with ANSI console output and gzip-rotated `logs/latest.log` archiving.
- `net/` — Async UDP and TCP transport layers (`tokio::net`) with graceful shutdown signaling.
- `protocol/` — Packet framing, handshake parsing, and `ProtocolHandler` trait decoupled from socket I/O.
- `session/` — Async `RoomManager`, `RoomId`, `PeerId`, and room capacity tracking.
- `hub/` — `HubConnector` trait for registering with the future central `kr-hub` API (disabled by default in v1).
- `runtime/` — Tokio runtime construction (`Async` current-thread default, `MultiThread` ready for future scaling) and `RelayApp` orchestration.

Modifying `kr-hub` communication or initial packet handling must not require rewriting unrelated transport or session modules.

## 3. Async-First & Future Multi-Thread Readiness
- Use `tokio` async I/O throughout.
- Keep shared state behind async-safe abstractions (`tokio::sync::RwLock`, `watch` channels).
- Respect `[runtime]` configuration (`mode = "async"` default in v1; `"multi_thread"` scaffolded for future scaling).

## 4. Zero Linter / Compiler Suppressions (Absolute Rule)
- **NEVER** silence `clippy`, `rustc`, or custom lint errors with `#[allow(...)]`, `#![allow(...)]`, `#[expect(...)]`, or `#![expect(...)]`.
- **NEVER** use `unwrap()`, `expect()`, `panic!()`, `todo!()`, `unimplemented!()`, `println!()`, or `eprintln!()` in `src/` or `tests/`.
- Always fix the root cause properly and return structured `Result` errors.

## 5. Privacy, Language & Repository Hygiene
- Write all code, comments, logs, docs, and commit messages strictly in English.
- **NEVER** commit host paths (`/Users/...`, `/home/...`), usernames, tokens, credentials, or personal IPs.
- Use Jujutsu (`jj`) for commits (never raw `git add`/`commit`/`checkout`/`reset`).
- Run `bun run verify` (`lint` + `test` + `build`) and ensure 0 warnings and 0 errors before finishing any task.
