<div align="center">

# kr-relay

Async UDP/TCP relay server for *Rise & Fall: Civilizations at War* (`KREngine`).

</div>

## Features

- **Native UDP gameplay relay (`KRRU`)** for low-latency lobby, chat, and match traffic.
- **TCP control & fast save transfer (`KRR1`)** including host-only multiplexed `FastTransfer` streaming (`0x0D`) with backpressure.
- **Per-room IP ban** and gameplay `content_hash` verification to keep lobbies consistent.
- **Rate limiting & spam protection** with per-IP connection limits, packet/byte limits, and room creation cooldown.
- **Optional `kr-hub` integration** with automatic registration, heartbeats, and reconnect handling.
- **Tunnel-friendly** configuration with separate `public_udp` and `public_tcp` fields for port-forwarding or `playit.gg`.
- **Auto-migrating `kr-relay.toml`** that preserves user settings, removes obsolete keys, and adds new defaults on startup.
- **Structured console & rolling gzip logs** with in-place console deduplication (`(xN)`) and full un-merged `logs/latest.log` history.

## Prerequisites

- [Rust](https://www.rust-lang.org/) (Edition 2024 toolchain)
- [Bun](https://bun.sh/) (for build, lint, and test scripts)

## Build

```bash
# Debug build -> build/kr-relay
bun run build

# Release build -> build/kr-relay
bun run build:release
```

## Run

```bash
# Start with default config (creates kr-relay.toml on first launch)
./build/kr-relay

# Enable packet-level debug logs
./build/kr-relay -debug

# Use a custom config path
./build/kr-relay --config path/to/kr-relay.toml
```

## Testing & Linting

```bash
# Run unit tests
bun run test

# Run source policy checks, rustfmt check, and clippy (-D warnings)
bun run lint

# Run full verification (lint + test + build)
bun run verify
```

## License

Copyright 2026 kotop21

Licensed under the [Apache License, Version 2.0](LICENSE).
