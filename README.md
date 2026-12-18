<div align="center">
  <img src="apps/desktop/public/vortex-icon.png" alt="Vortex Logo" width="112" height="112" />
  <h1>Vortex</h1>
  <p><strong>Lightweight, local-first, multi-chunk download manager built with Rust, Tokio, SQLite WAL, QuickJS plugins, and Tauri v2.</strong></p>

  <p>
    <a href="https://github.com/june13n1/vortex/actions/workflows/ci.yml"><img src="https://github.com/june13n1/vortex/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
    <a href="LICENSE-MIT"><img src="https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-00E5FF.svg" alt="License: MIT OR Apache-2.0" /></a>
    <img src="https://img.shields.io/badge/rust-stable-orange.svg" alt="Rust" />
    <img src="https://img.shields.io/badge/tauri-v2-24C8DB.svg" alt="Tauri v2" />
  </p>
</div>

---

## Features

- **Multi-Chunk Parallel Download Engine (`vortex-core`)**
  - Automatic `HEAD` + `GET Range: bytes=0-0` probing for file size, `Accept-Ranges`, `ETag`, and `Content-Disposition` filename extraction.
  - Concurrent byte-range chunk workers writing directly to pre-allocated disk offsets (with Windows NTFS sparse file support for large multi-chunk transfers).
  - Seamless pause/resume with `ETag` consistency verification and automatic single-connection fallback when servers reject parallel range requests.
  - Dynamic runtime global & per-task **Token Bucket** bandwidth rate limiting and `Semaphore`-bounded queue concurrency (`QueueManager`).
- **Local-First SQLite WAL Persistence (`vortex-db`)**
  - Runs in `WAL` journal mode so UI reads never contend with active download writes.
  - Coalesces high-frequency chunk progress updates in memory via a bounded `ProgressBatcher` (500 ms interval) to keep disk I/O minimal.
- **Sandboxed JavaScript Plugin Runtime (`vortex-plugin-host`)**
  - Powered by `rquickjs` with memory and execution-timeout limits and zero filesystem or shell access.
  - Exposes a strictly scoped Host API (`http_get`, `http_post`, `regex_extract`, `log`) with domain/subdomain routing (see `plugins/examples/direct_http.js`).
- **Async Archive Extraction (`vortex-extractor`)**
  - Supports `.zip`, `.7z`, `.rar`, and multi-part volumes (`.part1.rar`, `.r00`, `.7z.001`, `.zip.001`, `.z01`) via `7z` / `unrar` with password list retry, CRC verification, and optional post-extract cleanup.
- **Local HTTP/REST + WebSocket API (`vortex-api` & `vortex-daemon`)**
  - `axum` REST endpoints (`/api/tasks`, `/api/packages`, `/api/linkgrabber/analyze`, `/api/settings/speed-limit`) and live `/ws/events` WebSocket stream.
- **Modern Dark-Mode Desktop UI (`apps/desktop`)**
  - Built with Tauri v2, React, TypeScript, Tailwind CSS, and `@tanstack/react-virtual` (virtualized download queue, real-time SVG bandwidth graphs, LinkGrabber, Archive, Settings, and embedded auto-start daemon).

---

## Workspace Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for layer contracts and module boundaries.

| Crate / App | Path | Responsibility |
| :--- | :--- | :--- |
| `vortex-core` | `crates/core` | Domain models, trait contracts, multi-chunk downloader, rate limiter, event bus, queue manager |
| `vortex-db` | `crates/db` | SQLite WAL storage backend, migrations, and 500 ms progress batcher |
| `vortex-plugin-host` | `crates/plugin-host` | Sandboxed QuickJS runtime (`#![forbid(unsafe_code)]`) and URL domain router |
| `vortex-extractor` | `crates/extractor` | Async `7z` / `unrar` multi-part archive extractor |
| `vortex-api` | `crates/api` | Axum HTTP/REST + WebSocket server and DTOs |
| `vortex-daemon` | `apps/daemon` | Standalone background daemon integrating all subsystems |
| `vortex-desktop` | `apps/desktop` | Tauri v2 desktop app (React + Vite UI & embedded daemon IPC bridge) |

---

## Quick Start

### Prerequisites

- **Rust** (stable, 2021 edition)
- **Node.js** 20+ & npm
- *(Optional for archive extraction)* `7z` or `unrar` installed on `PATH` (or standard Windows install paths)

### Run Tests & Lints

```bash
# Build frontend assets required by Tauri embed context
cd apps/desktop
npm install
npm run build
cd ../..

# Run workspace lints and test suite
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

### Run Standalone Daemon

```bash
cargo run -p vortex-daemon
```

### Build Desktop App & Windows Installers (Tauri v2)

```bash
cd apps/desktop
npm install
npm run tauri:build
```

---

## Daemon Configuration (Environment Variables)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `VORTEX_BIND_ADDR` | `127.0.0.1:17890` | Local HTTP/WebSocket bind address |
| `VORTEX_DB_PATH` | `./vortex.db` | SQLite WAL database file path |
| `VORTEX_DOWNLOAD_DIR` | `./downloads` | Default download destination directory (`Downloads/Vortex` in desktop app) |
| `VORTEX_PLUGINS_DIR` | `./plugins/examples` | Directory containing `.js` hoster/crawler plugins |
| `VORTEX_MAX_CONCURRENT_DOWNLOADS` | `4` | Maximum concurrent active download tasks |

---

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
