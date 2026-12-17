# MangaHub — Network-Centric Programming Project (IT096IIU)

MangaHub is a multi-process Go system built around real network protocols:
- **HTTP REST (`Gin`)**: Registration, JWT login, manga discovery/details, personal library CRUD, and progress updates.
- **gRPC + Protobuf (`grpc-go`)**: Server-to-server boundary between the Gin backend and the standalone Manga Catalog Service (`catalog.proto` + generated stubs).
- **TCP (`net` NDJSON)**: Authenticated long-lived byte-stream connections pushing live reading-progress sync across concurrent TUI sessions of the same user.
- **UDP (`net` datagrams)**: Best-effort chapter-release announcements from backend to subscribed TUI sockets.
- **WebSocket (`Gorilla WebSocket`)**: Full-duplex room-isolated live chat via a single-owner Hub goroutine.
- **Redis Cache-Aside (F07 optional extension, `go-redis/v9`)**: Caches `GET /api/manga/:id` (`TTL=30s`), exposes `X-Cache: HIT|MISS|BYPASS`, invalidates on chapter release, and fails open if Redis is unavailable.

## Prerequisites
- Go 1.25+ (`go version`)
- Optional for live Redis cache-aside (F07): local Redis on `127.0.0.1:6379` (e.g., `docker run -d --name mangahub-redis -p 6379:6379 redis:7-alpine`). If Redis is stopped, the backend fails open with `X-Cache: BYPASS`.
- Optional for regenerating `.proto` stubs: `buf`, `protoc-gen-go`, `protoc-gen-go-grpc` (`buf generate`).

## Default Ports & Services

| Process / Service | Command | Default Address | Data Ownership |
| :--- | :--- | :--- | :--- |
| Manga Catalog Service (gRPC) | `go run ./cmd/catalog` | `127.0.0.1:9092` | `data/catalog.db` (seeded from `data/catalog_seed.json` if empty) |
| MangaHub Backend (HTTP+WS, TCP, UDP) | `go run ./cmd/backend` | HTTP+WS `:8080`, TCP `:9090`, UDP `:9091` | `data/backend.db` (`users`, `user_library`) |
| MangaHub TUI Client (`tview`) | `go run ./cmd/tui` | Connects to `:8080`, `:9090`, `:9091` | Client session state in memory |
| Redis (optional) | `redis-server` / Docker | `127.0.0.1:6379` | Ephemeral cache (`manga:<id>`, TTL 30s) |

Copy `.env.example` to `.env` if you want to customize addresses, database paths, TTLs, or secrets.

## Launching the System (3 Separate Programs)

Open separate terminals in the repository root:

1. **Terminal 1 — Start the independent gRPC Catalog Service:**
   ```powershell
   go run ./cmd/catalog
   ```
2. **Terminal 2 — Start the Gin Backend (HTTP + WS + TCP + UDP):**
   ```powershell
   go run ./cmd/backend
   ```
3. **Terminal 3 — Start TUI Client A:**
   ```powershell
   go run ./cmd/tui
   ```
4. **Terminal 4 — Start TUI Client B (same PC or second machine over LAN):**
   ```powershell
   # Same machine:
   go run ./cmd/tui

   # Second machine on the same LAN / Hotspot (replace <MACHINE1_IP> with ipconfig IPv4):
   go run ./cmd/tui -host <MACHINE1_IP>
   # Or copy bin\tui.exe to Machine 2 and run:
   .\tui.exe -host <MACHINE1_IP>
   ```

> **Two-Machine Windows Firewall Note (Machine 1):** If Machine 2 cannot reach Machine 1 on a Public Wi-Fi/Hotspot profile, allow inbound TCP `8080, 9090` and UDP `9091` on Machine 1 (Administrator PowerShell):
> `New-NetFirewallRule -DisplayName "MangaHub TCP" -Direction Inbound -Protocol TCP -LocalPort 8080,9090 -Action Allow`
> `New-NetFirewallRule -DisplayName "MangaHub UDP" -Direction Inbound -Protocol UDP -LocalPort 9091 -Action Allow`

### TUI Keyboard Navigation
- `F1`: Manga Browser & Details (`Enter` searches, arrows select, `a` adds to library, `/` focuses search)
- `F2`: My Library & Chapter Progress Update (`+` / `-` steps chapter instantly across TCP sessions, `r` refreshes, visual progress bar)
- `F3`: Live Discussion (WebSocket rooms with auto-reconnect across backend restarts)
- `F4`: UDP New-Chapter Notifications (Subscribe / Unsubscribe)
- `F5`: Net Lab — Live `/api/health` Protocol Telemetry (gRPC RTT ms, TCP/UDP/WS/Redis counters), built-in Admin Chapter Release Trigger (`0` = auto `+1`), and Live Wire Packet Inspector (`[HTTP]`, `[TCP <<]`, `[UDP <<]`, `[WS <<]`)
- `Ctrl+L`: Logout | `Ctrl+Q`: Quit

## Demo Accounts & Admin Chapter Release Trigger

Register demo users directly in the TUI Login screen (e.g., `alice` / `secret123`, `bob` / `secret123`). No pre-seeded personal data is committed.

To trigger an admin chapter release (`POST /api/admin/manga/:id/release` -> gRPC `UpdateChapters` -> Redis `DEL` -> UDP `new_chapter` broadcast):

```powershell
Invoke-RestMethod -Method Post `
  -Uri "http://127.0.0.1:8080/api/admin/manga/one-piece/release" `
  -Headers @{ "X-Admin-Key" = "dev-admin-key"; "Content-Type" = "application/json" } `
  -Body '{"total_chapters": 1121}'
```

## Running Automated Tests

```powershell
go vet ./...
go test -v ./...
go test -race -count=1 ./...
```

## Known Limitations
- **Best-effort UDP delivery:** Chapter release datagrams are unacknowledged fire-and-forget packets; if a subscriber is behind symmetric NAT or offline when a release occurs, the alert is not replayed.
- **No offline TCP sync replay:** TCP `progress_updated` events synchronize currently connected peer sessions of the same user; disconnected sessions catch up via `GET /api/library` upon reconnect.
- **Monotonic chapter release validation:** `UpdateChapters` requires `total_chapters > current total_chapters` so chapter counts never regress.
- **Single-node in-memory hubs:** TCP session map, UDP subscriber map, and WebSocket room hub live in one backend process memory and are not shared across horizontally scaled backend replicas.
**video link: https://drive.google.com/file/d/1hyr2KY8lH1dUtsYcKe1SaHJ94beGI7PB/view?usp=sharing**
