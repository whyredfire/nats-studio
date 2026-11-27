# NATS broker (Docker) for NATS Studio

A single-node NATS server with **JetStream** and **HTTP monitoring** enabled, for
developing and testing NATS Studio. The app's default connection profile targets
`nats://127.0.0.1:4222`, which maps to this container.

## Prerequisites

- Docker Desktop running. Port **4222** must be free — if a native `nats-server`
  is already listening there, stop it first (`taskkill /F /IM nats-server.exe`).

## Usage

Run from the repo root:

```bash
# Start (detached)
docker compose -f deploy/nats/docker-compose.yml up -d

# Health / status
docker compose -f deploy/nats/docker-compose.yml ps

# Follow logs
docker compose -f deploy/nats/docker-compose.yml logs -f

# Stop (keeps JetStream data)
docker compose -f deploy/nats/docker-compose.yml down

# Stop and wipe JetStream data (removes the named volume)
docker compose -f deploy/nats/docker-compose.yml down -v
```

## Ports

| Port | Purpose                                             |
| ---- | --------------------------------------------------- |
| 4222 | Client protocol — the app connects here             |
| 8222 | HTTP monitoring (`/healthz`, `/varz`, `/jsz`, …)    |
| 6222 | Cluster routing (reserved for future clustering)    |

## Quick checks

```bash
# Server health
curl -s http://127.0.0.1:8222/healthz            # {"status":"ok"}

# Core pub/sub round-trip (needs the `nats` CLI)
nats --server nats://127.0.0.1:4222 sub "demo.>" --count 1 &
nats --server nats://127.0.0.1:4222 pub demo.hello "hi"

# JetStream account report
nats --server nats://127.0.0.1:4222 account info
```

## Config

Server settings live in [`nats-server.conf`](./nats-server.conf) (limits,
JetStream store, monitoring). JetStream state persists in the Docker named
volume `nats-studio-jetstream` (mounted at `/data/jetstream`).

## Web UI (optional)

The same compose file can also run NATS Studio as a web app in a container
(`apps/server`), next to the broker. This is for **local development** only: there is
no login, so it is published on `127.0.0.1` only.

```bash
docker compose -f deploy/nats/docker-compose.yml --profile web up -d --build
# open http://localhost:8080   (port taken? prefix with STUDIO_PORT=18080)
```

- Inside the container the broker is `nats://nats:4222` (the new-connection form
  defaults to it; monitoring is derived as `http://nats:8222`). `127.0.0.1` there is the
  container itself. To reach a NATS on your host, use `nats://host.docker.internal:4222`.
- Profiles, settings and saved requests live in the `nats-studio-web-data` volume.
  Secrets (passwords, tokens, seeds) are stored **unencrypted** in that volume's
  `secrets.json` (mode 0600), since a container has no OS keychain.
- There are no native file pickers. File paths (creds, TLS files, object-store
  streaming upload/download) are paths inside the container. `deploy/nats/files` is
  mounted at `/files`.
- Run it without Docker: `VITE_WEB=1 pnpm --filter nats-studio-desktop build`, then
  `cargo run -p nats-studio-server` (env: `NS_BIND`, `NS_DATA_DIR`, `NS_STATIC_DIR`,
  `NS_ALLOWED_HOSTS`; see `apps/server/src/main.rs`).
