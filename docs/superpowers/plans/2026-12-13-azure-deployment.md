# Azure Free-Tier Migration Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deploy ParadeDB and `news-api` to two free-tier Azure VMs in `eastasia` with HTTPS at `api.aparajeyobangla.live`.

**Architecture:** `vm-db` (ARM64 `Standard_B2pts_v2`) runs ParadeDB. `vm-api` (x64 `Standard_B2ats_v2`) runs `news-api` behind Caddy. They share one VNet; the local worker writes to `vm-db` over TLS on `5432`.

**Tech Stack:** Azure CLI, Ubuntu 24.04, Docker Compose, `paradedb/paradedb:0.21.5-pg17`, `ghcr.io/santosh-redemption/news-api:latest`, `caddy:2-alpine`.

**Spec:** `docs/superpowers/specs/2026-12-13-azure-deployment-design.md`

## Global Constraints

- Region `eastasia` only (policy `sys.regionrestriction`). Resource group `rg-aparajeyo-news`.
- `vm-db`: `Standard_B2pts_v2`, `Premium_LRS` 64 GiB. `vm-api`: `Standard_B2ats_v2`, `Premium_LRS` 64 GiB. Ubuntu 24.04 LTS (arm64 image for `vm-db`, x64 for `vm-api`).
- DB image `paradedb/paradedb:0.21.5-pg17`. Postgres: `shared_buffers=256MB`, `effective_cache_size=512MB`, `work_mem=4MB`, `maintenance_work_mem=64MB`, `max_connections=50`, `ssl=on`, `hostssl ... scram-sha-256`.
- API: `--workers 1`. Public host `api.aparajeyobangla.live`; never `*.cloudapp.azure.com`.
- Secrets live only in gitignored `.env.azure` and on the VMs. Never print or commit them.
- The previous hosted deployment is not stopped or modified until the user confirms (Task 6).
- If a VM SKU or free quota is refused, or the ARM64 gate fails: fall back to one x64 VM running both stacks, and tell the user.
- Every Azure-creating step asks no further questions; it uses names above.

## Review Focus

1. Source DB dump is restored while the worker keeps writing: rows may differ. Expect counts equal at cutover only after the local worker is stopped; Task 5 stops it first.
2. `pg_restore` extension ownership errors with `--no-owner`: expect extensions pre-created, restore completes with zero errors.
3. SSE stream through Caddy buffers: expect `: connected` and a heartbeat within 30 s.
4. DB TLS cert not trusted by the client: expect `?ssl=require` works without a CA file.
5. VM reboot: expect containers back up (`restart: unless-stopped`) and swap persistent.

---

### Task 1: Repo deploy files

**Files:**
- Create: `deploy/azure/db/docker-compose.yml`, `deploy/azure/db/pg_hba_ssl.conf`, `deploy/azure/api/docker-compose.yml`, `deploy/azure/api/Caddyfile`, `.env.azure.example`
- Modify: `.gitignore` (add `.env.azure`)

**Interfaces:**
- Produces: db compose reads `POSTGRES_PASSWORD`; api compose reads `DATABASE_URL`, `ADMIN_API_KEY`, `API_HOST`. Caddyfile site address is `{$API_HOST}`.

- [ ] **Step 1: DB compose** with service `db` (image above, `restart: unless-stopped`, port `5432:5432`, named volume `pgdata`, mounted `server.crt`/`server.key` from `./certs`, `command: postgres -c ssl=on -c ssl_cert_file=/certs/server.crt -c ssl_key_file=/certs/server.key -c hba_file=/etc/postgresql/pg_hba.conf` plus the five memory/connection settings from Global Constraints, healthcheck `pg_isready`).
- [ ] **Step 2: `pg_hba_ssl.conf`**: `local all all trust`, `hostssl all all 0.0.0.0/0 scram-sha-256`, `host all all 0.0.0.0/0 reject`.
- [ ] **Step 3: API compose** with `api` (GHCR image, `restart: unless-stopped`, env: `DATABASE_URL`, `ADMIN_API_KEY`, `CORS_ORIGINS=https://aparajeyobangla.live,https://aparajeyo-news-portal.vercel.app,http://localhost:3000,http://localhost:3001`, `MAP_BASE_URL=https://aparajeyobangla.live`, `NEWS_PORTAL_BASE_URL=https://aparajeyo-news-portal.vercel.app`, `PORT=8000`, healthcheck `/health`) and `caddy` (ports `80`, `443`, `443/udp`, volumes `caddy_data`, `./Caddyfile`).
- [ ] **Step 4: Caddyfile**: `{$API_HOST} { reverse_proxy api:8000 { flush_interval -1 } }`.
- [ ] **Step 5: `.env.azure.example`** listing `DATABASE_URL` (`postgresql+asyncpg://postgres:<pw>@<vm-db-ip>:5432/postgres?ssl=require`), `ADMIN_API_KEY`, `API_HOST`, and the LLM vars copied (names only) from `.env.example`. Add `.env.azure` to `.gitignore`.
- [ ] **Step 6: Verify** `docker compose -f deploy/azure/db/docker-compose.yml config -q` and the same for `api` exit 0; `git check-ignore .env.azure` prints the path.
- [ ] **Step 7: Commit** `git add deploy .env.azure.example .gitignore && git commit -m "feat(deploy): add Azure two-VM compose files"`

### Task 2: Provision Azure

**Files:** none (Azure resources). Record IPs in `deploy/azure/NOTES.local.md` (gitignored via `*.local.md` entry added to `.gitignore`).

**Interfaces:** Produces `DB_PUBLIC_IP`, `DB_PRIVATE_IP`, `API_PUBLIC_IP`, SSH key `~/.ssh/azure_news`.

- [ ] **Step 1: Register providers**: `az provider register -n Microsoft.Compute -n Microsoft.Network --wait`. Expect `Registered`.
- [ ] **Step 2: Create** resource group, VNet `vnet-news` (`10.10.0.0/16`, subnet `10.10.1.0/24`), NSGs, static Standard public IPs, SSH key (`ssh-keygen -t ed25519 -f ~/.ssh/azure_news`).
- [ ] **Step 3: NSG rules**: `vm-api` allows `22`, `80`, `443`; `vm-db` allows `22` and `5432`, both sources `*` (key-only SSH; DB protected by TLS + scram).
- [ ] **Step 4: Create `vm-db`** (`Standard_B2pts_v2`, Canonical Ubuntu 24.04 arm64 image, 64 GiB `Premium_LRS`) and **`vm-api`** (`Standard_B2ats_v2`, x64 image). Expect `PowerState/running`. On SKU/quota refusal, apply the fallback in Global Constraints.
- [ ] **Step 5: Verify** `ssh -i ~/.ssh/azure_news azureuser@<ip> uname -m` returns `aarch64` for `vm-db`, `x86_64` for `vm-api`.

### Task 3: Bootstrap VMs and ARM64 gate

**Interfaces:** Consumes Task 1 files and Task 2 IPs. Produces a running `db` on `vm-db` with all four extensions.

- [ ] **Step 1: On both VMs** create a 1 GiB `/swapfile`, persist in `/etc/fstab`, `vm.swappiness=10`; install Docker Engine + compose plugin; add `azureuser` to `docker`.
- [ ] **Step 2: Copy** `deploy/azure/db` to `vm-db:/opt/news-db`; generate `server.crt`/`server.key` (`openssl req -x509 -nodes -days 3650 -newkey rsa:2048 -subj /CN=vm-db`, key mode `0600`, owner uid `999`); write `.env` with a random 32-byte `POSTGRES_PASSWORD` (`openssl rand -hex 32`).
- [ ] **Step 3: Start** `docker compose up -d`; expect `db` healthy.
- [ ] **Step 4: ARM64 gate**: run `CREATE EXTENSION IF NOT EXISTS postgis; ... vector; ... pg_trgm; ... pg_search;` then `SELECT extname FROM pg_extension;`. Expected: all four listed. Any failure: stop, fallback per Global Constraints.
- [ ] **Step 5: Verify TLS from the workstation**: `docker run --rm paradedb/paradedb:0.21.5-pg17 psql "postgresql://postgres:<pw>@<DB_PUBLIC_IP>:5432/postgres?sslmode=require" -c "select ssl from pg_stat_ssl where pid=pg_backend_pid()"` returns `t`.

### Task 4: Migrate data

**Interfaces:** Consumes source `DATABASE_URL`. Produces Azure DB at Alembic `0012` with matching counts.

- [ ] **Step 1: Stop the local worker** (and any process writing to the source DB). Confirm none: `pgrep -af app.worker` empty.
- [ ] **Step 2: Dump** with `docker run --rm -v $PWD:/out paradedb/paradedb:0.21.5-pg17 pg_dump -Fc --no-owner --no-acl -d "<source dsn, postgresql://>" -f /out/news.dump`. Expect a file of tens of MB. Keep it out of git (`*.dump` in `.gitignore`).
- [ ] **Step 3: Restore** `pg_restore --no-owner --no-acl --clean --if-exists -d "<azure dsn>?sslmode=require" /out/news.dump`. Expect exit 0 (ignore only "does not exist" notices from `--clean`).
- [ ] **Step 4: Verify** `alembic_version` is `0012`; counts equal source DB: `news_articles` 7269 (or current source value), `news_clusters`, `developing_events`, `alerts`, `outlets`. Run the same count query on both and diff the output.
- [ ] **Step 5: Verify BM25 index**: `SELECT count(*) FROM news_clusters WHERE <bm25 query from backend/app/api/search_engine.py>` returns without error.

### Task 5: Launch API and HTTPS

**Interfaces:** Consumes `DB_PRIVATE_IP`, `API_PUBLIC_IP`. Produces `https://api.aparajeyobangla.live`.

- [ ] **Step 1: Ask the user** to add Name.com record `A api.aparajeyobangla.live → <API_PUBLIC_IP>`; wait until `resolvectl query api.aparajeyobangla.live` shows the IP.
- [ ] **Step 2: Copy** `deploy/azure/api` to `vm-api:/opt/news-api`; write `.env` with `DATABASE_URL=postgresql+asyncpg://postgres:<pw>@<DB_PRIVATE_IP>:5432/postgres?ssl=require`, a random `ADMIN_API_KEY`, `API_HOST=api.aparajeyobangla.live`; `docker compose up -d`.
- [ ] **Step 3: Verify** `curl -fsS https://api.aparajeyobangla.live/health` returns 200.
- [ ] **Step 4: Verify endpoints**: `GET /api/v1/news/clusters?limit=1` returns JSON; `GET /api/v1/news/search?q=ঢাকা&limit=1` returns `retrieval_mode`.
- [ ] **Step 5: Verify SSE**: `curl -N --max-time 40 "https://api.aparajeyobangla.live/api/v1/events/stream?channels=news:breaking"` prints `: connected` and a `: heartbeat`.

### Task 6: Cutover and docs

**Interfaces:** Produces local `.env.azure`, README section, Vercel env instructions.

- [ ] **Step 1: Create `.env.azure`** from `.env.azure.example` with `DATABASE_URL` pointing at `<DB_PUBLIC_IP>` plus `?ssl=require`.
- [ ] **Step 2: Smoke test** `cd backend && set -a && source ../.env.azure && set +a && uv run python -m app.worker --once --no-tui`. Expect a completed tick with no DB errors, then a new row visible via the API.
- [ ] **Step 3: Update `README.md`** production table: DB and API hosts become Azure; add `.env.azure` usage. Commit `docs: document Azure deployment`.
- [ ] **Step 4: Tell the user** the exact Vercel changes: `NEXT_PUBLIC_NEWS_API_URL` (News portal) and `NEXT_PUBLIC_NEWS_API_BASE_URL` / `NEWS_API_BASE_URL` (map) set to `https://api.aparajeyobangla.live`, then redeploy both.
- [ ] **Step 5: After the user confirms** the portal and map work on Azure, tell them the legacy hosted deployment may be stopped. Do not stop it ourselves.
- [ ] **Step 6: Verify reboot resilience**: `sudo reboot` each VM; after 2 min `/health` is 200 and `free -h` shows swap.
