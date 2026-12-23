# Azure Free-Tier Migration (ParadeDB + FastAPI + Caddy) — Design Spec

**Date:** 2026-12-13
**Status:** Implemented
**Size:** Small infrastructure migration (no backend Python or schema changes)
**Scope:** Azure `eastasia` resource group `rg-aparajeyo-news`, `deploy/azure/{db,api}/`, `.gitignore`, `.env.azure.example`, `.env.azure` (gitignored), `README.md`

---

## 1. Intent & Why

Move the live `News` database (`paradedb/paradedb:0.21.5-pg17`, `308 MB`, Alembic `0012`: `7,269` articles, `4,385` clusters, `65` developing events, `651` alerts, `140` outlets) and the lean FastAPI + SSE server (`ghcr.io/santosh-redemption/news-api:latest`, matches `origin/main` `cad85d5`) from the previous hosted deployment to Azure for Students on free-tier VMs. Topology otherwise unchanged: portal and map stay on Vercel; `app.worker` and `freellmapi` stay local and write to the DB over TLS on TCP `5432`.

---

## 2. Goals, Non-Goals, Anti-Goals

### Goals
1. **Two free-tier VMs in `eastasia`**, each with its own 1 GiB RAM and a 64 GiB `Premium_LRS` (P6) OS disk (free grant: 2 × P6, 750 h/mo per size):
   - **`vm-db`: `Standard_B2pts_v2` (ARM64)** runs ParadeDB (`paradedb/paradedb:0.21.5-pg17`, arm64 manifest exists). Tuned for 1 GiB: `shared_buffers=256MB`, `effective_cache_size=512MB`, `work_mem=4MB`, `maintenance_work_mem=64MB`, `max_connections=50`. TLS on (`ssl=on`, `hostssl ... scram-sha-256`). 1 GiB swapfile as safety net only.
   - **`vm-api`: `Standard_B2ats_v2` (x64)** runs `news-api` (`--workers 1`, GHCR image is amd64 only) and `caddy:2-alpine` (auto Let's Encrypt on `api.aparajeyobangla.live`, SSE unbuffered). 1 GiB swapfile.
2. **Networking:** one VNet/subnet. `vm-api` reaches `vm-db` on its private IP (`~1 ms`). NSG on `vm-api`: `22`, `80`, `443`. NSG on `vm-db`: `22` (restricted to admin IP) and `5432` (TLS + scram; restricted to the admin/worker IP if it is stable, else open with strong secret). Static public IP on `vm-api`. `vm-db` gets a public IP for the local worker.
3. **Config:** API `DATABASE_URL` points to `vm-db` private IP with `?ssl=require`. `CORS_ORIGINS` includes `https://aparajeyobangla.live`, `https://news.aparajeyobangla.live`, `https://aparajeyo-news-portal.vercel.app`, `http://localhost:3000`, `http://localhost:3001`. Also `MAP_BASE_URL`, `NEWS_PORTAL_BASE_URL=https://news.aparajeyobangla.live`, `ADMIN_API_KEY`.
4. **Lossless cutover:** `pg_dump -Fc --no-owner --no-acl` from the legacy hosted DB, run inside a `paradedb` container (no host `pg_dump`), `pg_restore` into `vm-db`. Verify extensions (`postgis`, `vector`, `pg_trgm`, `pg_search`), Alembic `0012`, and per-table row counts.
5. **Storage:** 64 GiB P6 per VM (about 55 GiB usable on `vm-db`). Retention pruning (`PRUNE_*`) keeps the DB small. Extra space is added later if needed (e.g. 128 GiB Standard SSD E10 ≈ \$9.60/mo, or resize to P10).

### Non-Goals
- Running `app.worker`, `freellmapi` or the Next.js apps on Azure.
- Backend code or Alembic changes.
- Added storage now (deferred by decision).

### Anti-Goals
- Plaintext or weak-password Postgres on `5432`.
- Using `*.cloudapp.azure.com` for ACME (shared Let's Encrypt limits).
- Stopping the legacy hosted deployment before Azure passes `/health`, `/api/v1/news/search`, `/api/v1/events/stream` and a local `app.worker --once` smoke test.

---

## 3. Constraints

- **Azure Policy `sys.regionrestriction`:** only `eastasia`, `japaneast`, `uaenorth`, `malaysiawest`, `indonesiacentral`. Only `eastasia` has usable B-series SKUs for us (no `B1s` there, so two free VMs max).
- **Unconfirmed:** whether Azure for Students grants the free VM hours and disks. Checked at provisioning; if a SKU or quota is refused, fall back to a single x64 VM (all services on `vm-api`).
- **ARM64 risk:** ParadeDB on arm64 is less common. Gate: all four extensions must create and the restore must pass row counts before cutover. Failure triggers the single-VM fallback.
- **Host tooling:** no local `pg_dump`/`pg_restore`; use Docker.
- **DNS (Name.com):** after `vm-api` gets its static IP, add `A api.aparajeyobangla.live → <IP>`.

---

## 4. Approaches Considered

1. **Two VMs: DB on ARM64, API on x64 (selected).** Each service gets full 1 GiB, fault isolation, still free. Costs ~\$3.65/mo for the second static IP (or less with a dynamic IP) and ~1 ms DB latency.
2. **Single `B2ats_v2` VM, everything on it (fallback).** Cheapest, `<0.1 ms` DB latency, but ParadeDB, API and Caddy share 1 GiB and rely on swap.
3. **VM for DB + Azure Container Apps for API (rejected).** Extra hop, Envoy SSE resets, possible overage.
4. **Azure Database for PostgreSQL (rejected).** No `pg_search`.

---

## 5. Architecture & Cutover Flow

```text
Vercel (Portal + Map) ──HTTPS 443──► vm-api (x64): Caddy ──► news-api :8000
                                                              │ private VNet, TLS :5432
Local worker (app.worker) ─────────TLS :5432────────────────► vm-db (ARM64): ParadeDB PG17
```

1. **Repo prep:** add `deploy/azure/db/docker-compose.yml`, `deploy/azure/api/{docker-compose.yml,Caddyfile}`, `.env.azure.example`, gitignore `.env.azure`, README section.
2. **Provision:** register providers, create `rg-aparajeyo-news`, VNet, NSGs, public IPs, both VMs (Ubuntu 24.04, SSH key, 64 GiB `Premium_LRS`).
3. **Bootstrap:** swapfile, Docker + Compose, generate secrets, `vm-db` TLS cert and `pg_hba.conf`.
4. **ARM64 gate:** start `db` on `vm-db`, create the four extensions. Stop and fall back on failure.
5. **Migrate data:** dump the source DB, restore to `vm-db`, verify Alembic `0012` and row counts.
6. **Launch API:** start `api` + `caddy` on `vm-api`; user adds the Name.com `A` record; verify HTTPS, search, SSE.
7. **Cutover:** create local `.env.azure` (`?ssl=require`), run `app.worker --once` against Azure, then give the user the Vercel env updates (`NEXT_PUBLIC_NEWS_API_URL`, `NEXT_PUBLIC_NEWS_API_BASE_URL`). The legacy hosted deployment stays up until the user confirms.

---

## 6. Post-Cutover Hardening & Cloudflare CDN (2026-12-15)

- **Swapfile expansion:** Resized `/swapfile` from `1 GiB` to `2 GiB` on both `vm-db` and `vm-api` (`vm.swappiness=10`, persisted in `/etc/fstab`) and updated `deploy/azure/bootstrap-vm.sh` to match.
- **Caddy compression & proxy trust:** Updated `deploy/azure/api/Caddyfile` with `encode @compressible zstd gzip` (explicitly excluding `/api/v1/events/stream` SSE) and `trusted_proxies static` for Cloudflare IPv4/IPv6 ranges with `client_ip_headers CF-Connecting-IP X-Forwarded-For`.
- **Origin & Portal caching:** Added `clusters_cache` and `cluster_trace_cache` (`TTLCache(maxsize=256, ttl=60)`, evicted via Postgres `LISTEN 'news_events'` and admin event mutations) plus `Cache-Control: public, max-age=30, stale-while-revalidate=60` on `/api/v1/news/clusters`, `/{id}/trace`, `/api/v1/pins`, and `/api/v1/alerts`; replaced `cache: "no-store"` in `portal/src/lib/api.ts` with `next: { revalidate: 30 }` (`300` for `filter-options`) on server reads.
- **Cloudflare CDN & DNS:** Migrated `aparajeyobangla.live` authoritative DNS from Name.com to Cloudflare Free (`kellen.ns.cloudflare.com`, `piper.ns.cloudflare.com`), keeping Vercel records (`aparajeyobangla.live`, `www`, `news`, `_vercel` TXT) DNS-only and proxying `api.aparajeyobangla.live` with **Full (strict)** SSL, HTTP/3, Brotli, Cache Rules (caching `GET /api/v1/{news,pins,alerts}*` respecting origin `Cache-Control`, bypassing `/api/v1/events/stream`, `/api/v1/admin*`, and `/health`), and a post-cache Response Header Transform Rule setting per-request CORS headers for allowed origins.
