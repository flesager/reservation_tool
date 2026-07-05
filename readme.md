# Scheduleur

A minimal reservation poll of **up to 7 days** with **5-minute granularity**. The
creator opens named availability slots across one or more days; anyone with the share
link draws their own interval on a vertical timeline. Overlap is unlimited
(poll-style), so the creator reads the resulting count column to pick the best time.
No accounts, no framework. (Beyond 7 days, make a separate event.)

## Core idea

Everything is an **interval of integer minutes-from-midnight on a 5-minute grid**.
The creator defines **named slots** (availability windows, each with a start/end on
the grid). A reservation is any `[start, end)` on the grid inside one slot, so it can
be partial or span most of the slot — it doesn't have to match the slot exactly. The
interesting output (how many people are free at each moment) is **derived** from the
reservations, never stored.

## Stack

- **Backend:** Rust — [`tiny_http`](https://crates.io/crates/tiny_http) + [`rusqlite`](https://crates.io/crates/rusqlite) (SQLite bundled, no system DB to install)
- **Storage:** one SQLite file, `scheduleur.db`, created automatically next to the binary
- **Frontend:** two plain HTML5 pages, inline CSS/JS, responsive (works on phone)

```
src/main.rs          server: routing, DB, JSON API
static/index.html    create-a-day form
static/event.html    drag-to-select timeline + live heatmap
static/manage.html   owner edit page (rename/add slots)
static/admin.html    admin dashboard (loopback only)
scheduleur.db        the entire database (created on first run)
```

## The two links

Creating an event returns **two** links:

- **Public link** `/e/<share_token>` — share this; anyone can view and reserve.
- **Manage link** `/manage/<owner_token>` — keep this private; it opens an editor to
  **rename slots and add new slots** (`PUT /api/manage/<owner_token>`). Slots that
  already have reservations are **locked** (name-editable only) — the server refuses
  any change that would strand an existing booking (`409`), so edits are always safe.
  New overlapping slots get a fresh lane automatically.

## Testing

**Correctness** — an integration suite boots the real binary on temp ports/DB and drives
it over HTTP (happy path, input validation, body cap, rate limiting, admin + audit):

```bash
cargo test
```

**Load / burst** — a generator reports throughput and latency percentiles. Point it at a
throwaway instance (temp DB, high rate limit) so you don't touch real data:

```bash
DATABASE_PATH=/tmp/load.db PORT=8099 RATE_LIMIT_PER_MIN=100000 cargo run --release &
cargo run --release --example loadtest -- --url http://127.0.0.1:8099 \
    --concurrency 100 --duration 10 --write-ratio 0.1
```

Flags: `--url`, `--concurrency`, `--duration` (secs), `--write-ratio` (0–1). Reads aren't
rate-limited; writes send a unique `X-Forwarded-For` per worker to simulate many clients.
Expect reads to scale to tens of thousands of req/s; write throughput is bounded by the
single SQLite connection + fsync-on-commit (serialized writes) — that's the ceiling to
watch, and where a connection pool would help if you ever need it.

## Admin

A separate admin listener runs on **`127.0.0.1:8090`** (loopback only — not reachable
from the network; reach it on the host or via an SSH tunnel). It shares the same
database. Open <http://localhost:8090/> to:

- list & inspect all events (with slot/reservation counts),
- delete an event (and its reservations),
- purge every event whose last day is already in the past,
- view and delete individual reservations (moderation).

It is unauthenticated by design because it is bound to loopback. If you ever expose it
(e.g. behind a reverse proxy), put real auth in front of it first.

## Run

```bash
cargo run          # → http://localhost:8080  (admin on :8090, loopback only)
```

## Configuration (env vars)

| Var | Default | Meaning |
|---|---|---|
| `DATABASE_PATH` | `scheduleur.db` | SQLite file path |
| `PUBLIC_URL` | *(empty)* | base URL for shareable links/QR, e.g. `https://sched.example.com` or `http://192.168.10.31:8080`. Empty → links use the browser's address bar |
| `BIND` / `PORT` | `0.0.0.0` / `8080` | public listener |
| `ADMIN_BIND` / `ADMIN_PORT` | `127.0.0.1` / `8090` | admin listener (keep on loopback) |
| `WORKERS` | `8` | request worker threads |
| `RATE_LIMIT_PER_MIN` | `30` | write requests per client IP per minute |

## Deployment

Built for production hardening: bounded request bodies (64 KB) and input sizes,
per-IP rate limiting on writes, a worker-thread pool, panic-isolated requests
(a panicking handler returns 500 instead of taking the server down), WAL + foreign
keys + busy-timeout on SQLite, `0600` DB file permissions, real errors logged to
stderr, and a `/healthz` endpoint.

Configuration is read from the environment. Keep it in an **env file** (not your shell
profile, so it can't leak into other apps) — [deploy/scheduleur.env.example](deploy/scheduleur.env.example):

- **systemd** loads it via `EnvironmentFile=/etc/scheduleur.env` (see [the unit](deploy/scheduleur.service)).
- **manual / dev** runs load it with [run.sh](run.sh): `cp deploy/scheduleur.env.example scheduleur.env`,
  edit, then `./run.sh`. It sources the file into that one process only and `exec`s the binary.

**Non-AVX CPUs:** [.cargo/config.toml](.cargo/config.toml) pins the plain `x86-64` baseline
for both Rust codegen and the bundled SQLite C, so the binary runs on CPUs/VMs without AVX.
(Any AVX left in the binary is `memchr`'s runtime-CPUID-guarded path, which is skipped on
non-AVX CPUs — it never executes there.)

Behind a TLS-terminating reverse proxy (the app itself speaks plain HTTP):

1. `cargo build --release` → `target/release/scheduleur` (self-contained).
2. Copy `deploy/scheduleur.env.example` to `/etc/scheduleur.env` (chmod 600, owned by the
   service user) and set `PUBLIC_URL` to your domain/address so links & QR codes are correct.
3. Put [deploy/scheduleur.service](deploy/scheduleur.service) in systemd; it runs as a
   dedicated user, binds the app to loopback, and keeps the DB in `/var/lib/scheduleur`.
4. Point [deploy/Caddyfile](deploy/Caddyfile) (or nginx) at `127.0.0.1:8080` for HTTPS.
   Caddy sets `X-Forwarded-For`, which the rate limiter uses as the client IP.
5. Firewall: expose only 80/443. Reach admin via `ssh -L 8090:127.0.0.1:8090 …`.
6. Back up the SQLite file (`sqlite3 scheduleur.db ".backup ..."`, or Litestream).

Open `/` to create a day. Share the returned `/e/<share_token>` link. On the event
page, **tap-and-drag vertically** on the timeline (touch or mouse) to select your
interval, enter a name, and Reserve. Cells shade darker blue where more people are
free. Your own reservations show a Delete button.

## Data model

Two tables. Intervals are stored as integer minutes (0–1440) on a 5-minute grid.

**event**

| column | notes |
|---|---|
| `id` | primary key |
| `share_token` | unguessable token; the public event link |
| `owner_token` | secret held by the creator to manage the event |
| `owner_name`, `title` | display only |
| `date` | start date, `YYYY-MM-DD` (day 0) |
| `days` | number of days the event spans, 1–7 |
| `timezone` | IANA name, e.g. `Europe/Paris` |
| `availability` | JSON array of named slots `{ name, day, lane, start, end }` — `day` is a 0-based offset from `date`, `lane` is a 0-based parallel column within the day (auto-assigned so overlapping slots sit side by side), `start`/`end` are minutes |

**reservation**

| column | notes |
|---|---|
| `id` | primary key |
| `event_id` | → `event.id` |
| `day` | 0-based day offset from `event.date` |
| `lane` | 0-based parallel column (which of the concurrent slots this is in) |
| `start_min`, `end_min` | interval, on the 5-min grid |
| `who` | reserver's name |
| `edit_token` | secret returned to the reserver; lets them delete their own entry (no accounts) |
| `created_at` | insert timestamp |

## API

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/events` | Create an event → `{ share_token, owner_token, url }` |
| `GET` | `/api/events/:token` | Event details + all reservations (no secret tokens exposed) |
| `POST` | `/api/events/:token/reservations` | Add a reservation → `{ id, edit_token }` |
| `DELETE` | `/api/events/:token/reservations/:id?edit_token=…` | Delete your own reservation |

Intervals are validated to be ordered, on the 5-minute grid, and within one day (0–1440).

## Known gaps (MVP)

- `owner_token` gates the manage page (rename/add slots); it can't yet retime a booked
  slot, delete the event, or close reservations — those would be natural next steps.
- The server validates grid/range but not that a reservation falls **inside** an
  availability window (the client clamps it). Fine for a trusted share link.
- Times are naive minutes for a single day in a single timezone — the intended scope.
  Cross-timezone rendering would need conversion.
