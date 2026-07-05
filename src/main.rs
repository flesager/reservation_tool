// Scheduleur — a reservation poll (up to 7 days, 5-minute granularity).
//
// Model (see readme): everything is an interval of integer minutes-from-midnight
// on a 5-minute grid, tagged with a day and a lane (parallel column). Overlap is
// unlimited (poll-style), so writes are plain inserts. No accounts: a `share_token`
// gates the event link and a per-reservation `edit_token` lets someone delete it.
//
// Serving: a worker-thread pool per listener (network I/O is not serialised); the
// DB is a single connection behind a poison-tolerant Mutex. Admin is loopback-only.

use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Read;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tiny_http::{Header, Method, Request, Response, Server};

const INDEX_HTML: &str = include_str!("../static/index.html");
const EVENT_HTML: &str = include_str!("../static/event.html");
const ADMIN_HTML: &str = include_str!("../static/admin.html");
const MANAGE_HTML: &str = include_str!("../static/manage.html");

// Pages with the `__PUBLIC_URL__` placeholder replaced from the PUBLIC_URL env var.
static PAGES: OnceLock<(String, String, String)> = OnceLock::new();
fn pages() -> &'static (String, String, String) {
    PAGES.get().expect("pages initialised")
}

// Limits (guard against memory/DB-bloat DoS).
const MAX_BODY: usize = 64 * 1024; // bytes of request body we will read
const MAX_TITLE: usize = 200;
const MAX_NAME: usize = 200; // owner name
const MAX_SLOT_NAME: usize = 100;
const MAX_WHO: usize = 100;
const MAX_SLOTS: usize = 100;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

fn main() {
    let db_path = env_or("DATABASE_PATH", "scheduleur.db");
    let bind = env_or("BIND", "0.0.0.0");
    let port = env_or("PORT", "8080");
    let admin_bind = env_or("ADMIN_BIND", "127.0.0.1");
    let admin_port = env_or("ADMIN_PORT", "8090");
    let workers: usize = env_or("WORKERS", "8").parse().unwrap_or(8).max(1);
    let rate_max: u32 = env_or("RATE_LIMIT_PER_MIN", "30").parse().unwrap_or(30);

    // Public base URL used to build shareable links (e.g. https://sched.example.com or
    // http://192.168.10.31:8080). Empty → pages fall back to the browser's address bar.
    let public_url = env_or("PUBLIC_URL", "");
    let public_url = public_url.trim_end_matches('/');
    let _ = PAGES.set((
        INDEX_HTML.replace("__PUBLIC_URL__", public_url),
        EVENT_HTML.replace("__PUBLIC_URL__", public_url),
        MANAGE_HTML.replace("__PUBLIC_URL__", public_url),
    ));

    let conn = Connection::open(&db_path).expect("open db");
    // Server-appropriate SQLite settings.
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA foreign_keys=ON;
         PRAGMA busy_timeout=5000;",
    )
    .expect("set pragmas");
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS event (
            id           INTEGER PRIMARY KEY,
            share_token  TEXT UNIQUE NOT NULL,
            owner_token  TEXT NOT NULL,
            owner_name   TEXT,
            title        TEXT,
            date         TEXT NOT NULL,
            days         INTEGER NOT NULL DEFAULT 1,
            timezone     TEXT NOT NULL,
            availability TEXT NOT NULL
         );
         CREATE TABLE IF NOT EXISTS reservation (
            id          INTEGER PRIMARY KEY,
            event_id    INTEGER NOT NULL REFERENCES event(id),
            day         INTEGER NOT NULL DEFAULT 0,
            lane        INTEGER NOT NULL DEFAULT 0,
            start_min   INTEGER NOT NULL,
            end_min     INTEGER NOT NULL,
            who         TEXT NOT NULL,
            edit_token  TEXT NOT NULL,
            created_at  TEXT NOT NULL DEFAULT (datetime('now'))
         );
         CREATE INDEX IF NOT EXISTS res_by_event ON reservation(event_id);
         CREATE TABLE IF NOT EXISTS audit_log (
            id          INTEGER PRIMARY KEY,
            action      TEXT NOT NULL,
            detail      TEXT,
            created_at  TEXT NOT NULL DEFAULT (datetime('now'))
         );",
    )
    .expect("init schema");
    // Migrate older DBs (ignore "duplicate column" errors on already-migrated DBs).
    let _ = conn.execute("ALTER TABLE event ADD COLUMN days INTEGER NOT NULL DEFAULT 1", []);
    let _ = conn.execute("ALTER TABLE reservation ADD COLUMN day INTEGER NOT NULL DEFAULT 0", []);
    let _ = conn.execute("ALTER TABLE reservation ADD COLUMN lane INTEGER NOT NULL DEFAULT 0", []);

    // The DB holds secret tokens — keep it private (best effort).
    restrict_perms(&db_path);
    restrict_perms(&format!("{db_path}-wal"));
    restrict_perms(&format!("{db_path}-shm"));

    let db = Arc::new(Mutex::new(conn));
    let rl = Arc::new(RateLimiter::new(rate_max, Duration::from_secs(60)));

    // Admin listener — loopback only, its own small pool.
    {
        let addr = format!("{admin_bind}:{admin_port}");
        let admin = Arc::new(Server::http(&addr).expect("bind admin"));
        let adb = db.clone();
        let handler: Handler = Arc::new(move |req| admin_route(req, &adb));
        println!("scheduleur admin on http://{addr} (loopback only)");
        std::thread::spawn(move || run_workers(admin, 2, handler));
    }

    // Public listener — worker pool.
    let addr = format!("{bind}:{port}");
    let server = Arc::new(Server::http(&addr).expect("bind public"));
    let pdb = db.clone();
    let prl = rl.clone();
    let handler: Handler = Arc::new(move |req| route(req, &pdb, &prl));
    println!("scheduleur listening on http://{addr}  (workers={workers}, rate={rate_max}/min)");
    run_workers(server, workers, handler);
}

type Out = (u16, String, &'static str);
type Handler = Arc<dyn Fn(&mut Request) -> Out + Send + Sync>;

// Run `workers` threads pulling requests off one shared Server. Each request is
// isolated with catch_unwind so a panicking handler returns 500 instead of taking
// the process (or a whole accept loop) down.
fn run_workers(server: Arc<Server>, workers: usize, handler: Handler) {
    let mut handles = Vec::new();
    for _ in 0..workers {
        let server = server.clone();
        let handler = handler.clone();
        handles.push(std::thread::spawn(move || loop {
            let mut request = match server.recv() {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("[recv] {e}");
                    break;
                }
            };
            let out = std::panic::catch_unwind(AssertUnwindSafe(|| handler(&mut request)))
                .unwrap_or_else(|_| {
                    eprintln!("[panic] handler panicked");
                    status_json(500, "internal error")
                });
            respond(request, out);
        }));
    }
    for h in handles {
        let _ = h.join();
    }
}

fn respond(request: Request, out: Out) {
    let (status, body, ctype) = out;
    let header = Header::from_bytes(&b"Content-Type"[..], ctype.as_bytes()).unwrap();
    let nosniff = Header::from_bytes(&b"X-Content-Type-Options"[..], &b"nosniff"[..]).unwrap();
    let resp = Response::from_string(body)
        .with_status_code(status)
        .with_header(header)
        .with_header(nosniff);
    let _ = request.respond(resp);
}

fn route(request: &mut Request, db: &Mutex<Connection>, rl: &RateLimiter) -> Out {
    let url = request.url().to_string();
    let (path, query) = url.split_once('?').unwrap_or((url.as_str(), ""));
    let method = request.method().clone();
    let segs: Vec<&str> = path.trim_matches('/').split('/').filter(|s| !s.is_empty()).collect();

    match (&method, segs.as_slice()) {
        // --- pages ---
        (Method::Get, []) => (200, pages().0.clone(), "text/html; charset=utf-8"),
        (Method::Get, ["e", _token]) => (200, pages().1.clone(), "text/html; charset=utf-8"),
        (Method::Get, ["manage", _owner]) => (200, pages().2.clone(), "text/html; charset=utf-8"),
        (Method::Get, ["qr"]) => qr_svg(query),
        (Method::Get, ["healthz"]) => (200, "ok".to_string(), "text/plain"),

        // --- api (writes are rate-limited per client IP) ---
        (Method::Post, ["api", "events"]) => {
            if !rl.allow(&client_ip(request)) {
                return status_json(429, "too many requests, slow down");
            }
            json(create_event(request, db))
        }
        (Method::Get, ["api", "events", token]) => json(get_event(token, db)),
        (Method::Post, ["api", "events", token, "reservations"]) => {
            if !rl.allow(&client_ip(request)) {
                return status_json(429, "too many requests, slow down");
            }
            json(create_reservation(token, request, db))
        }
        (Method::Delete, ["api", "events", token, "reservations", id]) => {
            json(delete_reservation(token, id, query, db))
        }

        // --- owner management (gated by owner_token) ---
        (Method::Get, ["api", "manage", owner]) => json(manage_get(owner, db)),
        (Method::Put, ["api", "manage", owner]) => json(manage_update(owner, request, db)),

        _ => status_json(404, "not found"),
    }
}

fn status_json(code: u16, msg: &str) -> Out {
    (code, serde_json::json!({ "error": msg }).to_string(), "application/json")
}

// Wrap an api result into an HTTP response tuple.
fn json(r: ApiResult) -> Out {
    match r {
        Ok((code, v)) => (code, v.to_string(), "application/json"),
        Err((code, msg)) => status_json(code, msg),
    }
}

type ApiResult = Result<(u16, serde_json::Value), (u16, &'static str)>;

#[derive(Deserialize, Serialize)]
struct Window {
    #[serde(default)]
    name: String,
    #[serde(default)]
    day: i64,
    #[serde(default)]
    lane: i64,
    start: i64,
    end: i64,
}

fn default_days() -> i64 {
    1
}

#[derive(Deserialize)]
struct CreateEvent {
    #[serde(default)]
    owner_name: String,
    #[serde(default)]
    title: String,
    date: String,
    #[serde(default = "default_days")]
    days: i64,
    timezone: String,
    availability: Vec<Window>,
}

fn create_event(request: &mut Request, db: &Mutex<Connection>) -> ApiResult {
    let body: CreateEvent = read_json(request)?;
    if body.date.trim().is_empty() || body.timezone.trim().is_empty() {
        return Err((400, "date and timezone are required"));
    }
    if body.timezone.chars().count() > 64 {
        return Err((400, "timezone is too long"));
    }
    if body.title.chars().count() > MAX_TITLE || body.owner_name.chars().count() > MAX_NAME {
        return Err((400, "title or name is too long"));
    }
    if body.availability.is_empty() {
        return Err((400, "at least one availability window is required"));
    }
    if body.availability.len() > MAX_SLOTS {
        return Err((400, "too many slots"));
    }
    if !(1..=7).contains(&body.days) {
        return Err((400, "an event spans between 1 and 7 days"));
    }
    for w in &body.availability {
        if !valid_interval(w.start, w.end) {
            return Err((400, "availability windows must be a 5-min grid within one day"));
        }
        if w.day < 0 || w.day >= body.days {
            return Err((400, "a slot's day is outside the event's day range"));
        }
        if w.lane < 0 || w.lane >= MAX_SLOTS as i64 {
            return Err((400, "invalid lane"));
        }
        if w.name.chars().count() > MAX_SLOT_NAME {
            return Err((400, "a slot name is too long"));
        }
    }
    let availability = serde_json::to_string(&body.availability).map_err(ise("encode failed"))?;
    let share_token = new_token();
    let owner_token = new_token();

    let conn = lock(db);
    conn.execute(
        "INSERT INTO event (share_token, owner_token, owner_name, title, date, days, timezone, availability)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        rusqlite::params![
            share_token,
            owner_token,
            body.owner_name,
            body.title,
            body.date,
            body.days,
            body.timezone,
            availability
        ],
    )
    .map_err(ise("insert failed"))?;

    Ok((
        201,
        serde_json::json!({
            "share_token": share_token,
            "owner_token": owner_token,
            "url": format!("/e/{}", share_token)
        }),
    ))
}

fn get_event(token: &str, db: &Mutex<Connection>) -> ApiResult {
    let conn = lock(db);
    let row = conn.query_row(
        "SELECT id, owner_name, title, date, days, timezone, availability
         FROM event WHERE share_token = ?1",
        [token],
        |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        },
    );
    let (id, owner_name, title, date, days, timezone, availability) = match row {
        Ok(v) => v,
        Err(_) => return Err((404, "event not found")),
    };

    let mut stmt = conn
        .prepare("SELECT id, who, day, lane, start_min, end_min FROM reservation WHERE event_id = ?1 ORDER BY day, lane, start_min")
        .map_err(ise("query failed"))?;
    let reservations: Vec<serde_json::Value> = stmt
        .query_map([id], |r| {
            Ok(serde_json::json!({
                "id": r.get::<_, i64>(0)?,
                "who": r.get::<_, String>(1)?,
                "day": r.get::<_, i64>(2)?,
                "lane": r.get::<_, i64>(3)?,
                "start_min": r.get::<_, i64>(4)?,
                "end_min": r.get::<_, i64>(5)?,
            }))
        })
        .map_err(ise("query failed"))?
        .filter_map(|x| x.ok())
        .collect();

    let availability: serde_json::Value =
        serde_json::from_str(&availability).unwrap_or(serde_json::json!([]));

    Ok((
        200,
        serde_json::json!({
            "owner_name": owner_name,
            "title": title,
            "date": date,
            "days": days,
            "timezone": timezone,
            "granularity_min": 5,
            "availability": availability,
            "reservations": reservations,
        }),
    ))
}

// Owner view: the event plus its reservations, so the manage page can lock slots
// that already have bookings. Keyed by the secret owner_token.
fn manage_get(owner: &str, db: &Mutex<Connection>) -> ApiResult {
    let conn = lock(db);
    let row = conn.query_row(
        "SELECT id, share_token, title, date, days, timezone, availability
         FROM event WHERE owner_token = ?1",
        [owner],
        |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, String>(6)?,
            ))
        },
    );
    let (id, share_token, title, date, days, timezone, availability) = match row {
        Ok(v) => v,
        Err(_) => return Err((404, "unknown management link")),
    };

    let mut stmt = conn
        .prepare("SELECT day, lane, start_min, end_min FROM reservation WHERE event_id = ?1")
        .map_err(ise("query failed"))?;
    let reservations: Vec<serde_json::Value> = stmt
        .query_map([id], |r| {
            Ok(serde_json::json!({
                "day": r.get::<_, i64>(0)?,
                "lane": r.get::<_, i64>(1)?,
                "start_min": r.get::<_, i64>(2)?,
                "end_min": r.get::<_, i64>(3)?,
            }))
        })
        .map_err(ise("query failed"))?
        .filter_map(|x| x.ok())
        .collect();

    let availability: serde_json::Value =
        serde_json::from_str(&availability).unwrap_or(serde_json::json!([]));

    Ok((
        200,
        serde_json::json!({
            "share_token": share_token,
            "title": title,
            "date": date,
            "days": days,
            "timezone": timezone,
            "availability": availability,
            "reservations": reservations,
        }),
    ))
}

#[derive(Deserialize)]
struct UpdateEvent {
    #[serde(default)]
    title: Option<String>,
    availability: Vec<Window>,
}

// Replace an event's slots (rename / add). Refuses any change that would strand an
// existing reservation: every reservation must still be covered by a slot with the
// same day+lane whose interval contains it.
fn manage_update(owner: &str, request: &mut Request, db: &Mutex<Connection>) -> ApiResult {
    let body: UpdateEvent = read_json(request)?;
    if body.availability.is_empty() {
        return Err((400, "at least one slot is required"));
    }
    if body.availability.len() > MAX_SLOTS {
        return Err((400, "too many slots"));
    }
    if let Some(t) = &body.title {
        if t.chars().count() > MAX_TITLE {
            return Err((400, "title is too long"));
        }
    }

    let conn = lock(db);
    let (event_id, days): (i64, i64) = conn
        .query_row("SELECT id, days FROM event WHERE owner_token = ?1", [owner], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map_err(|_| (404, "unknown management link"))?;

    for w in &body.availability {
        if !valid_interval(w.start, w.end) {
            return Err((400, "slots must be on the 5-min grid within one day"));
        }
        if w.day < 0 || w.day >= days {
            return Err((400, "a slot's day is outside the event's day range"));
        }
        if w.lane < 0 || w.lane >= MAX_SLOTS as i64 {
            return Err((400, "invalid lane"));
        }
        if w.name.chars().count() > MAX_SLOT_NAME {
            return Err((400, "a slot name is too long"));
        }
    }

    // Coverage: no reservation may be left without a containing slot.
    let mut stmt = conn
        .prepare("SELECT day, lane, start_min, end_min FROM reservation WHERE event_id = ?1")
        .map_err(ise("query failed"))?;
    let reservations: Vec<(i64, i64, i64, i64)> = stmt
        .query_map([event_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .map_err(ise("query failed"))?
        .filter_map(|x| x.ok())
        .collect();
    drop(stmt);
    for (d, l, s, e) in &reservations {
        let covered = body
            .availability
            .iter()
            .any(|w| w.day == *d && w.lane == *l && w.start <= *s && w.end >= *e);
        if !covered {
            return Err((409, "a slot that already has reservations was removed or shortened"));
        }
    }

    let availability = serde_json::to_string(&body.availability).map_err(ise("encode failed"))?;
    match &body.title {
        Some(t) => conn
            .execute(
                "UPDATE event SET title = ?1, availability = ?2 WHERE id = ?3",
                rusqlite::params![t, availability, event_id],
            )
            .map_err(ise("update failed"))?,
        None => conn
            .execute(
                "UPDATE event SET availability = ?1 WHERE id = ?2",
                rusqlite::params![availability, event_id],
            )
            .map_err(ise("update failed"))?,
    };
    audit(&conn, "edit_event", &format!("event #{event_id}: {} slot(s)", body.availability.len()));
    Ok((200, serde_json::json!({ "updated": true })))
}

#[derive(Deserialize)]
struct CreateReservation {
    who: String,
    #[serde(default)]
    day: i64,
    #[serde(default)]
    lane: i64,
    start_min: i64,
    end_min: i64,
}

fn create_reservation(token: &str, request: &mut Request, db: &Mutex<Connection>) -> ApiResult {
    let body: CreateReservation = read_json(request)?;
    let who = body.who.trim();
    if who.is_empty() {
        return Err((400, "a name is required"));
    }
    if who.chars().count() > MAX_WHO {
        return Err((400, "name is too long"));
    }
    if !valid_interval(body.start_min, body.end_min) {
        return Err((400, "interval must be on the 5-min grid within one day"));
    }
    if body.lane < 0 || body.lane >= MAX_SLOTS as i64 {
        return Err((400, "invalid lane"));
    }

    let conn = lock(db);
    let (event_id, days): (i64, i64) = conn
        .query_row("SELECT id, days FROM event WHERE share_token = ?1", [token], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .map_err(|_| (404, "event not found"))?;
    if body.day < 0 || body.day >= days {
        return Err((400, "day is outside the event's range"));
    }

    let edit_token = new_token();
    conn.execute(
        "INSERT INTO reservation (event_id, day, lane, start_min, end_min, who, edit_token)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        rusqlite::params![event_id, body.day, body.lane, body.start_min, body.end_min, who, edit_token],
    )
    .map_err(ise("insert failed"))?;
    let id = conn.last_insert_rowid();

    Ok((201, serde_json::json!({ "id": id, "edit_token": edit_token })))
}

fn delete_reservation(token: &str, id: &str, query: &str, db: &Mutex<Connection>) -> ApiResult {
    let id: i64 = id.parse().map_err(|_| (400, "bad id"))?;
    let edit_token = query_param(query, "edit_token").ok_or((400, "edit_token required"))?;

    let conn = lock(db);
    let n = conn
        .execute(
            "DELETE FROM reservation
             WHERE id = ?1 AND edit_token = ?2
               AND event_id = (SELECT id FROM event WHERE share_token = ?3)",
            rusqlite::params![id, edit_token, token],
        )
        .map_err(ise("delete failed"))?;
    if n == 0 {
        return Err((403, "wrong edit token or no such reservation"));
    }
    Ok((200, serde_json::json!({ "deleted": true })))
}

// --- admin (loopback only) ---

fn admin_route(request: &mut Request, db: &Mutex<Connection>) -> Out {
    let url = request.url().to_string();
    let (path, _query) = url.split_once('?').unwrap_or((url.as_str(), ""));
    let method = request.method().clone();
    let segs: Vec<&str> = path.trim_matches('/').split('/').filter(|s| !s.is_empty()).collect();

    match (&method, segs.as_slice()) {
        (Method::Get, []) => (200, ADMIN_HTML.to_string(), "text/html; charset=utf-8"),
        (Method::Get, ["api", "events"]) => json(admin_list_events(db)),
        (Method::Get, ["api", "events", id]) => json(admin_get_event(id, db)),
        (Method::Delete, ["api", "events", id]) => json(admin_delete_event(id, db)),
        (Method::Post, ["api", "purge"]) => json(admin_purge(db)),
        (Method::Delete, ["api", "reservations", id]) => json(admin_delete_reservation(id, db)),
        (Method::Get, ["api", "audit"]) => json(admin_audit(db)),
        _ => status_json(404, "not found"),
    }
}

fn admin_list_events(db: &Mutex<Connection>) -> ApiResult {
    let conn = lock(db);
    let mut stmt = conn
        .prepare(
            "SELECT e.id, e.title, e.owner_name, e.date, e.days, e.timezone, e.share_token, e.availability,
                    (SELECT COUNT(*) FROM reservation r WHERE r.event_id = e.id)
             FROM event e ORDER BY e.id DESC",
        )
        .map_err(ise("query failed"))?;
    let events: Vec<serde_json::Value> = stmt
        .query_map([], |r| {
            let availability: String = r.get(7)?;
            let slot_count = serde_json::from_str::<serde_json::Value>(&availability)
                .ok()
                .and_then(|v| v.as_array().map(|a| a.len()))
                .unwrap_or(0);
            Ok(serde_json::json!({
                "id": r.get::<_, i64>(0)?,
                "title": r.get::<_, Option<String>>(1)?,
                "owner_name": r.get::<_, Option<String>>(2)?,
                "date": r.get::<_, String>(3)?,
                "days": r.get::<_, i64>(4)?,
                "timezone": r.get::<_, String>(5)?,
                "share_token": r.get::<_, String>(6)?,
                "slot_count": slot_count,
                "reservation_count": r.get::<_, i64>(8)?,
            }))
        })
        .map_err(ise("query failed"))?
        .filter_map(|x| x.ok())
        .collect();
    Ok((200, serde_json::json!({ "events": events })))
}

fn admin_get_event(id: &str, db: &Mutex<Connection>) -> ApiResult {
    let id: i64 = id.parse().map_err(|_| (400, "bad id"))?;
    let conn = lock(db);
    let mut stmt = conn
        .prepare("SELECT id, who, day, lane, start_min, end_min, created_at FROM reservation WHERE event_id = ?1 ORDER BY day, lane, start_min")
        .map_err(ise("query failed"))?;
    let reservations: Vec<serde_json::Value> = stmt
        .query_map([id], |r| {
            Ok(serde_json::json!({
                "id": r.get::<_, i64>(0)?,
                "who": r.get::<_, String>(1)?,
                "day": r.get::<_, i64>(2)?,
                "lane": r.get::<_, i64>(3)?,
                "start_min": r.get::<_, i64>(4)?,
                "end_min": r.get::<_, i64>(5)?,
                "created_at": r.get::<_, String>(6)?,
            }))
        })
        .map_err(ise("query failed"))?
        .filter_map(|x| x.ok())
        .collect();
    Ok((200, serde_json::json!({ "reservations": reservations })))
}

fn admin_delete_event(id: &str, db: &Mutex<Connection>) -> ApiResult {
    let id: i64 = id.parse().map_err(|_| (400, "bad id"))?;
    let conn = lock(db);
    let title: String = conn
        .query_row("SELECT COALESCE(title, '') FROM event WHERE id = ?1", [id], |r| r.get(0))
        .unwrap_or_default();
    let rc: i64 = conn
        .query_row("SELECT COUNT(*) FROM reservation WHERE event_id = ?1", [id], |r| r.get(0))
        .unwrap_or(0);
    conn.execute("DELETE FROM reservation WHERE event_id = ?1", [id])
        .map_err(ise("delete failed"))?;
    let n = conn
        .execute("DELETE FROM event WHERE id = ?1", [id])
        .map_err(ise("delete failed"))?;
    if n == 0 {
        return Err((404, "no such event"));
    }
    audit(&conn, "delete_event", &format!("event #{id} \"{title}\" ({rc} reservation(s))"));
    Ok((200, serde_json::json!({ "deleted": true })))
}

fn admin_delete_reservation(id: &str, db: &Mutex<Connection>) -> ApiResult {
    let id: i64 = id.parse().map_err(|_| (400, "bad id"))?;
    let conn = lock(db);
    let info: Option<(String, i64)> = conn
        .query_row("SELECT who, event_id FROM reservation WHERE id = ?1", [id], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .ok();
    let n = conn
        .execute("DELETE FROM reservation WHERE id = ?1", [id])
        .map_err(ise("delete failed"))?;
    if n == 0 {
        return Err((404, "no such reservation"));
    }
    let (who, event_id) = info.unwrap_or_default();
    audit(&conn, "delete_reservation", &format!("reservation #{id} by \"{who}\" (event #{event_id})"));
    Ok((200, serde_json::json!({ "deleted": true })))
}

// Delete every event whose last day is already in the past, plus its reservations.
fn admin_purge(db: &Mutex<Connection>) -> ApiResult {
    let conn = lock(db);
    let past = "date(date, '+' || (days - 1) || ' days') < date('now')";
    let count: i64 = conn
        .query_row(&format!("SELECT COUNT(*) FROM event WHERE {past}"), [], |r| r.get(0))
        .map_err(ise("query failed"))?;
    conn.execute(
        &format!("DELETE FROM reservation WHERE event_id IN (SELECT id FROM event WHERE {past})"),
        [],
    )
    .map_err(ise("purge failed"))?;
    conn.execute(&format!("DELETE FROM event WHERE {past}"), [])
        .map_err(ise("purge failed"))?;
    if count > 0 {
        audit(&conn, "purge", &format!("purged {count} past event(s)"));
    }
    Ok((200, serde_json::json!({ "purged": count })))
}

fn admin_audit(db: &Mutex<Connection>) -> ApiResult {
    let conn = lock(db);
    let mut stmt = conn
        .prepare("SELECT action, detail, created_at FROM audit_log ORDER BY id DESC LIMIT 200")
        .map_err(ise("query failed"))?;
    let entries: Vec<serde_json::Value> = stmt
        .query_map([], |r| {
            Ok(serde_json::json!({
                "action": r.get::<_, String>(0)?,
                "detail": r.get::<_, Option<String>>(1)?,
                "created_at": r.get::<_, String>(2)?,
            }))
        })
        .map_err(ise("query failed"))?
        .filter_map(|x| x.ok())
        .collect();
    Ok((200, serde_json::json!({ "entries": entries })))
}

// Render a QR code (SVG) for `?data=<url-encoded link>`. Kept small and self-contained
// so the page needs no external JS/CDN.
fn qr_svg(query: &str) -> Out {
    use qrcode::render::svg;
    use qrcode::QrCode;
    let data = match query_param(query, "data") {
        Some(d) => percent_decode(&d),
        None => return (400, "missing data".to_string(), "text/plain"),
    };
    if data.is_empty() || data.len() > 512 {
        return (400, "bad data".to_string(), "text/plain");
    }
    match QrCode::new(data.as_bytes()) {
        Ok(code) => {
            let svg = code
                .render::<svg::Color>()
                .min_dimensions(240, 240)
                .dark_color(svg::Color("#000000"))
                .light_color(svg::Color("#ffffff"))
                .build();
            (200, svg, "image/svg+xml")
        }
        Err(_) => (400, "cannot encode".to_string(), "text/plain"),
    }
}

fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let hex = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    };
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => match (hex(b[i + 1]), hex(b[i + 2])) {
                (Some(h), Some(l)) => { out.push(h * 16 + l); i += 3; }
                _ => { out.push(b'%'); i += 1; }
            },
            b'+' => { out.push(b' '); i += 1; }
            c => { out.push(c); i += 1; }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

// --- helpers ---

// Lock the DB, tolerating a poisoned mutex (a prior panic while holding it) so one
// bad request cannot wedge every future request.
fn lock(db: &Mutex<Connection>) -> std::sync::MutexGuard<'_, Connection> {
    db.lock().unwrap_or_else(|e| e.into_inner())
}

// Record an admin action. Best-effort: a logging failure must not fail the action.
fn audit(conn: &Connection, action: &str, detail: &str) {
    if let Err(e) = conn.execute(
        "INSERT INTO audit_log (action, detail) VALUES (?1, ?2)",
        rusqlite::params![action, detail],
    ) {
        eprintln!("[error] audit insert: {e}");
    }
    eprintln!("[audit] {action}: {detail}");
}

// Log the real error to stderr, return a generic message to the client.
fn ise<E: std::fmt::Display>(ctx: &'static str) -> impl FnOnce(E) -> (u16, &'static str) {
    move |e| {
        eprintln!("[error] {ctx}: {e}");
        (500, ctx)
    }
}

fn read_json<T: serde::de::DeserializeOwned>(request: &mut Request) -> Result<T, (u16, &'static str)> {
    if let Some(len) = request.body_length() {
        if len > MAX_BODY {
            return Err((413, "request body too large"));
        }
    }
    let mut buf = String::new();
    // Cap the read even when Content-Length lies or is absent.
    request
        .as_reader()
        .take(MAX_BODY as u64 + 1)
        .read_to_string(&mut buf)
        .map_err(|_| (400, "could not read body"))?;
    if buf.len() > MAX_BODY {
        return Err((413, "request body too large"));
    }
    serde_json::from_str(&buf).map_err(|_| (400, "invalid JSON body"))
}

// An interval is valid if it is on the 5-minute grid, ordered, and within one day.
fn valid_interval(start: i64, end: i64) -> bool {
    start >= 0 && end <= 1440 && start < end && start % 5 == 0 && end % 5 == 0
}

fn query_param(query: &str, key: &str) -> Option<String> {
    query.split('&').find_map(|kv| {
        let (k, v) = kv.split_once('=')?;
        (k == key).then(|| v.to_string())
    })
}

fn new_token() -> String {
    let mut b = [0u8; 16];
    getrandom::getrandom(&mut b).expect("rng");
    b.iter().map(|x| format!("{:02x}", x)).collect()
}

// Best-effort private permissions on the DB files (Unix only).
#[cfg(unix)]
fn restrict_perms(path: &str) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
}
#[cfg(not(unix))]
fn restrict_perms(_path: &str) {}

// Client IP for rate limiting — trusts X-Forwarded-For (set by our reverse proxy),
// falling back to the socket peer.
fn client_ip(request: &Request) -> String {
    for h in request.headers() {
        if h.field.equiv("X-Forwarded-For") {
            if let Some(first) = h.value.as_str().split(',').next() {
                return first.trim().to_string();
            }
        }
    }
    request.remote_addr().map(|a| a.ip().to_string()).unwrap_or_default()
}

// Fixed-window per-key rate limiter.
struct RateLimiter {
    max: u32,
    window: Duration,
    hits: Mutex<HashMap<String, (Instant, u32)>>,
}

impl RateLimiter {
    fn new(max: u32, window: Duration) -> Self {
        Self { max, window, hits: Mutex::new(HashMap::new()) }
    }
    fn allow(&self, key: &str) -> bool {
        let mut m = self.hits.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if m.len() > 50_000 {
            let window = self.window;
            m.retain(|_, (t, _)| now.duration_since(*t) < window);
        }
        let ent = m.entry(key.to_owned()).or_insert((now, 0));
        if now.duration_since(ent.0) >= self.window {
            *ent = (now, 0);
        }
        ent.1 = ent.1.saturating_add(1);
        ent.1 <= self.max
    }
}
