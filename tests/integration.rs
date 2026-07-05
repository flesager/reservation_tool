// End-to-end tests: boot the real server binary on temp ports with a temp DB and
// drive it over HTTP. Run with `cargo test`.

use std::net::TcpListener;
use std::process::{Child, Command};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct TestServer {
    child: Child,
    base: String,
    admin: String,
    db: String,
}

impl TestServer {
    fn start(rate_per_min: u32) -> Self {
        let port = free_port();
        let admin_port = free_port();
        let db = std::env::temp_dir()
            .join(format!("sched_test_{}_{}.db", std::process::id(), port))
            .to_string_lossy()
            .into_owned();
        let _ = std::fs::remove_file(&db);

        let child = Command::new(env!("CARGO_BIN_EXE_scheduleur"))
            .env("BIND", "127.0.0.1")
            .env("PORT", port.to_string())
            .env("ADMIN_BIND", "127.0.0.1")
            .env("ADMIN_PORT", admin_port.to_string())
            .env("DATABASE_PATH", &db)
            .env("RATE_LIMIT_PER_MIN", rate_per_min.to_string())
            .env("WORKERS", "4")
            .spawn()
            .expect("spawn server");

        let base = format!("http://127.0.0.1:{port}");
        let admin = format!("http://127.0.0.1:{admin_port}");
        let s = TestServer { child, base, admin, db };
        s.wait_ready();
        s
    }

    fn wait_ready(&self) {
        let url = format!("{}/healthz", self.base);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(10) {
            if let Ok(r) = ureq::get(&url).call() {
                if r.status() == 200 {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        panic!("server did not become ready");
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.db);
        let _ = std::fs::remove_file(format!("{}-wal", self.db));
        let _ = std::fs::remove_file(format!("{}-shm", self.db));
    }
}

// --- HTTP helpers returning (status, body) and never panicking on 4xx/5xx ---

fn get(url: &str) -> (u16, String) {
    match ureq::get(url).call() {
        Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap_or_default()),
        Err(e) => panic!("get {url}: {e}"),
    }
}
fn post(url: &str, body: &str) -> (u16, String) {
    match ureq::post(url).set("Content-Type", "application/json").send_string(body) {
        Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap_or_default()),
        Err(e) => panic!("post {url}: {e}"),
    }
}
fn delete(url: &str) -> (u16, String) {
    match ureq::delete(url).call() {
        Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap_or_default()),
        Err(e) => panic!("delete {url}: {e}"),
    }
}
fn put(url: &str, body: &str) -> (u16, String) {
    match ureq::put(url).set("Content-Type", "application/json").send_string(body) {
        Ok(r) => (r.status(), r.into_string().unwrap_or_default()),
        Err(ureq::Error::Status(c, r)) => (c, r.into_string().unwrap_or_default()),
        Err(e) => panic!("put {url}: {e}"),
    }
}

// Extract a JSON string value like `"key":"value"` without pulling in a parser.
fn field<'a>(json: &'a str, key: &str) -> &'a str {
    let pat = format!("\"{key}\":\"");
    let start = json.find(&pat).map(|i| i + pat.len()).unwrap_or_else(|| panic!("no field {key} in {json}"));
    let end = json[start..].find('"').unwrap() + start;
    &json[start..end]
}

const EVENT: &str = r#"{"title":"T","date":"2026-08-01","days":1,"timezone":"Europe/Paris","availability":[{"day":0,"lane":0,"name":"AM","start":540,"end":600}]}"#;

#[test]
fn create_reserve_and_read_back() {
    let s = TestServer::start(1000);
    let (code, body) = post(&format!("{}/api/events", s.base), EVENT);
    assert_eq!(code, 201, "create: {body}");
    let token = field(&body, "share_token").to_string();

    // reserve
    let res = format!(r#"{{"who":"Alice","day":0,"lane":0,"start_min":545,"end_min":560}}"#);
    let (code, body) = post(&format!("{}/api/events/{token}/reservations", s.base), &res);
    assert_eq!(code, 201, "reserve: {body}");

    // read back
    let (code, body) = get(&format!("{}/api/events/{token}", s.base));
    assert_eq!(code, 200);
    assert!(body.contains("\"who\":\"Alice\""), "missing reservation: {body}");
    assert!(body.contains("\"title\":\"T\""));
}

#[test]
fn validation_rejects_bad_input() {
    let s = TestServer::start(1000);
    let ev = format!("{}/api/events", s.base);

    // empty availability
    let (c, _) = post(&ev, r#"{"date":"2026-08-01","timezone":"Europe/Paris","availability":[]}"#);
    assert_eq!(c, 400);
    // days out of range
    let (c, _) = post(&ev, r#"{"date":"2026-08-01","days":8,"timezone":"Europe/Paris","availability":[{"day":0,"lane":0,"start":540,"end":600}]}"#);
    assert_eq!(c, 400);
    // off-grid interval
    let (c, _) = post(&ev, r#"{"date":"2026-08-01","timezone":"Europe/Paris","availability":[{"day":0,"lane":0,"start":541,"end":600}]}"#);
    assert_eq!(c, 400);
    // oversized body -> 413
    let big = format!("{{\"date\":\"2026-08-01\",\"timezone\":\"Europe/Paris\",\"title\":\"{}\",\"availability\":[]}}", "x".repeat(70_000));
    let (c, _) = post(&ev, &big);
    assert_eq!(c, 413);
    // unknown event -> 404
    let (c, _) = get(&format!("{}/api/events/nope", s.base));
    assert_eq!(c, 404);
}

#[test]
fn rate_limit_kicks_in() {
    let s = TestServer::start(3); // 3 writes/min per IP
    let ev = format!("{}/api/events", s.base);
    let mut codes = vec![];
    for _ in 0..4 {
        codes.push(post(&ev, EVENT).0);
    }
    assert_eq!(&codes[..3], &[201, 201, 201], "first three should pass: {codes:?}");
    assert_eq!(codes[3], 429, "fourth should be limited: {codes:?}");
    // reads are never rate-limited
    assert_eq!(get(&format!("{}/healthz", s.base)).0, 200);
}

#[test]
fn owner_can_edit_but_not_orphan_reservations() {
    let s = TestServer::start(1000);
    let (_, body) = post(&format!("{}/api/events", s.base), EVENT);
    let share = field(&body, "share_token").to_string();
    let owner = field(&body, "owner_token").to_string();

    // book inside the "AM" slot (540–600)
    let r = r#"{"who":"Al","day":0,"lane":0,"start_min":545,"end_min":560}"#;
    assert_eq!(post(&format!("{}/api/events/{share}/reservations", s.base), r).0, 201);

    // owner view works; wrong token 404s
    assert_eq!(get(&format!("{}/api/manage/{owner}", s.base)).0, 200);
    assert_eq!(get(&format!("{}/api/manage/nope", s.base)).0, 404);

    let mng = format!("{}/api/manage/{owner}", s.base);
    // rename the booked slot + add a new one → allowed
    let ok = r#"{"title":"T2","availability":[{"name":"Kickoff","day":0,"lane":0,"start":540,"end":600},{"name":"PM","day":0,"lane":0,"start":840,"end":900}]}"#;
    assert_eq!(put(&mng, ok).0, 200);

    // removing the booked slot → 409
    let bad = r#"{"availability":[{"name":"PM","day":0,"lane":0,"start":840,"end":900}]}"#;
    assert_eq!(put(&mng, bad).0, 409);
    // shortening it below the reservation → 409
    let bad2 = r#"{"availability":[{"name":"Kickoff","day":0,"lane":0,"start":540,"end":550}]}"#;
    assert_eq!(put(&mng, bad2).0, 409);

    // the rename stuck and the reservation survived
    let (_, ev) = get(&format!("{}/api/events/{share}", s.base));
    assert!(ev.contains("\"title\":\"T2\""), "{ev}");
    assert!(ev.contains("Kickoff") && ev.contains("\"who\":\"Al\""), "{ev}");
}

#[test]
fn admin_list_delete_and_audit() {
    let s = TestServer::start(1000);
    let (_, body) = post(&format!("{}/api/events", s.base), EVENT);
    let token = field(&body, "share_token").to_string();

    // admin list sees it
    let (c, list) = get(&format!("{}/api/events", s.admin));
    assert_eq!(c, 200);
    assert!(list.contains(&token) || list.contains("\"title\":\"T\""), "admin list: {list}");

    // find the event id (numeric, so parse it directly; list is newest-first)
    let id: i64 = {
        let p = "\"id\":";
        let start = list.find(p).unwrap() + p.len();
        let end = start + list[start..].find(|ch: char| !ch.is_ascii_digit()).unwrap();
        list[start..end].parse().unwrap()
    };
    let (c, _) = delete(&format!("{}/api/events/{id}", s.admin));
    assert_eq!(c, 200);

    // audit log recorded the delete
    let (c, audit) = get(&format!("{}/api/audit", s.admin));
    assert_eq!(c, 200);
    assert!(audit.contains("delete_event"), "audit: {audit}");
}
