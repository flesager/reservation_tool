// Burst / load generator for the scheduleur backend.
//
//   cargo run --release --example loadtest -- \
//       --url http://127.0.0.1:8080 --concurrency 100 --duration 10 --write-ratio 0.1
//
// Reads (GET one event) are never rate-limited. Writes (POST a reservation) send a
// unique X-Forwarded-For per worker so the per-IP rate limiter doesn't dominate —
// i.e. it simulates many distinct clients. For a pure throughput number, point it at
// a throwaway server instance (temp DATABASE_PATH, high RATE_LIMIT_PER_MIN).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Cfg {
    url: String,
    concurrency: usize,
    duration: u64,
    write_ratio: f64,
}

fn parse_cfg() -> Cfg {
    let mut c = Cfg {
        url: "http://127.0.0.1:8080".into(),
        concurrency: 50,
        duration: 10,
        write_ratio: 0.0,
    };
    let args: Vec<String> = std::env::args().collect();
    let mut i = 1;
    while i + 1 < args.len() {
        match args[i].as_str() {
            "--url" => c.url = args[i + 1].clone(),
            "--concurrency" => c.concurrency = args[i + 1].parse().unwrap_or(c.concurrency),
            "--duration" => c.duration = args[i + 1].parse().unwrap_or(c.duration),
            "--write-ratio" => c.write_ratio = args[i + 1].parse().unwrap_or(c.write_ratio),
            _ => {}
        }
        i += 2;
    }
    c
}

const EVENT: &str = r#"{"title":"loadtest","date":"2026-08-01","days":1,"timezone":"Europe/Paris","availability":[{"day":0,"lane":0,"name":"AM","start":540,"end":600}]}"#;

fn field<'a>(json: &'a str, key: &str) -> &'a str {
    let pat = format!("\"{key}\":\"");
    let start = json.find(&pat).map(|i| i + pat.len()).expect("field");
    let end = json[start..].find('"').unwrap() + start;
    &json[start..end]
}

struct Stats {
    latencies_us: Vec<u64>,
    by_status: std::collections::HashMap<u16, u64>,
    errors: u64,
}

fn main() {
    let cfg = parse_cfg();
    println!(
        "loadtest → {} | concurrency={} duration={}s write-ratio={}",
        cfg.url, cfg.concurrency, cfg.duration, cfg.write_ratio
    );

    // Create one event to read/reserve against.
    let token = match ureq::post(&format!("{}/api/events", cfg.url))
        .set("Content-Type", "application/json")
        .send_string(EVENT)
    {
        Ok(r) => field(&r.into_string().unwrap(), "share_token").to_string(),
        Err(e) => {
            eprintln!("setup failed (is the server running?): {e}");
            std::process::exit(1);
        }
    };

    let stop = Arc::new(AtomicBool::new(false));
    let start = Instant::now();
    let cfg = Arc::new(cfg);
    let token = Arc::new(token);

    let mut handles = Vec::new();
    for worker in 0..cfg.concurrency {
        let stop = stop.clone();
        let cfg = cfg.clone();
        let token = token.clone();
        handles.push(std::thread::spawn(move || {
            let agent = ureq::agent();
            let xff = format!("203.0.113.{}", worker % 254 + 1);
            let read_url = format!("{}/api/events/{}", cfg.url, token);
            let write_url = format!("{}/api/events/{}/reservations", cfg.url, token);
            let write_body = r#"{"who":"L","day":0,"lane":0,"start_min":540,"end_min":545}"#;
            let mut st = Stats { latencies_us: Vec::new(), by_status: Default::default(), errors: 0 };
            let every = if cfg.write_ratio > 0.0 { (1.0 / cfg.write_ratio).round() as u64 } else { 0 };
            let mut n: u64 = 0;
            while !stop.load(Ordering::Relaxed) {
                let write = every > 0 && n % every == 0;
                let t0 = Instant::now();
                let result = if write {
                    agent.post(&write_url).set("Content-Type", "application/json")
                        .set("X-Forwarded-For", &xff).send_string(write_body)
                } else {
                    agent.get(&read_url).call()
                };
                let us = t0.elapsed().as_micros() as u64;
                st.latencies_us.push(us);
                match result {
                    Ok(r) => *st.by_status.entry(r.status()).or_insert(0) += 1,
                    Err(ureq::Error::Status(code, _)) => *st.by_status.entry(code).or_insert(0) += 1,
                    Err(_) => st.errors += 1,
                }
                n += 1;
            }
            st
        }));
    }

    std::thread::sleep(Duration::from_secs(cfg.duration));
    stop.store(true, Ordering::Relaxed);

    let mut all_lat: Vec<u64> = Vec::new();
    let mut by_status: std::collections::HashMap<u16, u64> = Default::default();
    let mut errors = 0u64;
    for h in handles {
        let s = h.join().unwrap();
        all_lat.extend(s.latencies_us);
        for (k, v) in s.by_status {
            *by_status.entry(k).or_insert(0) += v;
        }
        errors += s.errors;
    }
    let elapsed = start.elapsed().as_secs_f64();
    let total = all_lat.len() as u64;
    all_lat.sort_unstable();

    let pct = |p: f64| -> f64 {
        if all_lat.is_empty() {
            return 0.0;
        }
        let idx = ((all_lat.len() as f64 - 1.0) * p).round() as usize;
        all_lat[idx] as f64 / 1000.0 // ms
    };
    let ok: u64 = by_status.iter().filter(|(k, _)| (200..300).contains(*k)).map(|(_, v)| v).sum();

    println!("\n─── results ───");
    println!("requests      : {total}");
    println!("throughput    : {:.0} req/s", total as f64 / elapsed);
    println!("2xx           : {ok}");
    let mut statuses: Vec<_> = by_status.iter().collect();
    statuses.sort();
    for (code, count) in statuses {
        if !(200..300).contains(code) {
            println!("  HTTP {code:<7}: {count}");
        }
    }
    if errors > 0 {
        println!("conn errors   : {errors}");
    }
    println!("latency  p50  : {:.2} ms", pct(0.50));
    println!("latency  p90  : {:.2} ms", pct(0.90));
    println!("latency  p99  : {:.2} ms", pct(0.99));
    println!("latency  max  : {:.2} ms", pct(1.0));
}
