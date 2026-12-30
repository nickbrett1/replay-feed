//! replay-console: the web front door on ryzen (replay-feed web design).
//!
//! A small server-rendered HTML server in the same binary: browse the datasets
//! under `<datasets-root>`, read/write the run history under `<runs-dir>`, and
//! start a replay by asking the host Docker daemon (over its unix socket) to
//! run two containers from the same image — consumer on cpu 9, producer on
//! cpu 5 — sharing `aeron:ipc` via `--ipc host`.
//!
//! No new dependencies: HTTP server and Docker API client are small std-only
//! implementations, so the replay binary's dependency surface stays unchanged.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::hash::{Hash, Hasher};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use dbn::decode::{DbnMetadata, DecodeRecord, DynDecoder};
use dbn::{MboMsg, VersionUpgradePolicy};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::analyze::{
    compute_result, read_existing_analysis, validate_inputs, DEFAULT_MAX_INPUT_BYTES,
};
use crate::artifacts::{
    append_metrics_line, read_run_json, write_json_atomic, CONSUMER_JSONL, METRICS_JSONL,
    PRODUCER_JSONL, RUN_JSON,
};

const USAGE: &str = "\
replay-feed console [options]

Starts the replay-console web server (datasets, runs, run detail, start a run).

  --bind <addr:port>           default 0.0.0.0:8840
  --datasets-root <dir>        datasets as seen by the console, default /datasets
  --runs-dir <dir>             run artifacts as seen by the console, default /runs
  --host-datasets <dir>        host path bind-mounted for replay containers, default /srv/datasets
  --host-runs <dir>            host path of the run artifacts, default /srv/appdata/replay-feed/runs
  --image <image>              replay image (local daemon), default ghcr.io/nickbrett1/replay-feed:latest
  --docker-socket <path>       default /var/run/docker.sock
  --help
";

const APPLE_TOUCH_ICON: &[u8] = include_bytes!("../assets/apple-touch-icon.png");
const ICON_192: &[u8] = include_bytes!("../assets/icon-192.png");
const ICON_512: &[u8] = include_bytes!("../assets/icon-512.png");

struct Config {
    bind: String,
    datasets_root: PathBuf,
    runs_dir: PathBuf,
    host_datasets: PathBuf,
    host_runs: PathBuf,
    image: String,
    docker_socket: PathBuf,
}

fn parse_args(argv: &[String]) -> Result<Config, String> {
    if argv.iter().any(|a| a == "--help" || a == "-h") {
        println!("{USAGE}");
        std::process::exit(0);
    }
    let mut cfg = Config {
        bind: "0.0.0.0:8840".to_string(),
        datasets_root: PathBuf::from("/datasets"),
        runs_dir: PathBuf::from("/runs"),
        host_datasets: PathBuf::from("/srv/datasets"),
        host_runs: PathBuf::from("/srv/appdata/replay-feed/runs"),
        image: "ghcr.io/nickbrett1/replay-feed:latest".to_string(),
        docker_socket: PathBuf::from("/var/run/docker.sock"),
    };
    let mut i = 0;
    while i < argv.len() {
        let key = argv[i].clone();
        let val = |i: &mut usize| -> Result<String, String> {
            *i += 1;
            argv.get(*i)
                .cloned()
                .ok_or_else(|| format!("{key} needs a value"))
        };
        match key.as_str() {
            "--bind" => cfg.bind = val(&mut i)?,
            "--datasets-root" => cfg.datasets_root = PathBuf::from(val(&mut i)?),
            "--runs-dir" => cfg.runs_dir = PathBuf::from(val(&mut i)?),
            "--host-datasets" => cfg.host_datasets = PathBuf::from(val(&mut i)?),
            "--host-runs" => cfg.host_runs = PathBuf::from(val(&mut i)?),
            "--image" => cfg.image = val(&mut i)?,
            "--docker-socket" => cfg.docker_socket = PathBuf::from(val(&mut i)?),
            other => return Err(format!("unknown argument {other}")),
        }
        i += 1;
    }
    Ok(cfg)
}

#[derive(Clone, Serialize, Deserialize)]
struct DatasetInfo {
    rel: String,
    size: u64,
    valid: bool,
    error: Option<String>,
    dataset: String,
    schema: String,
    file_date: Option<String>,
    header_date: Option<String>,
    date_mismatch: bool,
    symbols: Vec<String>,
    start_ns: u64,
    end_ns: Option<u64>,
    data_start_ns: Option<u64>,
    data_end_ns: Option<u64>,
    records: Option<u64>,
}

const RANGE_CACHE_FILE: &str = ".dataset-ranges.json";
const DATASET_INFO_CACHE_FILE: &str = ".dataset-info.json";

#[derive(Clone, Serialize, Deserialize)]
struct DatasetInfoCacheEntry {
    size: u64,
    mtime: u64,
    info: DatasetInfo,
}

fn load_dataset_info_cache(runs_dir: &Path) -> HashMap<String, DatasetInfoCacheEntry> {
    fs::read_to_string(runs_dir.join(DATASET_INFO_CACHE_FILE))
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or_default()
}

fn save_dataset_info_cache(runs_dir: &Path, cache: &HashMap<String, DatasetInfoCacheEntry>) {
    let value = serde_json::to_value(cache).unwrap_or_else(|_| json!({}));
    if let Err(e) = write_json_atomic(runs_dir, DATASET_INFO_CACHE_FILE, &value) {
        eprintln!("saving dataset info cache: {e}");
    }
}

/// Fingerprint of a run's small metadata files (mtime in ns, length). Used to
/// avoid re-reading and re-parsing every run's metrics on each page render
/// and poll when nothing has changed.
type RunFingerprint = ((u64, u64), (u64, u64));

fn file_stamp(path: &Path) -> (u64, u64) {
    let Ok(meta) = fs::metadata(path) else {
        return (0, 0);
    };
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    (mtime_ns, meta.len())
}

fn run_fingerprint(run_dir: &Path) -> RunFingerprint {
    (
        file_stamp(&run_dir.join(RUN_JSON)),
        file_stamp(&run_dir.join(METRICS_JSONL)),
    )
}

#[derive(Clone, Serialize, Deserialize)]
struct RangeCacheEntry {
    size: u64,
    mtime: u64,
    start_ns: u64,
    end_ns: u64,
}

struct App {
    cfg: Config,
    live: Mutex<Option<String>>,
    datasets_cache: Mutex<HashMap<String, (u64, u64, DatasetInfo)>>,
    /// Single global slot for the background offline analysis job.
    analysis_slot: Mutex<Option<String>>,
    /// Runs whose background analysis already failed, so page refreshes do
    /// not respawn it in a tight loop.
    analysis_failed: Mutex<HashMap<String, String>>,
    /// Actual first/last ts_recv per dataset file, persisted across restarts.
    range_cache: Mutex<HashMap<String, RangeCacheEntry>>,
    /// Dataset files whose range scan is currently running.
    range_scanning: Mutex<HashSet<String>>,
    /// Parsed run rows keyed by run id, valid while the run's metadata files
    /// keep the same fingerprint.
    run_row_cache: Mutex<HashMap<String, (RunFingerprint, RunRow)>>,
}

pub fn run(argv: &[String]) -> i32 {
    let cfg = match parse_args(argv) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            return 2;
        }
    };
    if let Err(e) = fs::create_dir_all(&cfg.runs_dir) {
        eprintln!(
            "error: cannot create runs dir {}: {e}",
            cfg.runs_dir.display()
        );
        return 1;
    }
    let range_cache = load_range_cache(&cfg.runs_dir);
    let dataset_info_cache = load_dataset_info_cache(&cfg.runs_dir);
    let datasets_cache = dataset_info_cache
        .into_iter()
        .map(|(rel, e)| (rel, (e.size, e.mtime, e.info)))
        .collect();
    let app = Arc::new(App {
        cfg,
        live: Mutex::new(None),
        datasets_cache: Mutex::new(datasets_cache),
        analysis_slot: Mutex::new(None),
        analysis_failed: Mutex::new(HashMap::new()),
        range_cache: Mutex::new(range_cache),
        range_scanning: Mutex::new(HashSet::new()),
        run_row_cache: Mutex::new(HashMap::new()),
    });
    let listener = match TcpListener::bind(&app.cfg.bind) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("error: cannot bind {}: {e}", app.cfg.bind);
            return 1;
        }
    };
    eprintln!(
        "replay-console listening on http://{} (datasets {}, runs {})",
        app.cfg.bind,
        app.cfg.datasets_root.display(),
        app.cfg.runs_dir.display()
    );
    for conn in listener.incoming() {
        match conn {
            Ok(stream) => {
                let app = Arc::clone(&app);
                std::thread::spawn(move || {
                    if let Err(e) = handle_conn(&app, stream) {
                        eprintln!("console request error: {e}");
                    }
                });
            }
            Err(e) => eprintln!("accept error: {e}"),
        }
    }
    0
}

// ---------------------------------------------------------------------------
// Minimal HTTP/1.1 server side
// ---------------------------------------------------------------------------

struct Request {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    form: BTreeMap<String, String>,
}

struct Response {
    status: u16,
    content_type: String,
    body: Vec<u8>,
    extra: Vec<(String, String)>,
}

impl Response {
    fn html(status: u16, body: String) -> Self {
        Self {
            status,
            content_type: "text/html; charset=utf-8".to_string(),
            body: body.into_bytes(),
            // no-cache (not no-store) keeps pages fresh while still allowing
            // the browser's back/forward and tab-switch cache to work.
            extra: vec![("Cache-Control".to_string(), "no-cache".to_string())],
        }
    }
    fn json(status: u16, v: &Value) -> Self {
        Self {
            status,
            content_type: "application/json".to_string(),
            body: serde_json::to_vec(v).unwrap_or_else(|_| b"{}".to_vec()),
            extra: vec![("Cache-Control".to_string(), "no-store".to_string())],
        }
    }
    fn redirect(location: &str) -> Self {
        Self {
            status: 303,
            content_type: "text/plain; charset=utf-8".to_string(),
            body: Vec::new(),
            extra: vec![("Location".to_string(), location.to_string())],
        }
    }
    fn bytes(status: u16, content_type: &str, body: &[u8]) -> Self {
        Self {
            status,
            content_type: content_type.to_string(),
            body: body.to_vec(),
            extra: Vec::new(),
        }
    }
}

fn status_text(code: u16) -> &'static str {
    match code {
        200 => "OK",
        303 => "See Other",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        500 => "Internal Server Error",
        _ => "OK",
    }
}

fn read_request(stream: &mut TcpStream) -> Result<Request, String> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(10)));
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut chunk).map_err(|e| format!("read: {e}"))?;
        if n == 0 {
            return Err("eof before headers".to_string());
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = find_header_end(&buf) {
            header_end = pos;
            break;
        }
        if buf.len() > 128 * 1024 {
            return Err("headers too large".to_string());
        }
    }
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let req_line = lines.next().ok_or("empty request")?;
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/").to_string();
    let mut content_length = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse::<usize>().unwrap_or(0);
            }
        }
    }
    if content_length > 256 * 1024 {
        return Err("body too large".to_string());
    }
    let body_start = header_end + 4;
    let mut body: Vec<u8> = buf[body_start.min(buf.len())..].to_vec();
    while body.len() < content_length {
        let n = stream.read(&mut chunk).map_err(|e| format!("read: {e}"))?;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }
    body.truncate(content_length);
    let (path, query_str) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), q),
        None => (target.clone(), ""),
    };
    let query = parse_urlencoded(query_str);
    let form = if method == "POST" {
        parse_urlencoded(&String::from_utf8_lossy(&body))
    } else {
        BTreeMap::new()
    };
    Ok(Request {
        method,
        path,
        query,
        form,
    })
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_urlencoded(s: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for pair in s.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        out.insert(url_decode(k), url_decode(v));
    }
    out
}

fn url_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < b.len() => {
                let hex = std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("");
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

fn url_encode(s: &str) -> String {
    let mut out = String::new();
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn handle_conn(app: &Arc<App>, mut stream: TcpStream) -> Result<(), String> {
    let req = read_request(&mut stream)?;
    let resp = route(app, &req);
    let reason = status_text(resp.status);
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n",
        resp.status,
        reason,
        resp.content_type,
        resp.body.len()
    );
    for (k, v) in &resp.extra {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    stream
        .write_all(head.as_bytes())
        .map_err(|e| format!("write: {e}"))?;
    stream
        .write_all(&resp.body)
        .map_err(|e| format!("write: {e}"))?;
    let _ = stream.flush();
    Ok(())
}

// ---------------------------------------------------------------------------
// Routing and pages
// ---------------------------------------------------------------------------

fn route(app: &Arc<App>, req: &Request) -> Response {
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/") => Response::redirect("/datasets"),
        ("GET", "/healthz") => {
            let live = app.live.lock().map(|g| g.clone()).unwrap_or(None);
            let runs = list_runs(app).len();
            Response::json(
                200,
                &json!({
                    "status": "ok",
                    "service": "replay-console",
                    "runs": runs,
                    "live_run": live,
                }),
            )
        }
        ("GET", "/apple-touch-icon.png") | ("GET", "/apple-touch-icon-precomposed.png") => {
            Response::bytes(200, "image/png", APPLE_TOUCH_ICON)
        }
        ("GET", "/icon-192.png") => Response::bytes(200, "image/png", ICON_192),
        ("GET", "/icon-512.png") => Response::bytes(200, "image/png", ICON_512),
        ("GET", "/favicon.ico") | ("GET", "/favicon.png") => {
            Response::bytes(200, "image/png", ICON_192)
        }
        ("GET", "/manifest.webmanifest") => {
            let manifest = json!({
                "name": "Replay Console",
                "short_name": "Replay",
                "display": "standalone",
                "background_color": "#0b2545",
                "theme_color": "#0b2545",
                "start_url": "/datasets",
                "icons": [
                    {"src": "/icon-192.png", "sizes": "192x192", "type": "image/png"},
                    {"src": "/icon-512.png", "sizes": "512x512", "type": "image/png"}
                ]
            });
            Response {
                status: 200,
                content_type: "application/manifest+json".to_string(),
                body: serde_json::to_vec(&manifest).unwrap_or_default(),
                extra: Vec::new(),
            }
        }
        ("GET", "/datasets") => page_datasets(app, &req.query),
        ("GET", p) if p.starts_with("/datasets/") => {
            let rel = url_decode(&p["/datasets/".len()..]);
            page_dataset_detail(app, &rel, &req.query)
        }
        ("GET", "/new") => {
            // Launching a run happens from a dataset's page now; keep old
            // links working by sending them to the right dataset.
            let dest = match req
                .query
                .get("file")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
            {
                Some(f) => format!(
                    "/datasets/{}?run=1#run-form",
                    url_encode(rel_from_params_file(f))
                ),
                None => "/datasets".to_string(),
            };
            Response::redirect(&dest)
        }
        ("POST", "/runs") => match start_run(app, &req.form) {
            Ok(run_id) => Response::redirect(&format!("/runs/{run_id}")),
            Err(e) => {
                let body = format!(
                    "<div class=\"notice error\"><strong>Could not start run:</strong> {}</div>
                     <p><a href=\"/datasets\">← back to datasets</a></p>",
                    esc(&e)
                );
                Response::html(409, page("Run not started", "datasets", &body))
            }
        },
        ("GET", "/runs") => page_runs(app, &req.query),
        ("GET", p) if p.starts_with("/runs/") => {
            let rest = &p["/runs/".len()..];
            if let Some((run_id, artifact)) = rest.split_once("/artifact/") {
                if is_safe_run_id(run_id) && is_artifact_name(artifact) {
                    return serve_artifact(app, run_id, artifact);
                }
                return not_found();
            }
            if is_safe_run_id(rest) {
                page_run_detail(app, rest)
            } else {
                not_found()
            }
        }
        _ => not_found(),
    }
}

fn not_found() -> Response {
    Response::html(
        404,
        page(
            "Not found",
            "",
            "<div class=\"notice error\">Not found. <a href=\"/datasets\">Datasets</a> · <a href=\"/runs\">Runs</a></div>",
        ),
    )
}

fn esc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            other => out.push(other),
        }
    }
    out
}

/// Renders a UTC fallback timestamp that the browser replaces with the
/// viewer's local time (server-rendered HTML cannot know the client timezone).
fn time_tag(ms: u64) -> String {
    let utc = fmt_ms(ms);
    format!(
        "<time data-unix-ms=\"{ms}\" datetime=\"{utc} UTC\" title=\"{utc} UTC\">{utc} UTC</time>"
    )
}

const CLOCK_JS: &str = r#"<script>
function replayLocalizeTimes(root) {
  (root || document).querySelectorAll('time[data-unix-ms]').forEach(function (t) {
    var ms = Number(t.getAttribute('data-unix-ms'));
    if (!isNaN(ms)) {
      var d = new Date(ms);
      t.textContent = d.toLocaleString(undefined, {
        year: 'numeric', month: '2-digit', day: '2-digit',
        hour: '2-digit', minute: '2-digit', second: '2-digit'
      });
    }
  });
}
replayLocalizeTimes();
</script>"#;

fn page(title: &str, active: &str, body: &str) -> String {
    let nav = |href: &str, label: &str, key: &str| {
        if active == key {
            format!("<a class=\"active\" href=\"{href}\">{label}</a>")
        } else {
            format!("<a href=\"{href}\">{label}</a>")
        }
    };
    format!(
        "<!doctype html>\n<html lang=\"en\"><head>\n<meta charset=\"utf-8\">\n\
         <meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n\
         <meta name=\"apple-mobile-web-app-capable\" content=\"yes\">\n\
         <meta name=\"apple-mobile-web-app-title\" content=\"Replay\">\n\
         <meta name=\"apple-mobile-web-app-status-bar-style\" content=\"black-translucent\">\n\
         <meta name=\"theme-color\" content=\"#0b2545\">\n\
         <link rel=\"apple-touch-icon\" sizes=\"180x180\" href=\"/apple-touch-icon.png\">\n\
         <link rel=\"icon\" type=\"image/png\" href=\"/icon-192.png\">\n\
         <link rel=\"manifest\" href=\"/manifest.webmanifest\">\n\
         <title>{title} · replay-console</title>\n\
         <style>\n{style}\n</style></head>\n<body>\n\
         <header><div class=\"brand\"><img src=\"/icon-192.png\" alt=\"\"><span>replay-console</span></div>\
         <nav>{datasets}{runs}</nav></header>\n<main>{body}</main>\n\
         <footer>replay-feed · ryzen</footer>\n{clock_js}\n</body></html>",
        title = esc(title),
        clock_js = CLOCK_JS,
        style = CSS,
        datasets = nav("/datasets", "Datasets", "datasets"),
        runs = nav("/runs", "Runs", "runs"),
        body = body,
    )
}

const CSS: &str = r#"
:root{color-scheme:dark}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%}
body{margin:0;background:#08182b;color:#dbe7f3;font:15px/1.45 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
header{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:12px 20px;background:#0b2545;border-bottom:1px solid #1c3f63;position:sticky;top:0;z-index:2;flex-wrap:wrap}
.brand{display:flex;align-items:center;gap:10px;font-weight:700;letter-spacing:.02em}
.brand img{width:28px;height:28px;border-radius:7px}
nav{display:flex;gap:4px}
nav a{color:#9fc4e0;text-decoration:none;padding:6px 10px;border-radius:8px;font-weight:600}
nav a.active,nav a:hover{background:#12395f;color:#fff}
main{max-width:1180px;margin:0 auto;padding:22px 18px 48px}
h1{font-size:1.45rem;margin:0 0 14px;overflow-wrap:anywhere}
h2{font-size:1.05rem;margin:26px 0 10px;color:#9fc4e0;text-transform:uppercase;letter-spacing:.06em}
.dataset-group{margin:0 0 28px}
.dataset-group-head{display:flex;align-items:flex-start;justify-content:space-between;gap:10px;flex-wrap:wrap;margin:0 0 8px}
.dataset-title{min-width:0}
.dataset-title h2{margin:0;font-size:1.05rem;text-transform:none;letter-spacing:0;color:#fff;overflow-wrap:anywhere}
.dataset-title h2 a{text-decoration:none;color:#dbe7f3}
.dataset-title h2 a:hover{text-decoration:underline;color:#fff}
.dataset-path{font-size:.78rem;margin-top:2px}
.dataset-facts{display:flex;flex-wrap:wrap;gap:4px 10px;font-size:.8rem;color:#8fb3cf;margin-top:4px}
.dataset-facts .badge{background:#12395f;color:#bfe4ff}
.dataset-actions{display:flex;align-items:center;gap:8px;flex-wrap:wrap}
.dataset-actions .btn{margin-top:0;padding:5px 10px;font-size:.85rem;min-height:36px}
.symbols-details{margin:8px 0 14px}
.symbols-details summary{cursor:pointer;overflow-wrap:anywhere}
.symbols-list{margin:8px 0;line-height:1.6;max-height:40vh;overflow:auto;overflow-wrap:anywhere}
.group-count{font-size:.8rem;color:#7d9ab5}
a{color:#58c7f2}
table{width:100%;border-collapse:collapse;background:#0d2238;border:1px solid #1c3f63;border-radius:10px;overflow:hidden}
th,td{padding:9px 10px;text-align:left;border-bottom:1px solid #16324f;vertical-align:top}
th{background:#102a44;color:#9fc4e0;font-size:.8rem;text-transform:uppercase;letter-spacing:.05em}
tr:last-child td{border-bottom:none}
tr:hover td{background:#0f2943}
.mono{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:.85rem}
.muted{color:#7d9ab5;overflow-wrap:anywhere}
.wrap{overflow-x:auto;-webkit-overflow-scrolling:touch}
.wrap.scroll{overflow-x:auto;-webkit-overflow-scrolling:touch}
table.data-table{font-size:.9rem}
table.data-table td{padding:8px 10px}
table.data-table td:first-child{min-width:210px}
.runs-icon{display:inline-flex;align-items:center;gap:4px;padding:2px 9px;border-radius:999px;background:#12395f;color:#bfe4ff;text-decoration:none;font-weight:700;font-size:.82rem;white-space:nowrap}
.runs-icon:hover{background:#1b5d94;color:#fff}
tr.row-link{cursor:pointer}
tr.row-link td:first-child a{color:inherit;text-decoration:none}
tr.row-link:hover td:first-child a{color:#fff;text-decoration:underline}
.dataset-facts-dl{background:#0d2238;border:1px solid #1c3f63;border-radius:12px;padding:12px 16px;margin:0 0 12px}
.cards{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:12px;margin:14px 0}
.card{background:#0d2238;border:1px solid #1c3f63;border-radius:12px;padding:14px;min-width:0}
.card .k{font-size:.75rem;color:#8fb3cf;text-transform:uppercase;letter-spacing:.06em}
.card .v{font-size:1.35rem;font-weight:700;margin-top:5px;color:#fff;overflow-wrap:anywhere}
.card .s{font-size:.78rem;color:#8fb3cf;margin-top:4px}
.badge{display:inline-block;padding:2px 8px;border-radius:999px;font-size:.75rem;font-weight:700}
.complete{background:#0f5132;color:#a7f3c4}
.running,.starting{background:#1f4f7a;color:#bfe4ff}
.failed,.aborted{background:#6b1d24;color:#ffc9ce}
.notice{padding:12px 14px;border-radius:10px;margin:12px 0;background:#12395f;overflow-wrap:anywhere}
.notice.error{background:#5c1a20;color:#ffd7da}
form label{display:block;margin:12px 0 4px;color:#9fc4e0;font-weight:600}
input,select,button{font:inherit}
input[type=text],input[type=number],input[type=datetime-local],select{width:100%;max-width:460px;padding:9px 11px;border-radius:8px;border:1px solid #2a537d;background:#0b2035;color:#e8f1fb;min-height:44px}
button,.btn{display:inline-block;margin-top:16px;padding:9px 16px;border-radius:8px;border:none;background:#1e88c9;color:#fff;font-weight:700;cursor:pointer;text-decoration:none;min-height:44px;line-height:1.4}
button:hover,.btn:hover{background:#2a9adf}
button.btn-reset{margin-top:0;padding:6px 12px;min-height:36px;background:#12395f;color:#cfe6fa;font-size:.85rem}
button.btn-reset:hover{background:#1b5d94}
[hidden]{display:none !important}
.range-box{max-width:640px;margin:6px 0 4px;padding:12px 14px;border:1px solid #1c3f63;border-radius:10px;background:#0d2238}
.range-row{display:grid;grid-template-columns:52px 1fr 190px;gap:10px;align-items:center;margin:8px 0}
.range-name{color:#9fc4e0;font-weight:600;font-size:.9rem}
.range-row input[type=range]{width:100%;min-height:auto;padding:0;margin:0;accent-color:#4aa3ff;background:transparent;border:none;cursor:pointer}
.range-row input[type=range]:disabled{opacity:.45;cursor:default}
.time-part{display:flex;gap:6px;justify-content:flex-end;align-items:center}
.time-part input[type=time],.time-part select{width:auto;max-width:none;min-height:38px;padding:6px 8px;font-size:.9rem}
.time-part input[type=time]{width:108px}
.time-part .day-select{width:auto;max-width:96px}
.range-foot{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-top:8px;flex-wrap:wrap}
.range-foot .mono{color:#9fc4e0}
.range-row input:disabled,.range-row select:disabled{opacity:.55}
td .btn{margin-top:0;padding:5px 10px}
.sort-bar{display:flex;flex-wrap:wrap;align-items:center;gap:6px;margin:0 0 14px}
.sort-bar .sort-label{font-size:.75rem;color:#8fb3cf;text-transform:uppercase;letter-spacing:.06em;margin-right:2px}
.pill{display:inline-flex;align-items:center;gap:3px;padding:5px 11px;border-radius:999px;background:#0e2c4a;border:1px solid #1c3f63;color:#bfe4ff;text-decoration:none;font-size:.84rem;font-weight:600;white-space:nowrap}
.pill:hover{background:#16426c;color:#fff}
.pill.active{background:#1b5d94;border-color:#2a79b8;color:#fff}
details.run-launch{margin:16px 0}
details.run-launch > summary{list-style:none;display:inline-block;padding:9px 16px;border-radius:8px;background:#1e88c9;color:#fff;font-weight:700;cursor:pointer}
details.run-launch > summary::-webkit-details-marker{display:none}
details.run-launch > summary:hover{background:#2a9adf}
details.run-launch[open] > summary{background:#12395f;border:1px solid #1c3f63;margin-bottom:10px}
.run-launch-body{padding:2px 16px 18px;border:1px solid #1c3f63;border-radius:12px;background:#0d2238}
.inline-form{display:inline;margin:0}
button.btn-sm{margin-top:0;padding:4px 10px;min-height:32px;font-size:.8rem;background:#12395f;color:#cfe6fa;font-weight:600}
button.btn-sm:hover{background:#1b5d94}
.rerun-box{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin:14px 0 4px}
.rerun-box button{margin-top:0}
dl{display:grid;grid-template-columns:max-content 1fr;gap:6px 18px;margin:0}
dt{color:#8fb3cf}
dd{margin:0;word-break:break-word}
footer{text-align:center;color:#587a96;font-size:.78rem;padding:24px}
@media (max-width:700px){
  body{font-size:16px}
  header{padding:10px 12px;padding-top:calc(10px + env(safe-area-inset-top))}
  .brand img{width:26px;height:26px}
  nav{width:100%;display:grid;grid-template-columns:repeat(2,1fr);gap:6px}
  .inline-form{display:block;margin:6px 0 0}
  .inline-form button{width:auto;margin-top:0;padding:7px 12px;font-size:.85rem}
  nav a{margin:0;text-align:center;padding:11px 6px;font-size:.95rem;background:#0e2c4a}
  nav a.active{background:#1b5d94}
  main{padding:14px 12px calc(36px + env(safe-area-inset-bottom))}
  h1{font-size:1.25rem}
  .cards{grid-template-columns:repeat(2,minmax(0,1fr));gap:8px}
  .card{padding:11px}
  .card .v{font-size:1.1rem}
  form label{margin-top:16px}
  input[type=text],input[type=number],input[type=datetime-local],select{max-width:none;font-size:16px}
  .range-row{grid-template-columns:1fr;gap:4px}
  .range-row .range-name{font-size:.85rem}
  .time-part{justify-content:flex-start}
  .time-part input[type=time],.time-part select{font-size:16px;min-height:44px}
  .range-foot button.btn-reset{width:auto;margin-top:0}
  button{width:100%;margin-top:20px;padding:13px 16px;font-size:1.05rem}
  .wrap{overflow-x:visible}
  .wrap.scroll{overflow-x:auto;margin:0 -12px;padding:0 12px}
  table.data-table{font-size:.8rem}
  table.data-table th,table.data-table td{padding:7px 8px}
  table.data-table .col-date{display:none}
  table.data-table .col-speed,table.data-table .col-drift,table.data-table .col-dur{display:none}
  .sort-bar .sort-date{display:none}
  table.data-table .sym-preview{display:none}
  table.data-table th,table.data-table td{padding:7px 6px}
  table.data-table td:first-child{min-width:96px;max-width:130px}
  table.data-table td:first-child .mono{font-size:.7rem;overflow-wrap:anywhere;word-break:break-word}
  table.responsive{border:none;background:transparent}
  table.responsive thead{display:none}
  table.responsive,table.responsive tbody,table.responsive tr,table.responsive td{display:block;width:100%}
  table.responsive tr{background:#0d2238;border:1px solid #1c3f63;border-radius:12px;margin-bottom:12px;padding:6px 0}
  table.responsive tr:hover td{background:transparent}
  table.responsive td{border:none;padding:5px 12px;font-size:.95rem}
  table.responsive td::before{content:attr(data-label);display:block;font-size:.68rem;color:#8fb3cf;text-transform:uppercase;letter-spacing:.06em;margin-bottom:1px}
  table.responsive td:empty{display:none}
  table.responsive td[data-label=""]::before{display:none}
  table.responsive td[data-label=""]{padding-top:8px}
  table.responsive td[data-label=""] .btn{width:100%;text-align:center;margin:0 0 4px;padding:11px 12px}
  table.responsive td.mono{font-size:.82rem;overflow-wrap:anywhere;word-break:break-word}
  dl{grid-template-columns:1fr;gap:0}
  dt{margin-top:10px;font-size:.75rem;text-transform:uppercase;letter-spacing:.05em}
  dd{margin-bottom:4px}
  .cards + h2{margin-top:20px}
  p{overflow-wrap:anywhere}
}
"#;

// ---------------------------------------------------------------------------
// Datasets
// ---------------------------------------------------------------------------

fn walk_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = fs::read_dir(dir) else { return };
    let mut entries: Vec<_> = rd.filter_map(|e| e.ok()).collect();
    entries.sort_by_key(|e| e.path());
    for e in entries {
        let p = e.path();
        if let Ok(ft) = e.file_type() {
            if ft.is_dir() {
                walk_files(&p, out);
            } else if ft.is_file() {
                out.push(p);
            }
        }
    }
}

fn dataset_file_meta(path: &Path) -> (u64, u64) {
    let meta = fs::metadata(path).ok();
    let size = meta.as_ref().map(|m| m.len()).unwrap_or(0);
    let mtime = meta
        .as_ref()
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_secs())
        .unwrap_or(0);
    (size, mtime)
}

fn load_range_cache(runs_dir: &Path) -> HashMap<String, RangeCacheEntry> {
    fs::read_to_string(runs_dir.join(RANGE_CACHE_FILE))
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or_default()
}

fn save_range_cache(runs_dir: &Path, cache: &HashMap<String, RangeCacheEntry>) {
    let value = serde_json::to_value(cache).unwrap_or_else(|_| json!({}));
    if let Err(e) = write_json_atomic(runs_dir, RANGE_CACHE_FILE, &value) {
        eprintln!("saving range cache: {e}");
    }
}

fn cache_to_entries(
    cache: &HashMap<String, (u64, u64, DatasetInfo)>,
) -> HashMap<String, DatasetInfoCacheEntry> {
    cache
        .iter()
        .map(|(rel, (size, mtime, info))| {
            (
                rel.clone(),
                DatasetInfoCacheEntry {
                    size: *size,
                    mtime: *mtime,
                    info: info.clone(),
                },
            )
        })
        .collect()
}

fn cached_dataset_range(app: &Arc<App>, rel: &str, size: u64, mtime: u64) -> Option<(u64, u64)> {
    let cache = app.range_cache.lock().ok()?;
    let entry = cache.get(rel)?;
    if entry.size == size && entry.mtime == mtime {
        Some((entry.start_ns, entry.end_ns))
    } else {
        None
    }
}

fn dataset_info(app: &Arc<App>, path: &Path, rel: &str) -> DatasetInfo {
    let (size, mtime) = dataset_file_meta(path);
    let mut info = if let Ok(cache) = app.datasets_cache.lock() {
        cache
            .get(rel)
            .filter(|(s, m, _)| *s == size && *m == mtime)
            .map(|(_, _, info)| info.clone())
    } else {
        None
    }
    .unwrap_or_else(|| {
        let info = inspect_dataset(path, rel, size);
        if let Ok(mut cache) = app.datasets_cache.lock() {
            cache.insert(rel.to_string(), (size, mtime, info.clone()));
            save_dataset_info_cache(&app.cfg.runs_dir, &cache_to_entries(&cache));
        }
        info
    });
    if info.data_start_ns.is_none() {
        if let Some((start, end)) = cached_dataset_range(app, rel, size, mtime) {
            info.data_start_ns = Some(start);
            info.data_end_ns = Some(end);
        }
    }
    info
}

fn scan_ts_recv_range(path: &Path) -> Result<(u64, u64), String> {
    let mut walker = crate::walker::Walker::open(path)?;
    let mut first: Option<u64> = None;
    let mut last: Option<u64> = None;
    while let Some(rec) = walker.next_record()? {
        if first.is_none() {
            first = Some(rec.ts_recv_ns);
        }
        last = Some(rec.ts_recv_ns);
    }
    match (first, last) {
        (Some(s), Some(e)) => Ok((s, e)),
        _ => Err("file has no records".to_string()),
    }
}

/// Scan a large file's actual ts_recv span in the background (the DBN header
/// only records the original query range, which can be much wider than the
/// records actually present). Deferred while a replay run is live so the
/// scan cannot disturb run timing.
fn spawn_range_scan(app: &Arc<App>, path: &Path, rel: &str, size: u64, mtime: u64) {
    if app.live.lock().map(|g| g.is_some()).unwrap_or(false) {
        return;
    }
    {
        let Ok(mut scanning) = app.range_scanning.lock() else {
            return;
        };
        if !scanning.insert(rel.to_string()) {
            return;
        }
    }
    let app_bg = Arc::clone(app);
    let path_bg = path.to_path_buf();
    let rel_bg = rel.to_string();
    std::thread::spawn(move || {
        eprintln!("scanning actual ts_recv span for {rel_bg}…");
        match scan_ts_recv_range(&path_bg) {
            Ok((start_ns, end_ns)) => {
                eprintln!(
                    "range scan {rel_bg}: {} → {}",
                    fmt_utc_ns(start_ns),
                    fmt_utc_ns(end_ns)
                );
                if let Ok(mut cache) = app_bg.range_cache.lock() {
                    cache.insert(
                        rel_bg.clone(),
                        RangeCacheEntry {
                            size,
                            mtime,
                            start_ns,
                            end_ns,
                        },
                    );
                    save_range_cache(&app_bg.cfg.runs_dir, &cache);
                }
                if let Ok(mut dc) = app_bg.datasets_cache.lock() {
                    dc.remove(&rel_bg);
                }
            }
            Err(e) => eprintln!("range scan {rel_bg} failed: {e}"),
        }
        if let Ok(mut scanning) = app_bg.range_scanning.lock() {
            scanning.remove(&rel_bg);
        }
    });
}

fn inspect_dataset(path: &Path, rel: &str, size: u64) -> DatasetInfo {
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();
    let file_date = extract_date(&file_name);
    let mut info = DatasetInfo {
        rel: rel.to_string(),
        size,
        valid: false,
        error: None,
        dataset: String::new(),
        schema: String::new(),
        file_date,
        header_date: None,
        date_mismatch: false,
        symbols: Vec::new(),
        start_ns: 0,
        end_ns: None,
        data_start_ns: None,
        data_end_ns: None,
        records: None,
    };
    let open = File::open(path).and_then(|f| {
        DynDecoder::new_inferred(f, VersionUpgradePolicy::AsIs)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    });
    let mut decoder = match open {
        Ok(d) => d,
        Err(e) => {
            info.error = Some(format!("not a valid DBN file: {e}"));
            return info;
        }
    };
    {
        let md = decoder.metadata();
        info.dataset = md.dataset.clone();
        info.schema = md
            .schema
            .map(|s| s.as_str().to_string())
            .unwrap_or_else(|| "unknown".to_string());
        info.start_ns = md.start;
        info.end_ns = md.end.map(|v| v.get());
        info.header_date = Some(utc_date_from_ns(md.start));
        info.date_mismatch = info
            .file_date
            .as_deref()
            .zip(info.header_date.as_deref())
            .is_some_and(|(a, b)| a != b);
        let mut syms: Vec<String> = md.symbols.clone();
        for m in &md.mappings {
            if !syms.contains(&m.raw_symbol) {
                syms.push(m.raw_symbol.clone());
            }
        }
        for iv in &md.intervals {
            if !syms.contains(&iv.stype_in_symbol) {
                syms.push(iv.stype_in_symbol.clone());
            }
        }
        info.symbols = syms;
    }
    // Count records only for reasonably small files; a 7 GB file must not be
    // decoded on page load. Metadata gives the span for large files.
    if size <= 64 * 1024 * 1024 {
        let mut count: u64 = 0;
        let mut first_recv: Option<u64> = None;
        let mut last_recv: Option<u64> = None;
        loop {
            match decoder.decode_record::<MboMsg>() {
                Ok(Some(rec)) => {
                    count += 1;
                    if first_recv.is_none() {
                        first_recv = Some(rec.ts_recv);
                    }
                    last_recv = Some(rec.ts_recv);
                }
                Ok(None) => break,
                Err(e) => {
                    info.error = Some(format!("decode error after {count} records: {e}"));
                    return info;
                }
            }
        }
        info.records = Some(count);
        info.data_start_ns = first_recv;
        info.data_end_ns = last_recv;
    }
    info.valid = true;
    info
}

fn extract_date(name: &str) -> Option<String> {
    let b = name.as_bytes();
    for i in 0..b.len().saturating_sub(7) {
        let seg = &b[i..i + 8];
        if seg.iter().all(|c| c.is_ascii_digit()) {
            // require boundary so an arbitrary digit run is not taken
            let before_ok = i == 0 || !b[i - 1].is_ascii_digit();
            let after_ok = i + 8 == b.len() || !b[i + 8].is_ascii_digit();
            if before_ok && after_ok {
                return Some(name[i..i + 8].to_string());
            }
        }
    }
    None
}

fn list_datasets(app: &Arc<App>) -> Vec<DatasetInfo> {
    let mut files = Vec::new();
    walk_files(&app.cfg.datasets_root, &mut files);
    let mut out = Vec::new();
    for p in files {
        let Some(name) = p.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !(name.ends_with(".dbn.zst") || name.ends_with(".dbn")) {
            continue;
        }
        let Ok(rel) = p.strip_prefix(&app.cfg.datasets_root) else {
            continue;
        };
        let rel = rel.to_string_lossy().replace('\\', "/");
        let info = dataset_info(app, &p, &rel);
        // Hide files that are not real DBN streams (e.g. ASCII stub
        // placeholders left by an unpopulated download request): the UI
        // lists runnable datasets, not every file that happens to end in
        // .dbn.zst.
        if info.valid {
            out.push(info);
        }
    }
    out.sort_by(|a, b| a.rel.cmp(&b.rel));
    out
}

fn dataset_duration_ns(d: &DatasetInfo) -> Option<u64> {
    let span = match (d.data_start_ns, d.data_end_ns) {
        (Some(s), Some(e)) if e >= s => Some(e - s),
        _ => None,
    };
    span.or_else(|| match (d.start_ns, d.end_ns) {
        (s, Some(e)) if s > 0 && e >= s => Some(e - s),
        _ => None,
    })
}

fn dataset_date_key(d: &DatasetInfo) -> String {
    d.file_date
        .clone()
        .or_else(|| d.header_date.clone())
        .unwrap_or_default()
}

fn page_datasets(app: &Arc<App>, query: &BTreeMap<String, String>) -> Response {
    let sort = query.get("sort").map(String::as_str).unwrap_or("name");
    let sort = match sort {
        "date" | "size" | "duration" | "symbols" | "name" => sort,
        _ => "name",
    };
    let dir = match query.get("dir").map(String::as_str) {
        Some("desc") => "desc",
        Some("asc") => "asc",
        _ => {
            if sort == "name" {
                "asc"
            } else {
                "desc"
            }
        }
    };
    let mut datasets = list_datasets(app);
    let runs = list_runs(app);
    datasets.sort_by(|a, b| {
        let ord = match sort {
            "date" => dataset_date_key(a).cmp(&dataset_date_key(b)),
            "size" => a.size.cmp(&b.size),
            "duration" => dataset_duration_ns(a).cmp(&dataset_duration_ns(b)),
            "symbols" => a.symbols.len().cmp(&b.symbols.len()),
            _ => a.rel.cmp(&b.rel),
        };
        if dir == "desc" {
            ord.reverse()
        } else {
            ord
        }
    });
    // Same left-to-right order as the table columns.
    let sort_fields: [(&str, &str); 5] = [
        ("name", "Name"),
        ("date", "Date"),
        ("duration", "Duration"),
        ("symbols", "Symbols"),
        ("size", "Size"),
    ];
    let mut sort_bar =
        String::from("<div class=\"sort-bar\"><span class=\"sort-label\">Sort by</span>");
    for (key, label) in sort_fields {
        let active = sort == key;
        let next_dir = if active && dir == "desc" {
            "asc"
        } else if active {
            "desc"
        } else if key == "name" {
            "asc"
        } else {
            "desc"
        };
        let arrow = if active {
            if dir == "desc" {
                " ↓"
            } else {
                " ↑"
            }
        } else {
            ""
        };
        sort_bar.push_str(&format!(
            "<a class=\"pill{} sort-{key}\" href=\"/datasets?sort={key}&dir={next_dir}\">{label}{arrow}</a>",
            if active { " active" } else { "" }
        ));
    }
    sort_bar.push_str("</div>");

    let mut rows = String::new();
    for d in &datasets {
        let href = dataset_href(&d.rel);
        let ds_runs: Vec<&RunRow> = runs
            .iter()
            .filter(|r| {
                r.params_file
                    .as_deref()
                    .map(|f| rel_from_params_file(f) == d.rel)
                    .unwrap_or(false)
            })
            .collect();
        let runs_cell = if ds_runs.is_empty() {
            "<span class=\"muted\" title=\"never run\">—</span>".to_string()
        } else {
            let last = ds_runs.first().map(|r| r.status.as_str()).unwrap_or("");
            format!(
                "<a class=\"runs-icon\" href=\"{href}#runs\" title=\"Open {n} run(s) of this dataset (last: {last})\" aria-label=\"Open {n} run(s)\">▶ <span class=\"runs-n\">{n}</span></a>",
                n = ds_runs.len(),
                last = esc(last),
            )
        };
        let dataset_cell = format!(
            "<a href=\"{href}\"><strong>{}</strong></a><div class=\"muted mono\">{}</div>{}",
            esc(&d.dataset),
            esc(&d.rel),
            if d.date_mismatch {
                " <span class=\"badge failed\">date mismatch</span>"
            } else {
                ""
            }
        );
        let date_cell = match (&d.file_date, &d.header_date) {
            (Some(f), Some(h)) if f != h => {
                format!(
                    "{} <span class=\"muted\">(header {})</span>",
                    esc(f),
                    esc(h)
                )
            }
            (Some(f), _) => esc(f),
            (None, Some(h)) => esc(h),
            _ => "—".to_string(),
        };
        let symbols_cell = if d.symbols.is_empty() {
            "—".to_string()
        } else {
            let few: Vec<String> = d.symbols.iter().take(3).cloned().collect();
            format!(
                "<strong>{}</strong> <span class=\"muted sym-preview\">{}</span>",
                d.symbols.len(),
                esc(&few.join(", "))
            )
        };
        let duration_cell = dataset_duration_ns(d)
            .map(fmt_duration_words)
            .unwrap_or_else(|| "—".to_string());
        rows.push_str(&format!(
            "<tr><td>{dataset_cell}</td><td class=\"col-date\">{date_cell}</td>\
             <td class=\"mono\">{duration_cell}</td>\
             <td>{symbols_cell}</td><td class=\"mono\">{size}</td><td>{runs_cell}</td></tr>",
            size = human_size(d.size),
        ));
    }
    if datasets.is_empty() {
        rows = format!(
            "<tr><td colspan=\"6\" class=\"muted\">No .dbn.zst files under {}</td></tr>",
            esc(&app.cfg.datasets_root.display().to_string())
        );
    }
    let body = format!(
        "<h1>Datasets</h1><p class=\"muted\">Pick a dataset to see its details, past runs and start a replay. \
         {} file(s) under <span class=\"mono\">{}</span>.</p>\
         {sort_bar}\
         <div class=\"wrap scroll\"><table class=\"data-table\"><thead><tr><th>Dataset</th><th class=\"col-date\">Date</th><th>Duration</th>\
         <th>Symbols</th><th>Size</th><th>Runs</th></tr></thead>\
         <tbody>{rows}</tbody></table></div>",
        datasets.len(),
        esc(&app.cfg.datasets_root.display().to_string()),
    );
    Response::html(200, page("Datasets", "datasets", &body))
}

fn page_dataset_detail(app: &Arc<App>, rel: &str, query: &BTreeMap<String, String>) -> Response {
    let datasets = list_datasets(app);
    let Some(d) = datasets.iter().find(|d| d.rel == rel) else {
        return not_found();
    };
    let all_runs = list_runs(app);
    let runs: Vec<&RunRow> = all_runs
        .iter()
        .filter(|r| {
            r.params_file
                .as_deref()
                .map(|f| rel_from_params_file(f) == d.rel)
                .unwrap_or(false)
        })
        .collect();
    let open_form = query.get("run").is_some();
    let date_val = d
        .file_date
        .as_deref()
        .or(d.header_date.as_deref())
        .unwrap_or("—");
    let records_val = d
        .records
        .map(|n| n.to_string())
        .unwrap_or_else(|| "?".to_string());
    let duration_val = dataset_duration_ns(d)
        .map(fmt_duration_words)
        .unwrap_or_else(|| "—".to_string());
    let duration_sub = match (d.data_start_ns, d.data_end_ns) {
        (Some(s), Some(e)) => format!("{} → {}", fmt_utc_ns(s), fmt_utc_ns(e)),
        _ => String::new(),
    };
    let symbols_val = if d.symbols.is_empty() {
        "—".to_string()
    } else {
        format!("{} symbols", d.symbols.len())
    };
    let symbols_detail = if d.symbols.is_empty() {
        String::new()
    } else if d.symbols.len() <= 12 {
        format!(
            "<p class=\"muted mono symbols-list\">{}</p>",
            esc(&d.symbols.join(", "))
        )
    } else {
        // Large universes (e.g. MEMX) have thousands of symbols; collapse them
        // so the run history stays reachable without scrolling through them.
        let preview = d
            .symbols
            .iter()
            .take(8)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "<details class=\"symbols-details\"><summary class=\"muted\">Symbols: <span class=\"mono\">{preview}</span> … <strong>{} symbols</strong> (show all)</summary><p class=\"muted mono symbols-list\">{}</p></details>",
            d.symbols.len(),
            esc(&d.symbols.join(", "))
        )
    };
    let mut facts = String::new();
    let mut push = |k: &str, v: String| {
        facts.push_str(&format!("<dt>{}</dt><dd>{}</dd>", esc(k), v));
    };
    push(
        "Schema",
        esc(&if d.schema.is_empty() {
            "unknown".to_string()
        } else {
            d.schema.clone()
        }),
    );
    push("Date", esc(date_val));
    if let (Some(f), Some(h)) = (&d.file_date, &d.header_date) {
        if f != h {
            push("Header date", esc(h));
        }
    }
    push("Duration", esc(&duration_val));
    if !duration_sub.is_empty() {
        push("Data span (UTC)", esc(&duration_sub));
    }
    if d.records.is_some() {
        push("Records", esc(&records_val));
    } else {
        push(
            "Records",
            "<span class=\"muted\">large file — count not decoded</span>".to_string(),
        );
    }
    push("Size", esc(&human_size(d.size)));
    push("Symbols", esc(&symbols_val));
    push(
        "ts_event span (UTC)",
        esc(&format!(
            "{} → {}",
            fmt_utc_ns(d.start_ns),
            d.end_ns.map(fmt_utc_ns).unwrap_or_else(|| "?".to_string())
        )),
    );
    let facts = format!("<dl class=\"dataset-facts-dl\">{facts}</dl>");
    let run_form = render_run_form(app, d, open_form);
    let runs_section = if runs.is_empty() {
        "<p class=\"muted\">No runs of this dataset yet — start one above.</p>".to_string()
    } else {
        format!(
            "<div class=\"wrap scroll\"><table class=\"data-table\">{RUN_TABLE_HEAD}<tbody>{}</tbody></table></div>",
            render_run_rows(&runs)
        )
    };
    let body = format!(
        "<p class=\"muted\"><a href=\"/datasets\">← All datasets</a></p>\
         <h1>{dataset}</h1>\
         <p class=\"muted mono\">{path}</p>\
         {facts}{symbols_detail}\
         {run_form}\
         <h2 id=\"runs\">Runs of this dataset ({n})</h2>\
         {runs_section}",
        dataset = esc(&d.dataset),
        path = esc(&d.rel),
        facts = facts,
        symbols_detail = symbols_detail,
        run_form = run_form,
        n = runs.len(),
        runs_section = runs_section,
    );
    Response::html(200, page(&d.dataset, "datasets", &body))
}

fn human_size(n: u64) -> String {
    if n < 1024 {
        format!("{n} B")
    } else if n < 1024 * 1024 {
        format!("{:.1} KiB", n as f64 / 1024.0)
    } else if n < 1024 * 1024 * 1024 {
        format!("{:.1} MiB", n as f64 / 1024.0 / 1024.0)
    } else {
        format!("{:.2} GiB", n as f64 / 1024.0 / 1024.0 / 1024.0)
    }
}

// ---------------------------------------------------------------------------
// New run form + start
// ---------------------------------------------------------------------------

/// The "start a replay" form for one dataset, embedded in that dataset's page.
/// `open` expands it immediately (used by the old ?run=1 / /new links).
fn render_run_form(app: &Arc<App>, d: &DatasetInfo, open: bool) -> String {
    if d.data_start_ns.is_none() {
        let p = app.cfg.datasets_root.join(&d.rel);
        let (size, mtime) = dataset_file_meta(&p);
        spawn_range_scan(app, &p, &d.rel, size, mtime);
    }
    let (start_attr, end_attr) = match (d.data_start_ns, d.data_end_ns) {
        (Some(s), Some(e)) => ((s / 1_000_000).to_string(), (e / 1_000_000).to_string()),
        _ => (String::new(), String::new()),
    };
    let span_hint = match (d.data_start_ns, d.data_end_ns) {
        (Some(s), Some(e)) => format!("Data span (UTC): {} → {}", fmt_utc_ns(s), fmt_utc_ns(e)),
        _ => format!(
            "Determining the actual data span in the background — reload in a few seconds to set time bounds. \
             (DBN header span: {} → {})",
            fmt_utc_ns(d.start_ns),
            d.end_ns.map(fmt_utc_ns).unwrap_or_else(|| "?".to_string())
        ),
    };
    let live = app.live.lock().ok().and_then(|g| g.clone());
    let notice = match live {
        Some(id) => format!(
            "<div class=\"notice\">A run is live: <a href=\"/runs/{0}\">{0}</a>. One run at a time.</div>",
            esc(&id)
        ),
        None => String::new(),
    };
    format!(
        "{notice}<details class=\"run-launch\" id=\"run-form\"{open}>\
         <summary>▶ Start a replay run of this dataset</summary>\
         <div class=\"run-launch-body\">\
         <form method=\"post\" action=\"/runs\">\
         <input type=\"hidden\" id=\"file\" name=\"file\" value=\"{rel}\" data-start-ms=\"{start_attr}\" data-end-ms=\"{end_attr}\">\
         <label for=\"speed\">Speed</label>\
         <select id=\"speed\" name=\"speed\">\
         <option value=\"1\">1× (realtime)</option>\
         <option value=\"10\">10×</option>\
         <option value=\"100\">100×</option>\
         <option value=\"1000\">1000×</option>\
         <option value=\"inf\">unpaced (∞, max throughput)</option>\
         </select>\
         <label for=\"timestamp\">Pacing timestamp</label>\
         <select id=\"timestamp\" name=\"timestamp\"><option value=\"ts_recv\">ts_recv (default)</option><option value=\"ts_event\">ts_event</option></select>\
         <label>Time window (optional, your local time)</label>\
         <div class=\"range-box\" id=\"range-box\">\
         <div class=\"range-row\">\
         <span class=\"range-name\">Start</span>\
         <input type=\"range\" id=\"start_slider\" min=\"0\" max=\"0\" step=\"1\" value=\"0\" disabled aria-label=\"Start time slider\">\
         <div class=\"time-part\">\
         <select id=\"start_date_local\" class=\"day-select\" hidden disabled aria-label=\"Start date\"></select>\
         <input type=\"time\" id=\"start_time_local\" step=\"1\" disabled aria-label=\"Start time\">\
         </div>\
         </div>\
         <div class=\"range-row\">\
         <span class=\"range-name\">End</span>\
         <input type=\"range\" id=\"end_slider\" min=\"0\" max=\"0\" step=\"1\" value=\"0\" disabled aria-label=\"End time slider\">\
         <div class=\"time-part\">\
         <select id=\"end_date_local\" class=\"day-select\" hidden disabled aria-label=\"End date\"></select>\
         <input type=\"time\" id=\"end_time_local\" step=\"1\" disabled aria-label=\"End time\">\
         </div>\
         </div>\
         <div class=\"range-foot\">\
         <span class=\"mono\" id=\"range-selected\">—</span>\
         <button type=\"button\" class=\"btn-reset\" id=\"range_reset\" disabled>Full file</button>\
         </div>\
         </div>\
         <input type=\"hidden\" id=\"start_time\" name=\"start_time\">\
         <input type=\"hidden\" id=\"end_time\" name=\"end_time\">\
         <p class=\"muted\" id=\"range-hint\">{span_hint}</p>\
         <p class=\"muted\">Drag the sliders or type an exact local time to narrow the window; \
         \"Full file\" resets to the whole data span. The window filters on ts_recv, end inclusive. \
         Your browser converts local times to UTC on submit (JavaScript required).</p>\
         <button type=\"submit\">Start replay</button>\
         </form>{new_run_js}</div></details>",
        open = if open { " open" } else { "" },
        rel = esc(&d.rel),
        start_attr = start_attr,
        end_attr = end_attr,
        notice = notice,
        span_hint = esc(&span_hint),
        new_run_js = NEW_RUN_JS,
    )
}

const NEW_RUN_JS: &str = r#"<script>
(function () {
  var file = document.getElementById('file');
  var hint = document.getElementById('range-hint');
  var sliderS = document.getElementById('start_slider');
  var sliderE = document.getElementById('end_slider');
  var timeS = document.getElementById('start_time_local');
  var timeE = document.getElementById('end_time_local');
  var dateS = document.getElementById('start_date_local');
  var dateE = document.getElementById('end_date_local');
  var resetBtn = document.getElementById('range_reset');
  var selLabel = document.getElementById('range-selected');
  var hiddenS = document.getElementById('start_time');
  var hiddenE = document.getElementById('end_time');
  var range = null;
  var cur = { s: 0, e: 0 };
  var multiDay = false;

  function pad(n) { return String(n).padStart(2, '0'); }
  function local(ms) {
    return new Date(ms).toLocaleString(undefined, {
      year: 'numeric', month: '2-digit', day: '2-digit',
      hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false
    });
  }
  function utc(ms) {
    return new Date(ms).toISOString().replace(/\.\d{3}Z$/, 'Z');
  }
  function dayKey(ms) {
    var d = new Date(ms);
    return d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate());
  }
  function dayLabel(ms) {
    return new Date(ms).toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
  }
  function timeStr(ms) {
    var d = new Date(ms);
    return pad(d.getHours()) + ':' + pad(d.getMinutes()) + ':' + pad(d.getSeconds());
  }
  function clamp(v, lo, hi) { return Math.min(hi, Math.max(lo, v)); }
  function dur(ms) {
    var t = Math.max(0, Math.round(ms / 1000));
    var h = Math.floor(t / 3600), m = Math.floor((t % 3600) / 60), s = t % 60;
    if (h > 0) return h + 'h ' + pad(m) + 'm ' + pad(s) + 's';
    if (m > 0) return m + 'm ' + pad(s) + 's';
    return s + 's';
  }
  function parseDay(key) {
    var p = key.split('-');
    return { y: Number(p[0]), m: Number(p[1]), d: Number(p[2]) };
  }
  function fillDays(sel) {
    sel.innerHTML = '';
    var d = new Date(range.s0);
    d.setHours(0, 0, 0, 0);
    var endKey = dayKey(range.e0);
    var guard = 0;
    while (dayKey(d.getTime()) <= endKey && guard++ < 731) {
      var o = document.createElement('option');
      o.value = dayKey(d.getTime());
      o.textContent = dayLabel(d.getTime());
      sel.appendChild(o);
      d.setDate(d.getDate() + 1);
    }
  }
  function readTime(k) {
    var tEl = k === 'start' ? timeS : timeE;
    var dEl = k === 'start' ? dateS : dateE;
    var t = tEl.value;
    if (!t) return null;
    var p = t.split(':');
    if (p.length < 2) return null;
    var dayKeyStr = multiDay ? dEl.value : dayKey(range.s0);
    if (!dayKeyStr) return null;
    var day = parseDay(dayKeyStr);
    var hh = Number(p[0]), mm = Number(p[1]), ss = p.length > 2 ? Number(p[2]) : 0;
    if (isNaN(hh) || isNaN(mm) || isNaN(ss)) return null;
    var ms = new Date(day.y, day.m - 1, day.d, hh, mm, ss, 0).getTime();
    if (isNaN(ms)) return null;
    return Math.round(ms / 1000) * 1000;
  }
  function render() {
    if (!range) return;
    sliderS.value = String(Math.round((cur.s - range.s0) / 1000));
    sliderE.value = String(Math.round((cur.e - range.s0) / 1000));
    timeS.value = timeStr(cur.s);
    timeE.value = timeStr(cur.e);
    if (multiDay) {
      dateS.value = dayKey(cur.s);
      dateE.value = dayKey(cur.e);
    }
    hiddenS.value = utc(cur.s);
    hiddenE.value = utc(cur.e);
    selLabel.textContent = 'Window: ' + dur(cur.e - cur.s) + ' of ' + dur(range.e0 - range.s0);
  }
  function setStart(ms) {
    if (!range) return;
    cur.s = clamp(Math.round(ms / 1000) * 1000, range.s0, range.e0);
    if (cur.e < cur.s) cur.e = cur.s;
    render();
  }
  function setEnd(ms) {
    if (!range) return;
    cur.e = clamp(Math.round(ms / 1000) * 1000, range.s0, range.e0);
    if (cur.s > cur.e) cur.s = cur.e;
    render();
  }
  function disableAll() {
    [sliderS, sliderE, timeS, timeE, dateS, dateE, resetBtn].forEach(function (el) { el.disabled = true; });
    [timeS, timeE].forEach(function (el) { el.value = ''; });
    hiddenS.value = '';
    hiddenE.value = '';
    selLabel.textContent = '\u2014';
    dateS.hidden = true;
    dateE.hidden = true;
  }
  function showRange() {
    if (!file || !hint) return;
    var rawS = '', rawE = '';
    if (file.options && file.options.length) {
      var opt = file.options[file.selectedIndex];
      if (!opt) return;
      rawS = opt.getAttribute('data-start-ms') || '';
      rawE = opt.getAttribute('data-end-ms') || '';
    } else {
      rawS = file.getAttribute('data-start-ms') || '';
      rawE = file.getAttribute('data-end-ms') || '';
    }
    var sMs = Number(rawS), eMs = Number(rawE);
    var known = rawS !== '' && rawE !== '' && sMs > 0 && eMs >= sMs;
    if (!known) {
      range = null;
      disableAll();
      hint.textContent = 'Determining the actual data span in the background \u2014 reload in a few seconds to set time bounds.';
      return;
    }
    var s0 = Math.floor(sMs / 1000) * 1000;
    var e0 = Math.ceil(eMs / 1000) * 1000;
    if (e0 <= s0) e0 = s0 + 1000;
    range = { s0: s0, e0: e0 };
    var steps = Math.round((e0 - s0) / 1000);
    [sliderS, sliderE].forEach(function (sl) { sl.min = '0'; sl.max = String(steps); sl.step = '1'; });
    multiDay = dayKey(s0) !== dayKey(e0);
    [dateS, dateE].forEach(function (sel) { sel.hidden = !multiDay; });
    if (multiDay) { fillDays(dateS); fillDays(dateE); }
    [sliderS, sliderE, timeS, timeE, resetBtn].forEach(function (el) { el.disabled = false; });
    if (multiDay) { dateS.disabled = false; dateE.disabled = false; }
    cur.s = s0;
    cur.e = e0;
    render();
    hint.textContent = 'Data span: ' + local(sMs) + ' \u2192 ' + local(eMs) +
      ' (' + dur(eMs - sMs) + '; UTC ' + utc(sMs) + ' \u2192 ' + utc(eMs) + ')';
  }
  if (file) { file.addEventListener('change', showRange); showRange(); }

  sliderS.addEventListener('input', function () {
    if (!range) return;
    setStart(range.s0 + Number(sliderS.value) * 1000);
  });
  sliderE.addEventListener('input', function () {
    if (!range) return;
    setEnd(range.s0 + Number(sliderE.value) * 1000);
  });
  timeS.addEventListener('change', function () {
    if (!range) return;
    var ms = readTime('start');
    if (ms === null) { render(); } else { setStart(ms); }
  });
  timeE.addEventListener('change', function () {
    if (!range) return;
    var ms = readTime('end');
    if (ms === null) { render(); } else { setEnd(ms); }
  });
  dateS.addEventListener('change', function () {
    if (!range) return;
    var ms = readTime('start');
    if (ms === null) { render(); } else { setStart(ms); }
  });
  dateE.addEventListener('change', function () {
    if (!range) return;
    var ms = readTime('end');
    if (ms === null) { render(); } else { setEnd(ms); }
  });
  resetBtn.addEventListener('click', function () {
    if (!range) return;
    cur.s = range.s0;
    cur.e = range.e0;
    render();
  });
  var form = (file && file.form) || document.querySelector('form');
  if (form) {
    form.addEventListener('submit', function () {
      if (!range) { hiddenS.value = ''; hiddenE.value = ''; return; }
      var ms = readTime('start');
      if (ms !== null) cur.s = clamp(Math.round(ms / 1000) * 1000, range.s0, range.e0);
      ms = readTime('end');
      if (ms !== null) cur.e = clamp(Math.round(ms / 1000) * 1000, range.s0, range.e0);
      if (cur.s > cur.e) cur.s = cur.e;
      render();
    });
  }
})();
</script>"#;

fn is_safe_run_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
        && !s.contains("..")
}

fn is_artifact_name(s: &str) -> bool {
    matches!(
        s,
        RUN_JSON | METRICS_JSONL | PRODUCER_JSONL | CONSUMER_JSONL
    )
}

fn slugify(s: &str) -> String {
    let mut out = String::new();
    let mut prev_dash = false;
    for c in s.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
            prev_dash = false;
        } else if !prev_dash && !out.is_empty() {
            out.push('-');
            prev_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.is_empty() {
        "dataset".to_string()
    } else {
        out
    }
}

fn sanitize_speed(raw: &str) -> Result<(String, String), String> {
    let s = raw.trim();
    if s.is_empty() || s == "1" {
        return Ok(("1".to_string(), "1x".to_string()));
    }
    if s == "inf" || s == "unpaced" || s == "∞" {
        return Ok(("inf".to_string(), "inf".to_string()));
    }
    let v: f64 = s.parse().map_err(|_| "speed must be a number or inf")?;
    if !v.is_finite() || v <= 0.0 || v > 1_000_000.0 {
        return Err("speed must be > 0 and <= 1000000, or inf".to_string());
    }
    let label = if (v - v.round()).abs() < 1e-9 {
        format!("{}x", v.round() as u64)
    } else {
        format!("{}x", s)
    };
    Ok((s.to_string(), label))
}

fn start_run(app: &Arc<App>, form: &BTreeMap<String, String>) -> Result<String, String> {
    let rel_raw = form
        .get("file")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or("no dataset file selected")?;
    if rel_raw.contains("..") || rel_raw.starts_with('/') {
        return Err("invalid dataset path".to_string());
    }
    let datas_root_canon = fs::canonicalize(&app.cfg.datasets_root)
        .map_err(|e| format!("datasets root {}: {e}", app.cfg.datasets_root.display()))?;
    let abs = fs::canonicalize(app.cfg.datasets_root.join(rel_raw))
        .map_err(|e| format!("dataset file {rel_raw}: {e}"))?;
    if !abs.starts_with(&datas_root_canon) {
        return Err("dataset path is outside the datasets root".to_string());
    }
    let fname = abs
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_string();
    if !(fname.ends_with(".dbn.zst") || fname.ends_with(".dbn")) {
        return Err("selected file is not a .dbn.zst file".to_string());
    }
    let rel = abs
        .strip_prefix(&datas_root_canon)
        .map_err(|_| "dataset path is outside the datasets root".to_string())?
        .to_string_lossy()
        .replace('\\', "/");

    let (speed_arg, speed_label) =
        sanitize_speed(form.get("speed").map(String::as_str).unwrap_or("1"))?;
    let timestamp = form
        .get("timestamp")
        .map(String::as_str)
        .unwrap_or("ts_recv");
    if timestamp != "ts_event" && timestamp != "ts_recv" {
        return Err("timestamp must be ts_event or ts_recv".to_string());
    }
    let parse_opt_time = |key: &str| -> Result<Option<(String, u64)>, String> {
        match form.get(key).map(|s| s.trim()).filter(|s| !s.is_empty()) {
            None => Ok(None),
            Some(s) => crate::timeparse::parse_utc_ns(s)
                .map(|ns| Some((s.to_string(), ns)))
                .map_err(|e| format!("{key}: {e}")),
        }
    };
    let start_time = parse_opt_time("start_time")?;
    let end_time = parse_opt_time("end_time")?;
    if let (Some((_, sn)), Some((_, en))) = (&start_time, &end_time) {
        if *sn > *en {
            return Err("start_time must be <= end_time".to_string());
        }
    }
    // Constrain any requested time window to the file's actual measured
    // ts_recv data range (the DBN header span is only the query window and can
    // be much wider than the records that are really present).
    if start_time.is_some() || end_time.is_some() {
        let info = dataset_info(app, &abs, &rel);
        let (Some(data_start), Some(data_end)) = (info.data_start_ns, info.data_end_ns) else {
            let (size, mtime) = dataset_file_meta(&abs);
            spawn_range_scan(app, &abs, &rel, size, mtime);
            return Err(
                "the file's actual data range is still being determined — reload the form in a few seconds"
                    .to_string(),
            );
        };
        let floor_start = floor_second(data_start);
        let ceil_end = ceil_second(data_end);
        if let Some((_, sn)) = &start_time {
            if *sn < floor_start || *sn > data_end {
                return Err(format!(
                    "start_time must be within the file's data range ({} → {})",
                    fmt_utc_ns(floor_start),
                    fmt_utc_ns(ceil_end)
                ));
            }
        }
        if let Some((_, en)) = &end_time {
            if *en < data_start || *en > ceil_end {
                return Err(format!(
                    "end_time must be within the file's data range ({} → {})",
                    fmt_utc_ns(floor_start),
                    fmt_utc_ns(ceil_end)
                ));
            }
        }
    }

    // One run at a time: in-memory live lock plus any run.json still running.
    let mut live_guard = app.live.lock().map_err(|_| "lock poisoned")?;
    if let Some(id) = live_guard.clone() {
        return Err(format!("a run is live ({id}) — wait or stop it"));
    }
    for r in list_runs(app) {
        if r.status == "running" || r.status == "starting" {
            return Err(format!("a run is live ({}) — wait or stop it", r.id));
        }
    }

    let ts = utc_stamp_now();
    let slug = slugify(fname.trim_end_matches(".dbn.zst").trim_end_matches(".dbn"));
    let mut run_id = format!("{ts}-{slug}-{speed_label}");
    let mut run_dir = app.cfg.runs_dir.join(&run_id);
    let mut n = 2;
    while run_dir.exists() {
        run_id = format!("{ts}-{slug}-{speed_label}-{n}");
        run_dir = app.cfg.runs_dir.join(&run_id);
        n += 1;
    }
    if !is_safe_run_id(&run_id) {
        return Err("could not derive a safe run id".to_string());
    }
    fs::create_dir_all(&run_dir)
        .map_err(|e| format!("creating run dir {}: {e}", run_dir.display()))?;
    *live_guard = Some(run_id.clone());

    let outcome = (|| -> Result<(), String> {
        let docker = Docker::new(app.cfg.docker_socket.clone());
        let image_id = docker.image_id(&app.cfg.image).ok_or_else(|| {
            format!(
                "image {} is not present locally on the Docker daemon",
                app.cfg.image
            )
        })?;
        let aeron_dir = format!("/dev/shm/aeron-replay-feed-{run_id}");
        let container_file = format!("/datasets/{rel}");
        let host_run_dir = app.cfg.host_runs.join(&run_id);
        let run_bind = format!("{}:/runs", host_run_dir.display());
        let ds_bind = format!("{}:/datasets:ro", app.cfg.host_datasets.display());

        let mut producer_cmd = vec![
            "producer".to_string(),
            "--file".to_string(),
            container_file,
            "--run-dir".to_string(),
            "/runs".to_string(),
            "--aeron-dir".to_string(),
            aeron_dir.clone(),
            "--speed".to_string(),
            speed_arg.clone(),
            "--timestamp".to_string(),
            timestamp.to_string(),
            "--timer-slack-ns".to_string(),
            "1000".to_string(),
            "--image-digest".to_string(),
            image_id.clone(),
            "--consumer-cpuset".to_string(),
            "9".to_string(),
        ];
        if let Some((t, _)) = &start_time {
            producer_cmd.push("--start-time".to_string());
            producer_cmd.push(t.clone());
        }
        if let Some((t, _)) = &end_time {
            producer_cmd.push("--end-time".to_string());
            producer_cmd.push(t.clone());
        }
        let consumer_cmd = vec![
            "consumer".to_string(),
            "--run-dir".to_string(),
            "/runs".to_string(),
            "--aeron-dir".to_string(),
            aeron_dir.clone(),
            "--idle-timeout-ms".to_string(),
            "1000".to_string(),
        ];

        let consumer_name = format!("replay-feed-run-{run_id}-consumer");
        let producer_name = format!("replay-feed-run-{run_id}-producer");
        let consumer_binds = vec![run_bind.clone()];
        let producer_binds = vec![run_bind.clone(), ds_bind.clone()];

        let consumer_id = docker
            .create_container(
                &consumer_name,
                &app.cfg.image,
                &consumer_cmd,
                "9",
                &consumer_binds,
                &run_id,
                "consumer",
            )
            .map_err(|e| format!("creating consumer container: {e}"))?;
        if let Err(e) = docker.start_container(&consumer_id) {
            let _ = docker.remove_container(&consumer_id);
            return Err(format!("starting consumer container: {e}"));
        }
        std::thread::sleep(Duration::from_millis(600));
        let producer_id = match docker.create_container(
            &producer_name,
            &app.cfg.image,
            &producer_cmd,
            "5",
            &producer_binds,
            &run_id,
            "producer",
        ) {
            Ok(id) => id,
            Err(e) => {
                let _ = docker.remove_container(&consumer_id);
                return Err(format!("creating producer container: {e}"));
            }
        };
        if let Err(e) = docker.start_container(&producer_id) {
            let _ = docker.remove_container(&producer_id);
            let _ = docker.remove_container(&consumer_id);
            return Err(format!("starting producer container: {e}"));
        }

        eprintln!("started run {run_id}: consumer {consumer_id}, producer {producer_id}");

        // Watchdog: wait for the containers to exit, make sure run.json is
        // terminal (a killed producer must not leave the lock stuck), then
        // remove both containers (the Docker-API equivalent of --rm).
        let app_w = Arc::clone(app);
        let run_id_w = run_id.clone();
        let run_dir_w = run_dir.clone();
        std::thread::spawn(move || {
            let docker = Docker::new(app_w.cfg.docker_socket.clone());
            let mut producer_exit_code: Option<i64> = None;
            let mut consumer_dead_since: Option<std::time::Instant> = None;
            let mut producer_dead_since: Option<std::time::Instant> = None;
            let deadline = std::time::Instant::now() + Duration::from_secs(12 * 3600);
            loop {
                let p_running = docker.container_running(&producer_id).unwrap_or(false);
                let c_running = docker.container_running(&consumer_id).unwrap_or(false);
                if !p_running && producer_dead_since.is_none() {
                    producer_dead_since = Some(std::time::Instant::now());
                    producer_exit_code = docker.container_exit_code(&producer_id);
                }
                if !c_running && consumer_dead_since.is_none() {
                    consumer_dead_since = Some(std::time::Instant::now());
                }
                let p_gone_grace = producer_dead_since
                    .map(|t| t.elapsed() > Duration::from_secs(15))
                    .unwrap_or(false);
                let c_gone_grace = consumer_dead_since
                    .map(|t| t.elapsed() > Duration::from_secs(15))
                    .unwrap_or(false);
                if !p_running && !c_running {
                    break;
                }
                if !p_running && c_gone_grace {
                    break;
                }
                if !c_running && p_gone_grace {
                    break;
                }
                if std::time::Instant::now() > deadline {
                    break;
                }
                std::thread::sleep(Duration::from_millis(500));
            }

            // Finalise a run.json that is still running/missing after the
            // containers are gone.
            let status = crate::artifacts::read_run_status(&run_dir_w);
            if status.is_none() || status.as_deref() == Some("running") {
                let mut doc = read_run_json(&run_dir_w).unwrap_or_else(|| json!({}));
                doc["status"] = json!("failed");
                doc["ended_unix_ms"] = json!(now_ms());
                let code = producer_exit_code
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "unknown".to_string());
                doc["error"] = json!(format!(
                    "producer container exited without finalising run.json (exit code {code})"
                ));
                let _ = crate::artifacts::write_json_atomic(&run_dir_w, RUN_JSON, &doc);
            }
            let _ = docker.remove_container(&producer_id);
            let _ = docker.remove_container(&consumer_id);
            eprintln!("run {run_id_w} containers cleaned up");
            if let Ok(mut g) = app_w.live.lock() {
                if g.as_deref() == Some(run_id_w.as_str()) {
                    *g = None;
                }
            }
        });
        Ok(())
    })();

    if let Err(e) = outcome {
        let doc = json!({
            "status": "failed",
            "error": e,
            "ended_unix_ms": now_ms(),
            "params": {
                "run_id": run_id,
                "file": format!("/datasets/{rel}"),
                "speed": speed_arg,
                "ts_field": timestamp,
                "start_time": start_time.as_ref().map(|(s, _)| s.clone()),
                "end_time": end_time.as_ref().map(|(s, _)| s.clone()),
                "started_unix_ms": now_ms(),
            }
        });
        let _ = crate::artifacts::write_json_atomic(&run_dir, RUN_JSON, &doc);
        *live_guard = None;
        return Err(e);
    }
    Ok(run_id)
}

// ---------------------------------------------------------------------------
// Runs list
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct RunRow {
    id: String,
    status: String,
    started_unix_ms: u64,
    ended_unix_ms: Option<u64>,
    params_file: Option<String>,
    speed: String,
    ts_field: Option<String>,
    start_time: Option<String>,
    end_time: Option<String>,
    drift_ns: Option<i64>,
    drift_fail: Option<bool>,
    max_drift_ns: Option<i64>,
    lag_p99_ns: Option<i64>,
    realtime_multiple: Option<f64>,
    data_span_ns: Option<u64>,
    elapsed_ns: Option<u64>,
    unpaced: bool,
}

fn metric_records(run_dir: &Path) -> (Option<Value>, Option<Value>) {
    let mut summary = None;
    let mut analysis = None;
    let Ok(f) = File::open(run_dir.join(METRICS_JSONL)) else {
        return (summary, analysis);
    };
    for line in BufReader::new(f).lines().map_while(Result::ok) {
        if line.trim().is_empty() {
            continue;
        }
        // metrics.jsonl is append-only and mostly per-second progress lines;
        // skip parsing those: only these two records are ever needed here.
        if !line.contains("producer_summary") && !line.contains("analysis") {
            continue;
        }
        if let Ok(v) = serde_json::from_str::<Value>(&line) {
            match v.get("record").and_then(Value::as_str) {
                Some("producer_summary") => summary = Some(v),
                Some("analysis") => analysis = Some(v),
                _ => {}
            }
        }
    }
    (summary, analysis)
}

fn read_run_row(run_dir: &Path, id: &str) -> Option<RunRow> {
    let doc = read_run_json(run_dir)?;
    let params = doc.get("params").cloned().unwrap_or_else(|| json!({}));
    let (summary, _analysis) = metric_records(run_dir);
    let started = params
        .get("started_unix_ms")
        .and_then(Value::as_u64)
        .or_else(|| doc.get("started_unix_ms").and_then(Value::as_u64))
        .unwrap_or(0);
    let drift_ns = summary
        .as_ref()
        .and_then(|s| s.pointer("/metric2_drift/drift_ns"))
        .and_then(Value::as_i64)
        .or_else(|| {
            doc.pointer("/metric2_drift/drift_ns")
                .and_then(Value::as_i64)
        });
    let drift_fail = summary
        .as_ref()
        .and_then(|s| s.pointer("/metric2_drift/drift_fail"))
        .and_then(Value::as_bool)
        .or_else(|| doc.get("drift_fail").and_then(Value::as_bool));
    let max_drift_ns = summary
        .as_ref()
        .and_then(|s| s.pointer("/metric2_drift/max_drift_ns"))
        .and_then(Value::as_i64)
        .filter(|n| *n > 0);
    let lag_p99_ns = summary
        .as_ref()
        .and_then(|s| s.pointer("/metric1_lag_ns/p99_ns"))
        .and_then(Value::as_i64);
    let realtime_multiple = summary
        .as_ref()
        .and_then(|s| s.get("realtime_multiple"))
        .and_then(Value::as_f64)
        .filter(|m| *m > 0.0);
    let data_span_ns = summary
        .as_ref()
        .and_then(|s| s.get("data_span_ns"))
        .and_then(Value::as_u64)
        .filter(|n| *n > 0);
    let elapsed_ns = summary
        .as_ref()
        .and_then(|s| s.get("elapsed_ns"))
        .and_then(Value::as_u64)
        .filter(|n| *n > 0);
    let unpaced = summary
        .as_ref()
        .and_then(|s| s.get("pacing_mode"))
        .and_then(Value::as_str)
        .map(|m| m == "unpaced")
        .or_else(|| {
            params
                .get("pacing_mode")
                .and_then(Value::as_str)
                .map(|m| m == "unpaced")
        })
        .or_else(|| {
            params
                .get("speed")
                .and_then(Value::as_str)
                .map(|s| s == "inf")
        })
        .unwrap_or(false);
    Some(RunRow {
        id: id.to_string(),
        status: doc
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string(),
        started_unix_ms: started,
        ended_unix_ms: doc.get("ended_unix_ms").and_then(Value::as_u64),
        params_file: params
            .get("file")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        speed: params
            .get("speed")
            .and_then(Value::as_str)
            .unwrap_or("?")
            .to_string(),
        ts_field: params
            .get("ts_field")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        start_time: params
            .get("start_time")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        end_time: params
            .get("end_time")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        drift_ns,
        drift_fail,
        max_drift_ns,
        lag_p99_ns,
        realtime_multiple,
        data_span_ns,
        elapsed_ns,
        unpaced,
    })
}

fn list_runs(app: &Arc<App>) -> Vec<RunRow> {
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir(&app.cfg.runs_dir) else {
        return out;
    };
    for e in rd.filter_map(|e| e.ok()) {
        let p = e.path();
        if !p.is_dir() {
            continue;
        }
        let Some(id) = p.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if !is_safe_run_id(id) {
            continue;
        }
        let fp = run_fingerprint(&p);
        let cached = app
            .run_row_cache
            .lock()
            .ok()
            .and_then(|c| c.get(id).filter(|(f, _)| *f == fp).map(|(_, r)| r.clone()));
        if let Some(row) = cached {
            out.push(row);
            continue;
        }
        if let Some(row) = read_run_row(&p, id) {
            if let Ok(mut c) = app.run_row_cache.lock() {
                c.insert(id.to_string(), (fp, row.clone()));
            }
            out.push(row);
        }
    }
    out.sort_by(|a, b| {
        b.started_unix_ms
            .cmp(&a.started_unix_ms)
            .then_with(|| b.id.cmp(&a.id))
    });
    out
}

fn fmt_ms(ms: u64) -> String {
    fmt_utc_ns(ms.saturating_mul(1_000_000))
}

fn fmt_us(ns: i64) -> String {
    format!("{:.3} µs", ns as f64 / 1000.0)
}

fn fmt_opt_us(v: Option<i64>) -> String {
    match v {
        Some(ns) => fmt_us(ns),
        None => "—".to_string(),
    }
}

/// Drift below this magnitude (1 ms) is timer/wakeup noise, not a trend:
/// call it out as negligible in the UI so a tiny signed number is not
/// mistaken for a problem.
const NEGLIGIBLE_DRIFT_NS: i64 = 1_000_000;

fn drift_is_negligible(drift_ns: i64) -> bool {
    drift_ns.abs() <= NEGLIGIBLE_DRIFT_NS
}

fn floor_second(ns: u64) -> u64 {
    ns - (ns % 1_000_000_000)
}

fn ceil_second(ns: u64) -> u64 {
    let rem = ns % 1_000_000_000;
    if rem == 0 {
        ns
    } else {
        ns - rem + 1_000_000_000
    }
}

fn fmt_realtime_multiple(m: f64) -> String {
    if m >= 100.0 {
        format!("{:.0}×", m)
    } else if m >= 10.0 {
        format!("{:.1}×", m)
    } else {
        format!("{:.2}×", m)
    }
}

/// Compact human duration for spelling out a replay speed, e.g. "1h 5m" or
/// "10s" (so "939× realtime" can read "1h 5m of data in 10s").
fn fmt_duration_words(ns: u64) -> String {
    let secs = ns as f64 / 1_000_000_000.0;
    if secs >= 3600.0 {
        let total = ns / 1_000_000_000;
        let h = total / 3600;
        let m = (total % 3600) / 60;
        if m > 0 {
            format!("{h}h {m}m")
        } else {
            format!("{h}h")
        }
    } else if secs >= 60.0 {
        let total = ns / 1_000_000_000;
        let m = total / 60;
        let s = total % 60;
        if s > 0 {
            format!("{m}m {s}s")
        } else {
            format!("{m}m")
        }
    } else if secs >= 1.0 {
        if (secs - secs.round()).abs() < 0.05 {
            format!("{:.0}s", secs)
        } else {
            format!("{:.1}s", secs)
        }
    } else if secs >= 0.001 {
        format!("{:.0}ms", secs * 1000.0)
    } else {
        format!("{:.0}µs", secs * 1_000_000.0)
    }
}

/// Human-readable lag for offer-vs-target delay: milliseconds once >= 1 ms,
/// microseconds below that.
fn fmt_lag_ms(ns: i64) -> String {
    let abs = ns.unsigned_abs();
    if abs >= 1_000_000_000 {
        format!("{:.2} s", ns as f64 / 1_000_000_000.0)
    } else if abs >= 1_000_000 {
        format!("{:.3} ms", ns as f64 / 1_000_000.0)
    } else {
        fmt_us(ns)
    }
}

fn parse_speed_factor(raw: &str) -> Option<f64> {
    let t = raw.trim().trim_end_matches('x').trim();
    if t.is_empty() || t == "inf" || t == "unpaced" || t == "∞" {
        return None;
    }
    let v: f64 = t.parse().ok()?;
    if v.is_finite() && v > 0.0 {
        Some(v)
    } else {
        None
    }
}

fn fmt_speed_factor(f: f64) -> String {
    if (f - f.round()).abs() < 1e-9 {
        format!("{:.0}×", f)
    } else {
        format!("{f}×")
    }
}

fn fmt_span_ns(ns: u64) -> String {
    let secs = ns as f64 / 1_000_000_000.0;
    if secs >= 3600.0 {
        format!("{:.2} h", secs / 3600.0)
    } else if secs >= 60.0 {
        format!("{:.1} min", secs / 60.0)
    } else if secs >= 1.0 {
        format!("{:.2} s", secs)
    } else if secs >= 0.001 {
        format!("{:.1} ms", secs * 1000.0)
    } else {
        format!("{:.0} µs", secs * 1_000_000.0)
    }
}

const RUNS_JS: &str = r#"<script>
(function () {
  var POLL_MS = 2000;
  var IDLE_POLL_MS = 10000;
  var groups = document.getElementById('runs-groups');
  if (!groups) return;
  var busy = false;
  var live = groups.getAttribute('data-live') === 'true';
  var timer = null;
  var fragmentUrl = window.location.pathname + window.location.search +
    (window.location.search ? '&' : '?') + 'fragment=1';
  function schedule() {
    if (timer) clearTimeout(timer);
    if (document.hidden) return;
    timer = setTimeout(poll, live ? POLL_MS : IDLE_POLL_MS);
  }
  function poll() {
    if (busy || document.hidden) { schedule(); return; }
    busy = true;
    fetch(fragmentUrl, { cache: 'no-store', headers: { Accept: 'application/json' } })
      .then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); })
      .then(function (d) {
        var ver = String(d.version);
        if (ver !== groups.getAttribute('data-version') && typeof d.groups === 'string') {
          groups.innerHTML = d.groups;
          groups.setAttribute('data-version', ver);
          if (window.replayLocalizeTimes) window.replayLocalizeTimes(groups);
        }
        if (typeof d.live === 'boolean') {
          live = d.live;
          groups.setAttribute('data-live', String(live));
        }
      })
      .catch(function () {})
      .then(function () { busy = false; schedule(); });
  }
  schedule();
  document.addEventListener('visibilitychange', function () {
    if (!document.hidden) poll();
    else if (timer) { clearTimeout(timer); timer = null; }
  });
})();
</script>"#;

fn rows_version(rows: &str, count: usize) -> String {
    let mut h = DefaultHasher::new();
    rows.hash(&mut h);
    count.hash(&mut h);
    format!("{:x}", h.finish())
}

/// The dataset path that a run replayed, reduced to a path relative to
/// `<datasets-root>` so it can be matched against `DatasetInfo::rel`.
fn rel_from_params_file(file: &str) -> &str {
    file.trim_start_matches("/datasets/")
        .trim_start_matches('/')
}

fn dataset_href(rel: &str) -> String {
    format!("/datasets/{}", url_encode(rel))
}

/// A small one-click "re-run these exact parameters" form.
/// Posts the same dataset, speed, timestamp field and time window to /runs.
fn rerun_form_fields(
    file: &str,
    speed: &str,
    ts: Option<&str>,
    start: Option<&str>,
    end: Option<&str>,
    label: &str,
) -> String {
    let rel = rel_from_params_file(file);
    if rel.is_empty() || rel.contains("..") {
        return String::new();
    }
    let speed = sanitize_speed(speed)
        .map(|(s, _)| s)
        .unwrap_or_else(|_| "1".to_string());
    let ts = match ts {
        Some("ts_event") => "ts_event",
        _ => "ts_recv",
    };
    let mut fields = format!(
        "<input type=\"hidden\" name=\"file\" value=\"{}\">\
         <input type=\"hidden\" name=\"speed\" value=\"{}\">\
         <input type=\"hidden\" name=\"timestamp\" value=\"{ts}\">",
        esc(rel),
        esc(&speed)
    );
    if let Some(t) = start.map(str::trim).filter(|t| !t.is_empty()) {
        fields.push_str(&format!(
            "<input type=\"hidden\" name=\"start_time\" value=\"{}\">",
            esc(t)
        ));
    }
    if let Some(t) = end.map(str::trim).filter(|t| !t.is_empty()) {
        fields.push_str(&format!(
            "<input type=\"hidden\" name=\"end_time\" value=\"{}\">",
            esc(t)
        ));
    }
    format!(
        "<form method=\"post\" action=\"/runs\" class=\"inline-form\" title=\"Start a new run with the same dataset, speed, timestamp and time window\">{fields}<button type=\"submit\" class=\"btn-sm\">{label}</button></form>"
    )
}

fn rerun_form(r: &RunRow, label: &str) -> String {
    let Some(file) = r.params_file.as_deref() else {
        return String::new();
    };
    rerun_form_fields(
        file,
        &r.speed,
        r.ts_field.as_deref(),
        r.start_time.as_deref(),
        r.end_time.as_deref(),
        label,
    )
}

fn render_run_rows(runs: &[&RunRow]) -> String {
    let mut rows = String::new();
    for r in runs {
        let lag = if r.unpaced {
            "— (unpaced)".to_string()
        } else {
            match r.lag_p99_ns {
                Some(ns) => {
                    let mut tip = format!(
                        "99% of records were offered within {} of their scheduled target (offer time − target); the slowest 1% were later",
                        fmt_lag_ms(ns)
                    );
                    if let Some(f) = parse_speed_factor(&r.speed).filter(|f| *f > 1.0) {
                        let data_time = fmt_duration_words((ns.unsigned_abs() as f64 * f) as u64);
                        tip.push_str(&format!(
                            "; at {} that tail is ≈ {} of data time",
                            fmt_speed_factor(f),
                            data_time
                        ));
                        // Visible without hover so phones can see the
                        // data-time equivalent too.
                        format!(
                            "<span title=\"{}\">{}</span><br><span class=\"muted\">≈ {} data</span>",
                            esc(&tip),
                            esc(&fmt_lag_ms(ns)),
                            esc(&data_time)
                        )
                    } else {
                        format!(
                            "<span title=\"{}\">{}</span>",
                            esc(&tip),
                            esc(&fmt_lag_ms(ns))
                        )
                    }
                }
                None => "—".to_string(),
            }
        };
        let speed = if r.unpaced {
            match (r.realtime_multiple, r.data_span_ns, r.elapsed_ns) {
                (Some(m), Some(span), Some(elapsed)) => format!(
                    "unpaced: {} of data in {} ({} realtime)",
                    fmt_duration_words(span),
                    fmt_duration_words(elapsed),
                    fmt_realtime_multiple(m)
                ),
                (Some(m), _, _) => format!("unpaced ({} realtime)", fmt_realtime_multiple(m)),
                _ => "inf".to_string(),
            }
        } else {
            r.speed.clone()
        };
        let when = if r.started_unix_ms > 0 {
            time_tag(r.started_unix_ms)
        } else {
            "—".to_string()
        };
        let drift = if r.unpaced {
            "n/a (unpaced)".to_string()
        } else {
            match (r.drift_ns, r.drift_fail) {
                (Some(d), Some(fail)) if fail => {
                    format!("{:.3} ms ⚠", d as f64 / 1_000_000.0)
                }
                (Some(d), Some(_)) if drift_is_negligible(d) => {
                    let max_ms = r.max_drift_ns.unwrap_or(100_000_000) as f64 / 1_000_000.0;
                    format!(
                        "<span title=\"change in lag from first to last paced record; magnitude ≤ 1 ms is negligible (fail threshold {} ms)\">{:.3} ms</span> <span class=\"badge complete\">negligible</span>",
                        max_ms,
                        d as f64 / 1_000_000.0
                    )
                }
                (Some(d), Some(_)) => format!("{:.3} ms", d as f64 / 1_000_000.0),
                _ => "—".to_string(),
            }
        };
        let duration = match (r.started_unix_ms, r.ended_unix_ms) {
            (s, Some(e)) if e >= s => {
                let ns = (e - s) * 1_000_000;
                if ns < 1_000_000_000 {
                    format!("{:.1} ms", ns as f64 / 1_000_000.0)
                } else {
                    format!("{:.2} s", ns as f64 / 1_000_000_000.0)
                }
            }
            _ => "—".to_string(),
        };
        let rerun = rerun_form(r, "Re-run");
        // The whole row opens the run; the id itself is not shown (the
        // timestamp is enough to tell runs apart, and the detail page has the
        // full id, failure reason and all artifacts).
        rows.push_str(&format!(
            "<tr class=\"row-link\" data-href=\"/runs/{id}\" onclick=\"if(event.target.closest('button,a,form'))return;location.href=this.dataset.href\">\
             <td class=\"mono\"><a href=\"/runs/{id}\">{when}</a></td>\
             <td class=\"col-speed\">{speed}</td>\
             <td><span class=\"badge {status}\">{status}</span></td>\
             <td class=\"mono col-drift\">{drift}</td><td class=\"mono\">{lag}</td>\
             <td class=\"mono col-dur\">{duration}</td>\
             <td>{rerun}</td></tr>",
            when = when,
            id = esc(&r.id),
            speed = esc(&speed),
            status = esc(&r.status),
            drift = drift,
            lag = lag,
            duration = duration,
        ));
    }
    rows
}

const RUN_TABLE_HEAD: &str = "<thead><tr>\
<th>When (local)</th><th class=\"col-speed\">Speed</th>\
<th>Status</th><th class=\"col-drift\">Drift</th><th title=\"Lag = offer time − scheduled target time. P99 = 99% of records were offered within this delay of target; the slowest 1% were later.\">Lag p99</th><th class=\"col-dur\">Duration</th><th></th>\
</tr></thead>";

/// Human-readable fallback name for a dataset file when its header info is
/// not available: just the file stem, not the long request-tree path.
fn dataset_label_from_file(file: &str) -> String {
    let base = file.rsplit('/').next().unwrap_or(file);
    let stem = base
        .strip_suffix(".dbn.zst")
        .or_else(|| base.strip_suffix(".dbn"))
        .unwrap_or(base);
    if stem.is_empty() {
        base.to_string()
    } else {
        stem.to_string()
    }
}

fn render_run_group(file: &str, runs: &[&RunRow], info: Option<&DatasetInfo>) -> String {
    let rows = render_run_rows(runs);
    let head = if file.is_empty() {
        format!(
            "<div class=\"dataset-group-head\"><div class=\"dataset-title\"><h2>unknown dataset</h2></div><div class=\"dataset-actions\"><span class=\"group-count\">{} run(s)</span></div></div>",
            runs.len()
        )
    } else {
        let rel = rel_from_params_file(file);
        let href = dataset_href(rel);
        let fallback = dataset_label_from_file(file);
        let title = info
            .map(|d| d.dataset.clone())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| fallback.clone());
        let mut facts: Vec<String> = Vec::new();
        match info {
            Some(d) => {
                if !d.schema.is_empty() && d.schema != "unknown" {
                    facts.push(format!("<span class=\"badge\">{}</span>", esc(&d.schema)));
                }
                if let Some(date) = d.file_date.as_ref().or(d.header_date.as_ref()) {
                    facts.push(format!("<span>{}</span>", esc(date)));
                }
                if let Some(ns) = dataset_duration_ns(d) {
                    let tip = format!(
                        "ts_event span {} → {}",
                        fmt_utc_ns(d.start_ns),
                        d.end_ns.map(fmt_utc_ns).unwrap_or_else(|| "?".to_string())
                    );
                    facts.push(format!(
                        "<span title=\"{}\">{}</span>",
                        esc(&tip),
                        esc(&fmt_duration_words(ns))
                    ));
                }
                facts.push(format!("<span>{}</span>", human_size(d.size)));
                if !d.symbols.is_empty() {
                    let few: Vec<String> = d.symbols.iter().take(4).cloned().collect();
                    let more = if d.symbols.len() > few.len() {
                        format!(" +{}", d.symbols.len() - few.len())
                    } else {
                        String::new()
                    };
                    facts.push(format!(
                        "<span title=\"{}\"><strong>{}</strong> symbols <span class=\"mono\">({}{})</span></span>",
                        esc(&d.symbols.join(", ")),
                        d.symbols.len(),
                        esc(&few.join(", ")),
                        more
                    ));
                }
                if let Some(n) = d.records {
                    facts.push(format!("<span>{n} records</span>"));
                }
            }
            None => {
                facts.push(format!(
                    "<span title=\"{}\">dataset file not found under this console's datasets root</span>",
                    esc(file)
                ));
            }
        }
        let facts_html = if facts.is_empty() {
            String::new()
        } else {
            format!(
                "<div class=\"dataset-facts muted\">{}</div>",
                facts.join("")
            )
        };
        format!(
            "<div class=\"dataset-group-head\"><div class=\"dataset-title\">\
             <h2><a href=\"{href}\" title=\"{full_path}\">{title}</a></h2>{facts_html}\
             </div><div class=\"dataset-actions\">\
             <span class=\"group-count\">{} run(s)</span>\
             <a class=\"btn\" href=\"{href}\">Open dataset</a>\
             </div></div>",
            runs.len(),
            href = href,
            title = esc(&title),
            full_path = esc(file),
            facts_html = facts_html,
        )
    };
    format!(
        "<section class=\"dataset-group\" data-dataset=\"{dataset_attr}\">{head}\
         <div class=\"wrap scroll\"><table class=\"data-table\">{RUN_TABLE_HEAD}<tbody>{rows}</tbody></table></div></section>",
        dataset_attr = esc(file),
        head = head,
        rows = rows,
    )
}

fn page_runs(app: &Arc<App>, query: &BTreeMap<String, String>) -> Response {
    let filter = query.get("file").map(|s| s.trim().to_string());
    let all = list_runs(app);
    let datasets = list_datasets(app);
    // Group runs by the dataset file they replayed. Metrics (lag, drift,
    // transport) are only comparable within one dataset, so the list is
    // organized per dataset rather than as one flat, cross-dataset table.
    let mut by_dataset: BTreeMap<String, Vec<&RunRow>> = BTreeMap::new();
    let mut unknown: Vec<&RunRow> = Vec::new();
    for r in &all {
        if let Some(f) = &filter {
            let matches = r
                .params_file
                .as_deref()
                .map(|p| p.contains(f.as_str()))
                .unwrap_or(false);
            if !matches {
                continue;
            }
        }
        match &r.params_file {
            Some(file) => by_dataset.entry(file.clone()).or_default().push(r),
            None => unknown.push(r),
        }
    }
    let mut groups_html = String::new();
    for (file, runs) in &by_dataset {
        let rel = rel_from_params_file(file);
        let info = datasets.iter().find(|d| d.rel == rel);
        groups_html.push_str(&render_run_group(file, runs, info));
    }
    if !unknown.is_empty() {
        groups_html.push_str(&render_run_group("", &unknown, None));
    }
    if groups_html.is_empty() {
        groups_html =
            "<p class=\"muted\">No runs yet. Pick a dataset and press Run.</p>".to_string();
    }
    let version = rows_version(&groups_html, all.len());
    let any_live = all
        .iter()
        .any(|r| r.status == "running" || r.status == "starting");
    if query.get("fragment").is_some() {
        return Response::json(
            200,
            &json!({
                "version": version,
                "count": format!("{} run(s)", all.len()),
                "live": any_live,
                "groups": groups_html,
            }),
        );
    }
    let filter_note = filter
        .as_deref()
        .map(|f| {
            format!(
                " <span class=\"badge running\">file ~ {}</span> <a href=\"/runs\">clear</a>",
                esc(f)
            )
        })
        .unwrap_or_default();
    let body = format!(
        "<h1>Runs {filter_note}</h1>\
         <div id=\"runs-groups\" data-version=\"{version}\" data-live=\"{any_live}\">{groups_html}</div>{runs_js}",
        version = version,
        any_live = any_live,
        groups_html = groups_html,
        runs_js = RUNS_JS,
    );
    Response::html(200, page("Runs", "runs", &body))
}

// ---------------------------------------------------------------------------
// Run detail
// ---------------------------------------------------------------------------

fn kv(doc: &Value, path: &str) -> String {
    match doc.pointer(path) {
        Some(Value::String(s)) => s.clone(),
        Some(Value::Null) | None => "—".to_string(),
        Some(other) => other.to_string(),
    }
}

/// Kick off the offline analysis in a background thread (never inside the
/// HTTP handler), capped to one concurrent job, and report a UI notice while
/// it runs or if it was refused/failed.
fn ensure_analysis_async(app: &Arc<App>, run_id: &str, run_dir: &Path) -> Option<(String, bool)> {
    if read_existing_analysis(run_dir).is_some() {
        return None;
    }
    if let Ok(failed) = app.analysis_failed.lock() {
        if let Some(err) = failed.get(run_id) {
            return Some((
                format!(
                    "Background analysis failed: <span class=\"mono\">{}</span>",
                    esc(err)
                ),
                false,
            ));
        }
    }
    let mut slot = app.analysis_slot.lock().ok()?;
    if let Some(current) = slot.clone() {
        if current == run_id {
            return Some(("Offline analysis running in background…".to_string(), true));
        }
        return Some((
            format!(
                "Offline analysis queued: another analysis ({}) is running.",
                esc(&current)
            ),
            true,
        ));
    }
    if let Err(e) = validate_inputs(run_dir, DEFAULT_MAX_INPUT_BYTES) {
        return Some((format!("Offline analysis refused: {}", esc(&e)), false));
    }
    *slot = Some(run_id.to_string());
    drop(slot);

    let app_bg = Arc::clone(app);
    let run_id_bg = run_id.to_string();
    let run_dir_bg = run_dir.to_path_buf();
    let started_ms = now_ms();
    let _ = append_metrics_line(
        &run_dir_bg,
        &json!({
            "record": "analysis_job",
            "run_id": run_id_bg,
            "status": "started",
            "started_unix_ms": started_ms,
            "max_input_bytes": DEFAULT_MAX_INPUT_BYTES,
        }),
    );
    std::thread::spawn(move || {
        let t0 = std::time::Instant::now();
        let result = compute_result(&run_dir_bg);
        match result {
            Ok(r) => {
                let _ = append_metrics_line(&run_dir_bg, &r.summary);
                let _ = append_metrics_line(
                    &run_dir_bg,
                    &json!({
                        "record": "analysis_job",
                        "run_id": run_id_bg,
                        "status": "ok",
                        "elapsed_ms": t0.elapsed().as_millis(),
                        "matched": r.summary["matched"],
                        "seqs_produced": r.summary["seqs_produced"],
                        "seqs_consumed": r.summary["seqs_consumed"],
                    }),
                );
            }
            Err(e) => {
                if let Ok(mut failed) = app_bg.analysis_failed.lock() {
                    failed.insert(run_id_bg.clone(), e.clone());
                }
                let _ = append_metrics_line(
                    &run_dir_bg,
                    &json!({
                        "record": "analysis_job",
                        "run_id": run_id_bg,
                        "status": "failed",
                        "elapsed_ms": t0.elapsed().as_millis(),
                        "error": e,
                    }),
                );
            }
        }
        if let Ok(mut slot) = app_bg.analysis_slot.lock() {
            if slot.as_deref() == Some(run_id_bg.as_str()) {
                *slot = None;
            }
        }
    });
    Some(("Offline analysis started in background…".to_string(), true))
}

fn page_run_detail(app: &Arc<App>, run_id: &str) -> Response {
    let run_dir = app.cfg.runs_dir.join(run_id);
    if !run_dir.is_dir() {
        return not_found();
    }
    let Some(doc) = read_run_json(&run_dir) else {
        return Response::html(
            200,
            page(
                run_id,
                "runs",
                &format!(
                    "<h1>{}</h1><div class=\"notice\">No run.json yet — the run may be starting. \
                     <meta http-equiv=\"refresh\" content=\"2\"></div>",
                    esc(run_id)
                ),
            ),
        );
    };
    let status = doc
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    let is_live = status == "running" || status == "starting";

    let mut analysis_notice = String::new();
    if !is_live && run_dir.join(PRODUCER_JSONL).is_file() && run_dir.join(CONSUMER_JSONL).is_file()
    {
        if let Some((msg, refresh)) = ensure_analysis_async(app, run_id, &run_dir) {
            analysis_notice = format!(
                "<div class=\"notice\">{msg}{}</div>",
                if refresh {
                    " <meta http-equiv=\"refresh\" content=\"2\">"
                } else {
                    ""
                }
            );
        }
    }
    let (summary, analysis) = metric_records(&run_dir);
    let params = doc.get("params").cloned().unwrap_or_else(|| json!({}));
    let unpaced = summary
        .as_ref()
        .and_then(|s| s.get("pacing_mode"))
        .and_then(Value::as_str)
        .map(|m| m == "unpaced")
        .or_else(|| {
            params
                .get("pacing_mode")
                .and_then(Value::as_str)
                .map(|m| m == "unpaced")
        })
        .or_else(|| {
            params
                .get("speed")
                .and_then(Value::as_str)
                .map(|s| s == "inf")
        })
        .unwrap_or(false);

    let card = |k: &str, v: String, s: String| {
        format!(
            "<div class=\"card\"><div class=\"k\">{}</div><div class=\"v\">{}</div><div class=\"s\">{}</div></div>",
            esc(k),
            v,
            s
        )
    };
    let mut cards = String::new();
    if let Some(sum) = &summary {
        let lag = &sum["metric1_lag_ns"];
        if unpaced {
            cards.push_str(&card(
                "Metric 1 · lag",
                "n/a".to_string(),
                format!(
                    "unpaced run — max {} is elapsed time from t0, not wake accuracy",
                    fmt_us(lag["max_ns"].as_i64().unwrap_or(0))
                ),
            ));
        } else {
            let p99 = lag["p99_ns"].as_i64().unwrap_or(0);
            let p999 = lag["p999_ns"].as_i64().unwrap_or(0);
            let max = lag["max_ns"].as_i64().unwrap_or(0);
            let mut sub = format!(
                "p99 {} · p999 {} · max {}",
                fmt_lag_ms(p99),
                fmt_lag_ms(p999),
                fmt_lag_ms(max)
            );
            if p99 > 0 {
                sub.push_str(&format!(
                    "<br>99% of records were offered within {} of their scheduled target; the slowest 1% were later.",
                    fmt_lag_ms(p99)
                ));
                let speed_factor = params
                    .get("speed")
                    .and_then(Value::as_str)
                    .and_then(parse_speed_factor)
                    .or_else(|| {
                        sum.get("speed")
                            .and_then(Value::as_str)
                            .and_then(parse_speed_factor)
                    });
                if let Some(f) = speed_factor.filter(|f| *f > 1.0) {
                    sub.push_str(&format!(
                        " At {}, that tail ≈ {} of data time.",
                        fmt_speed_factor(f),
                        fmt_duration_words((p99.unsigned_abs() as f64 * f) as u64)
                    ));
                }
                let wake_p99 = sum
                    .pointer("/metric5_throttle_gaps/wake_overshoot_ns/p99_ns")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let bp_episodes = sum
                    .pointer("/metric3_backpressure/episodes")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if wake_p99 > 0 && wake_p99 as f64 >= 0.8 * p99 as f64 && bp_episodes == 0 {
                    sub.push_str(&format!(
                        " Tail matches wake-up overshoot p99 {} with no back-pressure — OS scheduling delay, not Aeron congestion.",
                        fmt_lag_ms(wake_p99)
                    ));
                } else if bp_episodes > 0 {
                    sub.push_str(" Includes back-pressure stalls.");
                } else if wake_p99 > 0 {
                    sub.push_str(&format!(
                        " Wake-up overshoot p99 was {}.",
                        fmt_lag_ms(wake_p99)
                    ));
                }
            }
            cards.push_str(&card(
                "Metric 1 · lag p50",
                fmt_opt_us(lag.get("p50_ns").and_then(Value::as_i64)),
                sub,
            ));
        }
        let drift = &sum["metric2_drift"];
        let evaluated = drift["evaluated"].as_bool().unwrap_or(false);
        let drift_fail = drift["drift_fail"].as_bool().unwrap_or(false);
        let drift_ns = drift["drift_ns"].as_i64().unwrap_or(0);
        let max_drift_ms =
            drift["max_drift_ns"].as_i64().unwrap_or(100_000_000) as f64 / 1_000_000.0;
        cards.push_str(&card(
            "Metric 2 · drift",
            if evaluated {
                format!("{:.3} ms", drift_ns as f64 / 1_000_000.0)
            } else {
                "n/a".to_string()
            },
            if !evaluated {
                "not evaluated (unpaced)".to_string()
            } else if drift_fail {
                format!("❌ FAIL (drift > max {max_drift_ms:.0} ms)")
            } else if drift_is_negligible(drift_ns) {
                format!(
                    "✅ pass — negligible (|drift| ≤ 1 ms; fail threshold {max_drift_ms:.0} ms)"
                )
            } else {
                format!("✅ pass (fail threshold {max_drift_ms:.0} ms)")
            },
        ));
        let bp = &sum["metric3_backpressure"];
        cards.push_str(&card(
            "Metric 3 · back-pressure",
            format!("{} episode(s)", bp["episodes"].as_u64().unwrap_or(0)),
            format!("stall {}", fmt_us(bp["stall_ns"].as_i64().unwrap_or(0))),
        ));
        let gaps = &sum["metric5_throttle_gaps"];
        cards.push_str(&card(
            "Metric 5 · wake after target",
            format!("{}", gaps["wake_after_target_count"].as_u64().unwrap_or(0)),
            format!(
                "overshoot p50 {} · p99 {}",
                fmt_us(gaps["wake_overshoot_ns"]["p50_ns"].as_i64().unwrap_or(0)),
                fmt_us(gaps["wake_overshoot_ns"]["p99_ns"].as_i64().unwrap_or(0))
            ),
        ));
        cards.push_str(&card(
            "Throughput",
            format!(
                "{:.0} msg/s",
                sum["throughput_msgs_per_s"].as_f64().unwrap_or(0.0)
            ),
            format!("{} records", sum["records"].as_u64().unwrap_or(0)),
        ));
        let multiple = sum["realtime_multiple"].as_f64().unwrap_or(0.0);
        if multiple > 0.0 {
            let span = sum["data_span_ns"].as_u64().unwrap_or(0);
            let elapsed = sum["elapsed_ns"].as_u64().unwrap_or(0);
            let sub = if span > 0 && elapsed > 0 {
                format!(
                    "{} of data replayed in {} wall time",
                    fmt_duration_words(span),
                    fmt_duration_words(elapsed)
                )
            } else {
                format!(
                    "data span {} over wall {}",
                    fmt_span_ns(span),
                    fmt_span_ns(elapsed)
                )
            };
            cards.push_str(&card(
                "Realtime multiple",
                format!("{} realtime", fmt_realtime_multiple(multiple)),
                sub,
            ));
        }
    }
    if let Some(a) = &analysis {
        let sampled_note = if a["trace_sampled"].as_bool().unwrap_or(false) {
            format!(
                " · sampled trace (first {})",
                a["trace_records_limit"].as_u64().unwrap_or(0)
            )
        } else {
            String::new()
        };
        if unpaced {
            cards.push_str(&card(
                "Metric 4 · end-to-end",
                "n/a".to_string(),
                format!(
                    "unpaced run — max {} includes replay wall time{}",
                    fmt_us(
                        a.pointer("/e2e_latency_ns/max_ns")
                            .and_then(Value::as_i64)
                            .unwrap_or(0)
                    ),
                    sampled_note
                ),
            ));
        } else {
            cards.push_str(&card(
                "Metric 4 · end-to-end p50",
                fmt_opt_us(a.pointer("/e2e_latency_ns/p50_ns").and_then(Value::as_i64)),
                format!(
                    "p99 {} · max {}{}<br>Consumer read time − scheduled target = producer lag (Metric 1) + transport; everything except transport is wake-up/scheduling delay.",
                    fmt_us(
                        a.pointer("/e2e_latency_ns/p99_ns")
                            .and_then(Value::as_i64)
                            .unwrap_or(0)
                    ),
                    fmt_us(
                        a.pointer("/e2e_latency_ns/max_ns")
                            .and_then(Value::as_i64)
                            .unwrap_or(0)
                    ),
                    sampled_note
                ),
            ));
        }
        let t_p50 = a
            .pointer("/transport_cost_ns/p50_ns")
            .and_then(Value::as_i64);
        let t_p99 = a
            .pointer("/transport_cost_ns/p99_ns")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let e2e_p50 = a.pointer("/e2e_latency_ns/p50_ns").and_then(Value::as_i64);
        let mut t_sub = format!(
            "p99 {} · matched {} / produced {}{}<br>Time from producer offer() return to consumer read over Aeron IPC (shared memory); excludes target wait and consumer processing.",
            fmt_us(t_p99),
            a["matched"].as_u64().unwrap_or(0),
            a["seqs_produced"].as_u64().unwrap_or(0),
            sampled_note
        );
        if let (Some(t), Some(e)) = (t_p50, e2e_p50) {
            if e > 0 && t >= 0 {
                let pct = t as f64 * 100.0 / e as f64;
                let verdict = if pct < 1.0 {
                    "transport is negligible — the rest is producer wake-up/scheduling"
                } else if pct < 10.0 {
                    "transport is a small share"
                } else {
                    "transport is a significant share"
                };
                t_sub.push_str(&format!(
                    " That is ≈ {:.2}% of end-to-end p50 ({}): {}.",
                    pct,
                    fmt_us(e),
                    verdict
                ));
            }
        }
        cards.push_str(&card("Transport p50", fmt_opt_us(t_p50), t_sub));
    }
    if cards.is_empty() {
        cards.push_str("<div class=\"card\"><div class=\"k\">Metrics</div><div class=\"v\">—</div><div class=\"s\">no producer summary yet</div></div>");
    }

    let mut progress = String::new();
    if is_live {
        // Latest progress line from metrics.jsonl
        if let Ok(f) = File::open(run_dir.join(METRICS_JSONL)) {
            let last = BufReader::new(f)
                .lines()
                .map_while(Result::ok)
                .filter(|l| !l.trim().is_empty())
                .last();
            if let Some(l) = last {
                progress = format!(
                    "<div class=\"notice\">Run in progress — <span class=\"mono\">{}</span>. \
                     This page refreshes every 2s. <meta http-equiv=\"refresh\" content=\"2\"></div>",
                    esc(&l)
                );
            } else {
                progress = "<div class=\"notice\">Run in progress — starting… <meta http-equiv=\"refresh\" content=\"2\"></div>".to_string();
            }
        }
    }

    let mut params_rows = String::new();
    let mut keys: Vec<&String> = params
        .as_object()
        .map(|o| o.keys().collect())
        .unwrap_or_default();
    keys.sort();
    for k in keys {
        let v = &params[k];
        let text = match v {
            Value::String(s) => s.clone(),
            Value::Null => "—".to_string(),
            other => other.to_string(),
        };
        params_rows.push_str(&format!(
            "<dt>{}</dt><dd class=\"mono\">{}</dd>",
            esc(k),
            esc(&text)
        ));
    }
    let top_rows = format!(
        "<dt>status</dt><dd><span class=\"badge {status}\">{status}</span></dd>\
         <dt>records</dt><dd class=\"mono\">{}</dd>\
         <dt>started</dt><dd class=\"mono\">{}</dd>\
         <dt>ended</dt><dd class=\"mono\">{}</dd>\
         <dt>reason / error</dt><dd class=\"mono\">{}</dd>",
        doc.get("records")
            .and_then(Value::as_u64)
            .map(|n| n.to_string())
            .unwrap_or_else(|| "—".to_string()),
        params
            .get("started_unix_ms")
            .and_then(Value::as_u64)
            .map(time_tag)
            .unwrap_or_else(|| "—".to_string()),
        doc.get("ended_unix_ms")
            .and_then(Value::as_u64)
            .map(time_tag)
            .unwrap_or_else(|| "—".to_string()),
        esc(&kv(&doc, "/error").replace("—", &kv(&doc, "/reason"))),
    );

    let artifacts: String = [PRODUCER_JSONL, CONSUMER_JSONL, METRICS_JSONL, RUN_JSON]
        .iter()
        .map(|name| {
            format!(
                "<a href=\"/runs/{}/artifact/{}\">{}</a>",
                url_encode(run_id),
                name,
                name
            )
        })
        .collect::<Vec<_>>()
        .join(" · ");

    let params_file = kv(&params, "/file");
    let params_rel = rel_from_params_file(&params_file);
    let dataset_link = if params_rel.is_empty() {
        "<a href=\"/datasets\">← All datasets</a>".to_string()
    } else {
        format!(
            "<a href=\"{}\">← Dataset</a> · <a href=\"/datasets\">{}</a>",
            dataset_href(params_rel),
            esc(params_rel)
        )
    };
    let rerun = rerun_form_fields(
        &params_file,
        &kv(&params, "/speed"),
        params.get("ts_field").and_then(Value::as_str),
        params.get("start_time").and_then(Value::as_str),
        params.get("end_time").and_then(Value::as_str),
        "Re-run with these parameters",
    );
    let rerun_note = if rerun.is_empty() {
        String::new()
    } else {
        format!(
            "<div class=\"rerun-box\">{rerun}<span class=\"muted\">Same dataset, speed{} and time window.</span></div>",
            params
                .get("start_time")
                .and_then(Value::as_str)
                .filter(|t| !t.trim().is_empty())
                .map(|_| ", timestamp")
                .unwrap_or("")
        )
    };
    let body = format!(
        "<p class=\"muted\">{dataset_link}</p>\
         <h1 class=\"mono\">{} <span class=\"badge {status}\">{status}</span></h1>{progress}{analysis_notice}\
         <div class=\"cards\">{cards}</div>{rerun_note}\
         <p>{artifacts}</p>\
         <h2>Run parameters</h2><dl>{top_rows}{params_rows}</dl>",
        esc(run_id),
        rerun_note = rerun_note,
    );
    Response::html(200, page(&format!("Run {run_id}"), "runs", &body))
}

fn serve_artifact(app: &Arc<App>, run_id: &str, name: &str) -> Response {
    let path = app.cfg.runs_dir.join(run_id).join(name);
    match fs::read(&path) {
        Ok(bytes) => Response::bytes(200, "text/plain; charset=utf-8", &bytes),
        Err(_) => not_found(),
    }
}

// ---------------------------------------------------------------------------
// Docker Engine API over the unix socket (std only)
// ---------------------------------------------------------------------------

struct Docker {
    socket: PathBuf,
}

impl Docker {
    fn new(socket: PathBuf) -> Self {
        Self { socket }
    }

    fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Vec<u8>), String> {
        let mut stream = UnixStream::connect(&self.socket)
            .map_err(|e| format!("connecting {}: {e}", self.socket.display()))?;
        let _ = stream.set_read_timeout(Some(Duration::from_secs(20)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(20)));
        let body_bytes = body
            .map(|v| serde_json::to_vec(v).map_err(|e| format!("encode: {e}")))
            .transpose()?
            .unwrap_or_default();
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nHost: docker\r\nConnection: close\r\nAccept: application/json\r\n"
        );
        if body.is_some() {
            head.push_str("Content-Type: application/json\r\n");
            head.push_str(&format!("Content-Length: {}\r\n", body_bytes.len()));
        }
        head.push_str("\r\n");
        stream
            .write_all(head.as_bytes())
            .map_err(|e| format!("write: {e}"))?;
        if !body_bytes.is_empty() {
            stream
                .write_all(&body_bytes)
                .map_err(|e| format!("write: {e}"))?;
        }
        let mut raw = Vec::new();
        stream
            .read_to_end(&mut raw)
            .map_err(|e| format!("read response: {e}"))?;
        let pos = find_header_end(&raw).ok_or("malformed docker response (no header end)")?;
        let head_text = String::from_utf8_lossy(&raw[..pos]).to_string();
        let status = head_text
            .lines()
            .next()
            .and_then(|l| l.split_whitespace().nth(1))
            .and_then(|s| s.parse::<u16>().ok())
            .ok_or("malformed docker status line")?;
        let mut chunked = false;
        for line in head_text.lines().skip(1) {
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("transfer-encoding")
                    && v.to_ascii_lowercase().contains("chunked")
                {
                    chunked = true;
                }
            }
        }
        let mut body = raw[pos + 4..].to_vec();
        if chunked {
            body = decode_chunked(&body).unwrap_or_default();
        }
        Ok((status, body))
    }

    fn image_id(&self, image: &str) -> Option<String> {
        let path = format!("/images/{}/json", url_encode(image));
        // `/images/.../json` needs the name percent-encoded, slashes included.
        let (status, body) = self.request("GET", &path, None).ok()?;
        if status != 200 {
            return None;
        }
        let v: Value = serde_json::from_slice(&body).ok()?;
        v.get("Id").and_then(Value::as_str).map(ToOwned::to_owned)
    }

    #[allow(clippy::too_many_arguments)]
    fn create_container(
        &self,
        name: &str,
        image: &str,
        cmd: &[String],
        cpuset: &str,
        binds: &[String],
        run_id: &str,
        role: &str,
    ) -> Result<String, String> {
        // Hard memory caps (MemorySwap == Memory) so a runaway allocation is
        // OOM-killed inside the container instead of swapping the host to death.
        let mem_limit: u64 = if role == "producer" {
            4 * 1024 * 1024 * 1024
        } else {
            2 * 1024 * 1024 * 1024
        };
        let cfg = json!({
            "Image": image,
            "Entrypoint": ["/usr/local/bin/replay-feed"],
            "Cmd": cmd,
            "Labels": {
                "replay-feed.run": run_id,
                "replay-feed.role": role,
            },
            "HostConfig": {
                "AutoRemove": false,
                "IpcMode": "host",
                "CpusetCpus": cpuset,
                "Memory": mem_limit,
                "MemorySwap": mem_limit,
                "ShmSize": 2_147_483_648u64,
                "CapAdd": ["SYS_NICE"],
                "Ulimits": [
                    {"Name": "rtprio", "Soft": 80, "Hard": 80},
                    {"Name": "memlock", "Soft": -1, "Hard": -1}
                ],
                "Binds": binds,
            }
        });
        let path = format!("/containers/create?name={}", url_encode(name));
        let (status, body) = self.request("POST", &path, Some(&cfg))?;
        if status != 201 {
            return Err(format!(
                "docker create returned {status}: {}",
                String::from_utf8_lossy(&body)
            ));
        }
        let v: Value = serde_json::from_slice(&body).map_err(|e| format!("create parse: {e}"))?;
        v.get("Id")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| "docker create returned no Id".to_string())
    }

    fn start_container(&self, id: &str) -> Result<(), String> {
        let path = format!("/containers/{id}/start");
        let (status, body) = self.request("POST", &path, None)?;
        if status == 204 || status == 304 {
            Ok(())
        } else {
            Err(format!(
                "docker start returned {status}: {}",
                String::from_utf8_lossy(&body)
            ))
        }
    }

    fn container_running(&self, id: &str) -> Result<bool, String> {
        let path = format!("/containers/{id}/json");
        let (status, body) = self.request("GET", &path, None)?;
        if status != 200 {
            return Ok(false);
        }
        let v: Value = serde_json::from_slice(&body).map_err(|e| format!("inspect parse: {e}"))?;
        Ok(v.pointer("/State/Running")
            .and_then(Value::as_bool)
            .unwrap_or(false))
    }

    fn container_exit_code(&self, id: &str) -> Option<i64> {
        let path = format!("/containers/{id}/json");
        let (status, body) = self.request("GET", &path, None).ok()?;
        if status != 200 {
            return None;
        }
        let v: Value = serde_json::from_slice(&body).ok()?;
        v.pointer("/State/ExitCode").and_then(Value::as_i64)
    }

    fn remove_container(&self, id: &str) -> Result<(), String> {
        let path = format!("/containers/{id}?force=1");
        let (status, _) = self.request("DELETE", &path, None)?;
        if status == 204 || status == 404 {
            Ok(())
        } else {
            Err(format!("docker delete returned {status}"))
        }
    }
}

fn decode_chunked(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < data.len() {
        let Some(line_end) = data[i..].windows(2).position(|w| w == b"\r\n") else {
            break;
        };
        let line = &data[i..i + line_end];
        let size_str = String::from_utf8_lossy(line);
        let size =
            usize::from_str_radix(size_str.split(';').next().unwrap_or("").trim(), 16).unwrap_or(0);
        i += line_end + 2;
        if size == 0 {
            break;
        }
        let end = (i + size).min(data.len());
        out.extend_from_slice(&data[i..end]);
        i = end;
        if data.get(i..i + 2) == Some(b"\r\n") {
            i += 2;
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// UTC time helpers (no date dependency)
// ---------------------------------------------------------------------------

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as u32, d as u32)
}

fn date_parts_from_ns(ns: u64) -> (i64, u32, u32, u32, u32, u32) {
    let secs = (ns / 1_000_000_000) as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    (
        y,
        m,
        d,
        (rem / 3600) as u32,
        ((rem % 3600) / 60) as u32,
        (rem % 60) as u32,
    )
}

fn utc_date_from_ns(ns: u64) -> String {
    let (y, m, d, _, _, _) = date_parts_from_ns(ns);
    format!("{y:04}{m:02}{d:02}")
}

fn fmt_utc_ns(ns: u64) -> String {
    let (y, m, d, hh, mm, ss) = date_parts_from_ns(ns);
    format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}")
}

fn utc_stamp_now() -> String {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let (y, m, d, hh, mm, ss) = date_parts_from_ns(ns);
    format!("{y:04}{m:02}{d:02}T{hh:02}{mm:02}{ss:02}Z")
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slug_and_dates() {
        assert_eq!(slugify("XNAS-ITCH 20230914"), "xnas-itch-20230914");
        assert_eq!(utc_date_from_ns(0), "19700101");
        assert_eq!(fmt_utc_ns(0), "1970-01-01 00:00:00");
    }

    #[test]
    fn speed_validation() {
        assert_eq!(sanitize_speed("1").unwrap(), ("1".into(), "1x".into()));
        assert_eq!(sanitize_speed("inf").unwrap(), ("inf".into(), "inf".into()));
        assert_eq!(
            sanitize_speed("1000").unwrap(),
            ("1000".into(), "1000x".into())
        );
        assert!(sanitize_speed("0").is_err());
        assert!(sanitize_speed("-2").is_err());
        assert!(sanitize_speed("nope").is_err());
    }

    #[test]
    fn escapes_html() {
        assert_eq!(esc("<a & \"b\">"), "&lt;a &amp; &quot;b&quot;&gt;");
    }

    #[test]
    fn safe_ids_and_artifacts() {
        assert!(is_safe_run_id("20261217T000000Z-xnas-1x"));
        assert!(!is_safe_run_id("../etc"));
        assert!(is_artifact_name("producer.jsonl"));
        assert!(!is_artifact_name("../../etc/passwd"));
    }

    #[test]
    fn second_rounding_for_range_bounds() {
        assert_eq!(floor_second(1_500_000_000), 1_000_000_000);
        assert_eq!(floor_second(2_000_000_000), 2_000_000_000);
        assert_eq!(ceil_second(1_500_000_000), 2_000_000_000);
        assert_eq!(ceil_second(2_000_000_000), 2_000_000_000);
    }

    #[test]
    fn rows_version_changes_with_content() {
        assert_eq!(rows_version("a", 1), rows_version("a", 1));
        assert_ne!(rows_version("a", 1), rows_version("b", 1));
        assert_ne!(rows_version("a", 1), rows_version("a", 2));
    }

    #[test]
    fn lag_formatting_and_speed_parse() {
        assert_eq!(fmt_lag_ms(64_535_646), "64.536 ms");
        assert_eq!(fmt_lag_ms(21_514), "21.514 µs");
        assert_eq!(fmt_lag_ms(2_500_000_000), "2.50 s");
        assert_eq!(parse_speed_factor("1000"), Some(1000.0));
        assert_eq!(parse_speed_factor("1000x"), Some(1000.0));
        assert_eq!(parse_speed_factor("1"), Some(1.0));
        assert_eq!(parse_speed_factor("inf"), None);
        assert_eq!(parse_speed_factor("unpaced"), None);
    }

    #[test]
    fn negligible_drift_threshold() {
        assert!(drift_is_negligible(-32_000));
        assert!(drift_is_negligible(1_000_000));
        assert!(!drift_is_negligible(1_000_001));
        assert!(!drift_is_negligible(-5_000_000));
    }

    #[test]
    fn duration_words_spell_out_replay_speed() {
        assert_eq!(fmt_duration_words(3_900_000_000_000), "1h 5m");
        assert_eq!(fmt_duration_words(10_000_000_000), "10s");
        assert_eq!(fmt_duration_words(150_000_000_000), "2m 30s");
        assert_eq!(fmt_duration_words(2_500_000_000), "2.5s");
        assert_eq!(fmt_duration_words(400_000_000), "400ms");
    }

    fn write_test_dataset(
        path: &Path,
        dataset: &str,
        symbols: &[&str],
        start_ns: u64,
        recs: &[u64],
    ) {
        use dbn::encode::{DynEncoder, EncodeRecord, OutputEncoding};
        use dbn::{Compression, Metadata, SType};
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let end = start_ns + *recs.last().unwrap_or(&0);
        let metadata = Metadata::builder()
            .dataset(dataset)
            .schema(Some(dbn::Schema::Mbo))
            .start(start_ns)
            .end(std::num::NonZeroU64::new(end.max(start_ns + 1)))
            .stype_in(Some(SType::RawSymbol))
            .stype_out(SType::InstrumentId)
            .symbols(symbols.iter().map(|s| s.to_string()).collect())
            .build();
        let file = File::create(path).unwrap();
        let mut enc = DynEncoder::builder(file, OutputEncoding::Dbn, Compression::Zstd, &metadata)
            .build()
            .unwrap();
        for ts in recs {
            let msg = MboMsg {
                ts_recv: start_ns + *ts,
                ..MboMsg::default()
            };
            enc.encode_record(&msg).unwrap();
        }
        enc.finish().unwrap();
    }

    fn test_app(root: &Path) -> Arc<App> {
        let datasets_root = root.join("datasets");
        let runs_dir = root.join("runs");
        std::fs::create_dir_all(&datasets_root).unwrap();
        std::fs::create_dir_all(&runs_dir).unwrap();
        Arc::new(App {
            cfg: Config {
                bind: "127.0.0.1:0".to_string(),
                datasets_root: datasets_root.clone(),
                runs_dir: runs_dir.clone(),
                host_datasets: datasets_root,
                host_runs: runs_dir,
                image: "replay-feed:test".to_string(),
                docker_socket: root.join("docker.sock"),
            },
            live: Mutex::new(None),
            datasets_cache: Mutex::new(HashMap::new()),
            analysis_slot: Mutex::new(None),
            analysis_failed: Mutex::new(HashMap::new()),
            range_cache: Mutex::new(HashMap::new()),
            range_scanning: Mutex::new(HashSet::new()),
            run_row_cache: Mutex::new(HashMap::new()),
        })
    }

    fn body_of(r: Response) -> String {
        String::from_utf8(r.body).unwrap()
    }

    #[test]
    fn datasets_page_sorts_and_links_to_detail() {
        let root = std::env::temp_dir().join(format!("rc-test-sort-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let app = test_app(&root);
        let base = 1_700_000_000_000_000_000u64;
        write_test_dataset(
            &app.cfg.datasets_root.join("ds/AAA-20230914.dbn.zst"),
            "AAA.ITCH",
            &["A1", "A2", "A3"],
            base,
            &[0, 60_000_000_000],
        );
        write_test_dataset(
            &app.cfg.datasets_root.join("ds/BBB-20230914.dbn.zst"),
            "BBB.ITCH",
            &["B1"],
            base,
            &[0],
        );
        let q = |sort: &str, dir: &str| {
            let mut m = BTreeMap::new();
            m.insert("sort".to_string(), sort.to_string());
            m.insert("dir".to_string(), dir.to_string());
            m
        };
        let html = body_of(page_datasets(&app, &q("symbols", "desc")));
        let aaa = html.find("AAA.ITCH").unwrap();
        let bbb = html.find("BBB.ITCH").unwrap();
        assert!(aaa < bbb, "symbols desc should put AAA (3 symbols) first");
        let html = body_of(page_datasets(&app, &q("symbols", "asc")));
        assert!(html.find("BBB.ITCH").unwrap() < html.find("AAA.ITCH").unwrap());
        let html = body_of(page_datasets(&app, &q("duration", "desc")));
        assert!(html.find("AAA.ITCH").unwrap() < html.find("BBB.ITCH").unwrap());
        assert!(html.contains("sort=size"));
        assert!(html.contains("href=\"/datasets/ds%2FAAA-20230914.dbn.zst\""));
        // The dataset list stays a compact, scrollable table on every screen
        // size rather than collapsing into tall cards on mobile.
        assert!(html.contains("<table class=\"data-table\">"));
        assert!(!html.contains("class=\"responsive\""));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn dataset_detail_has_run_form_and_rerun() {
        let root = std::env::temp_dir().join(format!("rc-test-detail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let app = test_app(&root);
        let base = 1_700_000_000_000_000_000u64;
        write_test_dataset(
            &app.cfg.datasets_root.join("ds/AAA-20230914.dbn.zst"),
            "AAA.ITCH",
            &["A1"],
            base,
            &[0, 10_000_000_000],
        );
        let run_dir = app.cfg.runs_dir.join("20261230T000000Z-aaa-10x");
        std::fs::create_dir_all(&run_dir).unwrap();
        std::fs::write(
            run_dir.join("run.json"),
            serde_json::to_vec(&json!({
                "status": "complete",
                "params": {
                    "file": "/datasets/ds/AAA-20230914.dbn.zst",
                    "speed": "10",
                    "ts_field": "ts_event",
                    "start_time": "2023-09-14T13:30:00Z",
                    "end_time": "2023-09-14T14:00:00Z",
                    "started_unix_ms": 1_700_000_000_000u64
                }
            }))
            .unwrap(),
        )
        .unwrap();
        let mut query = BTreeMap::new();
        query.insert("run".to_string(), "1".to_string());
        let html = body_of(page_dataset_detail(&app, "ds/AAA-20230914.dbn.zst", &query));
        assert!(html.contains("id=\"run-form\" open"));
        assert!(html.contains("name=\"file\" value=\"ds/AAA-20230914.dbn.zst\""));
        assert!(html.contains("<button type=\"submit\" class=\"btn-sm\">Re-run</button>"));
        assert!(html.contains("name=\"speed\" value=\"10\""));
        assert!(html.contains("name=\"timestamp\" value=\"ts_event\""));
        assert!(html.contains("name=\"start_time\" value=\"2023-09-14T13:30:00Z\""));
        assert!(html.contains("name=\"end_time\" value=\"2023-09-14T14:00:00Z\""));
        let run_html = body_of(page_run_detail(&app, "20261230T000000Z-aaa-10x"));
        assert!(run_html.contains("Re-run with these parameters"));
        assert!(run_html.contains("href=\"/datasets/ds%2FAAA-20230914.dbn.zst\""));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn new_route_redirects_to_dataset() {
        let app =
            test_app(&std::env::temp_dir().join(format!("rc-test-new-{}", std::process::id())));
        let mut req = Request {
            method: "GET".to_string(),
            path: "/new".to_string(),
            query: BTreeMap::new(),
            form: BTreeMap::new(),
        };
        req.query
            .insert("file".to_string(), "/datasets/ds/AAA.dbn.zst".to_string());
        let resp = route(&app, &req);
        assert_eq!(resp.status, 303);
        assert_eq!(resp.extra[0].1, "/datasets/ds%2FAAA.dbn.zst?run=1#run-form");
        req.query.clear();
        req.query
            .insert("file".to_string(), "ds/AAA.dbn.zst".to_string());
        assert_eq!(
            route(&app, &req).extra[0].1,
            "/datasets/ds%2FAAA.dbn.zst?run=1#run-form"
        );
    }

    #[test]
    fn url_roundtrip() {
        let s = "a b/c?d=e";
        assert_eq!(url_decode(&url_encode(s).replace("%20", "+")), s);
    }
}
