//! The §4.5 archive contract checker (build step §9.1).
//!
//! This is the first replay-feed code that is not the timing probe. It is
//! deliberately a *checker*, not a reader: §9 step 1 says to put the archive
//! contract on a test before any replay code exists, because an undocumented
//! assumption about the archive layout is how the replayer silently starts
//! reading the wrong bytes.
//!
//! Two modes:
//!
//! * `--fixture` builds synthetic request trees in a temp dir and asserts that
//!   the checker distinguishes healthy data from each violation. Hermetic; it is
//!   the mode CI runs.
//! * `--archive <path>` checks a real tree (default
//!   `/volume1/marketdata/backup/raw`, override with `REPLAY_FEED_ARCHIVE_ROOT`).
//!
//! Exit status is non-zero if any check FAILs. SKIP is printed separately from
//! PASS on purpose: a skipped check that reads as a pass is the exact failure
//! mode the contract exists to prevent.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use dbn::decode::{DbnMetadata, DynDecoder};
use dbn::encode::{DynEncoder, EncodeRecord, OutputEncoding};
use dbn::{Compression, MboMsg, Metadata, SType, Schema, VersionUpgradePolicy};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

/// The real archive root. §4.5 term 1 as written says
/// `/volume1/marketdata/`; the archive actually lives under `backup/raw/`.
pub const DEFAULT_ARCHIVE_ROOT: &str = "/volume1/marketdata/backup/raw";
/// Environment override, second only to the `--archive` flag.
pub const ENV_ARCHIVE_ROOT: &str = "REPLAY_FEED_ARCHIVE_ROOT";

/// Entries inside a request directory that are not part of the archive payload
/// and must not be treated as contract violations. `@eaDir` is Synology's
/// system directory and is *not* listed in `manifest.json`.
const IGNORABLE: &[&str] = &["@eaDir", ".DS_Store"];

// ---------------------------------------------------------------------------
// Result model
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Pass,
    Fail,
    Skip,
    /// Informational, never a failure. Used for the expected-overlap count.
    Info,
}

impl Status {
    fn as_str(self) -> &'static str {
        match self {
            Status::Pass => "PASS",
            Status::Fail => "FAIL",
            Status::Skip => "SKIP",
            Status::Info => "INFO",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Check {
    pub id: String,
    pub status: Status,
    pub detail: String,
}

#[derive(Clone, Debug, Default)]
pub struct Report {
    pub checks: Vec<Check>,
    /// `(dataset, symbol, date)` groups that appear in more than one request dir.
    pub overlap_groups: Vec<OverlapGroup>,
    /// Number of request dirs whose directory date differs from the payload date.
    /// Proves the checker does not take the data date from the directory name.
    pub date_mismatch_dirs: usize,
    pub request_dirs: usize,
}

#[derive(Clone, Debug)]
pub struct OverlapGroup {
    pub key: String,
    pub dirs: Vec<String>,
}

impl Report {
    fn new() -> Self {
        Self::default()
    }

    fn push(&mut self, id: &str, status: Status, detail: impl Into<String>) {
        self.checks.push(Check {
            id: id.to_string(),
            status,
            detail: detail.into(),
        });
    }

    pub fn counts(&self) -> BTreeMap<&'static str, usize> {
        let mut m = BTreeMap::new();
        for s in [Status::Pass, Status::Fail, Status::Skip, Status::Info] {
            m.insert(s.as_str(), 0);
        }
        for c in &self.checks {
            *m.get_mut(c.status.as_str()).unwrap() += 1;
        }
        m
    }

    pub fn failures(&self) -> impl Iterator<Item = &Check> {
        self.checks.iter().filter(|c| c.status == Status::Fail)
    }

    pub fn ok(&self) -> bool {
        self.failures().next().is_none()
    }

    fn fail_count(&self, id: &str) -> usize {
        self.checks
            .iter()
            .filter(|c| c.id == id && c.status == Status::Fail)
            .count()
    }
}

// ---------------------------------------------------------------------------
// Sidecar schemas (only the fields the contract needs)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct Manifest {
    job_id: String,
    files: Vec<ManifestFile>,
}

#[derive(Debug, Deserialize)]
struct ManifestFile {
    filename: String,
    size: u64,
    hash: String,
    // `urls` is present in the real manifest but the contract does not need it.
}

#[derive(Debug, Deserialize)]
struct MetadataFile {
    #[allow(dead_code)]
    version: u64,
    job_id: String,
    query: Query,
}

#[derive(Debug, Deserialize)]
struct Query {
    dataset: String,
    schema: String,
    #[serde(default)]
    symbols: Vec<String>,
    #[serde(default)]
    #[allow(dead_code)]
    start: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct ConditionEntry {
    #[allow(dead_code)]
    date: String,
    #[allow(dead_code)]
    condition: String,
}

#[derive(Debug, Clone)]
struct Payload {
    filename: String,
    slug: String,
    /// `YYYYMMDD`, taken from the filename — never from the directory name.
    date: String,
    schema: String,
}

#[derive(Debug, Clone)]
struct HeaderInfo {
    dataset: String,
    schema: Option<String>,
    symbols: BTreeSet<String>,
    start_ns: u64,
}

// ---------------------------------------------------------------------------
// Name validation (no regex dependency)
// ---------------------------------------------------------------------------

/// `^[A-Z]+-\d{8}-[A-Z0-9]{10}$`
fn valid_request_dir_name(name: &str) -> bool {
    let parts: Vec<&str> = name.split('-').collect();
    if parts.len() != 3 {
        return false;
    }
    let venue = parts[0];
    let date = parts[1];
    let job = parts[2];
    !venue.is_empty()
        && venue.chars().all(|c| c.is_ascii_uppercase())
        && date.len() == 8
        && date.chars().all(|c| c.is_ascii_digit())
        && job.len() == 10
        && job
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
}

/// `<slug>-<YYYYMMDD>.<schema>.dbn.zst`, split structurally rather than with a
/// regex so the components come back typed.
fn parse_payload_name(filename: &str) -> Option<Payload> {
    let body = filename.strip_suffix(".dbn.zst")?;
    let (slug_date, schema) = body.rsplit_once('.')?;
    if schema.is_empty()
        || !schema
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return None;
    }
    let (slug, date) = slug_date.rsplit_once('-')?;
    if slug.is_empty()
        || !slug
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
    {
        return None;
    }
    if date.len() != 8 || !date.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    Some(Payload {
        filename: filename.to_string(),
        slug: slug.to_string(),
        date: date.to_string(),
        schema: schema.to_string(),
    })
}

/// §4.5 term 3: `metadata.query.dataset` lowercased with `.` → `-`.
fn dataset_slug(dataset: &str) -> String {
    dataset.to_lowercase().replace('.', "-")
}

fn is_ignorable(name: &str) -> bool {
    IGNORABLE.contains(&name)
}

// ---------------------------------------------------------------------------
// DBN header
// ---------------------------------------------------------------------------

fn read_dbn_header(path: &Path) -> Result<HeaderInfo, String> {
    let file = File::open(path).map_err(|e| format!("open payload: {e}"))?;
    let decoder = DynDecoder::new_inferred(file, VersionUpgradePolicy::AsIs)
        .map_err(|e| format!("decode DBN metadata: {e}"))?;
    let metadata = decoder.metadata();
    let mut symbols: BTreeSet<String> = metadata.symbols.iter().cloned().collect();
    for mapping in &metadata.mappings {
        symbols.insert(mapping.raw_symbol.clone());
    }
    for interval in &metadata.intervals {
        symbols.insert(interval.stype_in_symbol.clone());
    }
    Ok(HeaderInfo {
        dataset: metadata.dataset.clone(),
        schema: metadata.schema.map(|s| s.as_str().to_string()),
        symbols,
        start_ns: metadata.start,
    })
}

/// `YYYYMMDD` for a UNIX-nanosecond timestamp, UTC. Howard Hinnant's
/// `civil_from_days`, so no date dependency is needed for one conversion.
fn utc_date_from_ns(ns: u64) -> String {
    let days = (ns / 86_400_000_000_000) as i64;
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
    format!("{y:04}{m:02}{d:02}")
}

// ---------------------------------------------------------------------------
// The checks
// ---------------------------------------------------------------------------

/// Run every check against `root`. Never panics on filesystem errors; they
/// become FAIL checks with the OS error in the detail.
pub fn check_tree(root: &Path) -> Report {
    let mut report = Report::new();

    match fs::metadata(root) {
        Ok(m) if m.is_dir() => report.push(
            "term1.root",
            Status::Pass,
            format!("{} exists and is a directory", root.display()),
        ),
        Ok(_) => {
            report.push(
                "term1.root",
                Status::Fail,
                format!("{} exists but is not a directory", root.display()),
            );
            return report;
        }
        Err(e) => {
            report.push(
                "term1.root",
                Status::Fail,
                format!("cannot stat {}: {e}", root.display()),
            );
            return report;
        }
    }

    let mut request_dirs: Vec<PathBuf> = Vec::new();
    let entries = match fs::read_dir(root) {
        Ok(e) => e,
        Err(e) => {
            report.push(
                "term1.root",
                Status::Fail,
                format!("cannot read {}: {e}", root.display()),
            );
            return report;
        }
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        let path = entry.path();
        let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
        if is_ignorable(&name) {
            continue;
        }
        if is_dir {
            if valid_request_dir_name(&name) {
                request_dirs.push(path);
            } else {
                report.push(
                    "term2.dir_name",
                    Status::Fail,
                    format!(
                        "unexpected directory {name:?} does not match <VENUE>-<YYYYMMDD>-<JOBID>"
                    ),
                );
            }
        } else {
            report.push(
                "term6.extra_root_entry",
                Status::Fail,
                format!("unexpected non-directory entry {name:?} in archive root"),
            );
        }
    }
    request_dirs.sort();

    let mut overlap_map: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    report.request_dirs = request_dirs.len();

    for dir in &request_dirs {
        check_request_dir(dir, &mut report, &mut overlap_map);
    }

    // Term 5's testable half is per-directory above; the write-once property
    // itself needs history this snapshot does not carry.
    report.push(
        "term5.immutability",
        Status::Skip,
        "write-once property needs history; this checker only sees one snapshot \
         (integrity is verified as term5.size/term5.hash)",
    );
    // Term 7 is the same class of problem.
    report.push(
        "term7.no_rewrite",
        Status::Skip,
        "detecting an in-place rewrite needs a prior snapshot or mtimes log; \
         not testable from one read-only pass",
    );

    // Term 8: overlaps are explicitly allowed, so this is INFO, never FAIL.
    let groups: Vec<OverlapGroup> = overlap_map
        .into_iter()
        .filter(|(_, dirs)| dirs.len() > 1)
        .map(|(key, dirs)| OverlapGroup {
            key,
            dirs: dirs.into_iter().collect(),
        })
        .collect();
    let extra: usize = groups.iter().map(|g| g.dirs.len() - 1).sum();
    report.push(
        "term8.overlaps",
        Status::Info,
        format!(
            "{} (dataset,symbol,date) group(s) appear in more than one request dir \
             ({} duplicate occurrence(s)) — allowed, replay-feed owns dedup",
            groups.len(),
            extra
        ),
    );
    report.overlap_groups = groups;

    report
}

fn check_request_dir(
    dir: &Path,
    report: &mut Report,
    overlap_map: &mut BTreeMap<String, BTreeSet<String>>,
) {
    let dir_name = dir
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();

    let mut sidecar_problems: Vec<String> = Vec::new();
    let manifest = read_json::<Manifest>(
        &dir.join("manifest.json"),
        "manifest.json",
        &mut sidecar_problems,
    );
    let metadata = read_json::<MetadataFile>(
        &dir.join("metadata.json"),
        "metadata.json",
        &mut sidecar_problems,
    );
    let condition = read_json::<Vec<ConditionEntry>>(
        &dir.join("condition.json"),
        "condition.json",
        &mut sidecar_problems,
    );
    check_condition(condition, &mut sidecar_problems);

    if sidecar_problems.is_empty() {
        report.push(
            "term4.sidecars",
            Status::Pass,
            format!("{dir_name}: manifest/metadata/condition present and parsed"),
        );
    } else {
        for p in &sidecar_problems {
            report.push("term4.sidecars", Status::Fail, format!("{dir_name}: {p}"));
        }
    }

    // Term 4: job_id agreement across both sidecars and the directory name.
    match (&manifest, &metadata) {
        (Some(m), Some(md)) => {
            let mut bad = Vec::new();
            if m.job_id != dir_name {
                bad.push(format!("manifest.job_id {:?}", m.job_id));
            }
            if md.job_id != dir_name {
                bad.push(format!("metadata.job_id {:?}", md.job_id));
            }
            if bad.is_empty() {
                report.push(
                    "term4.job_id",
                    Status::Pass,
                    format!("{dir_name}: manifest.job_id == metadata.job_id == dirname"),
                );
            } else {
                report.push(
                    "term4.job_id",
                    Status::Fail,
                    format!("{dir_name}: {} != dirname", bad.join(", ")),
                );
            }
        }
        _ => report.push(
            "term4.job_id",
            Status::Fail,
            format!("{dir_name}: cannot compare job_id without both sidecars"),
        ),
    }

    // Term 3 + 9: find the payload and read its header.
    let payload = find_payload(dir, &dir_name, report);
    let header = payload
        .as_ref()
        .and_then(|p| match read_dbn_header(&dir.join(&p.filename)) {
            Ok(h) => Some(h),
            Err(e) => {
                report.push(
                    "term9.header",
                    Status::Fail,
                    format!("{dir_name}: {}: {e}", p.filename),
                );
                None
            }
        });

    if let (Some(p), Some(md)) = (&payload, &metadata) {
        let expected_slug = dataset_slug(&md.query.dataset);
        if p.slug == expected_slug {
            report.push(
                "term3.slug",
                Status::Pass,
                format!(
                    "{dir_name}: payload slug {:?} agrees with metadata.query.dataset {:?}",
                    p.slug, md.query.dataset
                ),
            );
        } else {
            report.push(
                "term3.slug",
                Status::Fail,
                format!(
                    "{dir_name}: payload slug {:?} != slug({:?}) = {:?}",
                    p.slug, md.query.dataset, expected_slug
                ),
            );
        }
        if p.schema == md.query.schema {
            report.push(
                "term3.schema",
                Status::Pass,
                format!(
                    "{dir_name}: payload schema {:?} agrees with metadata.query.schema",
                    p.schema
                ),
            );
        } else {
            report.push(
                "term3.schema",
                Status::Fail,
                format!(
                    "{dir_name}: payload schema {:?} != metadata.query.schema {:?}",
                    p.schema, md.query.schema
                ),
            );
        }
    }

    // Term 2 assertion: the data date comes from the filename and is confirmed
    // by the DBN header, never parsed out of the directory name.
    if let (Some(p), Some(h)) = (&payload, &header) {
        let header_date = utc_date_from_ns(h.start_ns);
        let dir_date = dir_name.split('-').nth(1).unwrap_or("");
        if dir_date != p.date {
            report.date_mismatch_dirs += 1;
        }
        if header_date == p.date {
            report.push(
                "term2.data_date_source",
                Status::Pass,
                format!(
                    "{dir_name}: data date {} from filename agrees with DBN header.start; \
                     directory date {dir_date} ignored",
                    p.date
                ),
            );
        } else {
            report.push(
                "term2.data_date_source",
                Status::Fail,
                format!(
                    "{dir_name}: filename date {} != DBN header.start date {header_date} \
                     (directory date {dir_date})",
                    p.date
                ),
            );
        }
    }

    // Term 9: header/sidecar agreement — reading the wrong bytes detection.
    if let (Some(p), Some(h), Some(md)) = (&payload, &header, &metadata) {
        if h.dataset == md.query.dataset {
            report.push(
                "term9.header_dataset",
                Status::Pass,
                format!(
                    "{dir_name}: header dataset {:?} agrees with sidecar",
                    h.dataset
                ),
            );
        } else {
            report.push(
                "term9.header_dataset",
                Status::Fail,
                format!(
                    "{dir_name}: {} header dataset {:?} != sidecar query.dataset {:?}",
                    p.filename, h.dataset, md.query.dataset
                ),
            );
        }
        match &h.schema {
            Some(s) if s == &md.query.schema => report.push(
                "term9.header_schema",
                Status::Pass,
                format!("{dir_name}: header schema {s:?} agrees with sidecar"),
            ),
            Some(s) => report.push(
                "term9.header_schema",
                Status::Fail,
                format!(
                    "{dir_name}: header schema {s:?} != sidecar query.schema {:?}",
                    md.query.schema
                ),
            ),
            None => report.push(
                "term9.header_schema",
                Status::Fail,
                format!("{dir_name}: header schema is unspecified (mixed stream)"),
            ),
        }
        let mut missing: Vec<&str> = md
            .query
            .symbols
            .iter()
            .map(String::as_str)
            .filter(|s| !h.symbols.contains(*s))
            .collect();
        missing.sort_unstable();
        if missing.is_empty() {
            report.push(
                "term9.symbol_map",
                Status::Pass,
                format!(
                    "{dir_name}: header symbol map covers query.symbols {:?}",
                    md.query.symbols
                ),
            );
        } else {
            report.push(
                "term9.symbol_map",
                Status::Fail,
                format!(
                    "{dir_name}: header symbol map is missing sidecar query.symbols {missing:?}"
                ),
            );
        }
    }

    // Terms 5 and 6 are manifest-driven.
    if let Some(m) = &manifest {
        check_manifest_integrity(dir, &dir_name, m, report);
        check_completeness(dir, &dir_name, m, report);
    }

    // Term 8 bookkeeping: collect (dataset, symbol, date) per directory.
    if let (Some(p), Some(md)) = (&payload, &metadata) {
        for symbol in &md.query.symbols {
            let key = format!("{}|{}|{}", md.query.dataset, symbol, p.date);
            overlap_map.entry(key).or_default().insert(dir_name.clone());
        }
    }
}

fn read_json<T: for<'de> Deserialize<'de>>(
    path: &Path,
    label: &str,
    problems: &mut Vec<String>,
) -> Option<T> {
    let bytes = match fs::read(path) {
        Ok(b) => b,
        Err(e) => {
            problems.push(format!("{label}: not readable: {e}"));
            return None;
        }
    };
    match serde_json::from_slice::<T>(&bytes) {
        Ok(v) => Some(v),
        Err(e) => {
            problems.push(format!("{label}: not valid JSON for its schema: {e}"));
            None
        }
    }
}

/// `condition.json` is a top-level JSON *array*, not an object. An empty array
/// parses but means "no condition information", which is not a usable archive
/// record either.
fn check_condition(condition: Option<Vec<ConditionEntry>>, problems: &mut Vec<String>) {
    match condition {
        None => {}
        Some(entries) if entries.is_empty() => {
            problems.push("condition.json: top-level array is empty".to_string())
        }
        Some(entries) => {
            if let Some(e) = entries
                .iter()
                .find(|e| e.condition.is_empty() || e.date.is_empty())
            {
                problems.push(format!(
                    "condition.json: entry has empty date/condition ({:?}/{:?})",
                    e.date, e.condition
                ))
            }
        }
    }
}

fn find_payload(dir: &Path, dir_name: &str, report: &mut Report) -> Option<Payload> {
    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) => {
            report.push(
                "term3.payload",
                Status::Fail,
                format!("{dir_name}: cannot list directory: {e}"),
            );
            return None;
        }
    };
    let mut payloads: Vec<Payload> = Vec::new();
    let mut bad_zst: Vec<String> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if entry.file_type().map(|t| t.is_dir()).unwrap_or(false) {
            continue;
        }
        if name.ends_with(".dbn.zst") {
            match parse_payload_name(&name) {
                Some(p) => payloads.push(p),
                None => bad_zst.push(name),
            }
        }
    }
    if !bad_zst.is_empty() {
        report.push(
            "term3.payload",
            Status::Fail,
            format!(
                "{dir_name}: .dbn.zst file(s) do not match <slug>-<YYYYMMDD>.<schema>.dbn.zst: \
                 {bad_zst:?}"
            ),
        );
    }
    match payloads.len() {
        1 if bad_zst.is_empty() => {
            let p = payloads.remove(0);
            report.push(
                "term3.payload",
                Status::Pass,
                format!(
                    "{dir_name}: exactly one payload {:?} (slug {:?}, date {}, schema {:?})",
                    p.filename, p.slug, p.date, p.schema
                ),
            );
            Some(p)
        }
        0 => {
            report.push(
                "term3.payload",
                Status::Fail,
                format!("{dir_name}: no payload file matching <slug>-<YYYYMMDD>.<schema>.dbn.zst"),
            );
            None
        }
        n => {
            report.push(
                "term3.payload",
                Status::Fail,
                format!("{dir_name}: {n} payload files; the contract requires exactly one"),
            );
            None
        }
    }
}

fn check_manifest_integrity(dir: &Path, dir_name: &str, manifest: &Manifest, report: &mut Report) {
    let mut bad_size: Vec<String> = Vec::new();
    let mut bad_hash: Vec<String> = Vec::new();
    let mut bad_name: Vec<String> = Vec::new();

    for f in &manifest.files {
        if f.filename.is_empty()
            || f.filename.starts_with('/')
            || f.filename.contains("..")
            || f.filename.contains(['/', '\\'])
        {
            bad_name.push(f.filename.clone());
            continue;
        }
        let path = dir.join(&f.filename);
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(e) => {
                bad_size.push(format!("{}: unreadable ({e})", f.filename));
                continue;
            }
        };
        if bytes.len() as u64 != f.size {
            bad_size.push(format!(
                "{}: manifest size {} != actual {}",
                f.filename,
                f.size,
                bytes.len()
            ));
        }
        let actual = sha256_hex(&bytes);
        let expected = f.hash.strip_prefix("sha256:").unwrap_or(&f.hash);
        if !actual.eq_ignore_ascii_case(expected) {
            bad_hash.push(format!(
                "{}: manifest hash {} != actual sha256:{actual}",
                f.filename, f.hash
            ));
        }
    }

    if !bad_name.is_empty() {
        report.push(
            "term5.integrity",
            Status::Fail,
            format!("{dir_name}: unsafe manifest filename(s) {bad_name:?}"),
        );
    }
    if bad_size.is_empty() {
        report.push(
            "term5.size",
            Status::Pass,
            format!(
                "{dir_name}: {} manifest size(s) match the files on disk",
                manifest.files.len()
            ),
        );
    } else {
        for b in bad_size {
            report.push("term5.size", Status::Fail, format!("{dir_name}: {b}"));
        }
    }
    if bad_hash.is_empty() {
        report.push(
            "term5.hash",
            Status::Pass,
            format!(
                "{dir_name}: {} manifest sha256 hash(es) match the files on disk",
                manifest.files.len()
            ),
        );
    } else {
        for b in bad_hash {
            report.push("term5.hash", Status::Fail, format!("{dir_name}: {b}"));
        }
    }
}

fn check_completeness(dir: &Path, dir_name: &str, manifest: &Manifest, report: &mut Report) {
    let listed: BTreeSet<&str> = manifest.files.iter().map(|f| f.filename.as_str()).collect();

    let mut missing: Vec<String> = Vec::new();
    for f in &manifest.files {
        if !f.filename.is_empty()
            && !f.filename.contains(['/', '\\'])
            && !dir.join(&f.filename).is_file()
        {
            missing.push(f.filename.clone());
        }
    }
    if missing.is_empty() {
        report.push(
            "term6.manifest_entries",
            Status::Pass,
            format!("{dir_name}: every manifest entry exists on disk"),
        );
    } else {
        report.push(
            "term6.manifest_entries",
            Status::Fail,
            format!("{dir_name}: manifest entries missing on disk {missing:?}"),
        );
    }

    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) => {
            report.push(
                "term6.unlisted",
                Status::Fail,
                format!("{dir_name}: cannot list directory: {e}"),
            );
            return;
        }
    };

    let mut unlisted: Vec<String> = Vec::new();
    let mut inflight: Vec<String> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();
        if is_ignorable(&name) {
            continue;
        }
        // `manifest.json` cannot list itself: its hash would have to contain
        // itself. Treat it as intrinsically self-excluded rather than a
        // violation (documented as a contract/§4.5 disagreement).
        if name == "manifest.json" {
            continue;
        }
        if name.starts_with('.') || name.ends_with(".tmp") || name.ends_with(".part") {
            inflight.push(name.clone());
        }
        if !listed.contains(name.as_str()) {
            unlisted.push(name);
        }
    }

    if inflight.is_empty() {
        report.push(
            "term6.inflight",
            Status::Pass,
            format!("{dir_name}: no dotfile/.tmp/.part in-flight markers"),
        );
    } else {
        report.push(
            "term6.inflight",
            Status::Fail,
            format!("{dir_name}: in-flight marker(s) present {inflight:?}"),
        );
    }

    if unlisted.is_empty() {
        report.push(
            "term6.unlisted",
            Status::Pass,
            format!("{dir_name}: no file outside manifest ∪ {{@eaDir, .DS_Store}}"),
        );
    } else {
        report.push(
            "term6.unlisted",
            Status::Fail,
            format!("{dir_name}: file(s) neither in manifest.json nor ignorable: {unlisted:?}"),
        );
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

const USAGE: &str = "\
replay-feed archive contract checker (§4.5, build step §9.1)

USAGE:
  replay-feed contract --fixture
  replay-feed contract --archive [<path>]
  replay-feed contract --help

--fixture   Hermetic self-test: build synthetic request trees in a temp dir and
            prove the checker detects each violation. This is what CI runs.
--archive   Check a real archive tree. <path> defaults to $REPLAY_FEED_ARCHIVE_ROOT,
            then to /volume1/marketdata/backup/raw.

Exit status: 0 when no check failed, 1 on any FAIL, 2 on a usage error.
SKIP is printed separately from PASS: a skipped check proves nothing.";

/// Returns the process exit code, in the style of `main`.
pub fn run(argv: &[String]) -> i32 {
    let mut mode: Option<Mode> = None;
    let mut root: Option<PathBuf> = None;
    let mut i = 0;
    while i < argv.len() {
        match argv[i].as_str() {
            "--help" | "-h" => {
                println!("{USAGE}");
                return 0;
            }
            "--fixture" => mode = Some(Mode::Fixture),
            "--archive" => {
                mode = Some(Mode::Archive);
                // Optional value: consume only if it is not another flag.
                if let Some(next) = argv.get(i + 1) {
                    if !next.starts_with('-') {
                        root = Some(PathBuf::from(next));
                        i += 1;
                    }
                }
            }
            other => {
                eprintln!("error: unknown argument {other}\n\n{USAGE}");
                return 2;
            }
        }
        i += 1;
    }

    match mode {
        Some(Mode::Fixture) => run_fixture(),
        Some(Mode::Archive) => {
            let root = root
                .or_else(|| std::env::var_os(ENV_ARCHIVE_ROOT).map(PathBuf::from))
                .unwrap_or_else(|| PathBuf::from(DEFAULT_ARCHIVE_ROOT));
            run_archive(&root)
        }
        None => {
            eprintln!("error: choose --fixture or --archive\n\n{USAGE}");
            2
        }
    }
}

#[derive(Clone, Copy)]
enum Mode {
    Fixture,
    Archive,
}

fn print_check(c: &Check) {
    println!("{:<4} {:<32} {}", c.status.as_str(), c.id, c.detail);
}

fn summary_json(mode: &str, root: &Path, report: &Report) -> Value {
    let counts = report.counts();
    json!({
        "mode": mode,
        "root": root.display().to_string(),
        "request_dirs": report.request_dirs,
        "checks": counts,
        "ok": report.ok(),
        "date_mismatch_dirs": report.date_mismatch_dirs,
        "overlaps": {
            "groups": report.overlap_groups.len(),
            "detail": report.overlap_groups.iter().map(|g| json!({
                "key": g.key,
                "dirs": g.dirs,
            })).collect::<Vec<_>>(),
        },
        "failures": report.failures().map(|c| json!({
            "id": c.id,
            "detail": c.detail,
        })).collect::<Vec<_>>(),
        "skips": report.checks.iter().filter(|c| c.status == Status::Skip).map(|c| json!({
            "id": c.id,
            "detail": c.detail,
        })).collect::<Vec<_>>(),
    })
}

fn run_archive(root: &Path) -> i32 {
    let report = check_tree(root);
    for c in &report.checks {
        print_check(c);
    }
    println!("{}", summary_json("archive", root, &report));
    if report.ok() {
        0
    } else {
        1
    }
}

// ---------------------------------------------------------------------------
// Fixture mode
// ---------------------------------------------------------------------------

struct TempTree {
    path: PathBuf,
}

impl TempTree {
    fn new(label: &str) -> io::Result<Self> {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "replay-feed-contract-{label}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&path)?;
        Ok(Self { path })
    }
}

impl Drop for TempTree {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

/// A synthetic request directory specification.
#[derive(Clone)]
struct ReqSpec {
    dirname: String,
    /// `metadata.query.dataset`, e.g. `XNAS.ITCH`.
    dataset: String,
    /// Dataset actually written into the DBN header; differs only in the
    /// header-disagreement scenario.
    header_dataset: String,
    schema: String,
    header_schema: Schema,
    /// `metadata.query.symbols` (input symbols).
    symbols: Vec<String>,
    /// Symbols written into the header symbol map.
    header_symbols: Vec<String>,
    /// Date in the payload filename, `YYYYMMDD`.
    payload_date: String,
    /// DBN `header.start`, nanoseconds since epoch.
    start_ns: u64,
}

fn ns_for_date(yyyymmdd: &str) -> u64 {
    let y: i64 = yyyymmdd[0..4].parse().unwrap();
    let m: i64 = yyyymmdd[4..6].parse().unwrap();
    let d: i64 = yyyymmdd[6..8].parse().unwrap();
    // days_from_civil (Howard Hinnant), UTC midnight.
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    (days as u64) * 86_400_000_000_000
}

fn build_request(root: &Path, spec: &ReqSpec) -> io::Result<RequestHandle> {
    let dir = root.join(&spec.dirname);
    fs::create_dir_all(&dir)?;
    // @eaDir is Synology's system dir and is genuinely not in the manifest.
    fs::create_dir_all(dir.join("@eaDir"))?;

    let slug = dataset_slug(&spec.dataset);
    let payload_name = format!("{slug}-{}.{}.dbn.zst", spec.payload_date, spec.schema);
    let payload_path = dir.join(&payload_name);
    write_dbn_zst(&payload_path, spec)?;

    let metadata = json!({
        "version": 1,
        "job_id": spec.dirname,
        "query": {
            "dataset": spec.dataset,
            "schema": spec.schema,
            "symbols": spec.symbols,
            "type_in": "raw_symbol",
            "type_out": "instrument_id",
            "start": spec.start_ns as i64,
            "end": (spec.start_ns + 3_600_000_000_000u64) as i64,
            "limit": null,
            "encoding": "dbn",
            "compression": "zstd",
        },
        "customizations": {
            "pretty_px": false,
            "pretty_ts": false,
            "map_symbols": true,
            "split_symbols": false,
            "split_duration": null,
            "split_size": null,
            "packaging": "none",
            "delivery": "download",
        },
    });
    let condition = json!([{
        "date": format!("{}-{}-{}", &spec.payload_date[0..4], &spec.payload_date[4..6], &spec.payload_date[6..8]),
        "condition": "available",
        "last_modified_date": "2025-11-27",
    }]);
    fs::write(dir.join("metadata.json"), serializer(&metadata))?;
    fs::write(dir.join("condition.json"), serializer(&condition))?;

    // The real manifest lists the payload and the two other sidecars, but not
    // manifest.json itself (it cannot hash itself).
    let mut files = Vec::new();
    for name in ["metadata.json", "condition.json", payload_name.as_str()] {
        let bytes = fs::read(dir.join(name))?;
        files.push(json!({
            "filename": name,
            "size": bytes.len(),
            "hash": format!("sha256:{}", sha256_hex(&bytes)),
            "urls": { "https": "https://example.invalid/x", "ftp": "ftp://example.invalid/x" },
        }));
    }
    let manifest = json!({ "job_id": spec.dirname, "files": files });
    fs::write(dir.join("manifest.json"), serializer(&manifest))?;

    Ok(RequestHandle { dir })
}

struct RequestHandle {
    dir: PathBuf,
}

fn serializer(v: &Value) -> Vec<u8> {
    serde_json::to_vec_pretty(v).expect("fixture JSON is serializable")
}

fn write_dbn_zst(path: &Path, spec: &ReqSpec) -> io::Result<()> {
    let end = spec.start_ns + 3_600_000_000_000u64;
    let metadata = Metadata::builder()
        .dataset(&spec.header_dataset)
        .schema(Some(spec.header_schema))
        .start(spec.start_ns)
        .end(std::num::NonZeroU64::new(end))
        .stype_in(Some(SType::RawSymbol))
        .stype_out(SType::InstrumentId)
        .symbols(spec.header_symbols.clone())
        .build();
    let file = File::create(path)?;
    let mut encoder = DynEncoder::builder(file, OutputEncoding::Dbn, Compression::Zstd, &metadata)
        .build()
        .map_err(|e| io::Error::other(format!("build DBN encoder: {e}")))?;
    encoder
        .encode_record(&MboMsg::default())
        .map_err(|e| io::Error::other(format!("encode DBN record: {e}")))?;
    encoder
        .finish()
        .map_err(|e| io::Error::other(format!("finish DBN file: {e}")))?;
    Ok(())
}

/// Rewrite `manifest.json` after mutating its parsed JSON.
fn edit_manifest(dir: &Path, edit: impl FnOnce(&mut Value)) -> io::Result<()> {
    let path = dir.join("manifest.json");
    let mut value: Value =
        serde_json::from_slice(&fs::read(&path)?).expect("fixture manifest parses");
    edit(&mut value);
    fs::write(path, serializer(&value))
}

fn healthy_spec(dirname: &str, payload_date: &str) -> ReqSpec {
    ReqSpec {
        dirname: dirname.to_string(),
        dataset: "XNAS.ITCH".to_string(),
        header_dataset: "XNAS.ITCH".to_string(),
        schema: "mbo".to_string(),
        header_schema: Schema::Mbo,
        symbols: vec!["ARM".to_string()],
        header_symbols: vec!["ARM".to_string()],
        payload_date: payload_date.to_string(),
        start_ns: ns_for_date(payload_date),
    }
}

fn run_fixture() -> i32 {
    let mut scenario_checks: Vec<Check> = Vec::new();

    // 1. Healthy tree: both the layout and the sidecar/header agreement pass.
    // The directory date (20260808) deliberately differs from the payload date
    // (20230914), and @eaDir is present. This must not fail.
    {
        let tree = match TempTree::new("healthy") {
            Ok(t) => t,
            Err(e) => {
                eprintln!("error: cannot create fixture temp dir: {e}");
                return 1;
            }
        };
        let mut ok = true;
        for (dirname, date) in [
            ("XNAS-20260808-AAAAAAAAAA", "20230914"),
            ("XNAS-20260808-BBBBBBBBBB", "20230915"),
        ] {
            if let Err(e) = build_request(&tree.path, &healthy_spec(dirname, date)) {
                eprintln!("error: cannot build fixture: {e}");
                return 1;
            }
        }
        let report = check_tree(&tree.path);
        for c in &report.checks {
            print_check(c);
        }
        if !report.ok() {
            ok = false;
        }
        if report.date_mismatch_dirs == 0 {
            ok = false;
        }
        scenario_checks.push(Check {
            id: "fixture.healthy".to_string(),
            status: if ok { Status::Pass } else { Status::Fail },
            detail: if ok {
                "healthy tree: every check passes; dir date != payload date; @eaDir tolerated"
                    .to_string()
            } else {
                "healthy tree produced a FAIL (or exercised no dir-date/payload-date mismatch)"
                    .to_string()
            },
        });
    }

    // 2. Size mismatch must fail term5.size.
    scenario_checks.push(scenario(
        "size_mismatch",
        |root| {
            let h = build_request(root, &healthy_spec("XNAS-20260808-CCCCCCCCCC", "20230914"))?;
            edit_manifest(&h.dir, |m| {
                m["files"][2]["size"] = json!(1_u64);
            })?;
            Ok(())
        },
        |r| r.fail_count("term5.size") > 0,
        "size mismatch is caught by term5.size",
    ));

    // 3. Hash mismatch must fail term5.hash.
    scenario_checks.push(scenario(
        "hash_mismatch",
        |root| {
            let h = build_request(root, &healthy_spec("XNAS-20260808-DDDDDDDDDD", "20230914"))?;
            edit_manifest(&h.dir, |m| {
                m["files"][2]["hash"] = json!(format!("sha256:{}", "0".repeat(64)));
            })?;
            Ok(())
        },
        |r| r.fail_count("term5.hash") > 0,
        "hash mismatch is caught by term5.hash",
    ));

    // 4. A file present but not in the manifest must fail term6.unlisted.
    scenario_checks.push(scenario(
        "unlisted_file",
        |root| {
            let h = build_request(root, &healthy_spec("XNAS-20260808-EEEEEEEEEE", "20230914"))?;
            fs::write(h.dir.join("notes.txt"), b"not in the manifest")?;
            Ok(())
        },
        |r| r.fail_count("term6.unlisted") > 0,
        "an extra unlisted file is caught by term6.unlisted",
    ));

    // 5. An in-flight marker must fail term6.inflight.
    scenario_checks.push(scenario(
        "inflight_marker",
        |root| {
            let h = build_request(root, &healthy_spec("XNAS-20260808-FFFFFFFFFF", "20230914"))?;
            // Named so it is neither a `.dbn.zst` payload nor a manifest entry.
            fs::write(
                h.dir.join("xnas-itch-20230914.mbo.dbn.zst.part"),
                b"partial",
            )?;
            Ok(())
        },
        |r| r.fail_count("term6.inflight") > 0,
        "a .part/.tmp/dotfile in-flight marker is caught by term6.inflight",
    ));

    // 6. Overlap: the same (dataset, symbol, date) in two job dirs is INFO,
    // never a failure, and the count is actually non-zero.
    scenario_checks.push(scenario(
        "overlap",
        |root| {
            for dirname in ["XNAS-20260808-GGGGGGGGGG", "XNAS-20260807-HHHHHHHHHH"] {
                build_request(root, &healthy_spec(dirname, "20230914"))?;
            }
            Ok(())
        },
        |r| r.ok() && !r.overlap_groups.is_empty(),
        "an overlap is reported as informational and never fails the run",
    ));

    // 7. Header disagrees with the sidecar: the wrong-bytes detector fires.
    scenario_checks.push(scenario(
        "header_dataset_disagreement",
        |root| {
            let mut spec = healthy_spec("XNAS-20260808-IIIIIIIIII", "20230914");
            spec.header_dataset = "MEMX.MEMOIR".to_string();
            build_request(root, &spec)?;
            Ok(())
        },
        |r| r.fail_count("term9.header_dataset") > 0,
        "a header dataset that disagrees with the sidecar is caught by term9",
    ));

    // 8. Header symbol map does not cover the sidecar's query symbols.
    scenario_checks.push(scenario(
        "header_symbol_gap",
        |root| {
            let mut spec = healthy_spec("XNAS-20260808-JJJJJJJJJJ", "20230914");
            spec.symbols = vec!["ARM".to_string(), "MSFT".to_string()];
            spec.header_symbols = vec!["ARM".to_string()];
            build_request(root, &spec)?;
            Ok(())
        },
        |r| r.fail_count("term9.symbol_map") > 0,
        "header symbol map not covering query.symbols is caught by term9.symbol_map",
    ));

    // 9. A directory that is not a Databento job id must fail term2.
    scenario_checks.push(scenario(
        "bad_request_dir_name",
        |root| {
            fs::create_dir_all(root.join("not-a-job-id"))?;
            Ok(())
        },
        |r| r.fail_count("term2.dir_name") > 0,
        "an unexpected request directory name is caught by term2.dir_name",
    ));

    // 10. job_id disagreement between sidecars and dirname must fail term4.
    scenario_checks.push(scenario(
        "job_id_disagreement",
        |root| {
            let h = build_request(root, &healthy_spec("XNAS-20260808-KKKKKKKKKK", "20230914"))?;
            edit_manifest(&h.dir, |m| {
                m["job_id"] = json!("XNAS-20260808-ZZZZZZZZZZ");
            })?;
            Ok(())
        },
        |r| r.fail_count("term4.job_id") > 0,
        "a job_id that disagrees with the directory name is caught by term4.job_id",
    ));

    for c in &scenario_checks {
        print_check(c);
    }

    let mut pass = 0;
    let mut fail = 0;
    for c in &scenario_checks {
        match c.status {
            Status::Pass => pass += 1,
            Status::Fail => fail += 1,
            _ => {}
        }
    }
    println!(
        "{}",
        json!({
            "mode": "fixture",
            "scenarios": scenario_checks.len(),
            "pass": pass,
            "fail": fail,
            "ok": fail == 0,
            "skips": [
                {"id": "term5.immutability", "detail": "needs history; not testable from one snapshot"},
                {"id": "term7.no_rewrite", "detail": "needs a prior snapshot or mtimes log"},
            ],
        })
    );
    if fail == 0 {
        0
    } else {
        1
    }
}

fn scenario(
    label: &str,
    setup: impl FnOnce(&Path) -> io::Result<()>,
    verify: impl FnOnce(&Report) -> bool,
    pass_detail: &str,
) -> Check {
    let tree = match TempTree::new(label) {
        Ok(t) => t,
        Err(e) => {
            return Check {
                id: format!("fixture.{label}"),
                status: Status::Fail,
                detail: format!("cannot create fixture temp dir: {e}"),
            };
        }
    };
    if let Err(e) = setup(&tree.path) {
        return Check {
            id: format!("fixture.{label}"),
            status: Status::Fail,
            detail: format!("fixture setup failed: {e}"),
        };
    }
    let report = check_tree(&tree.path);
    let ok = verify(&report);
    Check {
        id: format!("fixture.{label}"),
        status: if ok { Status::Pass } else { Status::Fail },
        detail: if ok {
            pass_detail.to_string()
        } else {
            format!(
                "expected detection did not happen; counts={:?}",
                report.counts()
            )
        },
    }
}

// ---------------------------------------------------------------------------
// Unit tests for the pure pieces
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_dir_names_match_the_contract_pattern() {
        assert!(valid_request_dir_name("XNAS-20260808-QPFMNPF5LJ"));
        assert!(valid_request_dir_name("MEMX-20260807-PK5WJECDNT"));
        assert!(!valid_request_dir_name("@eaDir"));
        assert!(!valid_request_dir_name("XNAS-20260808-short"));
        assert!(!valid_request_dir_name("xnas-20260808-QPFMNPF5LJ"));
        assert!(!valid_request_dir_name("XNAS-2026088-QPFMNPF5LJ"));
        assert!(!valid_request_dir_name("XNAS-20260808-QPFMNPF5LJ-EXTRA"));
    }

    #[test]
    fn payload_names_parse_structurally() {
        let p = parse_payload_name("xnas-itch-20230914.mbo.dbn.zst").unwrap();
        assert_eq!(p.slug, "xnas-itch");
        assert_eq!(p.date, "20230914");
        assert_eq!(p.schema, "mbo");
        assert!(parse_payload_name("xnas-itch-20230914.mbo.dbn").is_none());
        assert!(parse_payload_name("xnas-itch-2023091.mbo.dbn.zst").is_none());
        assert!(parse_payload_name("XNAS-ITCH-20230914.mbo.dbn.zst").is_none());
        assert!(parse_payload_name("xnas-itch-20230914.MBO.dbn.zst").is_none());
    }

    #[test]
    fn dataset_slug_is_lowercase_with_dashes() {
        assert_eq!(dataset_slug("XNAS.ITCH"), "xnas-itch");
        assert_eq!(dataset_slug("MEMX.MEMOIR"), "memx-memoir");
        assert_eq!(dataset_slug("GLBX.MDP3"), "glbx-mdp3");
    }

    #[test]
    fn utc_date_round_trips_known_dates() {
        assert_eq!(utc_date_from_ns(ns_for_date("20230914")), "20230914");
        assert_eq!(utc_date_from_ns(ns_for_date("20260808")), "20260808");
        assert_eq!(utc_date_from_ns(0), "19700101");
    }

    /// The whole fixture protocol is itself a test: a healthy tree must pass and
    /// a size mutation must be caught. Kept here (rather than only in
    /// `--fixture`) so `cargo test --locked` exercises the dbn writer/reader.
    #[test]
    fn fixture_healthy_tree_passes_and_a_size_mutation_fails() {
        let tree = TempTree::new("unit").unwrap();
        let spec = healthy_spec("XNAS-20260808-LLLLLLLLLL", "20230914");
        let handle = build_request(&tree.path, &spec).unwrap();
        let report = check_tree(&tree.path);
        assert!(
            report.ok(),
            "healthy fixture failed: {:?}",
            report.failures().collect::<Vec<_>>()
        );
        assert_eq!(report.date_mismatch_dirs, 1);
        assert_eq!(report.overlap_groups.len(), 0);

        edit_manifest(&handle.dir, |m| m["files"][2]["size"] = json!(1_u64)).unwrap();
        let report = check_tree(&tree.path);
        assert_eq!(report.fail_count("term5.size"), 1);
    }

    #[test]
    fn sha256_matches_a_known_vector() {
        // NIST test vector for "abc".
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
