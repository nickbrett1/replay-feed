# §9.1 archive contract test — implementation result

Build step §9.1 of `projects/replay-feed/replay-feed-design.md`: the §4.5
archive contract test, written *before* any replay code.

PR: https://github.com/nickbrett1/replay-feed/pull/2 (branch
`feature/archive-contract-test`, not merged).

Status: **implemented, compiled, and green locally.** `--fixture` runs in CI;
`--archive` is for a human on `ryzen`/the NAS and was **not run here** (the real
path is not reachable from this container). The checks that depend on real data
are therefore written and unit-exercised but not yet observed against the
archive.

---

## 1. What was built and where

| Item | Path |
|---|---|
| Checker | `src/contract.rs` (new, ~1565 lines incl. tests) |
| Wiring | `src/main.rs` — `mod contract;` plus a 5-line `contract` subcommand dispatch. The probe's flags and `main` flow are untouched. |
| CI step | `.buildkite/pipeline.yml` — `contract_fixture`, `depends_on: [build]`, `cargo run --locked --quiet -- contract --fixture` on `linux-ci`. Publish/smoke steps untouched. |
| Docs | `README.md` section; this file. |

### CLI surface

```text
replay-feed contract --fixture            # hermetic self-test (CI)
replay-feed contract --archive [<path>]   # real tree, read-only
replay-feed contract --help
```

`--archive` resolves its root as: positional `<path>` → `$REPLAY_FEED_ARCHIVE_ROOT`
→ `DEFAULT_ARCHIVE_ROOT = /volume1/marketdata/backup/raw`. It is not hard-coded.

Every check prints one line:

```text
PASS term4.job_id     XNAS-20260808-…: manifest.job_id == metadata.job_id == dirname
SKIP term5.immutability   write-once property needs history; …
INFO term8.overlaps   3 (dataset,symbol,date) group(s) appear in more than one …
```

`SKIP` is a distinct token from `PASS` (and `INFO` from `PASS`), and the JSON
summary repeats the skips separately. Exit status: `0` no FAIL, `1` any FAIL,
`2` usage. The last stdout line is a `serde_json` summary with `checks`
counts, `failures`, `skips`, `overlaps` and `date_mismatch_dirs`.

### Check ids, mapped to §4.5

| Id | Term | Result class |
|---|---|---|
| `term1.root` | 1 root path | PASS-capable against a real tree |
| `term2.dir_name` | 2 directory naming | PASS/FAIL |
| `term2.data_date_source` | 2 “never derive the data date from the dir name” | PASS/FAIL — filename date must equal `header.start`'s UTC date; the dir date is recorded/ignored |
| `term3.payload` | 3 exactly one structurally valid payload | PASS/FAIL |
| `term3.slug` | 3 slug derived from `metadata.query.dataset` | PASS/FAIL |
| `term3.schema` | 3 filename schema vs sidecar | PASS/FAIL |
| `term4.sidecars` | 4 three sidecars present and parse | PASS/FAIL |
| `term4.job_id` | 4 `manifest.job_id == metadata.job_id == dirname` | PASS/FAIL |
| `term5.size`, `term5.hash` | 5 integrity half | PASS/FAIL |
| `term5.immutability` | 5 property | **permanent SKIP** |
| `term6.manifest_entries` | 6 every manifest entry exists | PASS/FAIL |
| `term6.unlisted` | 6 no file outside manifest ∪ ignorables | PASS/FAIL |
| `term6.inflight` | 6 dotfile/`.tmp`/`.part` marker | PASS/FAIL |
| `term7.no_rewrite` | 7 property | **permanent SKIP** |
| `term8.overlaps` | 8 overlaps allowed | **INFO, never FAIL** |
| `term9.header_dataset`, `term9.header_schema`, `term9.symbol_map` | the extra “reading the wrong bytes” check | PASS/FAIL |

The DBN header is parsed with the **`dbn` crate** (`DynDecoder::new_inferred`,
`DbnMetadata::metadata()`); there is no hand-written byte-offset parser. The
fixture *writes* a real DBN/zstd file with `DynEncoder`, so term 9 is genuinely
exercised, not stubbed.

### Fixture scenarios

`--fixture` builds each tree in a unique temp dir (removed on drop) and asserts
the checker's behaviour. A healthy tree must have **zero** FAILs; each corrupted
tree must produce a FAIL on the specific check:

1. `healthy` — two request dirs, `@eaDir` in each, dir date `20260808` vs
   payload date `20230914`/`20230915`. All checks pass; `date_mismatch_dirs > 0`.
2. `size_mismatch` → `term5.size` FAIL.
3. `hash_mismatch` → `term5.hash` FAIL.
4. `unlisted_file` (`notes.txt`) → `term6.unlisted` FAIL.
5. `inflight_marker` (`*.dbn.zst.part`) → `term6.inflight` FAIL.
6. `overlap` (same `(XNAS.ITCH, ARM, 20230914)` in two dirs) → no FAIL, overlap
   count > 0.
7. `header_dataset_disagreement` (header `MEMX.MEMOIR`, sidecar `XNAS.ITCH`) →
   `term9.header_dataset` FAIL.
8. `header_symbol_gap` (query `[ARM, MSFT]`, header only `ARM`) →
   `term9.symbol_map` FAIL.
9. `bad_request_dir_name` (`not-a-job-id`) → `term2.dir_name` FAIL.
10. `job_id_disagreement` (manifest job_id ≠ dirname) → `term4.job_id` FAIL.

Coverage is also enforced by `cargo test`: five unit tests plus one that builds
a real DBN fixture and checks the healthy tree passes and a size mutation fails.

---

## 2. Dependencies and `Cargo.lock` delta

Direct dependencies added to `Cargo.toml`:

| Crate | Why |
|---|---|
| `dbn = "0.76"` | DBN header parsing **and** fixture encoding. §5.3/§10 forbid writing a parser. Its default `zstd` feature covers `.dbn.zst`, so **no direct `zstd` dependency** was added. |
| `serde = { version = "1", features = ["derive"] }` | Typed sidecar structs (`manifest`/`metadata`/`condition`). |
| `serde_json = "1"` | Sidecar parsing and the machine-readable summary. |
| `sha2 = "0.10"` | §4.5 term 5's integrity half (`sha256` verification). Small, no `ring`/`openssl`. |

`Cargo.lock` delta: **155 B / 1 package → 13,431 B / 59 packages** (58 added).
The bulk is `dbn`'s tree: `zstd`/`zstd-sys`/`zstd-safe` (C, pulled by `dbn`),
`time`, `csv`/`csv-core`, `json-writer`, `fallible-streaming-iterator`,
`num_enum`, `thiserror`, and `serde`. No dependency was added that the task did
not call for; `zstd` is the notable indirect one and it arrives through `dbn`,
not directly. `Cargo.lock` was regenerated with `cargo generate-lockfile`, and
all four CI commands were run with `--locked`.

Verified locally:

```text
cargo fmt --check                           ok
cargo clippy --all-targets -- -D warnings   ok
cargo build --locked                        ok
cargo test --locked                         26 passed, 0 failed
cargo run --locked -- contract --fixture    exit 0
```

---

## 3. Fixture run output (verbatim)

```text
PASS term1.root                       /tmp/replay-feed-contract-healthy-127085-1796691204262893912 exists and is a directory
PASS term4.sidecars                   XNAS-20260808-AAAAAAAAAA: manifest/metadata/condition present and parsed
PASS term4.job_id                     XNAS-20260808-AAAAAAAAAA: manifest.job_id == metadata.job_id == dirname
PASS term3.payload                    XNAS-20260808-AAAAAAAAAA: exactly one payload "xnas-itch-20230914.mbo.dbn.zst" (slug "xnas-itch", date 20230914, schema "mbo")
PASS term3.slug                       XNAS-20260808-AAAAAAAAAA: payload slug "xnas-itch" agrees with metadata.query.dataset "XNAS.ITCH"
PASS term3.schema                     XNAS-20260808-AAAAAAAAAA: payload schema "mbo" agrees with metadata.query.schema
PASS term2.data_date_source           XNAS-20260808-AAAAAAAAAA: data date 20230914 from filename agrees with DBN header.start; directory date 20260808 ignored
PASS term9.header_dataset             XNAS-20260808-AAAAAAAAAA: header dataset "XNAS.ITCH" agrees with sidecar
PASS term9.header_schema              XNAS-20260808-AAAAAAAAAA: header schema "mbo" agrees with sidecar
PASS term9.symbol_map                 XNAS-20260808-AAAAAAAAAA: header symbol map covers query.symbols ["ARM"]
PASS term5.size                       XNAS-20260808-AAAAAAAAAA: 3 manifest size(s) match the files on disk
PASS term5.hash                       XNAS-20260808-AAAAAAAAAA: 3 manifest sha256 hash(es) match the files on disk
PASS term6.manifest_entries           XNAS-20260808-AAAAAAAAAA: every manifest entry exists on disk
PASS term6.inflight                   XNAS-20260808-AAAAAAAAAA: no dotfile/.tmp/.part in-flight markers
PASS term6.unlisted                   XNAS-20260808-AAAAAAAAAA: no file outside manifest ∪ {@eaDir, .DS_Store}
PASS term4.sidecars                   XNAS-20260808-BBBBBBBBBB: manifest/metadata/condition present and parsed
PASS term4.job_id                     XNAS-20260808-BBBBBBBBBB: manifest.job_id == metadata.job_id == dirname
PASS term3.payload                    XNAS-20260808-BBBBBBBBBB: exactly one payload "xnas-itch-20230915.mbo.dbn.zst" (slug "xnas-itch", date 20230915, schema "mbo")
PASS term3.slug                       XNAS-20260808-BBBBBBBBBB: payload slug "xnas-itch" agrees with metadata.query.dataset "XNAS.ITCH"
PASS term3.schema                     XNAS-20260808-BBBBBBBBBB: payload schema "mbo" agrees with metadata.query.schema
PASS term2.data_date_source           XNAS-20260808-BBBBBBBBBB: data date 20230915 from filename agrees with DBN header.start; directory date 20260808 ignored
PASS term9.header_dataset             XNAS-20260808-BBBBBBBBBB: header dataset "XNAS.ITCH" agrees with sidecar
PASS term9.header_schema              XNAS-20260808-BBBBBBBBBB: header schema "mbo" agrees with sidecar
PASS term9.symbol_map                 XNAS-20260808-BBBBBBBBBB: header symbol map covers query.symbols ["ARM"]
PASS term5.size                       XNAS-20260808-BBBBBBBBBB: 3 manifest size(s) match the files on disk
PASS term5.hash                       XNAS-20260808-BBBBBBBBBB: 3 manifest sha256 hash(es) match the files on disk
PASS term6.manifest_entries           XNAS-20260808-BBBBBBBBBB: every manifest entry exists on disk
PASS term6.inflight                   XNAS-20260808-BBBBBBBBBB: no dotfile/.tmp/.part in-flight markers
PASS term6.unlisted                   XNAS-20260808-BBBBBBBBBB: no file outside manifest ∪ {@eaDir, .DS_Store}
SKIP term5.immutability               write-once property needs history; this checker only sees one snapshot (integrity is verified as term5.size/term5.hash)
SKIP term7.no_rewrite                 detecting an in-place rewrite needs a prior snapshot or mtimes log; not testable from one read-only pass
INFO term8.overlaps                   0 (dataset,symbol,date) group(s) appear in more than one request dir (0 duplicate occurrence(s)) — allowed, replay-feed owns dedup
PASS fixture.healthy                  healthy tree: every check passes; dir date != payload date; @eaDir tolerated
PASS fixture.size_mismatch            size mismatch is caught by term5.size
PASS fixture.hash_mismatch            hash mismatch is caught by term5.hash
PASS fixture.unlisted_file            an extra unlisted file is caught by term6.unlisted
PASS fixture.inflight_marker          a .part/.tmp/dotfile in-flight marker is caught by term6.inflight
PASS fixture.overlap                  an overlap is reported as informational and never fails the run
PASS fixture.header_dataset_disagreement a header dataset that disagrees with the sidecar is caught by term9
PASS fixture.header_symbol_gap        header symbol map not covering query.symbols is caught by term9.symbol_map
PASS fixture.bad_request_dir_name     an unexpected request directory name is caught by term2.dir_name
PASS fixture.job_id_disagreement      a job_id that disagrees with the directory name is caught by term4.job_id
{"fail":0,"mode":"fixture","ok":true,"pass":10,"scenarios":10,"skips":[{"detail":"needs history; not testable from one snapshot","id":"term5.immutability"},{"detail":"needs a prior snapshot or mtimes log","id":"term7.no_rewrite"}]}
```

(The temp path contains a PID and nanosecond stamp, so it differs per run.)

---

## 4. PASS-capable vs permanently SKIP — what this test does *not* prove

**PASS-capable** (given a reachable tree): terms 1, 2, 3, 4, 5-integrity, 6,
8-informational, and 9. In `--fixture` these are all exercised against synthetic
data; in `--archive` they are the real assertion.

**Permanently SKIP, by nature, not by laziness:**

- `term5.immutability` — a single read-only snapshot cannot prove “write-once”.
  Verified instead: every `manifest.files[].size` and `sha256` against disk.
- `term7.no_rewrite` — needs a prior snapshot or an mtimes log. There is no such
  history in the archive and this checker must not write one.

**What the test does not prove, even when it is green:**

- It only parses the DBN **header**, not the records. A file whose header agrees
  but whose body is truncated after the header would not be caught by term 9
  (though `term5.size`/`hash` would catch a truncation relative to the
  manifest).
- It does not prove the manifest is *exhaustive*: `manifest.json` cannot list
  itself, so completeness is “manifest ∪ {manifest.json, @eaDir, .DS_Store}”.
- It does not validate `manifest.files[].urls`, retention, or whether a slice is
  feature-dev approved (deliberately out of the contract, §4.5).
- It does not verify that a payload decodes to the record count implied by
  anything; there is no record-count field in the sidecars.
- Overlap counting uses `metadata.query.symbols × filename data date`, not
  symbols actually present in the DBN records.
- `--archive` was not run here, so none of the PASS-capable real checks has been
  observed on the real archive yet.

---

## 5. Where the real archive disagrees with §4.5 as written

The known two are confirmed. The rest are inferred from the ground-truth
inspection supplied with the task and from what the code must tolerate to keep
healthy data green; each is marked **[confirmed]** or **[inferred, verify with
`--archive`]**.

1. **[confirmed] Term 1 root path is wrong.** §4.5 says
   `/volume1/marketdata/`; the archive is at
   `/volume1/marketdata/backup/raw/`. The checker defaults to `backup/raw`.
2. **[confirmed] Term 6’s completeness rule fails on healthy data because of
   `@eaDir`.** `@eaDir` exists in the root and in every request directory and
   is *not* in `manifest.json`. A literal “no file outside the manifest” check
   fails every request dir. The checker treats `@eaDir` (and `.DS_Store`) as
   ignorable — an allowance the contract does not state.
3. **[inferred, verify] `manifest.json` is necessarily not in its own
   manifest.** The representative dir has 4 files (`condition`, `manifest`,
   `metadata`, payload) and the ground truth verified **three** hashes. A
   manifest cannot contain its own hash. §4.5 term 6 as written therefore
   flags `manifest.json` on every healthy directory. The checker special-cases
   it as self-excluded. This is the same class of bug as `@eaDir` and is worth
   fixing in the note.
4. **[inferred, verify] Term 3’s “dataset-slug” transformation is never
   specified.** §4.5 names the file `<dataset-slug>-<YYYYMMDD>.<schema>.dbn.zst`
   but does not say how `XNAS.ITCH` becomes `xnas-itch`. The checker assumes
   lowercase + `.` → `-`, and derives it from `metadata.query.dataset` rather
   than trusting the filename (`term3.slug`). If the archive ever contains a
   slug produced by a different rule, this is where replay would read the wrong
   file. **This belongs in the contract text.**
5. **[inferred] Term 3’s `<YYYYMMDD>` is the *data* date, but the note never
   labels it.** Term 2 warns that the directory date is a job date; term 3 does
   not explicitly say the payload date is the data date. The fixture relies on
   that reading (dir `20260808` vs payload `20230914`) and cross-checks it
   against `header.start`.
6. **[confirmed gap] Term 6’s “in-flight directory is named distinctly or
   hidden” specifies no convention.** The ground truth shows no such marker on
   completed dirs, and the contract never says what an in-flight one looks
   like. The checker therefore uses a heuristic — any dotfile or `.tmp`/`.part`
   suffix inside a request dir is a FAIL (`term6.inflight`). That is a guessed
   signature, not a documented one. Given term 6 is called “the term most
   likely to be violated”, its mechanism being undefined is the most important
   finding here.
7. **[inferred] Term 4’s job-id / directory-name agreement holds, but the
   job-id charset is not stated.** `^[A-Z]+-\d{8}-[A-Z0-9]{10}$` is inferred
   from the ten sample names. A lowercase or differently-sized job id would be
   a false FAIL; the note gives the shape only by example.
8. **[inferred, verify] Term 9’s symbol-map coverage may over-flag legitimate
   partial resolutions.** `metadata.json` has `query.symbols` (the *request*)
   and the DBN header carries the *resolved* map. If a requested symbol was
   not found for the date, Databento records it in `partial`/`not_found` and
   the header map will not cover it. The checker currently requires every
   `query.symbol` in the header map, which would FAIL such a legitimate file.
   §4.5 does not say whether replay may assume full resolution. On the real
   archive this is likely fine (single-symbol ARM requests), but the contract
   should say it. **Flagged as a possible false positive to confirm with
   `--archive`.**
9. **[confirmed observation] Term 5’s “write-once” is supported but not
   proven.** `raw/` is mode 555 root:users, so the checker can only read (it
   does). But `condition.json` carries a `last_modified_date`
   (`2025-11-27`), i.e. the *condition record* can change after the job. That
   is not a file rewrite, but it means “the directory is immutable” should be
   stated for the payload/sidecars, not read as “nothing about it ever
   changes”.
10. **[confirmed] `raw/` contains non-request entries.** Besides the ten
    request dirs there is `@eaDir`; §4.5 term 2 describes `raw/` as if it
    contains only `<VENUE>-…` dirs. A checker that assumes “every entry is a
    request dir” fails on healthy data. Ours reports non-matching directories
    as `term2.dir_name` FAIL except ignorables.

**Meta-finding:** the contract is largely accurate about *what* is on disk, but
it is under-specified exactly where a checker must make a decision: the slug
rule (term 3), the in-flight marker (term 6), the `@eaDir`/self-manifest
exclusions (term 6), and symbol-resolution assumptions (term 9). Those are the
places replay-feed could silently read the wrong bytes, and they should be
written into §4.5 rather than inferred by each implementation.

---

## 6. Guesses (explicit)

- **`manifest.json` self-exclusion.** Inferred from “4 files, 3 verified
  hashes”; not directly inspected. If the real manifest actually lists itself
  (impossible to hash honestly) this special case is harmless.
- **Slug rule** `lowercase`, `.` → `-`. Matches `XNAS.ITCH` → `xnas-itch`,
  `MEMX.MEMOIR` → `memx-memoir`; no other rule is stated.
- **Job-id charset** `[A-Z0-9]{10}` and venue `[A-Z]+`, from the ten samples.
- **In-flight signature** dotfile / `.tmp` / `.part`; the contract defines no
  marker.
- **Data date = `header.start` UTC date.** True for the sample NASDAQ session;
  could differ for an overnight/UTC-boundary session or a split file whose
  `start` is the first record rather than the query start. The check is a
  FAIL with the header date in the detail, so a mismatch is visible rather than
  silently reinterpreted.
- **Root-level stray files are a FAIL** (except `@eaDir`/`.DS_Store`). The
  ground truth did not enumerate root files; this could be too strict.
- **`condition.json` must be a non-empty top-level array.** The array shape is
  ground truth; non-empty is a judgement call.

---

## 7. Next concrete step

Run the real check on `ryzen` (or the NAS) and paste the output into this file:

```bash
cargo run --locked -- contract --archive
# or: cargo run --locked -- contract --archive /volume1/marketdata/backup/raw
```

That is what turns the **inferred** items in §5 into confirmed findings — in
particular #3 (manifest self-exclusion), #4 (slug rule), #8 (symbol coverage vs
`partial`/`not_found`) and the actual overlap count for #8. Nothing on the NAS
was touched from here, and the checker only opens files read-only.
