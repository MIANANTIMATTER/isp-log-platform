//! `isp-lookup-bench`: **development only.** The fictional, production-shaped dataset for the lookup-index
//! benchmark (Phase 2 part 2.2a, ADR 0012). See the library documentation and `docs/measurements/`.
#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use lookup_bench::lookup::{self, LookupOptions};
use lookup_bench::{RewriteOptions, Shape, generate, rewrite};

const USAGE: &str = "isp-lookup-bench: DEVELOPMENT ONLY, the fictional dataset for the lookup-index benchmark

USAGE:
  isp-lookup-bench generate --out DIR [--tenants 4] [--routers-per-tenant 5] [--pool-size 8]
      [--subscribers-per-router 2000] [--router-skew 1.0] [--subscriber-skew 1.0] [--destination-skew 1.0]
      [--lines-per-second 121700] [--seconds 300] [--start 2026-11-18T19:00:00Z] [--writers 2] [--seed 1]
      [--probes 1000]

  DIR must be outside the repository; DIR/data must not hold files yet. Writes DIR/devices.yaml, DIR/data/,
  DIR/probes.jsonl and DIR/report.json, and prints the report.

  isp-lookup-bench lookup --data DIR [--queries 300] [--full-scans 10] [--tolerance 60] [--block 1024]
      [--lookup-seed 7] [--cold 0]

  Runs exact, port-block and random lookups on the dataset in DIR with row-group statistics and the page
  index, and with bloom filters if the files have them, checks every answer against a full scan, writes
  DIR/lookup-report.json and prints it. Fails if any answer differs from the full scan. --cold N runs the first
  N exact lookups again, each after the dataset's own files are dropped from the page cache (posix_fadvise; no
  root, no global cache drop).

  isp-lookup-bench rewrite --from DIR --to DIR [--bloom-fpp 0.01] [--page-rows N] [--port-delta yes]

  Copies the dataset in DIR with the same rows and row groups, adding bloom filters on public_ip and
  public_port (--bloom-fpp 0 for none), at most N rows per data page (default: the library's 20,000) and,
  with --port-delta yes, public_port without a dictionary, delta-encoded.
  The copy must be outside the repository and its data/ empty. Writes DIR/rewrite-report.json and prints it.

EXIT CODES:
  0 ok   1 failed   2 usage";

const LOOKUP_OPTIONS: [&str; 7] = [
    "data",
    "queries",
    "full-scans",
    "tolerance",
    "block",
    "lookup-seed",
    "cold",
];

const REWRITE_OPTIONS: [&str; 5] = ["from", "to", "bloom-fpp", "page-rows", "port-delta"];

const OPTIONS: [&str; 15] = [
    "out",
    "tenants",
    "routers-per-tenant",
    "pool-size",
    "subscribers-per-router",
    "router-skew",
    "subscriber-skew",
    "destination-skew",
    "lines-per-second",
    "seconds",
    "start",
    "writers",
    "seed",
    "probes",
    "help",
];

fn options(args: &[String], allowed: &[&str]) -> Result<BTreeMap<String, String>, String> {
    let mut map = BTreeMap::new();
    let mut rest = args.iter();
    while let Some(flag) = rest.next() {
        let name = flag
            .strip_prefix("--")
            .filter(|n| allowed.contains(n))
            .ok_or_else(|| format!("unknown option {flag}"))?;
        let value = rest.next().ok_or_else(|| format!("{flag} needs a value"))?;
        if map.insert(name.to_owned(), value.clone()).is_some() {
            return Err(format!("{flag} given twice"));
        }
    }
    Ok(map)
}

fn value<T: std::str::FromStr>(
    map: &BTreeMap<String, String>,
    name: &str,
    default: T,
) -> Result<T, String> {
    map.get(name).map_or(Ok(default), |v| {
        v.parse()
            .map_err(|_| format!("--{name}: cannot read {v:?}"))
    })
}

fn shape(map: &BTreeMap<String, String>) -> Result<Shape, String> {
    let d = Shape::default();
    let start = match map.get("start") {
        Some(text) => text
            .parse::<jiff::Timestamp>()
            .map_err(|e| format!("--start: {e}"))?
            .as_second(),
        None => d.start,
    };
    Ok(Shape {
        tenants: value(map, "tenants", d.tenants)?,
        routers_per_tenant: value(map, "routers-per-tenant", d.routers_per_tenant)?,
        pool_size: value(map, "pool-size", d.pool_size)?,
        subscribers_per_router: value(map, "subscribers-per-router", d.subscribers_per_router)?,
        router_skew: value(map, "router-skew", d.router_skew)?,
        subscriber_skew: value(map, "subscriber-skew", d.subscriber_skew)?,
        destination_skew: value(map, "destination-skew", d.destination_skew)?,
        lines_per_second: value(map, "lines-per-second", d.lines_per_second)?,
        seconds: value(map, "seconds", d.seconds)?,
        start,
        writers: value(map, "writers", d.writers)?,
        seed: value(map, "seed", d.seed)?,
    })
}

/// Refuses an output inside the repository, so the dataset can never be committed.
fn outside_repository(out: &Path) -> Result<(), String> {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let mut existing = out;
    while !existing.exists() {
        existing = existing
            .parent()
            .ok_or_else(|| format!("{} has no existing parent", out.display()))?;
    }
    let resolved = existing.canonicalize().map_err(|e| e.to_string())?;
    if resolved.starts_with(&repository) {
        return Err(format!("{} is inside the repository", out.display()));
    }
    Ok(())
}

fn run(args: &[String]) -> Result<String, (u8, String)> {
    let usage = |m: String| (2, m);
    match args.first().map(String::as_str) {
        Some("generate") => {}
        Some("lookup") => return run_lookup(args.get(1..).unwrap_or_default()),
        Some("rewrite") => return run_rewrite(args.get(1..).unwrap_or_default()),
        _ => return Err(usage("expected generate, lookup or rewrite".to_owned())),
    }
    let map = options(args.get(1..).unwrap_or_default(), &OPTIONS).map_err(usage)?;
    let out = PathBuf::from(
        map.get("out")
            .ok_or_else(|| usage("--out is required".to_owned()))?,
    );
    if !out.is_absolute() {
        return Err(usage("--out must be an absolute path".to_owned()));
    }
    outside_repository(&out).map_err(usage)?;
    let shape = shape(&map).map_err(usage)?;
    shape.validate().map_err(usage)?;
    let probes = value(&map, "probes", 1_000u64).map_err(usage)?;
    let report = generate(&shape, &out, probes).map_err(|e| (1, e))?;
    serde_json::to_string_pretty(&report).map_err(|e| (1, e.to_string()))
}

fn run_lookup(args: &[String]) -> Result<String, (u8, String)> {
    let usage = |m: String| (2, m);
    let map = options(args, &LOOKUP_OPTIONS).map_err(usage)?;
    let data = PathBuf::from(
        map.get("data")
            .ok_or_else(|| usage("--data is required".to_owned()))?,
    );
    if !data.is_absolute() {
        return Err(usage("--data must be an absolute path".to_owned()));
    }
    outside_repository(&data).map_err(usage)?;
    let d = LookupOptions::default();
    let options = LookupOptions {
        queries: value(&map, "queries", d.queries).map_err(usage)?,
        full_scans: value(&map, "full-scans", d.full_scans).map_err(usage)?,
        tolerance_seconds: value(&map, "tolerance", d.tolerance_seconds).map_err(usage)?,
        block: value(&map, "block", d.block).map_err(usage)?,
        seed: value(&map, "lookup-seed", d.seed).map_err(usage)?,
        cold: value(&map, "cold", d.cold).map_err(usage)?,
    };
    if options.queries == 0 || !(0..=3_600).contains(&options.tolerance_seconds) {
        return Err(usage(
            "--queries must be at least 1 and --tolerance 0 to 3600".to_owned(),
        ));
    }
    if !(1..=65_536).contains(&options.block) {
        return Err(usage("--block must be 1 to 65536".to_owned()));
    }
    let report = lookup::run(&data, &options).map_err(|e| (1, e))?;
    serde_json::to_string_pretty(&report).map_err(|e| (1, e.to_string()))
}

/// An absolute directory outside the repository, from option `name`.
fn directory(map: &BTreeMap<String, String>, name: &str) -> Result<PathBuf, String> {
    let dir = PathBuf::from(
        map.get(name)
            .ok_or_else(|| format!("--{name} is required"))?,
    );
    if !dir.is_absolute() {
        return Err(format!("--{name} must be an absolute path"));
    }
    outside_repository(&dir)?;
    Ok(dir)
}

fn run_rewrite(args: &[String]) -> Result<String, (u8, String)> {
    let usage = |m: String| (2, m);
    let map = options(args, &REWRITE_OPTIONS).map_err(usage)?;
    let (from, to) = (
        directory(&map, "from").map_err(usage)?,
        directory(&map, "to").map_err(usage)?,
    );
    let fpp: f64 = value(&map, "bloom-fpp", 0.01).map_err(usage)?;
    if !(0.0..0.5).contains(&fpp) {
        return Err(usage(
            "--bloom-fpp must be 0 (none) or below 0.5".to_owned(),
        ));
    }
    let page_rows: Option<usize> = match map.get("page-rows") {
        None => None,
        Some(_) => Some(value(&map, "page-rows", 0usize).map_err(usage)?),
    };
    if page_rows.is_some_and(|n| !(64..=1_000_000).contains(&n)) {
        return Err(usage("--page-rows must be 64 to 1000000".to_owned()));
    }
    let port_delta = match map.get("port-delta").map(String::as_str) {
        None | Some("no") => false,
        Some("yes") => true,
        Some(other) => return Err(usage(format!("--port-delta: yes or no, not {other:?}"))),
    };
    let options = RewriteOptions {
        bloom_fpp: (fpp > 0.0).then_some(fpp),
        page_rows,
        port_delta,
    };
    let report = rewrite(&from, &to, &options).map_err(|e| (1, e))?;
    serde_json::to_string_pretty(&report).map_err(|e| (1, e.to_string()))
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|a| a == "-h" || a == "--help") {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    match run(&args) {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err((code, message)) => {
            eprintln!("error: {message}");
            if code == 2 {
                eprintln!("\n{USAGE}");
            }
            ExitCode::from(code)
        }
    }
}
