//! Standalone Rust edge CLI for the Sutradhara receive contract.
//!
//! This binary is the M3 command surface over the Rust receive-core library. It
//! intentionally starts with the fixture-pinned behavior from `cli_matrix.json`:
//! receive/run normalization, JSON output, fail-safe confirmation timeout,
//! source/`--fake-source` exclusivity, and orphan sweeping.

use serde_json::{Value, json};
use std::env;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, Instant, SystemTime};
use sutradhara_receive::{
    BAG_PROFILE, INTAKE_ID_ALPHABET, INTAKE_ID_SUFFIX_LENGTH, ReceiveOptions, ReceiveSourceResult,
    VerifyMode, bag_date_labels, resume_receive_source, slug_operator, sweep_orphans,
    verify_destination, verify_pending,
};
use time::{OffsetDateTime, UtcOffset};

fn main() -> ExitCode {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    match run(args) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(1)
        }
    }
}

/// Distinguish undecodable CLI words from existing runtime/missing-value errors.
enum ArgumentError {
    NonUtf8,
    Message(String),
}

impl From<String> for ArgumentError {
    fn from(message: String) -> Self {
        Self::Message(message)
    }
}

fn run(args: Vec<OsString>) -> Result<u8, String> {
    let normalized = normalize_argv(args);
    let result = match normalized.first().and_then(|word| word.to_str()) {
        Some("run") => run_receive(&normalized[1..]),
        Some("sweep") | Some("sweep-orphans") => run_sweep(&normalized[1..]),
        Some("verify-pending") => run_verify_pending(&normalized[1..]),
        Some("-h" | "--help") => {
            print_help();
            Ok(0)
        }
        _ => {
            print_help();
            Ok(2)
        }
    };
    match result {
        Ok(code) => Ok(code),
        Err(ArgumentError::NonUtf8) => {
            print_help();
            Ok(2)
        }
        Err(ArgumentError::Message(message)) => Err(message),
    }
}

fn normalize_argv(args: Vec<OsString>) -> Vec<OsString> {
    if args.is_empty() {
        return vec![OsString::from("run")];
    }
    match args[0].to_str() {
        Some("run" | "sweep" | "sweep-orphans" | "verify-pending" | "-h" | "--help") => args,
        _ => {
            let mut normalized = Vec::with_capacity(args.len() + 1);
            normalized.push(OsString::from("run"));
            normalized.extend(args);
            normalized
        }
    }
}

fn run_receive(args: &[OsString]) -> Result<u8, ArgumentError> {
    let mut source: Option<PathBuf> = None;
    let mut landing: Option<PathBuf> = None;
    let mut source_kind: Option<String> = None;
    let mut operator: Option<String> = None;
    let mut source_ref: Option<String> = None;
    let mut artifactclass = "default".to_string();
    let mut label: Option<String> = None;
    let mut fake_source: Option<PathBuf> = None;
    let mut resume: Option<String> = None;
    let mut confirm_timeout: Option<f64> = None;
    let mut confirm_interval = 1.0_f64;
    let mut verify = VerifyMode::Staged;
    let mut as_json = false;

    let mut index = 0;
    while index < args.len() {
        let word = match args[index].to_str() {
            Some(word) => word,
            None if source.is_none() && !args[index].as_encoded_bytes().starts_with(b"-") => {
                source = Some(PathBuf::from(&args[index]));
                index += 1;
                continue;
            }
            None => return Err(ArgumentError::NonUtf8),
        };
        match word {
            "--landing" => {
                landing = Some(require_path_value(args, &mut index, "--landing")?);
            }
            "--source-kind" => {
                source_kind = Some(require_value(args, &mut index, "--source-kind")?);
            }
            "--operator" => {
                operator = Some(require_value(args, &mut index, "--operator")?);
            }
            "--source-ref" => {
                source_ref = Some(require_value(args, &mut index, "--source-ref")?);
            }
            "--artifactclass" => {
                artifactclass = require_value(args, &mut index, "--artifactclass")?;
            }
            "--label" => {
                label = Some(require_value(args, &mut index, "--label")?);
            }
            "--fake-source" => {
                fake_source = Some(require_path_value(args, &mut index, "--fake-source")?);
            }
            "--resume" => {
                resume = Some(require_value(args, &mut index, "--resume")?);
            }
            "--confirm-timeout" => {
                confirm_timeout = Some(
                    require_value(args, &mut index, "--confirm-timeout")?
                        .parse::<f64>()
                        .map_err(|_| "--confirm-timeout must be a number".to_string())?,
                );
            }
            "--confirm-interval" => {
                confirm_interval = require_value(args, &mut index, "--confirm-interval")?
                    .parse::<f64>()
                    .map_err(|_| "--confirm-interval must be a number".to_string())?;
            }
            "--verify" => {
                verify = VerifyMode::parse(&require_value(args, &mut index, "--verify")?)
                    .map_err(|error| error.to_string())?;
            }
            "--json" => {
                as_json = true;
            }
            value if value.starts_with('-') => {
                return usage_error(format!("unrecognized argument: {value}"));
            }
            value => {
                if source.is_some() {
                    return usage_error(format!("unexpected argument: {value}"));
                }
                source = Some(PathBuf::from(value));
            }
        }
        index += 1;
    }

    if fake_source.is_some() && source.is_some() {
        return usage_error("pass either SOURCE or --fake-source, not both");
    }
    let selected_source = fake_source.or(source);
    if selected_source.is_none() && resume.is_none() {
        return usage_error("SOURCE is required unless --resume is used");
    };
    let Some(landing) = landing else {
        return usage_error("--landing is required");
    };
    let Some(source_kind) = source_kind else {
        return usage_error("--source-kind is required");
    };

    let now = OffsetDateTime::now_utc();
    let operator = operator.unwrap_or_else(default_operator);
    // Every run dates its bag in this computer's zone and refuses before any
    // write when the offset is unknown. A resume keeps its existing id.
    let offset = UtcOffset::local_offset_at(now)
        .map_err(|_| "this computer's UTC offset cannot be determined".to_string())?;
    let labels = bag_date_labels(now, offset);
    let intake_id = match &resume {
        Some(resume) => resume.clone(),
        None => mint_intake_id(&operator, now.to_offset(offset), &landing)?,
    };
    let options = ReceiveOptions {
        intake_id,
        created_at: iso_utc(now),
        bagging_date: labels.bagging_date,
        bagging_timezone: labels.bagging_timezone,
        receive_started: labels.receive_started,
        source_kind,
        operator,
        source_ref,
        artifactclass,
        label,
        verify,
    };
    let result = if let Some(resume) = resume {
        resume_receive_source(&landing, &resume, &options).map_err(|error| error.to_string())?
    } else {
        let selected_source = selected_source.expect("source checked above");
        sutradhara_receive::receive_source(&selected_source, &landing, &options)
            .map_err(|error| error.to_string())?
    };
    if verify == VerifyMode::Staged {
        if as_json {
            eprintln!("CARD SAFE TO REMOVE — deep verify continuing");
        } else {
            println!("CARD SAFE TO REMOVE — deep verify continuing");
        }
        let verify_result =
            verify_destination(&result.intake_dir).map_err(|error| error.to_string())?;
        if !verify_result.verified() {
            eprintln!(
                "destination verification failed: {}",
                serde_json::to_string(&verify_result.mismatches)
                    .map_err(|error| error.to_string())?
            );
            return Ok(4);
        }
    } else if !as_json {
        println!("CARD SAFE TO REMOVE — deep verify complete");
    } else {
        eprintln!("CARD SAFE TO REMOVE — deep verify complete");
    }
    let confirmation = confirm_timeout.map(|timeout| {
        wait_for_confirmation(
            &result.intake_dir,
            Duration::from_secs_f64(timeout.max(0.0)),
            Duration::from_secs_f64(confirm_interval.max(0.001)),
        )
    });

    if as_json {
        print_json(&receive_payload(&result, confirmation.as_ref()))?;
    } else {
        print_receive_text(&result, confirmation.as_ref());
    }
    if confirmation
        .as_ref()
        .and_then(|payload| payload.get("release_ok"))
        .and_then(Value::as_bool)
        == Some(false)
    {
        Ok(3)
    } else {
        Ok(0)
    }
}

fn run_sweep(args: &[OsString]) -> Result<u8, ArgumentError> {
    let mut landing: Option<PathBuf> = None;
    let mut older_than_hours = 24.0_f64;
    let mut as_json = false;

    let mut index = 0;
    while index < args.len() {
        match args[index].to_str().ok_or(ArgumentError::NonUtf8)? {
            "--landing" => {
                landing = Some(require_path_value(args, &mut index, "--landing")?);
            }
            "--older-than-hours" => {
                older_than_hours = require_value(args, &mut index, "--older-than-hours")?
                    .parse::<f64>()
                    .map_err(|_| "--older-than-hours must be a number".to_string())?;
            }
            "--json" => as_json = true,
            value => return usage_error(format!("unrecognized argument: {value}")),
        }
        index += 1;
    }
    let Some(landing) = landing else {
        return usage_error("--landing is required");
    };
    let older_than = Duration::from_secs_f64(older_than_hours * 3600.0);
    let result = sweep_orphans(&landing, older_than, SystemTime::now())
        .map_err(|error| error.to_string())?;
    if as_json {
        print_json(&json!({
            "removed": result.removed.iter().map(|path| path_to_string(path)).collect::<Vec<_>>(),
        }))?;
    } else if result.removed.is_empty() {
        println!("(no receives removed)");
    } else {
        for path in result.removed {
            println!("removed {}", path.display());
        }
    }
    Ok(0)
}

fn run_verify_pending(args: &[OsString]) -> Result<u8, ArgumentError> {
    let mut landings: Vec<PathBuf> = Vec::new();
    let mut as_json = false;

    let mut index = 0;
    while index < args.len() {
        match args[index].to_str().ok_or(ArgumentError::NonUtf8)? {
            "--landing" => {
                landings.push(require_path_value(args, &mut index, "--landing")?);
            }
            "--json" => as_json = true,
            value => return usage_error(format!("unrecognized argument: {value}")),
        }
        index += 1;
    }
    if landings.is_empty() {
        return usage_error("--landing is required");
    }
    let result = verify_pending(&landings).map_err(|error| error.to_string())?;
    if as_json {
        print_json(&json!({
            "checked": result.checked.iter().map(|path| path_to_string(path)).collect::<Vec<_>>(),
            "failed": result.failed.iter().map(|path| path_to_string(path)).collect::<Vec<_>>(),
        }))?;
    } else if result.checked.is_empty() {
        println!("(no pending verifies)");
    } else {
        for path in &result.checked {
            println!("verified {}", path.display());
        }
    }
    for path in &result.failed {
        eprintln!("destination verification failed: {}", path.display());
    }
    if result.failed.is_empty() {
        Ok(0)
    } else {
        Ok(4)
    }
}

fn require_path_value(
    args: &[OsString],
    index: &mut usize,
    flag: &str,
) -> Result<PathBuf, ArgumentError> {
    *index += 1;
    args.get(*index)
        .map(PathBuf::from)
        .ok_or_else(|| ArgumentError::Message(format!("{flag} requires a value")))
}

fn require_value(
    args: &[OsString],
    index: &mut usize,
    flag: &str,
) -> Result<String, ArgumentError> {
    let value = require_path_value(args, index, flag)?;
    value
        .into_os_string()
        .into_string()
        .map_err(|_| ArgumentError::NonUtf8)
}

fn usage_error(message: impl Into<String>) -> Result<u8, ArgumentError> {
    eprintln!("error: {}", message.into());
    Ok(2)
}

fn receive_payload(result: &ReceiveSourceResult, confirmation: Option<&Value>) -> Value {
    let mut payload = json!({
        "bag_info_path": path_to_string(&result.bag_info_path),
        "bag_profile": result.bag_profile,
        "file_count": result.file_count,
        "intake_dir": path_to_string(&result.intake_dir),
        "intake_id": result.intake_id,
        "manifest_path": path_to_string(&result.manifest_path),
        "sentinel_path": path_to_string(&result.sentinel_path),
        "skipped_count": result.skipped_count,
        "tagmanifest_path": path_to_string(&result.tagmanifest_path),
        "total_bytes": result.total_bytes,
    });
    if let Some(confirmation) = confirmation {
        payload["confirmation"] = confirmation.clone();
    }
    payload
}

fn wait_for_confirmation(intake_dir: &Path, timeout: Duration, interval: Duration) -> Value {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(payload) =
            marker_payload(intake_dir, "intake.discrepancy.json", "discrepancy", false)
        {
            return payload;
        }
        if let Some(payload) =
            marker_payload(intake_dir, "intake.quarantined.json", "quarantined", false)
        {
            return payload;
        }
        let verified = intake_dir.join("intake.verified.json");
        if verified.exists() {
            let detail = read_json_or_null(&verified);
            return json!({
                "detail": detail,
                "marker_path": path_to_string(&verified),
                "release_ok": !detail.is_null(),
                "status": if detail.is_null() { "pending" } else { "verified" },
            });
        }
        if Instant::now() >= deadline {
            return timeout_payload();
        }
        thread::sleep(interval);
    }
}

fn marker_payload(
    intake_dir: &Path,
    filename: &str,
    status: &str,
    release_ok: bool,
) -> Option<Value> {
    let marker = intake_dir.join(filename);
    if !marker.exists() {
        return None;
    }
    Some(json!({
        "detail": read_json_or_null(&marker),
        "marker_path": path_to_string(&marker),
        "release_ok": release_ok,
        "status": status,
    }))
}

fn read_json_or_null(path: &Path) -> Value {
    fs::read_to_string(path)
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or(Value::Null)
}

fn timeout_payload() -> Value {
    json!({
        "detail": null,
        "marker_path": null,
        "release_ok": false,
        "status": "timeout",
    })
}

fn print_receive_text(result: &ReceiveSourceResult, confirmation: Option<&Value>) {
    println!(
        "{}: received {} file(s), {} byte(s), skipped={}",
        result.intake_id, result.file_count, result.total_bytes, result.skipped_count
    );
    println!("sentinel: {}", result.sentinel_path.display());
    println!("bag profile: {}", BAG_PROFILE);
    println!("manifest: {}", result.manifest_path.display());
    println!("tagmanifest: {}", result.tagmanifest_path.display());
    if let Some(confirmation) = confirmation {
        let status = confirmation["status"].as_str().unwrap_or("timeout");
        if status == "verified" {
            println!("server confirmation: verified; source release allowed");
        } else {
            eprintln!("server confirmation: {status}; do not release source");
        }
    }
}

fn print_json(value: &Value) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string_pretty(value).map_err(|error| error.to_string())?
    );
    Ok(())
}

/// Mint `YYYYMMDD-HHMM-<operator slug>-<4 letters>` from the receive's start in
/// local time, taking the first of up to 100 candidates the landing folder does
/// not hold.
fn mint_intake_id(operator: &str, local: OffsetDateTime, landing: &Path) -> Result<String, String> {
    mint_intake_id_with(operator, local, landing, draw_intake_id_suffix)
}

fn mint_intake_id_with(
    operator: &str,
    local: OffsetDateTime,
    landing: &Path,
    mut draw: impl FnMut() -> Result<String, String>,
) -> Result<String, String> {
    let prefix = format!(
        "{:04}{:02}{:02}-{:02}{:02}-{}",
        local.year(),
        u8::from(local.month()),
        local.day(),
        local.hour(),
        local.minute(),
        slug_operator(operator)
    );
    for _ in 0..100 {
        let candidate = format!("{prefix}-{}", draw()?);
        // Any entry of that name is taken, a dangling link included.
        match fs::symlink_metadata(landing.join(&candidate)) {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(candidate),
            Err(error) => return Err(error.to_string()),
        }
    }
    Err("could not mint a unique intake id".to_string())
}

/// Draw the id's letters uniformly: a random byte below 247 (13 x 19) maps to
/// `ALPHABET[byte % 19]`; the nine bytes above it are skipped, not folded in.
fn draw_intake_id_suffix() -> Result<String, String> {
    let alphabet = INTAKE_ID_ALPHABET.as_bytes();
    let limit = (256 / alphabet.len()) * alphabet.len();
    let mut suffix = String::with_capacity(INTAKE_ID_SUFFIX_LENGTH);
    while suffix.len() < INTAKE_ID_SUFFIX_LENGTH {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes).map_err(|error| error.to_string())?;
        for byte in bytes.map(usize::from) {
            if byte < limit && suffix.len() < INTAKE_ID_SUFFIX_LENGTH {
                suffix.push(char::from(alphabet[byte % alphabet.len()]));
            }
        }
    }
    Ok(suffix)
}

fn iso_utc(now: OffsetDateTime) -> String {
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}+00:00",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    )
}

fn default_operator() -> String {
    env::var("USER").unwrap_or_else(|_| "operator".to_string())
}

fn path_to_string(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

fn print_help() {
    eprintln!("usage: sutra-receive [run] [SOURCE] --landing LANDING --source-kind KIND [--json]");
    eprintln!("       sutra-receive sweep --landing LANDING [--json]");
    eprintln!("       sutra-receive verify-pending --landing LANDING [--json]");
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::{Date, Month};

    const ALPHABET: &str = "bcdfghjkmnpqrstvwxz";

    fn local_start() -> OffsetDateTime {
        Date::from_calendar_date(2026, Month::December, 1)
            .unwrap()
            .with_hms(12, 0, 59)
            .unwrap()
            .assume_offset(UtcOffset::from_hms(5, 30, 0).unwrap())
    }

    fn two_draws() -> (
        std::rc::Rc<std::cell::Cell<usize>>,
        impl FnMut() -> Result<String, String>,
    ) {
        let count = std::rc::Rc::new(std::cell::Cell::new(0));
        let seen = count.clone();
        let draw = move || {
            seen.set(seen.get() + 1);
            Ok(if seen.get() == 1 { "bbbb" } else { "cccc" }.to_string())
        };
        (count, draw)
    }

    #[test]
    fn suffix_draws_cover_the_alphabet_at_every_position() {
        let mut seen = vec![std::collections::BTreeSet::new(); 4];
        for _ in 0..10_000 {
            let suffix = draw_intake_id_suffix().unwrap();
            assert_eq!(suffix.len(), 4, "{suffix}");
            for (position, letter) in suffix.chars().enumerate() {
                assert!(ALPHABET.contains(letter), "{suffix}");
                seen[position].insert(letter);
            }
        }
        let every_letter: std::collections::BTreeSet<char> = ALPHABET.chars().collect();
        for letters in seen {
            assert_eq!(letters, every_letter);
        }
    }

    #[test]
    fn mint_skips_a_directory_at_the_first_candidate() {
        let landing = tempfile::tempdir().unwrap();
        let planted = landing.path().join("20261201-1200-op-name-bbbb");
        fs::create_dir(&planted).unwrap();
        fs::write(planted.join("kept.mov"), b"someone else's delivery").unwrap();
        let (count, draw) = two_draws();

        let minted = mint_intake_id_with("Op/../Name", local_start(), landing.path(), draw);

        assert_eq!(minted.unwrap(), "20261201-1200-op-name-cccc");
        assert_eq!(count.get(), 2);
        assert_eq!(
            fs::read(planted.join("kept.mov")).unwrap(),
            b"someone else's delivery"
        );
    }

    #[cfg(unix)]
    #[test]
    fn mint_skips_a_dangling_link_at_the_first_candidate() {
        let landing = tempfile::tempdir().unwrap();
        let planted = landing.path().join("20261201-1200-op-name-bbbb");
        std::os::unix::fs::symlink("absent", &planted).unwrap();
        let (count, draw) = two_draws();

        let minted = mint_intake_id_with("Op/../Name", local_start(), landing.path(), draw);

        assert_eq!(minted.unwrap(), "20261201-1200-op-name-cccc");
        assert_eq!(count.get(), 2);
        assert!(
            fs::symlink_metadata(&planted)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(!planted.exists());
    }

    #[test]
    fn mint_gives_up_after_a_hundred_taken_candidates() {
        let landing = tempfile::tempdir().unwrap();
        fs::create_dir(landing.path().join("20261201-1200-op-name-bbbb")).unwrap();
        let mut draws = 0;

        let minted = mint_intake_id_with("Op/../Name", local_start(), landing.path(), || {
            draws += 1;
            Ok("bbbb".to_string())
        });

        assert_eq!(minted.unwrap_err(), "could not mint a unique intake id");
        assert_eq!(draws, 100);
    }
}
