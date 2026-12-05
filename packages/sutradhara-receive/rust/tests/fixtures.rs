//! Fixture tests for the Rust receive-core M2 implementation.
//!
//! These tests read the Python-derived corpus committed in M1. The Rust crate is
//! therefore checked against the same public contract that will gate the later
//! write-side, binary, and PyO3 wheel migration stages.

#[cfg(unix)]
mod row144 {
    //! Producer-level refusal evidence, independent of the admission predicate.
    use super::*;
    use std::os::unix::{ffi::OsStrExt, fs::MetadataExt};
    use std::path::PathBuf;

    const MESSAGE: &str = concat!(
        "cannot receive \"back\\\\slash.bin\": the name \"back\\\\slash.bin\" contains \"\\\", which Windows does not allow in a name\n",
        "cannot receive \"bad_\\xff.bin\": the name \"bad_\\xff.bin\" is not valid UTF-8\n",
        "cannot receive \"control_\\x01.bin\": the name \"control_\\x01.bin\" contains a control character, which Windows does not allow in a name"
    );

    fn bad_source(root: &Path) {
        fs::create_dir_all(root).unwrap();
        for raw in [
            b"00-ordinary.bin".as_slice(),
            b"back\\slash.bin",
            b"bad_\xff.bin",
            b"control_\x01.bin",
        ] {
            fs::write(root.join(std::ffi::OsStr::from_bytes(raw)), b"payload").unwrap();
        }
    }

    fn snapshot(root: &Path) -> Vec<(PathBuf, u32, u64, u64, SystemTime, Vec<u8>)> {
        fn walk(
            root: &Path,
            path: &Path,
            rows: &mut Vec<(PathBuf, u32, u64, u64, SystemTime, Vec<u8>)>,
        ) {
            let metadata = fs::symlink_metadata(path).unwrap();
            let bytes = if metadata.is_file() {
                fs::read(path).unwrap()
            } else {
                Vec::new()
            };
            rows.push((
                path.strip_prefix(root).unwrap().to_path_buf(),
                metadata.mode(),
                metadata.ino(),
                metadata.len(),
                metadata.modified().unwrap(),
                bytes,
            ));
            if metadata.is_dir() {
                let mut children: Vec<_> = fs::read_dir(path)
                    .unwrap()
                    .map(|e| e.unwrap().path())
                    .collect();
                children.sort();
                for child in children {
                    walk(root, &child, rows);
                }
            }
        }
        let mut rows = Vec::new();
        if root.exists() {
            walk(root, root, &mut rows);
        }
        rows
    }

    #[test]
    fn row144_native_receive_refuses_all_before_writes() {
        for existing in [false, true] {
            let temporary = tempfile::tempdir().unwrap();
            let source = temporary.path().join("source");
            let landing = temporary.path().join("landing");
            bad_source(&source);
            if existing {
                fs::create_dir_all(landing.join("sibling")).unwrap();
                fs::write(landing.join("sibling/keep"), b"unrelated").unwrap();
            }
            let before = (snapshot(&source), snapshot(&landing));
            let error = receive_source(&source, &landing, &receive_options("row144"))
                .expect_err("native receive accepted bad delivery");
            assert_eq!(error.to_string(), MESSAGE);
            assert_eq!((snapshot(&source), snapshot(&landing)), before);
        }
    }

    #[test]
    fn row144_native_planner_lists_all() {
        let temporary = tempfile::tempdir().unwrap();
        let source = temporary.path().join("source");
        bad_source(&source);
        let before = snapshot(&source);
        let error = plan_payload_units(&source).expect_err("native planner accepted bad delivery");
        assert_eq!(error.to_string(), MESSAGE);
        assert_eq!(snapshot(&source), before);
    }

    fn public_writer_defect(raw: &[u8], escaped: &str, reason: &str) {
        for position in ["source", "logical", "destination", "parent"] {
            let temporary = tempfile::tempdir().unwrap();
            let root = temporary.path();
            let name = std::ffi::OsStr::from_bytes(raw);
            let package = root.join(if position == "source" {
                name
            } else {
                std::ffi::OsStr::new("Good.fcpbundle")
            });
            fs::create_dir(&package).unwrap();
            fs::write(package.join("ordinary.bin"), b"package member").unwrap();
            // Interiors remain unrestricted even when the public output is checked.
            fs::write(
                package.join(std::ffi::OsStr::from_bytes(b"interior_\xff_\x01")),
                b"member",
            )
            .unwrap();
            let destination = match position {
                "destination" => root.join(name),
                "parent" => root.join(name).join("Good.fcpbundle.tar"),
                _ => root.join("output/Good.fcpbundle.tar"),
            };
            // The public logical path is UTF-8 canonical spelling, including byte escapes.
            let logical = if position == "logical" {
                escaped
            } else {
                "Good.fcpbundle"
            };
            let before = snapshot(root);
            let result = build_package_tar(&package, &destination, logical);
            let error = result
                .expect_err("public writer accepted a bad output")
                .to_string();
            let component = match position {
                "source" | "logical" => format!("{escaped}.tar"),
                _ if raw.contains(&b'\\') => escaped.replace('\\', r"\\"),
                _ => escaped.to_string(),
            };
            let path = if position == "parent" {
                format!("{component}/Good.fcpbundle.tar")
            } else {
                component.clone()
            };
            assert_eq!(
                error,
                format!("cannot receive \"{path}\": the name \"{component}\" {reason}"),
                "{position}"
            );
            assert_eq!(snapshot(root), before, "{position}");
        }
    }

    #[test]
    fn row144_public_package_writer_refuses_before_writes_utf8() {
        public_writer_defect(
            b"bad_\xff.fcpbundle",
            r"bad_\xff.fcpbundle",
            "is not valid UTF-8",
        );
    }

    #[test]
    fn row144_public_package_writer_refuses_before_writes_backslash() {
        public_writer_defect(
            b"back\\slash.fcpbundle",
            r"back\slash.fcpbundle",
            r#"contains "\", which Windows does not allow in a name"#,
        );
    }

    #[test]
    fn row144_public_package_writer_refuses_before_writes_control() {
        public_writer_defect(
            b"control_\x01.fcpbundle",
            r"control_\x01.fcpbundle",
            "contains a control character, which Windows does not allow in a name",
        );
    }

    #[test]
    fn row144_f1_logical_device_is_decoded_before_admission() {
        public_writer_logical_defect(
            r"\x43ON.fcpbundle",
            r#"cannot receive "\x43ON.fcpbundle.tar": the name "\x43ON.fcpbundle.tar" uses the reserved Windows device name "CON""#,
        );
    }

    #[test]
    fn row144_f1_logical_trailing_dot_is_decoded_before_admission() {
        public_writer_logical_defect(
            r"Shots\x2e/Good.fcpbundle",
            r#"cannot receive "Shots\x2e/Good.fcpbundle.tar": the name "Shots\x2e" ends with a dot, which Windows does not allow"#,
        );
    }

    fn public_writer_logical_defect(logical: &str, message: &str) {
        let temporary = tempfile::tempdir().unwrap();
        let package = temporary.path().join("Good.fcpbundle");
        fs::create_dir(&package).unwrap();
        fs::write(package.join("clip.mov"), b"payload").unwrap();
        let destination = temporary.path().join("absent/Good.fcpbundle.tar");
        let before = snapshot(temporary.path());
        let error = build_package_tar(&package, &destination, logical)
            .expect_err("public writer accepted a prohibited decoded logical name");
        assert_eq!(error.to_string(), message);
        assert_eq!(snapshot(temporary.path()), before);
        assert!(!destination.parent().unwrap().exists());
    }

    #[test]
    fn row144_f1_acceptable_logical_escape_preserves_tar_spelling() {
        let temporary = tempfile::tempdir().unwrap();
        let package = temporary.path().join("Good.fcpbundle");
        write_package_fixture(&package);
        let before = snapshot(&package);
        let result = build_package_tar(
            &package,
            &temporary.path().join("absent/Good.fcpbundle.tar"),
            r"\x47ood.fcpbundle",
        )
        .unwrap();
        assert_eq!(result.members[0].member, r"\x47ood.fcpbundle");
        assert_eq!(snapshot(&package), before);
    }

    #[test]
    fn row144_f2_source_trailing_dot_is_checked_before_tar_suffix() {
        public_writer_source_defect("Shots.", "ends with a dot, which Windows does not allow");
    }

    #[test]
    fn row144_f2_source_trailing_space_is_checked_before_tar_suffix() {
        public_writer_source_defect("Shots ", "ends with a space, which Windows does not allow");
    }

    fn public_writer_source_defect(basename: &str, reason: &str) {
        let temporary = tempfile::tempdir().unwrap();
        let package = temporary.path().join(basename);
        fs::create_dir(&package).unwrap();
        fs::write(package.join("clip.mov"), b"payload").unwrap();
        let destination = temporary.path().join("absent/Good.fcpbundle.tar");
        let before = snapshot(temporary.path());
        let error = build_package_tar(&package, &destination, "Good.fcpbundle")
            .expect_err("public writer accepted a prohibited source basename");
        assert_eq!(
            error.to_string(),
            format!("cannot receive \"{basename}\": the name \"{basename}\" {reason}")
        );
        assert_eq!(snapshot(temporary.path()), before);
        assert!(!destination.parent().unwrap().exists());
    }

    #[test]
    fn row144_f3_binary_raw_package_argument_matches_library() {
        let temporary = tempfile::tempdir().unwrap();
        let package = temporary
            .path()
            .join(std::ffi::OsStr::from_bytes(b"bad_\xff.fcpbundle"));
        fs::create_dir(&package).unwrap();
        fs::write(package.join("clip.mov"), b"payload").unwrap();
        let landing = temporary.path().join("landing");
        let before = snapshot(temporary.path());
        let library = receive_source(&package, &landing, &receive_options("row144-f3"));
        let library_code = if library.is_ok() { 0 } else { 1 };
        let library_message = library
            .expect_err("raw package should be refused")
            .to_string();
        let output = Command::new(env!("CARGO_BIN_EXE_sutra-receive"))
            .arg(&package)
            .arg("--landing")
            .arg(&landing)
            .args(["--source-kind", "card", "--operator", "op"])
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        println!("library exit={library_code}, refusal={library_message:?}");
        println!("binary exit={:?}, stderr={stderr:?}", output.status.code());
        assert_eq!(output.status.code(), Some(library_code));
        assert_eq!(stderr, format!("error: {library_message}\n"));
        assert!(output.stdout.is_empty());
        assert!(!stderr.contains("panicked"));
        assert_eq!(snapshot(temporary.path()), before);
    }

    #[test]
    fn row144_f3_binary_non_utf8_non_path_is_usage_error() {
        let output = Command::new(env!("CARGO_BIN_EXE_sutra-receive"))
            .arg("--operator")
            .arg(std::ffi::OsStr::from_bytes(b"operator_\xff"))
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        println!("binary exit={:?}, stderr={stderr:?}", output.status.code());
        assert_eq!(output.status.code(), Some(2));
        assert!(stderr.contains("usage: sutra-receive"));
        assert!(!stderr.contains("panicked"));
        assert!(output.stdout.is_empty());
    }

    #[test]
    fn row144_public_package_writer_preserves_golden_bytes_with_nfd_output() {
        let temporary = tempfile::tempdir().unwrap();
        let package = temporary.path().join("Cafe\u{301}.fcpbundle");
        write_package_fixture(&package);
        let before = snapshot(&package);
        let destination = temporary.path().join("日本語/Cafe\u{301}.fcpbundle.tar");
        let result = build_package_tar(&package, &destination, "GOLDEN.fcpbundle").unwrap();
        let fixture = read_fixture("writer_outputs.json");
        assert_eq!(
            result.digest,
            fixture["package_tar"]["sha256"].as_str().unwrap()
        );
        assert_eq!(
            serde_json::to_value(result.members).unwrap(),
            fixture["package_tar"]["package_index"]["packages"][0]["members"]
        );
        assert_eq!(snapshot(&package), before);
    }

    #[test]
    fn row144_g1_planned_file_directory_conflict_precedes_writes() {
        let temporary = tempfile::tempdir().unwrap();
        let source = temporary.path().join("source");
        let landing = temporary.path().join("landing");
        fs::create_dir_all(source.join("Cafe\u{301}")).unwrap();
        fs::write(source.join("Café"), b"file").unwrap();
        fs::write(source.join("Cafe\u{301}/clip.mov"), b"child").unwrap();
        let before = snapshot(temporary.path());
        let error = receive_source(&source, &landing, &receive_options("row144-g1"))
            .expect_err("receive accepted a planned file/directory conflict");
        assert_eq!(snapshot(temporary.path()), before);
        assert!(
            error
                .to_string()
                .contains("are one name to Windows, which ignores letter case")
        );
        assert!(!landing.exists());
    }

    /// Exercise both front doors even when the baseline library panics.
    fn unrepresentable_marker_path(role: &str, existing: bool, through_symlink: bool) {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path();
        let raw_parent = root.join(std::ffi::OsStr::from_bytes(b"raw_\xff"));
        let source = if role == "source" {
            raw_parent.join("source")
        } else {
            root.join("source")
        };
        let mut landing = if role == "landing" {
            raw_parent.join("landing")
        } else {
            root.join("landing")
        };
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("clip.mov"), b"payload").unwrap();
        if through_symlink {
            fs::create_dir_all(&raw_parent).unwrap();
            std::os::unix::fs::symlink(&raw_parent, root.join("alias")).unwrap();
            landing = root.join("alias/absent/landing");
        }
        if existing {
            fs::create_dir_all(&landing).unwrap();
            fs::write(landing.join("keep"), b"unrelated").unwrap();
        }
        let before = snapshot(root);
        let output = Command::new(env!("CARGO_BIN_EXE_sutra-receive"))
            .arg(&source)
            .arg("--landing")
            .arg(&landing)
            .args(["--source-kind", "card", "--operator", "op"])
            .output()
            .unwrap();
        let library = std::panic::catch_unwind(|| {
            receive_source(&source, &landing, &receive_options("row144-g3"))
        });
        let stderr = String::from_utf8(output.stderr).unwrap();
        println!("library panicked={}, result={library:?}", library.is_err());
        println!("binary exit={:?}, stderr={stderr:?}", output.status.code());
        let error = library
            .expect("library panicked on a recorded path")
            .expect_err("library accepted an unrepresentable marker path");
        let message =
            format!("cannot receive: {role} path is not valid UTF-8 for receiving marker");
        assert_eq!(error.to_string(), message);
        assert_eq!(output.status.code(), Some(1));
        assert_eq!(stderr, format!("error: {message}\n"));
        assert!(output.stdout.is_empty());
        assert!(!stderr.contains("panicked"));
        assert_eq!(snapshot(root), before);
        if !existing {
            assert!(!landing.exists());
        }
    }

    #[test]
    fn row144_g3_raw_landing_path_refused_without_writes() {
        for existing in [false, true] {
            unrepresentable_marker_path("landing", existing, false);
        }
    }

    #[test]
    fn row144_g3_raw_source_ancestor_refused_without_writes() {
        unrepresentable_marker_path("source", false, false);
    }

    #[test]
    fn row144_g3_canonical_landing_ancestor_refused_without_writes() {
        unrepresentable_marker_path("landing", false, true);
    }

    #[test]
    fn row144_h3_direct_batch_uses_decoded_identity() {
        let names = [
            sutradhara_receive::ReceivableName {
                components: vec![b"K".to_vec(), b"a".to_vec()],
                display: vec!["K".into(), "a".into()],
                is_file: true,
            },
            sutradhara_receive::ReceivableName {
                components: vec![b"k".to_vec(), b"b".to_vec()],
                display: vec!["K".into(), "b".into()],
                is_file: true,
            },
        ];
        let error = sutradhara_receive::check_receivable_names(&names).unwrap_err();
        assert_eq!(
            error.to_string(),
            concat!(
                "cannot receive \"K/b\": the name \"K\" and \"K\" in \"K/a\" ",
                "are one name to Windows, which ignores letter case"
            )
        );
    }

    #[test]
    fn row144_g4_existing_logical_refusal_precedes_source_basename() {
        let temporary = tempfile::tempdir().unwrap();
        let package = temporary.path().join("Shots.");
        fs::create_dir(&package).unwrap();
        fs::write(package.join("clip.mov"), b"payload").unwrap();
        let destination = temporary.path().join("absent/Good.tar");
        let before = snapshot(temporary.path());
        let error = build_package_tar(&package, &destination, "CON").unwrap_err();
        assert_eq!(
            error.to_string(),
            "cannot receive \"CON.tar\": the name \"CON.tar\" uses the reserved Windows device name \"CON\""
        );
        assert_eq!(snapshot(temporary.path()), before);
    }
}

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, SystemTime};
use sutradhara_receive::{
    BAG_PROFILE, BAGIT_TEXT, CANONICALIZATION_VERSION, INTAKE_ID_ALPHABET, INTAKE_ID_SUFFIX_LENGTH,
    PACKAGE_GLOBS, PACKAGE_PROFILE_HASH, PACKAGE_PROFILE_VERSION, PackageIndexPackage,
    RECEIVE_PACKAGE, RECEIVE_VERSION, ReceiveOptions, SourcePlanDigestEntry, VerifyMode,
    bag_date_labels, bag_info_text, bagit_manifest_text, build_package_index, build_package_tar,
    canonical_device_rel_path, canonicalize_manifest_path, canonicalize_raw_path_components,
    derive_card_id, escape_member_name, hash_payload_tree, hash_payload_tree_with_policy,
    manifest_digest, manifest_mismatch, plan_payload_units, read_manifest_sha256, receive_source,
    resume_receive_source, sha256_file, source_plan_digest, sweep_orphans, tagmanifest_text,
    unescape_member_name, validate_bag, verify_destination, verify_pending,
    write_bagit_files_with_observer,
};

#[test]
fn string_fixtures_match_python_contract() {
    let fixture = read_fixture("strings.json");

    for case in fixture["escape_member_name"].as_array().unwrap() {
        let raw = parse_hex(case["raw_hex"].as_str().unwrap());
        let escaped = case["escaped"].as_str().unwrap();
        assert_eq!(escape_member_name(&raw), escaped, "{case:#?}");
        assert_eq!(
            hex_lower(&unescape_member_name(escaped).unwrap()),
            case["roundtrip_hex"].as_str().unwrap(),
            "{case:#?}"
        );
    }

    for case in fixture["canonicalize_filesystem_path"].as_array().unwrap() {
        let components: Vec<Vec<u8>> = case["components_hex"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| parse_hex(item.as_str().unwrap()))
            .collect();
        assert_eq!(
            canonicalize_raw_path_components(&components).unwrap(),
            case["canonical"].as_str().unwrap(),
            "{case:#?}"
        );
    }

    for case in fixture["canonicalize_manifest_path"].as_array().unwrap() {
        assert_eq!(
            canonicalize_manifest_path(case["raw"].as_str().unwrap()).unwrap(),
            case["canonical"].as_str().unwrap(),
            "{case:#?}"
        );
    }

    for case in fixture["canonicalize_manifest_rejections"]
        .as_array()
        .unwrap()
    {
        let error = canonicalize_manifest_path(case["raw"].as_str().unwrap())
            .unwrap_err()
            .to_string();
        assert_eq!(error, case["error"].as_str().unwrap(), "{case:#?}");
    }
}

#[test]
fn writer_text_fixtures_match_python_contract() {
    let fixture = read_fixture("writer_outputs.json");
    for case in fixture["bag_date_labels"].as_array().unwrap() {
        let start = time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(
            case["unix_nanos"].as_i64().unwrap(),
        ))
        .unwrap();
        let offset = time::UtcOffset::from_whole_seconds(
            i32::try_from(case["offset_seconds"].as_i64().unwrap()).unwrap(),
        )
        .unwrap();
        let labels = bag_date_labels(start, offset);
        assert_eq!(
            json!({
                "Bagging-Date": labels.bagging_date,
                "Bagging-Timezone": labels.bagging_timezone,
                "Receive-Started": labels.receive_started,
            }),
            case["labels"],
            "{case:#?}"
        );
    }
    let constants = &fixture["constants"];
    assert_eq!(
        RECEIVE_VERSION,
        constants["RECEIVE_VERSION"].as_str().unwrap()
    );
    assert_eq!(
        CANONICALIZATION_VERSION,
        constants["CANONICALIZATION_VERSION"].as_str().unwrap()
    );
    assert_eq!(
        PACKAGE_PROFILE_VERSION,
        constants["PACKAGE_PROFILE_VERSION"].as_str().unwrap()
    );
    assert_eq!(
        PACKAGE_PROFILE_HASH,
        constants["PACKAGE_PROFILE_HASH"].as_str().unwrap()
    );
    assert_eq!(BAG_PROFILE, constants["BAG_PROFILE"].as_str().unwrap());
    assert_eq!(
        RECEIVE_PACKAGE,
        constants["RECEIVE_PACKAGE"].as_str().unwrap()
    );
    assert_eq!(
        PACKAGE_GLOBS,
        constants["PACKAGE_GLOBS"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item.as_str().unwrap())
            .collect::<Vec<_>>()
            .as_slice()
    );
    assert_eq!(
        INTAKE_ID_ALPHABET,
        constants["INTAKE_ID_ALPHABET"].as_str().unwrap()
    );
    assert_eq!(
        INTAKE_ID_SUFFIX_LENGTH as u64,
        constants["INTAKE_ID_SUFFIX_LENGTH"].as_u64().unwrap()
    );

    let writer = &fixture["bagit_writer"];
    assert_eq!(BAGIT_TEXT, writer["bagit.txt"].as_str().unwrap());

    let mut manifest_entries = BTreeMap::new();
    manifest_entries.insert(
        "clip%.mov".to_string(),
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824".to_string(),
    );
    assert_eq!(
        bagit_manifest_text(&manifest_entries).unwrap(),
        writer["manifest-sha256.txt"].as_str().unwrap()
    );

    assert_eq!(
        bag_info_text(&bag_info_metadata()),
        writer["bag-info.txt"].as_str().unwrap()
    );

    let temp = tempfile::tempdir().unwrap();
    for name in ["bagit.txt", "bag-info.txt", "manifest-sha256.txt"] {
        fs::write(temp.path().join(name), writer[name].as_str().unwrap()).unwrap();
    }
    let tag_files = vec![
        "bagit.txt".to_string(),
        "bag-info.txt".to_string(),
        "manifest-sha256.txt".to_string(),
    ];
    assert_eq!(
        tagmanifest_text(temp.path(), &tag_files).unwrap(),
        writer["tagmanifest-sha256.txt"].as_str().unwrap()
    );
}

#[test]
fn shared_encoding_fixtures_match_python_contract() {
    let fixture = read_fixture("shared_encodings.json");

    let manifest_entries = fixture["manifest_digest"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| sutradhara_receive::ManifestEntry {
            relpath: entry["relpath"].as_str().unwrap().to_string(),
            client_sha256: entry["client_sha256"].as_str().unwrap().to_string(),
            bytes: entry["bytes"].as_u64().unwrap(),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        manifest_digest(&manifest_entries).unwrap(),
        fixture["manifest_digest"]["digest"].as_str().unwrap()
    );

    let source_plan_entries = fixture["source_plan_digest"]["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| SourcePlanDigestEntry {
            relpath: entry["relpath"].as_str().unwrap().to_string(),
            size: entry["size"].as_u64().unwrap(),
            mtime_ns: entry["mtime_ns"].as_u64().unwrap(),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        source_plan_digest(&source_plan_entries),
        fixture["source_plan_digest"]["digest"].as_str().unwrap()
    );

    let packages: Vec<PackageIndexPackage> =
        serde_json::from_value(fixture["package_index"]["packages"].clone()).unwrap();
    assert_eq!(
        build_package_index(&packages).unwrap(),
        fixture["package_index"]["payload"]
    );

    for case in fixture["card_id"].as_array().unwrap() {
        let volume_uuid = case["volume_uuid"].as_str();
        assert_eq!(
            derive_card_id(
                volume_uuid,
                case["source"].as_str().unwrap(),
                case["mount_path"].as_str().unwrap(),
                case["label"].as_str().unwrap(),
            ),
            case["card_id"].as_str().unwrap(),
            "{}",
            case["name"].as_str().unwrap()
        );
    }

    for case in fixture["canonical_device_rel_path"].as_array().unwrap() {
        let raw = case["raw"].as_str().unwrap_or("");
        assert_eq!(
            canonical_device_rel_path(raw).unwrap(),
            case["canonical"].as_str().unwrap()
        );
    }

    for case in fixture["canonical_device_rel_path_rejections"]
        .as_array()
        .unwrap()
    {
        let raw = case["raw"].as_str().unwrap();
        assert_eq!(
            canonical_device_rel_path(raw).unwrap_err().to_string(),
            case["error"].as_str().unwrap()
        );
    }
}

#[test]
fn native_bagit_writer_is_atomic_and_observable() {
    let temp = tempfile::tempdir().unwrap();
    let bag = temp.path();
    fs::create_dir_all(bag.join("data")).unwrap();
    fs::write(bag.join("data").join("clip%.mov"), b"hello").unwrap();
    let mut manifest_entries = BTreeMap::new();
    manifest_entries.insert(
        "clip%.mov".to_string(),
        "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824".to_string(),
    );
    let extra_tag_files = Vec::new();
    let mut destinations = Vec::new();
    let mut observer = |temp_path: &Path, final_path: &Path| {
        assert!(temp_path.exists());
        assert!(!final_path.exists());
        destinations.push(
            final_path
                .file_name()
                .unwrap()
                .to_string_lossy()
                .to_string(),
        );
        Ok(())
    };

    let result = write_bagit_files_with_observer(
        bag,
        &manifest_entries,
        &bag_info_metadata(),
        &extra_tag_files,
        &mut observer,
    )
    .unwrap();

    assert_eq!(result.manifest_path, bag.join("manifest-sha256.txt"));
    assert_eq!(
        destinations,
        vec![
            "bagit.txt",
            "bag-info.txt",
            "manifest-sha256.txt",
            "tagmanifest-sha256.txt",
        ]
    );
    assert!(bag.join("tagmanifest-sha256.txt").is_file());
}

#[test]
fn native_sweep_orphans_is_deterministic() {
    use filetime::{FileTime, set_file_mtime};

    let temp = tempfile::tempdir().unwrap();
    let landing = temp.path().join("landing");
    let stale = landing.join("stale");
    let fresh = landing.join("fresh");
    let complete = landing.join("complete");
    for path in [&stale, &fresh, &complete] {
        fs::create_dir_all(path).unwrap();
        fs::write(path.join(".receiving.json"), "{}").unwrap();
    }
    fs::write(complete.join("intake.json"), "{}").unwrap();
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000);
    set_file_mtime(
        stale.join(".receiving.json"),
        FileTime::from_system_time(now - Duration::from_secs(48 * 3600)),
    )
    .unwrap();
    set_file_mtime(
        fresh.join(".receiving.json"),
        FileTime::from_system_time(now - Duration::from_secs(60)),
    )
    .unwrap();

    let result = sweep_orphans(&landing, Duration::from_secs(24 * 3600), now).unwrap();

    assert_eq!(result.removed, vec![stale.clone()]);
    assert!(!stale.exists());
    assert!(fresh.exists());
    assert!(complete.exists());
}

#[cfg(unix)]
#[test]
fn package_tar_fixture_matches_python_contract() {
    let fixture = read_fixture("writer_outputs.json");
    let package_fixture = &fixture["package_tar"];
    let temp = tempfile::tempdir().unwrap();
    let package_root = temp.path().join("GOLDEN.fcpbundle");
    write_package_fixture(&package_root);
    let tar_path = temp.path().join("GOLDEN.fcpbundle.tar");

    let result = build_package_tar(&package_root, &tar_path, "GOLDEN.fcpbundle").unwrap();

    assert_eq!(result.digest, package_fixture["sha256"].as_str().unwrap());
    assert_eq!(result.size_bytes, package_fixture["size"].as_u64().unwrap());
    assert_eq!(
        fs::metadata(&tar_path).unwrap().len(),
        package_fixture["size"].as_u64().unwrap()
    );
    assert_eq!(
        serde_json::to_value(&result.members).unwrap(),
        package_fixture["package_index"]["packages"][0]["members"]
    );
}

#[cfg(unix)]
#[test]
fn receive_bag_fixtures_match_python_contract() {
    let fixture = read_fixture("receive_bags.json");
    for case in fixture["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let landing = temp.path().join("landing");
        match name {
            "mixed-files" => write_mixed_source(&source),
            "package-with-symlink" => write_package_fixture(&source.join("A001.photoslibrary")),
            other => panic!("unhandled receive fixture {other}"),
        }

        let result = receive_source(&source, &landing, &receive_options(name)).unwrap();

        assert_eq!(receive_result_payload(&result), case["result"]);
        assert_eq!(snapshot_bag_files(&result.intake_dir), case["files"]);
    }
}

#[test]
fn native_resume_reuses_receiving_metadata_and_prunes_stale_payloads() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let landing = temp.path().join("landing");
    let intake_id = "resume-case";
    let intake_dir = landing.join(intake_id);
    let data = intake_dir.join("data");
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(&data).unwrap();
    fs::write(source.join("keep.mov"), b"keep").unwrap();
    fs::write(data.join("keep.mov"), b"bad").unwrap();
    fs::write(data.join("drop.mov"), b"drop").unwrap();
    fs::write(intake_dir.join("package-index.json"), "{}").unwrap();
    fs::write(
        intake_dir.join(".receiving.json"),
        serde_json::to_string_pretty(&json!({
            "artifactclass": "camera-original",
            "canonicalization_version": CANONICALIZATION_VERSION,
            "intake_id": intake_id,
            "label": "from-receiving",
            "landing": landing,
            "operator": "Original Op",
            "receive_version": RECEIVE_VERSION,
            "source": source,
            "source_kind": "drive",
            "source_ref": "SRC",
            "started_at": "2026-06-18T12:00:00+00:00",
        }))
        .unwrap(),
    )
    .unwrap();

    let result = resume_receive_source(&landing, intake_id, &receive_options("resume")).unwrap();

    assert_eq!(result.intake_id, intake_id);
    assert_eq!(fs::read(data.join("keep.mov")).unwrap(), b"keep");
    assert!(!data.join("drop.mov").exists());
    assert!(!intake_dir.join("package-index.json").exists());
    assert!(!intake_dir.join(".receiving.json").exists());
    assert!(intake_dir.join("intake.json").exists());
    assert_eq!(
        read_manifest_sha256(&result.manifest_path).unwrap(),
        BTreeMap::from([(
            "keep.mov".to_string(),
            "6ca7ea2feefc88ecb5ed6356ed963f47dc9137f82526fdd25d618ea626d0803f".to_string(),
        )])
    );
    let validation = validate_bag(&intake_dir);
    assert!(validation.valid(), "{:#?}", validation.details());
}

#[cfg(unix)]
#[test]
fn native_payload_planner_matches_receive_scan_contract() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let package = source.join("Edit.fcpbundle");
    fs::create_dir_all(package.join("Media")).unwrap();
    fs::write(package.join("Media").join("clip.mov"), b"clip").unwrap();
    fs::write(source.join("clip.mov"), b"video").unwrap();
    symlink(source.join("clip.mov"), source.join("link.mov")).unwrap();
    symlink(&package, source.join("package-link")).unwrap();

    let plan = plan_payload_units(&source).unwrap();

    assert_eq!(
        plan.units
            .iter()
            .map(|unit| (
                unit.relpath.as_str(),
                unit.entry_type.as_str(),
                unit.logical_relpath.as_deref(),
                unit.hint_size,
                unit.plan_size,
            ))
            .collect::<Vec<_>>(),
        vec![
            (
                "Edit.fcpbundle.tar",
                "package",
                Some("Edit.fcpbundle"),
                0,
                4
            ),
            ("clip.mov", "file", None, 5, 5),
        ]
    );
    assert_eq!(
        plan.rejected
            .iter()
            .map(|entry| (entry.relpath.as_str(), entry.reason.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("link.mov", "symlink"),
            ("package-link", "symlink-directory")
        ]
    );
}

#[cfg(unix)]
#[test]
fn cli_resume_uses_existing_receiving_intake() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let landing = temp.path().join("landing");
    let intake_id = "resume-cli";
    let intake_dir = landing.join(intake_id);
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(intake_dir.join("data")).unwrap();
    fs::write(source.join("clip.mov"), b"video").unwrap();
    fs::write(
        intake_dir.join(".receiving.json"),
        serde_json::to_string_pretty(&json!({
            "artifactclass": "camera-original",
            "canonicalization_version": CANONICALIZATION_VERSION,
            "intake_id": intake_id,
            "label": null,
            "landing": landing,
            "operator": "Original Op",
            "receive_version": RECEIVE_VERSION,
            "source": source,
            "source_kind": "card",
            "source_ref": null,
            "started_at": "2026-06-18T12:00:00+00:00",
        }))
        .unwrap(),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_sutra-receive"))
        .args([
            "run",
            "--resume",
            intake_id,
            "--landing",
            landing.to_str().unwrap(),
            "--source-kind",
            "card",
            "--operator",
            "ignored",
            "--json",
        ])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    let stdout = String::from_utf8(output.stdout).unwrap();
    let payload: Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(payload["intake_id"], intake_id);
    assert_eq!(payload["file_count"], 1);
    assert!(validate_bag(&intake_dir).valid());
    let bag_info = fs::read_to_string(intake_dir.join("bag-info.txt")).unwrap();
    assert!(
        bag_info
            .lines()
            .any(|line| line.starts_with("Bagging-Timezone: "))
    );
}

#[cfg(unix)]
#[test]
fn cli_resume_keeps_the_recorded_start() {
    // UTC at resume makes the recorded +05:30 distinguishable from a new clock reading.
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let landing = temp.path().join("landing");
    let intake_id = "resume-cli";
    let intake_dir = landing.join(intake_id);
    fs::create_dir_all(&source).unwrap();
    fs::create_dir_all(intake_dir.join("data")).unwrap();
    fs::write(source.join("clip.mov"), b"video").unwrap();
    fs::write(
        intake_dir.join(".receiving.json"),
        serde_json::to_string_pretty(&json!({
            "artifactclass": "camera-original",
            "canonicalization_version": CANONICALIZATION_VERSION,
            "intake_id": intake_id,
            "label": null,
            "landing": landing,
            "operator": "Original Op",
            "receive_version": RECEIVE_VERSION,
            "source": source,
            "source_kind": "card",
            "source_ref": null,
            "started_at": "2026-06-18T12:00:00+00:00",
            "bagging_date": "2026-06-18",
            "bagging_timezone": "+05:30",
            "receive_started": "2026-06-18T17:30:00+05:30",
        }))
        .unwrap(),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_sutra-receive"))
        .env("TZ", "UTC")
        .args([
            "run",
            "--resume",
            intake_id,
            "--landing",
            landing.to_str().unwrap(),
            "--source-kind",
            "card",
            "--operator",
            "ignored",
            "--json",
        ])
        .output()
        .unwrap();

    assert_eq!(output.status.code(), Some(0));
    let sentinel: Value =
        serde_json::from_str(&fs::read_to_string(intake_dir.join("intake.json")).unwrap()).unwrap();
    assert_eq!(sentinel["created_at"], "2026-06-18T12:00:00+00:00");
    let bag_info = fs::read_to_string(intake_dir.join("bag-info.txt")).unwrap();
    for label in [
        "Bagging-Date: 2026-06-18",
        "Bagging-Timezone: +05:30",
        "Receive-Started: 2026-06-18T17:30:00+05:30",
    ] {
        assert!(bag_info.lines().any(|line| line == label), "{bag_info}");
    }
    assert!(validate_bag(&intake_dir).valid());
}

#[cfg(unix)]
#[test]
fn cli_new_receive_dates_its_id_in_the_computers_zone() {
    for (zone, hours, minutes) in [("Asia/Kolkata", 5, 30), ("UTC", 0, 0)] {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        let landing = temp.path().join("landing");
        fs::create_dir_all(&source).unwrap();
        fs::write(source.join("clip.mov"), b"video").unwrap();
        let offset = time::UtcOffset::from_hms(hours, minutes, 0).unwrap();
        let stamp = || {
            let local = time::OffsetDateTime::now_utc().to_offset(offset);
            format!(
                "{:04}{:02}{:02}-{:02}{:02}",
                local.year(),
                u8::from(local.month()),
                local.day(),
                local.hour(),
                local.minute()
            )
        };

        let before = stamp();
        let output = Command::new(env!("CARGO_BIN_EXE_sutra-receive"))
            .env("TZ", zone)
            .args([
                "run",
                source.to_str().unwrap(),
                "--landing",
                landing.to_str().unwrap(),
                "--source-kind",
                "card",
                "--operator",
                "Op/../Name",
                "--json",
            ])
            .output()
            .unwrap();
        let after = stamp();

        assert_eq!(output.status.code(), Some(0), "{zone}");
        let intake_id = json_intake_id(&String::from_utf8(output.stdout).unwrap()).unwrap();
        let bytes = intake_id.as_bytes();
        assert_eq!(bytes.len(), 8 + 1 + 4 + 9 + 4, "{zone} {intake_id}");
        assert!(
            bytes[..8].iter().all(u8::is_ascii_digit),
            "{zone} {intake_id}"
        );
        assert_eq!(bytes[8], b'-', "{zone} {intake_id}");
        assert!(
            bytes[9..13].iter().all(u8::is_ascii_digit),
            "{zone} {intake_id}"
        );
        assert_eq!(&intake_id[13..22], "-op-name-", "{zone} {intake_id}");
        assert!(
            intake_id[22..]
                .chars()
                .all(|letter| "bcdfghjkmnpqrstvwxz".contains(letter)),
            "{zone} {intake_id}"
        );
        assert!(
            intake_id[..13] == before || intake_id[..13] == after,
            "{zone}: {intake_id} is neither {before} nor {after}"
        );
        assert!(landing.join(&intake_id).join("intake.json").is_file());
        let bag_info = fs::read_to_string(landing.join(&intake_id).join("bag-info.txt")).unwrap();
        let labels: BTreeMap<_, _> = bag_info
            .lines()
            .map(|line| line.split_once(": ").unwrap())
            .collect();
        assert_eq!(
            labels["Bagging-Timezone"],
            if hours == 0 { "+00:00" } else { "+05:30" }
        );
        let expected_minute = format!(
            "{}-{}-{}T{}:{}",
            &intake_id[..4],
            &intake_id[4..6],
            &intake_id[6..8],
            &intake_id[9..11],
            &intake_id[11..13]
        );
        assert_eq!(&labels["Receive-Started"][..16], expected_minute);
        assert_eq!(labels["Bagging-Date"], &labels["Receive-Started"][..10]);
    }
}

#[cfg(unix)]
#[test]
fn cli_matrix_fixtures_match_rust_binary() {
    let fixture = read_fixture("cli_matrix.json");
    for case in fixture["cases"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let case_root = temp.path().join(name);
        let source = case_root.join("source");
        let landing = case_root.join("landing");
        if matches!(
            name,
            "bare-fake-source-json"
                | "explicit-run-json"
                | "confirm-timeout-exit-3"
                | "source-and-fake-source-usage"
                | "resume-json"
                | "verify-pending-clean-json"
                | "verify-pending-failed-exit-4"
        ) {
            fs::create_dir_all(&source).unwrap();
            fs::write(source.join("clip.mov"), b"video").unwrap();
        }
        if name == "resume-json" {
            write_resume_fixture(&source, &landing);
        }
        if matches!(name, "sweep-json" | "sweep-orphans-json") {
            write_sweep_fixture(&landing);
        }
        if matches!(
            name,
            "verify-pending-clean-json" | "verify-pending-failed-exit-4"
        ) {
            let mut options = receive_options(name);
            options.intake_id = format!("fixture-{name}");
            let result = receive_source(&source, &landing, &options).unwrap();
            if name == "verify-pending-failed-exit-4" {
                fs::write(result.intake_dir.join("data").join("clip.mov"), b"corrupt").unwrap();
            }
        }

        let argv = argv_from_fixture(case, temp.path(), &source, &landing);
        let output = Command::new(env!("CARGO_BIN_EXE_sutra-receive"))
            .args(&argv)
            .output()
            .unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        let intake_id = json_intake_id(&stdout).or_else(|| {
            if matches!(
                name,
                "verify-pending-clean-json" | "verify-pending-failed-exit-4"
            ) {
                Some(format!("fixture-{name}"))
            } else {
                None
            }
        });

        assert_eq!(
            output.status.code().unwrap(),
            case["exit_code"].as_i64().unwrap() as i32,
            "{name}"
        );
        assert_eq!(
            normalize_cli_text(
                &stdout,
                temp.path(),
                &source,
                &landing,
                intake_id.as_deref()
            ),
            case["stdout"].as_str().unwrap(),
            "{name} stdout"
        );
        assert_eq!(
            normalize_cli_text(
                &stderr,
                temp.path(),
                &source,
                &landing,
                intake_id.as_deref()
            ),
            case["stderr"].as_str().unwrap(),
            "{name} stderr"
        );
        let expected_json = &case["stdout_json"];
        if expected_json.is_null() {
            assert!(stdout.trim().is_empty(), "{name}");
        } else {
            let normalized_stdout = normalize_cli_text(
                &stdout,
                temp.path(),
                &source,
                &landing,
                intake_id.as_deref(),
            );
            let actual_json: Value = serde_json::from_str(&normalized_stdout).unwrap();
            assert_eq!(&actual_json, expected_json, "{name} stdout_json");
        }
    }
}

#[test]
fn validate_mismatch_fixtures_match_python_contract() {
    let fixture = read_fixture("validate_mismatch.json");

    for case in fixture["manifest_mismatch"].as_array().unwrap() {
        let actual = json_object_to_map(&case["actual"]);
        let expected = json_object_to_map(&case["expected"]);
        assert_eq!(
            manifest_mismatch(&actual, &expected).unwrap(),
            case["result"],
            "{}",
            case["name"].as_str().unwrap()
        );
    }

    for case in fixture["validate_bag"].as_array().unwrap() {
        let name = case["name"].as_str().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let bag = simple_received_bag(temp.path(), name);
        match name {
            "missing-payload" => {
                fs::remove_file(bag.join("data").join("clip.mov")).unwrap();
            }
            "corrupt-payload" => {
                fs::write(bag.join("data").join("clip.mov"), b"corrupt").unwrap();
            }
            "unsupported-package" => {
                rewrite_receive_package(&bag, "sutradhara-receive/999.0.0");
            }
            other => panic!("unhandled validate fixture {other}"),
        }

        assert_eq!(validation_snapshot(name, &validate_bag(&bag)), *case);
    }
}

#[test]
fn verify_sidecar_fixtures_match_contract() {
    let fixture = read_fixture("verify_sidecars.json");
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("source");
    let landing = temp.path().join("landing");
    fs::create_dir_all(&source).unwrap();
    fs::write(source.join("clip.mov"), b"video").unwrap();

    let result = receive_source(&source, &landing, &receive_options("verify")).unwrap();
    let transfer = normalized_sidecar(&result.intake_dir.join("verify.json"));
    let full = verify_destination(&result.intake_dir).unwrap();

    assert_eq!(transfer, fixture["cases"][0]["transfer"]);
    assert_eq!(
        normalized_sidecar(&full.sidecar_path),
        fixture["cases"][0]["full"]
    );

    fs::write(result.intake_dir.join("data").join("clip.mov"), b"corrupt").unwrap();
    let failed = verify_destination(&result.intake_dir).unwrap();
    assert_eq!(failed.stage, "failed");
    assert_eq!(
        normalized_sidecar(&failed.sidecar_path),
        fixture["cases"][1]["sidecar"]
    );

    fs::remove_file(result.intake_dir.join("verify.json")).unwrap();
    fs::write(result.intake_dir.join("data").join("clip.mov"), b"video").unwrap();
    let pending = verify_pending(&[landing.clone()]).unwrap();
    assert_eq!(pending.checked, vec![result.intake_dir.clone()]);
    assert!(pending.failed.is_empty());
    assert_eq!(
        normalized_sidecar(&result.intake_dir.join("verify.json")),
        fixture["cases"][2]["sidecar"]
    );
}

#[cfg(unix)]
#[test]
fn verify_pending_skips_symlink_children_and_keeps_sweeping_after_bag_errors() {
    use std::os::unix::fs::symlink;

    let temp = tempfile::tempdir().unwrap();
    let landing = temp.path().join("landing");
    let outside_landing = temp.path().join("outside-landing");
    let clean_source = temp.path().join("clean-source");
    let bad_source = temp.path().join("bad-source");
    let outside_source = temp.path().join("outside-source");
    for source in [&clean_source, &bad_source, &outside_source] {
        fs::create_dir_all(source).unwrap();
        fs::write(source.join("clip.mov"), b"video").unwrap();
    }
    let clean = receive_source(&clean_source, &landing, &receive_options("clean")).unwrap();
    let bad = receive_source(&bad_source, &landing, &receive_options("bad")).unwrap();
    let outside = receive_source(
        &outside_source,
        &outside_landing,
        &receive_options("outside"),
    )
    .unwrap();
    symlink(&outside.intake_dir, landing.join("linked-outside")).unwrap();
    fs::remove_file(clean.intake_dir.join("verify.json")).unwrap();
    fs::remove_file(bad.intake_dir.join("verify.json")).unwrap();
    fs::write(bad.manifest_path, "not a checksum manifest\n").unwrap();

    let pending = verify_pending(&[landing.clone()]).unwrap();

    let mut checked = pending.checked;
    checked.sort();
    assert_eq!(
        checked,
        vec![bad.intake_dir.clone(), clean.intake_dir.clone()]
    );
    assert_eq!(pending.failed, vec![bad.intake_dir]);
    assert!(!checked.contains(&landing.join("linked-outside")));
    assert!(!checked.contains(&outside.intake_dir));
}

#[test]
fn manifest_reader_rejects_non_ascii_digest_without_panic() {
    let temp = tempfile::tempdir().unwrap();
    let manifest = temp.path().join("manifest-sha256.txt");
    fs::write(
        &manifest,
        format!("{}{}  data/clip.mov\n", "a".repeat(63), "\u{e9}"),
    )
    .unwrap();

    let error = read_manifest_sha256(&manifest).unwrap_err().to_string();
    assert!(error.contains("invalid sha256 at line 1"));
}

#[test]
fn tagmanifest_absolute_path_is_reported_unsafe() {
    let temp = tempfile::tempdir().unwrap();
    let bag = simple_received_bag(temp.path(), "absolute-tagmanifest");
    let digest = sha256_file(&bag.join("bag-info.txt")).unwrap();
    fs::write(
        bag.join("tagmanifest-sha256.txt"),
        format!("{digest}  /bag-info.txt\n"),
    )
    .unwrap();

    let validation = validate_bag(&bag);
    let tag_mismatches = json!(validation.tag_mismatched);
    assert!(tag_mismatches.as_array().unwrap().contains(&json!({
        "actual": "unsafe path",
        "expected": digest,
        "path": "/bag-info.txt",
    })));
}

#[test]
fn hash_payload_tree_rejects_native_packages_only_when_requested() {
    let temp = tempfile::tempdir().unwrap();
    let payload = temp.path().join("data");
    let package = payload.join("A001.photoslibrary");
    fs::create_dir_all(&package).unwrap();
    fs::write(package.join("asset.mov"), b"video").unwrap();

    let receipts = hash_payload_tree(&payload).unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].relpath, "A001.photoslibrary/asset.mov");

    let error = hash_payload_tree_with_policy(&payload, true)
        .unwrap_err()
        .to_string();
    assert!(error.contains("un-normalized package directory"));
}

#[test]
fn tagmanifest_dot_path_is_reported_unsafe() {
    let temp = tempfile::tempdir().unwrap();
    let bag = simple_received_bag(temp.path(), "dot-tagmanifest");
    fs::write(
        bag.join("tagmanifest-sha256.txt"),
        format!("{}  .\n", "0".repeat(64)),
    )
    .unwrap();

    let validation = validate_bag(&bag);
    let tag_mismatches = json!(validation.tag_mismatched);
    assert!(tag_mismatches.as_array().unwrap().contains(&json!({
        "actual": "unsafe path",
        "expected": "0".repeat(64),
        "path": ".",
    })));
}

fn read_fixture(name: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures")
        .join(name);
    serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
}

fn json_object_to_map(value: &Value) -> BTreeMap<String, String> {
    value
        .as_object()
        .unwrap()
        .iter()
        .map(|(key, value)| (key.clone(), value.as_str().unwrap().to_string()))
        .collect()
}

fn simple_received_bag(root: &Path, name: &str) -> std::path::PathBuf {
    let source = root.join("source").join(name);
    let landing = root.join("landing").join(name);
    fs::create_dir_all(&source).unwrap();
    fs::write(source.join("clip.mov"), b"video").unwrap();
    receive_source(&source, &landing, &receive_options(name))
        .unwrap()
        .intake_dir
}

fn rewrite_receive_package(bag: &Path, receive_package: &str) {
    let bag_info_path = bag.join("bag-info.txt");
    let rewritten = fs::read_to_string(&bag_info_path)
        .unwrap()
        .lines()
        .map(|line| {
            if line.starts_with("Receive-Package: ") {
                format!("Receive-Package: {receive_package}")
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    fs::write(&bag_info_path, rewritten).unwrap();
    let tag_files = vec![
        "bagit.txt".to_string(),
        "bag-info.txt".to_string(),
        "manifest-sha256.txt".to_string(),
    ];
    fs::write(
        bag.join("tagmanifest-sha256.txt"),
        tagmanifest_text(bag, &tag_files).unwrap(),
    )
    .unwrap();
}

fn validation_snapshot(name: &str, validation: &sutradhara_receive::BagValidationResult) -> Value {
    json!({
        "complete": validation.complete(),
        "details": validation.details(),
        "errors": validation.errors,
        "extra": validation.extra,
        "mismatched": validation.mismatched,
        "missing": validation.missing,
        "name": name,
        "tag_mismatched": validation.tag_mismatched,
        "valid": validation.valid(),
    })
}

fn normalized_sidecar(path: &Path) -> Value {
    let mut payload: Value = serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap();
    payload["checked_at"] = json!("<CHECKED-AT>");
    payload
}

#[cfg(unix)]
fn argv_from_fixture(case: &Value, root: &Path, source: &Path, landing: &Path) -> Vec<String> {
    case["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            item.as_str()
                .unwrap()
                .replace("<FIXTURE-ROOT>", root.to_str().unwrap())
                .replace("<SOURCE>", source.to_str().unwrap())
                .replace("<LANDING>", landing.to_str().unwrap())
                .replace("<INTAKE-ID>", "resume-fixture")
        })
        .collect()
}

#[cfg(unix)]
fn json_intake_id(stdout: &str) -> Option<String> {
    serde_json::from_str::<Value>(stdout)
        .ok()
        .and_then(|payload| payload["intake_id"].as_str().map(ToString::to_string))
}

#[cfg(unix)]
fn normalize_cli_text(
    value: &str,
    root: &Path,
    source: &Path,
    landing: &Path,
    intake_id: Option<&str>,
) -> String {
    let mut normalized = value
        .replace(source.to_str().unwrap(), "<SOURCE>")
        .replace(landing.to_str().unwrap(), "<LANDING>")
        .replace(root.to_str().unwrap(), "<FIXTURE-ROOT>");
    if let Some(intake_id) = intake_id {
        normalized = normalized.replace(intake_id, "<INTAKE-ID>");
    }
    normalized
}

#[cfg(unix)]
fn write_sweep_fixture(landing: &Path) {
    use filetime::{FileTime, set_file_mtime};

    for name in ["stale", "fresh", "complete"] {
        let path = landing.join(name);
        fs::create_dir_all(&path).unwrap();
        fs::write(path.join(".receiving.json"), "{}").unwrap();
    }
    fs::write(landing.join("complete").join("intake.json"), "{}").unwrap();
    let old = FileTime::from_system_time(SystemTime::now() - Duration::from_secs(48 * 3600));
    set_file_mtime(landing.join("stale").join(".receiving.json"), old).unwrap();
}

#[cfg(unix)]
fn write_resume_fixture(source: &Path, landing: &Path) {
    let intake_id = "resume-fixture";
    let intake_dir = landing.join(intake_id);
    fs::create_dir_all(&intake_dir).unwrap();
    fs::write(
        intake_dir.join(".receiving.json"),
        serde_json::to_string_pretty(&json!({
            "artifactclass": "camera-original",
            "canonicalization_version": CANONICALIZATION_VERSION,
            "intake_id": intake_id,
            "label": "resume",
            "landing": landing,
            "operator": "Original Op",
            "receive_version": RECEIVE_VERSION,
            "source": source,
            "source_kind": "card",
            "source_ref": "SRC",
            "started_at": "2026-06-18T12:34:56+00:00",
        }))
        .unwrap(),
    )
    .unwrap();
}

#[cfg(unix)]
fn write_mixed_source(source: &Path) {
    fs::create_dir_all(source).unwrap();
    fs::write(source.join("clip.mov"), b"video").unwrap();
    fs::write(source.join("Cafe\u{301}.mov"), b"cafe").unwrap();
}

#[cfg(unix)]
fn write_package_fixture(package_root: &Path) {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;

    let render = package_root.join("Render");
    fs::create_dir_all(&render).unwrap();
    fs::write(render.join("clip01.mov"), b"clip-one").unwrap();
    fs::write(render.join("clip02.mov"), b"clip-two").unwrap();
    fs::write(
        render.join(Path::new(OsStr::from_bytes(b"\xfelegacy.dat"))),
        b"legacy",
    )
    .unwrap();
    fs::write(package_root.join("._meta"), b"appledouble").unwrap();
    fs::write(package_root.join("library.plist"), b"plist").unwrap();
    symlink("Render/clip01.mov", package_root.join("clip-link.mov")).unwrap();
}

#[cfg(unix)]
fn receive_options(name: &str) -> ReceiveOptions {
    ReceiveOptions {
        intake_id: format!("fixture-{name}"),
        created_at: "2026-06-18T12:34:56+00:00".to_string(),
        bagging_date: "2026-06-18".to_string(),
        bagging_timezone: "+00:00".to_string(),
        receive_started: "2026-06-18T12:34:56+00:00".to_string(),
        source_kind: "card".to_string(),
        operator: "Op Name".to_string(),
        source_ref: Some("SRC".to_string()),
        artifactclass: "camera-original".to_string(),
        label: Some("fixture".to_string()),
        verify: VerifyMode::Staged,
    }
}

#[cfg(unix)]
fn receive_result_payload(result: &sutradhara_receive::ReceiveSourceResult) -> Value {
    json!({
        "bag_info_path": "<LANDING>/<INTAKE-ID>/bag-info.txt",
        "bag_profile": result.bag_profile,
        "file_count": result.file_count,
        "intake_dir": "<LANDING>/<INTAKE-ID>",
        "intake_id": "<INTAKE-ID>",
        "manifest_path": "<LANDING>/<INTAKE-ID>/manifest-sha256.txt",
        "sentinel_path": "<LANDING>/<INTAKE-ID>/intake.json",
        "skipped_count": result.skipped_count,
        "tagmanifest_path": "<LANDING>/<INTAKE-ID>/tagmanifest-sha256.txt",
        "total_bytes": result.total_bytes,
    })
}

#[cfg(unix)]
fn snapshot_bag_files(intake_dir: &Path) -> Value {
    let mut paths = collect_files(intake_dir);
    paths.sort();
    let mut records = Vec::new();
    for path in paths {
        let relpath = path
            .strip_prefix(intake_dir)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        if matches!(relpath.as_str(), "receive.log" | "verify.json") {
            continue;
        }
        if matches!(
            relpath.as_str(),
            "bagit.txt"
                | "bag-info.txt"
                | "manifest-sha256.txt"
                | "tagmanifest-sha256.txt"
                | "package-index.json"
                | "intake.json"
        ) {
            records.push(json!({
                "kind": "text",
                "path": relpath,
                "text": normalize_intake_id(&fs::read_to_string(&path).unwrap()),
            }));
        } else {
            records.push(json!({
                "kind": "bytes",
                "path": relpath,
                "sha256": sha256_file(&path).unwrap(),
                "size": fs::metadata(&path).unwrap().len(),
            }));
        }
    }
    Value::Array(records)
}

#[cfg(unix)]
fn collect_files(root: &Path) -> Vec<std::path::PathBuf> {
    let mut result = Vec::new();
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            result.extend(collect_files(&path));
        } else {
            result.push(path);
        }
    }
    result
}

#[cfg(unix)]
fn normalize_intake_id(value: &str) -> String {
    value
        .replace("fixture-mixed-files", "<INTAKE-ID>")
        .replace("fixture-package-with-symlink", "<INTAKE-ID>")
}

fn bag_info_metadata() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("Bagging-Date".to_string(), "2026-06-18".to_string()),
        ("Bagging-Timezone".to_string(), "+00:00".to_string()),
        (
            "Receive-Started".to_string(),
            "2026-06-18T12:34:56+00:00".to_string(),
        ),
        ("Payload-Oxum".to_string(), "5.1".to_string()),
        (
            "Bag-Software-Agent".to_string(),
            "sutradhara-receive/receive-v2".to_string(),
        ),
        ("Receive-Package".to_string(), RECEIVE_PACKAGE.to_string()),
        ("Intake-Id".to_string(), "bag-001".to_string()),
        ("Operator".to_string(), "op".to_string()),
        ("Source-Kind".to_string(), "card".to_string()),
        ("Source-Ref".to_string(), "A001".to_string()),
        ("Artifact-Class".to_string(), "camera-original".to_string()),
        ("Label".to_string(), "shoot".to_string()),
        (
            "Canonicalization-Version".to_string(),
            "receive-bagit-path-v2".to_string(),
        ),
        (
            "Package-Profile-Version".to_string(),
            "package-tar-v1".to_string(),
        ),
        (
            "Package-Profile-Hash".to_string(),
            "fc87e5e8ad47962fa800b2d2e7fac6ae1da148f142319a4c32efca1ed392ef3c".to_string(),
        ),
        ("Skipped-Count".to_string(), "0".to_string()),
    ])
}

fn parse_hex(value: &str) -> Vec<u8> {
    assert_eq!(value.len() % 2, 0);
    (0..value.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&value[index..index + 2], 16).unwrap())
        .collect()
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(hex_digit(byte >> 4));
        output.push(hex_digit(byte & 0x0f));
    }
    output
}

fn hex_digit(value: u8) -> char {
    match value {
        0..=9 => (b'0' + value) as char,
        10..=15 => (b'a' + value - 10) as char,
        _ => unreachable!(),
    }
}
