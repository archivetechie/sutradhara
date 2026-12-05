#![cfg(unix)]
//! Exercise Windows destination-name checks through the public upload planner.

use std::{
    ffi::OsStr,
    fs,
    os::unix::{ffi::OsStrExt, fs::symlink},
    path::Path,
};
use sutradhara_receive::{
    ReceivableName, RejectedEntry, check_receivable_names, escape_member_name, plan_payload_units,
};
use tempfile::{TempDir, tempdir};

fn source(files: &[&str]) -> TempDir {
    let root = tempdir().unwrap();
    for relpath in files {
        let path = root.path().join(relpath);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, b"clip").unwrap();
    }
    root
}

#[track_caller]
fn refusal(root: &Path) -> String {
    plan_payload_units(root)
        .expect_err("planner accepted the source")
        .to_string()
}

#[track_caller]
fn accepted(root: &Path) -> (Vec<String>, Vec<RejectedEntry>) {
    let plan = plan_payload_units(root).expect("planner refused the source");
    (
        plan.units.into_iter().map(|unit| unit.relpath).collect(),
        plan.rejected,
    )
}

fn assert_rule(root: &Path, path: &str, component: &str, rule: &str) {
    assert_eq!(
        refusal(root),
        format!("cannot receive \"{path}\": the name \"{component}\" {rule}")
    );
}

/// Pin direct admission and the production planner against the same immutable table.
#[test]
fn row144_name_table() {
    let cases: serde_json::Value =
        serde_json::from_str(include_str!("data/receivable_names.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let names: Vec<_> = case["entries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|value| {
                let hex = value.as_str().unwrap();
                let raw: Vec<u8> = (0..hex.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
                    .collect();
                let components: Vec<Vec<u8>> = raw
                    .split(|byte| *byte == b'/')
                    .map(|part| part.to_vec())
                    .collect();
                ReceivableName {
                    display: components
                        .iter()
                        .map(|part| escape_member_name(part))
                        .collect(),
                    components,
                    is_file: true,
                }
            })
            .collect();
        let source = tempdir().unwrap();
        for name in &names {
            let mut path = source.path().to_path_buf();
            for component in &name.components {
                path.push(OsStr::from_bytes(component));
            }
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, b"table payload").unwrap();
        }
        let planned = plan_payload_units(source.path());
        if case["planner_verdict"] == "accept" {
            planned.unwrap_or_else(|error| panic!("{} planner: {error}", case["id"]));
        } else {
            let message = planned.unwrap_err().to_string();
            if let Some(prefix) = case["planner_error_prefix"].as_str() {
                assert!(message.starts_with(prefix), "{}: {message}", case["id"]);
            } else {
                let lines: Vec<_> = case["lines"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|line| line.as_str().unwrap())
                    .collect();
                assert_eq!(message, lines.join("\n"), "{} planner", case["id"]);
            }
        }
        let result = check_receivable_names(&names);
        if case["verdict"] == "accept" {
            result.unwrap_or_else(|error| panic!("{}: {error}", case["id"]));
        } else {
            let lines: Vec<_> = case["lines"]
                .as_array()
                .unwrap()
                .iter()
                .map(|line| line.as_str().unwrap())
                .collect();
            assert_eq!(
                result.unwrap_err().to_string(),
                lines.join("\n"),
                "{}",
                case["id"]
            );
        }
    }
}

#[test]
fn w1_reserved_characters() {
    for ch in ['<', '>', ':', '"', '\\', '|', '?', '*'] {
        let name = format!("a{ch}b.mov");
        let root = source(&["ok.mov", &name]);
        let stored = name.replace('\\', r"\\");
        assert_rule(
            root.path(),
            &stored,
            &stored,
            &format!("contains \"{ch}\", which Windows does not allow in a name"),
        );
    }
    let root = source(&["Reel:1/clip.mov"]);
    assert_rule(
        root.path(),
        "Reel:1/clip.mov",
        "Reel:1",
        "contains \":\", which Windows does not allow in a name",
    );

    let root = source(&[r"a\b.fcpbundle/clip.mov"]);
    assert_rule(
        &root.path().join(r"a\b.fcpbundle"),
        r"a\b.fcpbundle.tar",
        r"a\b.fcpbundle.tar",
        r#"contains "\", which Windows does not allow in a name"#,
    );
}

#[test]
fn w1r_root_package_literal_hex_escape() {
    let root = source(&[r"a\x41.fcpbundle/clip.mov"]);
    assert_rule(
        &root.path().join(r"a\x41.fcpbundle"),
        r"a\x41.fcpbundle.tar",
        r"a\x41.fcpbundle.tar",
        r#"contains "\", which Windows does not allow in a name"#,
    );
}

#[test]
fn w1r_nested_package_literal_hex_escape() {
    let root = source(&[r"a\x41b.fcpbundle/clip.mov"]);
    assert_rule(
        root.path(),
        r"a\\x41b.fcpbundle.tar",
        r"a\\x41b.fcpbundle.tar",
        r#"contains "\", which Windows does not allow in a name"#,
    );
}

#[test]
fn w2_control_characters() {
    let rule = "contains a control character, which Windows does not allow in a name";
    for byte in [0x01, 0x0a, 0x1f, 0x7f] {
        let name = format!("a{}b.mov", char::from(byte));
        let stored = format!(r"a\x{byte:02x}b.mov");
        assert_rule(source(&[&name]).path(), &stored, &stored, rule);
    }
    let root = source(&["a\x01.fcpbundle/clip.mov"]);
    assert_rule(
        &root.path().join("a\x01.fcpbundle"),
        r"a\x01.fcpbundle.tar",
        r"a\x01.fcpbundle.tar",
        rule,
    );
}

#[test]
fn w3_trailing_space_and_dot() {
    for (path, component, ending) in [
        ("clip.mov ", "clip.mov ", "space"),
        ("clip.", "clip.", "dot"),
        ("Reel./a.mov", "Reel.", "dot"),
    ] {
        assert_rule(
            source(&[path]).path(),
            path,
            component,
            &format!("ends with a {ending}, which Windows does not allow"),
        );
    }
}

#[test]
fn w4_reserved_device_names() {
    let mut names: Vec<String> = ["CON", "PRN", "AUX", "NUL"]
        .into_iter()
        .map(String::from)
        .collect();
    for prefix in ["COM", "LPT"] {
        names.extend(
            "123456789¹²³"
                .chars()
                .map(|digit| format!("{prefix}{digit}")),
        );
    }
    for stem in names {
        let name = format!("{stem}.mov");
        assert_rule(
            source(&[&name]).path(),
            &name,
            &name,
            &format!("uses the reserved Windows device name \"{stem}\""),
        );
    }
    for (path, component, stem) in [
        ("CON", "CON", "CON"),
        ("con.txt", "con.txt", "con"),
        ("Aux.tar.gz", "Aux.tar.gz", "Aux"),
        ("nul", "nul", "nul"),
        ("lpt9", "lpt9", "lpt9"),
        ("aux/clip.mov", "aux", "aux"),
    ] {
        assert_rule(
            source(&[path]).path(),
            path,
            component,
            &format!("uses the reserved Windows device name \"{stem}\""),
        );
    }
}

#[test]
fn w5_length_through_a_package() {
    let package = format!("{}.fcpbundle", "a".repeat(242));
    let stored = format!("{package}.tar");
    let root = source(&[&format!("{package}/Media/clip.mov")]);
    assert_rule(
        root.path(),
        &stored,
        &stored,
        "is 256 UTF-16 code units long, and Windows allows at most 255",
    );
}

#[test]
fn w6_permitted_names() {
    let longest_file = format!("{}.mov", "a".repeat(251));
    let package = format!("{}.fcpbundle", "b".repeat(241));
    let package_member = format!("{package}/Media/clip.mov");
    let mut files = vec![
        "._clip.mov",
        ".hidden/a.mov",
        ".con",
        " lead.mov",
        " Reel/a.mov",
        "console.txt",
        "CONSOLE",
        "com10.mov",
        "con-1.mov",
        "aux_file.txt",
        "Reel1/a.mov",
        "Reel1/b.mov",
        "A/x.mov",
        "B/X.mov",
        &longest_file,
    ];
    let mut expected: Vec<String> = files.iter().map(|s| s.to_string()).collect();
    files.push(&package_member);
    expected.push(format!("{package}.tar"));
    expected.sort();
    let root = source(&files);
    assert_eq!(accepted(root.path()).0, expected);
}

#[test]
fn w7a_folder_case_collision() {
    let root = source(&["Reel1/a.mov", "reel1/b.mov"]);
    assert_rule(
        root.path(),
        "reel1/b.mov",
        "reel1",
        "and \"Reel1\" in \"Reel1/a.mov\" are one name to Windows, which ignores letter case",
    );
    for (earlier, later) in [("ß", "ẞ"), ("ᾳ", "ᾼ")] {
        let first = format!("{earlier}/a.mov");
        let path = format!("{later}/b.mov");
        let root = source(&[&path, &first, &format!("{earlier}/z.mov")]);
        assert_rule(
            root.path(),
            &path,
            later,
            &format!(
                "and \"{earlier}\" in \"{first}\" are one name to Windows, which ignores letter case"
            ),
        );
    }
}

#[test]
fn w7b_file_against_folder() {
    let root = source(&["a", "A/b.mov"]);
    assert_rule(
        root.path(),
        "a",
        "a",
        "and \"A\" in \"A/b.mov\" are one name to Windows, which ignores letter case",
    );
}

#[test]
fn w7c_final_sigma() {
    let root = source(&["ας.mov", "ασ.mov"]);
    assert_rule(
        root.path(),
        "ασ.mov",
        "ασ.mov",
        "and \"ας.mov\" in \"ας.mov\" are one name to Windows, which ignores letter case",
    );
    let distinct = source(&["ß.mov", "SS.mov"]);
    assert_eq!(accepted(distinct.path()).0, ["SS.mov", "ß.mov"]);
}

#[test]
fn w7d_same_text_file_and_folder() {
    let root = source(&["Café", "Cafe\u{301}/b.mov"]);
    assert_rule(
        root.path(),
        "Café/b.mov",
        "Café",
        "and \"Café\" in \"Café\" are one name to Windows, which ignores letter case",
    );
}

#[test]
fn w8_first_path_and_count() {
    let root = source(&["b:1.mov", "a?.mov", "c*.mov"]);
    let message = refusal(root.path());
    assert_eq!(
        message,
        "cannot receive \"a?.mov\": the name \"a?.mov\" contains \"?\", which Windows does not allow in a name\ncannot receive \"b:1.mov\": the name \"b:1.mov\" contains \":\", which Windows does not allow in a name\ncannot receive \"c*.mov\": the name \"c*.mov\" contains \"*\", which Windows does not allow in a name"
    );
    assert!(!message.contains(root.path().to_str().unwrap()));

    let root = source(&["Reel1/a.mov", "reel1/b.mov", "reel1/c.mov"]);
    assert_eq!(
        refusal(root.path()),
        "cannot receive \"reel1/b.mov\": the name \"reel1\" and \"Reel1\" in \"Reel1/a.mov\" are one name to Windows, which ignores letter case\ncannot receive \"reel1/c.mov\": the name \"reel1\" and \"Reel1\" in \"Reel1/a.mov\" are one name to Windows, which ignores letter case"
    );

    // The first path already offends. Its parent must still provide the
    // collision that makes the otherwise valid second path count.
    let root = source(&["Reel/a?:.mov", "reel/b.mov"]);
    assert_eq!(
        refusal(root.path()),
        "cannot receive \"Reel/a?:.mov\": the name \"a?:.mov\" contains \"?\", which Windows does not allow in a name\ncannot receive \"reel/b.mov\": the name \"reel\" and \"Reel\" in \"Reel/a?:.mov\" are one name to Windows, which ignores letter case"
    );
}

#[test]
fn w9_whole_path_check_runs_first() {
    for pair in [
        ["Café.mov", "Cafe\u{301}.mov"],
        ["A.mov", "a.mov"],
        ["A:1.mov", "a:1.mov"],
    ] {
        let message = refusal(source(&pair).path());
        assert!(
            message.starts_with("canonical receive path collision:"),
            "{pair:?} gave {message}"
        );
    }
}

#[test]
fn w10_unplanned_entries_are_not_checked() {
    let root = source(&[
        "clip.mov",
        "Edit.fcpbundle/Media/a:b.mov",
        "Edit.fcpbundle/Media/AUX",
    ]);
    fs::create_dir(root.path().join("CON")).unwrap();
    symlink("clip.mov", root.path().join("link:1")).unwrap();
    let (paths, rejected) = accepted(root.path());
    assert_eq!(paths, ["Edit.fcpbundle.tar", "clip.mov"]);
    let reasons: Vec<_> = rejected
        .iter()
        .map(|entry| (entry.relpath.as_str(), entry.reason.as_str()))
        .collect();
    assert_eq!(reasons, [("link:1", "symlink")]);
}
