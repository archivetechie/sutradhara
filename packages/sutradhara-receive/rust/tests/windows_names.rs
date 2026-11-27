#![cfg(unix)]
//! Exercise Windows destination-name checks through the public upload planner.

use std::{fs, os::unix::fs::symlink, path::Path};
use sutradhara_receive::{RejectedEntry, plan_payload_units};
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
