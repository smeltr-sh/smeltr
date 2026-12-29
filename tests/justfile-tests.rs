//! What the justfile gives the commands it runs. A variable that Cargo watches, set by `just` and not by a shell,
//! makes Cargo rebuild the AWS-LC FIPS module each time a build moves between the two.

use std::path::Path;
use std::process::Command;

/// The justfile's variables as `just --evaluate` prints them, one a line, when the shell has no C flags of its own and
/// `tools/msvc-env.ps1` prints `msvc`.
fn evaluated(msvc: &str) -> String {
    let out = Command::new("just")
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args(["--set", "msvc", msvc, "--evaluate"])
        .env_remove("CFLAGS")
        .env_remove("WARN_CFLAGS")
        .output()
        .expect("just runs");
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).expect("just prints UTF-8")
}

/// The value of the variable `name` in what `evaluated` returns, or `None` when the justfile does not set it.
fn value<'a>(evaluated: &'a str, name: &str) -> Option<&'a str> {
    evaluated
        .lines()
        .filter_map(|line| line.split_once(":="))
        .find(|(set, _)| set.trim() == name)
        .map(|(_, value)| value.trim().trim_matches('"'))
}

#[test]
fn only_linux_gets_c_flags() {
    let evaluated = evaluated("");
    let linux = cfg!(target_os = "linux");
    assert_eq!(value(&evaluated, "CFLAGS"), linux.then_some("-std=gnu17"));
    assert_eq!(value(&evaluated, "WARN_CFLAGS"), linux.then_some("-Wall"));
}

#[test]
fn recipes_get_every_variable_the_msvc_script_prints() {
    let script = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("tools/msvc-env.ps1"))
        .expect("the script is read");
    let names = script
        .lines()
        .find_map(|line| line.strip_prefix("$names = "))
        .expect("the script lists its variables");
    let names: Vec<&str> = names.split(", ").map(|name| name.trim_matches('\'')).collect();
    // cc-rs has Cargo watch these for `cl.exe`.
    for watched in ["INCLUDE", "EXTERNAL_INCLUDE", "LIBPATH", "VCINSTALLDIR"] {
        assert!(names.contains(&watched), "the script does not print {watched}");
    }
    let printed: String = names.iter().map(|name| format!("{name}=of-{name}\r\n")).collect();
    let evaluated = evaluated(&printed);
    for name in names {
        assert_eq!(value(&evaluated, name), Some(format!("of-{name}").as_str()));
    }
}
