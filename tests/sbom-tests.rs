//! What the SBOM from `just sbom` says it describes. A script stands in for Docker and gives what Trivy lists.
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

use serde_json::{Value, json};

/// The SBOM `just sbom` writes when Trivy writes `listed`, or what the recipe printed when it fails. `name` names the
/// test's own directory.
fn sbom(name: &str, listed: &Value) -> Result<Value, String> {
    let dir = &std::env::temp_dir().join(format!("smeltr-sbom-{name}-{}", std::process::id()));
    std::fs::create_dir_all(dir).expect("a directory for the SBOM");
    std::fs::write(dir.join("listed.json"), listed.to_string()).expect("Trivy's list is written");
    let docker = dir.join("docker");
    std::fs::write(&docker, "#!/bin/sh\ncp listed.json sbom/trivy.cdx.json\n").expect("the script is written");
    std::fs::set_permissions(&docker, std::fs::Permissions::from_mode(0o755)).expect("the script is executable");
    let path = std::env::var("PATH").expect("a PATH");
    let out = Command::new("just")
        .arg("--justfile")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("justfile"))
        .arg("--working-directory")
        .arg(dir)
        .arg("sbom")
        .env("PATH", format!("{}:{path}", dir.display()))
        .output()
        .expect("just runs");
    let written = std::fs::read(dir.join("sbom/sbom.cdx.json"));
    std::fs::remove_dir_all(dir).expect("the directory is removed");
    match out.status.success() {
        true => Ok(serde_json::from_slice(&written.expect("an SBOM")).expect("the SBOM is JSON")),
        false => Err(String::from_utf8_lossy(&out.stderr).into_owned()),
    }
}

#[test]
fn an_sbom_describes_smeltr_at_the_version_of_its_crate() {
    let components = json!([
        {"type": "operating-system", "name": "wolfi", "version": "20230201"},
        {"type": "application", "name": "smeltr"},
        {"type": "library", "name": "serde", "version": "1.0.0", "purl": "pkg:cargo/serde@1.0.0"},
        {"type": "library", "name": "smeltr", "version": "9.8.7", "purl": "pkg:cargo/smeltr@9.8.7"},
    ]);
    let listed = |subject: Value| json!({"metadata": {"component": subject}, "components": components});
    let link = "pkg:oci/smeltr@sha256:ab?repository_url=index.docker.io%2Flibrary%2Fsmeltr";
    let image = json!({"bom-ref": "a", "type": "container", "name": "smeltr:latest", "purl": link});
    assert_eq!(
        sbom("image", &listed(image)),
        Ok(listed(
            json!({"bom-ref": "a", "type": "container", "name": "smeltr", "version": "9.8.7"})
        ))
    );
    let folder = json!({"bom-ref": "b", "type": "application", "name": "/scan"});
    assert_eq!(
        sbom("folder", &listed(folder)),
        Ok(listed(
            json!({"bom-ref": "b", "type": "application", "name": "smeltr", "version": "9.8.7"})
        ))
    );
}

#[test]
fn an_sbom_without_smeltrs_crate_is_refused() {
    let listed = json!({
        "metadata": {"component": {"name": "smeltr:latest"}},
        "components": [{"type": "application", "name": "smeltr"}],
    });
    let refused = sbom("refused", &listed).expect_err("the binary carries no record of its crates");
    assert!(
        refused.contains("smeltr:latest carries no record from cargo auditable"),
        "{refused}"
    );
}
