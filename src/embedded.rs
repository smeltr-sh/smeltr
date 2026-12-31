//! The frontend builds baked into the binary by build.rs, each by its name in `tools/frontends.json`.

include!(concat!(env!("OUT_DIR"), "/embedded.rs"));

/// The file at `path` in the output of the frontend `name`. Found by a scan, which is fast enough for the few
/// hundred files of the GUI.
pub fn file(name: &str, path: &str) -> Option<&'static [u8]> {
    files(name).find(|(file, _)| *file == path).map(|(_, bytes)| bytes)
}

/// Every file in the output of the frontend `name`, by its path there.
pub fn files(name: &str) -> impl Iterator<Item = (&'static str, &'static [u8])> {
    FILES
        .iter()
        .filter(move |(n, _, _)| *n == name)
        .map(|(_, path, bytes)| (*path, *bytes))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    /// Asserts that the binary has every file under `dir`, in the output `root` of the frontend `name`.
    fn holds(name: &str, root: &Path, dir: &Path) {
        for entry in std::fs::read_dir(dir).expect("read a frontend's output") {
            let path = entry.expect("read a frontend's output").path();
            if path.is_dir() {
                holds(name, root, &path);
                continue;
            }
            let file = path.strip_prefix(root).expect("a file in the output");
            let file = file.to_string_lossy().replace('\\', "/");
            let bytes = std::fs::read(&path).expect("read a built file");
            assert!(super::file(name, &file) == Some(&bytes[..]), "{name} lacks {file}");
        }
    }

    /// A checkout where no frontend was built has empty outputs, and nothing to check.
    #[test]
    fn the_binary_holds_every_frontend_that_was_built() {
        for (name, output) in [("gui", "gui-frontend/dist"), ("docs", "website/leader-docs")] {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(output);
            holds(name, &root, &root);
        }
    }
}
