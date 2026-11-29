//! Files this process keeps on its own disk: how one is written whole, and how one is kept from everyone but its
//! owner.
//!
//! Owner-only on Unix is a file mode. On Windows it is the parent directory's ACL; see [`check_private`]. The
//! leader's database tightens its own files at every open instead (`leader::sqlite_store`), since SQLite creates
//! them.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

/// Who may read a file [`write_whole`] writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Readers {
    /// Its owner alone: a key, a token, anything that would leak.
    Owner,
    /// Whoever the default mode lets, after the process's umask: a certificate, or anything else public.
    Anyone,
}

/// A directory only its owner may enter. Succeeds on one that already exists, whatever its mode.
#[cfg(unix)]
pub(crate) fn create_private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;

    fs::DirBuilder::new().recursive(true).mode(0o700).create(path)
}

/// Inherits the parent's ACL, which is the whole of its protection on Windows. See [`check_private`].
#[cfg(not(unix))]
pub(crate) fn create_private_dir(path: &Path) -> std::io::Result<()> {
    fs::create_dir_all(path)
}

/// A new file only its owner may read. It uses `create_new`, so two callers racing to write the first one cannot
/// both win.
pub(crate) fn create_private(path: &Path) -> std::io::Result<fs::File> {
    create(path, Readers::Owner)
}

#[cfg(unix)]
fn create(path: &Path, readers: Readers) -> std::io::Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt;

    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    if readers == Readers::Owner {
        options.mode(0o600);
    }
    options.open(path)
}

/// `create_new` still stops two callers racing; there is no mode to set here. See [`check_private`].
#[cfg(not(unix))]
fn create(path: &Path, _readers: Readers) -> std::io::Result<fs::File> {
    fs::OpenOptions::new().write(true).create_new(true).open(path)
}

/// Puts `contents` at `path`, replacing whatever is there, and returns once the disk has both the contents and the
/// name. A plain write returns once the kernel has the bytes, which is too early where one file's presence is taken
/// to promise the contents of another.
///
/// Written beside, as `path` with `.new` added, and renamed over: a reader never sees half a file, an interrupted
/// write leaves the previous file rather than part of this one, and an owner-only mode travels with the rename, so
/// the contents are never briefly readable under the real name.
///
/// One writer at a time per `path`: a second writer racing on the same `path` would remove the first's `.new` file.
pub(crate) fn write_whole(path: &Path, contents: &[u8], readers: Readers) -> std::io::Result<()> {
    let mut beside = path.as_os_str().to_owned();
    beside.push(".new");
    let beside = PathBuf::from(beside);

    // A `.new` file left by an interrupted write. Kept, it would block every later write, since `create_new` refuses
    // it.
    let _ = fs::remove_file(&beside);

    let mut file = create(&beside, readers)?;
    file.write_all(contents)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&beside, path)?;
    sync_parent(path)
}

/// Persists the directory entry a file was just created or renamed under.
///
/// A file's own sync says nothing about whether its name is durable. Without this a crash can leave contents that
/// reached the disk under a name that never did, and a caller that writes two files in an order it relies on gets
/// no ordering at all.
#[cfg(unix)]
pub(crate) fn sync_parent(path: &Path) -> std::io::Result<()> {
    match path.parent() {
        Some(dir) => fs::File::open(dir)?.sync_all(),
        None => Ok(()),
    }
}

/// **On Windows nothing is synced.**
///
/// A directory cannot be opened as a file, so `std::fs` offers no handle to sync one through. Durability of a name
/// there is whatever the filesystem gives without asking.
#[cfg(not(unix))]
pub(crate) fn sync_parent(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Refuses a file anyone but its owner can read. `what` names what would leak, for the operator reading it.
#[cfg(unix)]
pub(crate) fn check_private(path: &Path, what: &str) -> Result<(), String> {
    use std::os::unix::fs::PermissionsExt;

    let mode = fs::metadata(path)
        .map_err(|e| format!("{}: {e}", path.display()))?
        .permissions()
        .mode();
    if mode & 0o077 != 0 {
        return Err(format!(
            "{} is mode {:03o}, which lets someone other than its owner read {what}. `chmod 600` it.",
            path.display(),
            mode & 0o777
        ));
    }
    Ok(())
}

/// **On Windows only existence is checked.**
///
/// A private key's access is whatever its directory's ACL grants. `std::fs` cannot read a DACL, so there is
/// nothing here to check it against, and a key readable by every local account would pass unremarked. The fix is
/// the same one `leader::sqlite_store` needs for its database and is not written yet. A file that is not there at
/// all is still refused: that is not an ACL question, and a caller reading `Ok` from a key it cannot open is a bug
/// no platform should have.
#[cfg(not(unix))]
pub(crate) fn check_private(path: &Path, _what: &str) -> Result<(), String> {
    fs::metadata(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("smeltr-disk-{}-{tag}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        create_private_dir(&dir).expect("a scratch directory");
        dir
    }

    #[test]
    fn replacing_a_file_keeps_it_owner_only() {
        let dir = scratch("replace");
        let path = dir.join("key.pem");

        write_whole(&path, b"first", Readers::Owner).expect("write it");
        write_whole(&path, b"second", Readers::Owner).expect("write it again");

        assert_eq!(fs::read(&path).unwrap(), b"second");
        assert!(
            check_private(&path, "a key").is_ok(),
            "a replaced file is still owner-only"
        );
    }

    #[test]
    fn replacing_a_file_leaves_nothing_beside_it() {
        let dir = scratch("beside");
        let path = dir.join("key.pem");

        write_whole(&path, b"once", Readers::Owner).expect("write it");

        let left: Vec<_> = fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(left, vec!["key.pem".to_string()]);
    }

    /// A crash can leave one behind. If it blocked the next write, that key could never be written again.
    #[test]
    fn a_leftover_from_an_interrupted_write_does_not_block_the_next() {
        let dir = scratch("interrupted");
        let path = dir.join("key.pem");
        write_whole(&path, b"previous", Readers::Owner).expect("write it");

        // What an interrupted `write_whole` leaves behind: the temporary file, written and never renamed.
        let mut beside = path.as_os_str().to_owned();
        beside.push(".new");
        fs::write(PathBuf::from(beside), b"half").expect("plant one");

        write_whole(&path, b"next", Readers::Owner).expect("the leftover does not block the next write");
        assert_eq!(fs::read(&path).unwrap(), b"next");
    }

    /// A process that dies inside `write_whole` leaves the old key or the new one, whole. What a reader finds under the
    /// name at any moment is what such a death would leave, so every read must be the old contents or the new.
    ///
    /// A reader sees the page cache. The syncs that carry the file through a power loss go untested here.
    ///
    /// Unix only, where a rename over a name is atomic.
    #[cfg(unix)]
    #[test]
    fn the_name_always_holds_a_whole_file_while_it_is_replaced() {
        let dir = scratch("whole");
        let path = dir.join("key.pem");
        let (old, new) = (vec![b'o'; 1 << 20], vec![b'n'; 1 << 20]);
        write_whole(&path, &old, Readers::Owner).expect("write it");

        std::thread::scope(|s| {
            let writer = s.spawn(|| -> std::io::Result<()> {
                for i in 0..20 {
                    write_whole(&path, if i % 2 == 0 { &new } else { &old }, Readers::Owner)?;
                }
                Ok(())
            });
            // Until the writer ends, by return or by panic: a writer that panics must not leave this spinning.
            while !writer.is_finished() {
                let read = fs::read(&path).expect("the name always holds a file");
                assert!(read == old || read == new, "a torn read of {} bytes", read.len());
            }
            writer.join().unwrap().expect("write it whole");
        });
    }

    /// The default mode is whatever the process's umask leaves, so the test asks for the same mode a plain create
    /// gets in the same directory rather than naming one.
    #[cfg(unix)]
    #[test]
    fn a_file_anyone_may_read_gets_the_default_mode() {
        use std::os::unix::fs::PermissionsExt;

        let dir = scratch("anyone");
        let path = dir.join("ca.pem");
        let plain = dir.join("plain");
        fs::File::create(&plain).expect("a plain create");

        write_whole(&path, b"first", Readers::Anyone).expect("write it");
        write_whole(&path, b"second", Readers::Anyone).expect("write it again");

        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(fs::read(&path).unwrap(), b"second");
        assert_eq!(mode(&path), mode(&plain));
    }

    #[cfg(unix)]
    #[test]
    fn an_owner_only_file_is_mode_600() {
        use std::os::unix::fs::PermissionsExt;

        let dir = scratch("owner");
        let path = dir.join("key.pem");
        write_whole(&path, b"secret", Readers::Owner).expect("write it");

        assert_eq!(fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    }

    #[cfg(unix)]
    #[test]
    fn a_readable_key_is_refused_and_says_what_to_do() {
        use std::os::unix::fs::PermissionsExt;

        let dir = scratch("mode");
        let path = dir.join("key.pem");
        write_whole(&path, b"secret", Readers::Owner).expect("write it");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).expect("open it up");

        let refused = check_private(&path, "the authority's private key").expect_err("mode 644 is refused");
        assert!(refused.contains("644"), "{refused}");
        assert!(refused.contains("chmod 600"), "{refused}");
    }
}
