//! The work directory of this process, where plugin files are kept until they have been sent.
//!
//! Each process owns `<work dir>/<instance ID>/`, marked as alive by holding a lock on
//! `<work dir>/<instance ID>.lock`. What a process that is gone left behind is found by its free
//! lock, so several conductors can share a work directory without a database.

use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const LOCK_SUFFIX: &str = ".lock";

/// The setting that chooses the work directory, named in the errors that ask to change it.
#[cfg_attr(not(unix), allow(dead_code))]
pub(crate) const WORK_DIR_ENV: &str = "CONDUCTOR_PLUGIN_WORK_DIR";

/// Hex digits in an instance ID: a random `u128`.
const INSTANCE_ID_LEN: usize = 32;

/// Creating a work directory gives up after this many clashes with a cleaner of another
/// process; a clash needs the cleaner to open the new lock file in the instant before it is
/// locked.
const MAX_CREATE_ATTEMPTS: usize = 8;

/// The work directory of this process. The lock is held for as long as this value lives.
#[derive(Debug)]
pub struct WorkDir {
    root: PathBuf,
    instance_id: String,
    dir: PathBuf,
    _lock: File,
}

impl WorkDir {
    /// A new instance ID, locked before its directory is created so a cleaner never takes the
    /// directory for one left behind.
    pub fn create(root: &Path) -> io::Result<Self> {
        // Strip trailing `/` and `.` so `open(2)` with `O_NOFOLLOW` does not resolve a symlinked root.
        let root: PathBuf = root.components().collect();
        prepare_root(&root)?;
        for _ in 0..MAX_CREATE_ATTEMPTS {
            // Random, not the process ID, which containers share.
            let instance_id = format!(
                "{:0width$x}",
                rand::random::<u128>(),
                width = INSTANCE_ID_LEN
            );
            let lock_path = root.join(format!("{instance_id}{LOCK_SUFFIX}"));
            let lock = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&lock_path)?;
            // A cleaner that locked the file first may have removed it before this lock.
            if !try_lock(&lock)? || !is_at(&lock, &lock_path)? {
                continue;
            }
            let dir = root.join(&instance_id);
            create_private_dir(&dir, false)?;
            return Ok(Self {
                root,
                instance_id,
                dir,
                _lock: lock,
            });
        }
        Err(io::Error::other(
            "cannot take a work directory: its lock is taken away again and again",
        ))
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Removes the directories of processes that are gone (their lock is free), with their lock
    /// files, and returns how many. Directories without a lock file are left alone: whose they
    /// are cannot be told. So are lock files not named as [`WorkDir::create`] names them.
    ///
    /// Blocking filesystem work: callers on async threads run it with `spawn_blocking`.
    pub fn clean_stale(&self) -> io::Result<usize> {
        let mut removed = 0;
        for entry in std::fs::read_dir(&self.root)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name.to_str().and_then(|n| n.strip_suffix(LOCK_SUFFIX)) else {
                continue;
            };
            // Any other name could point outside the work directory (`..`) or at it (`.`).
            if id == self.instance_id || !is_instance_id(id) {
                continue;
            }
            match remove_if_unlocked(&self.root, id, &entry.path()) {
                Ok(true) => removed += 1,
                Ok(false) => {}
                Err(e) => tracing::warn!("cannot clean a plugin work directory: {e}"),
            }
        }
        Ok(removed)
    }

    /// A new directory for one fetch, removed with everything in it when dropped.
    pub(super) fn scratch(&self) -> io::Result<TempDir> {
        let mut builder = tempfile::Builder::new();
        builder.prefix("fetch-");
        // tempfile leaves the mode to the umask unless told.
        #[cfg(unix)]
        builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
        builder.tempdir_in(&self.dir)
    }

    #[cfg(test)]
    pub(super) fn dir(&self) -> &Path {
        &self.dir
    }
}

/// Whether the name has the form of the instance IDs [`WorkDir::create`] makes.
fn is_instance_id(s: &str) -> bool {
    s.len() == INSTANCE_ID_LEN && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// The default work directory, named for the user on unix: the temporary directory is shared,
/// and a directory of another user would be refused.
pub(super) fn default_root() -> PathBuf {
    #[cfg(unix)]
    let name = format!("jobworkerp-conductor-plugins-{}", effective_uid());
    #[cfg(not(unix))]
    let name = "jobworkerp-conductor-plugins".to_string();
    std::env::temp_dir().join(name)
}

/// Creates the root, or makes an existing one fit for plugins: creating it does not check the
/// mode and owner of a directory that is already there.
#[cfg(unix)]
fn prepare_root(root: &Path) -> io::Result<()> {
    match create_private_dir(root, true) {
        // Something that is not a directory is refused next, with the setting to change.
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        other => other?,
    }
    make_root_private(root)
}

#[cfg(not(unix))]
fn prepare_root(root: &Path) -> io::Result<()> {
    create_private_dir(root, true)
}

#[cfg(unix)]
fn effective_uid() -> u32 {
    // SAFETY: geteuid takes no arguments, touches no memory of the caller and cannot fail.
    unsafe { libc::geteuid() }
}

/// Whether the lock was taken; false when another holder has it.
fn try_lock(file: &File) -> io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(TryLockError::WouldBlock) => Ok(false),
        Err(TryLockError::Error(e)) => Err(e),
    }
}

fn remove_if_unlocked(root: &Path, id: &str, lock_path: &Path) -> io::Result<bool> {
    let lock = match OpenOptions::new().read(true).write(true).open(lock_path) {
        Ok(lock) => lock,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    if !try_lock(&lock)? {
        return Ok(false);
    }
    // The directory goes first, while the lock still keeps the ID taken.
    ignore_missing(std::fs::remove_dir_all(root.join(id)))?;
    ignore_missing(std::fs::remove_file(lock_path))?;
    Ok(true)
}

/// Success when there was nothing to remove.
pub(super) fn ignore_missing(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// Readable by this user only: the files are plugins about to be loaded by jobworkerp.
fn create_private_dir(path: &Path, recursive: bool) -> io::Result<()> {
    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(recursive);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(path)
}

/// Makes the root readable by this user only, or refuses it when it belongs to another user or
/// is not a directory: another user could replace the plugins in it before they are sent. The
/// root is opened without following a symbolic link and checked and changed through that open
/// handle, so it cannot be swapped between the check and the change.
#[cfg(unix)]
fn make_root_private(root: &Path) -> io::Result<()> {
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
    let refuse = |why: &str| {
        io::Error::other(format!(
            "the plugin work directory {} {why}; set {WORK_DIR_ENV} to a directory of this user",
            root.display()
        ))
    };
    let dir = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECTORY)
        .open(root)
    {
        Ok(dir) => dir,
        Err(e) if matches!(e.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) => {
            return Err(refuse("is a symbolic link or not a directory"));
        }
        Err(e) => return Err(e),
    };
    let metadata = dir.metadata()?;
    if metadata.uid() != effective_uid() {
        return Err(refuse("belongs to another user"));
    }
    if metadata.mode() & 0o077 != 0 {
        dir.set_permissions(std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Whether the open file is still the one at the path.
#[cfg(unix)]
fn is_at(file: &File, path: &Path) -> io::Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let open = file.metadata()?;
    match std::fs::metadata(path) {
        Ok(at_path) => Ok(open.dev() == at_path.dev() && open.ino() == at_path.ino()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

#[cfg(not(unix))]
fn is_at(_file: &File, path: &Path) -> io::Result<bool> {
    Ok(path.exists())
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub(in crate::app::plugin_install) fn entries(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_work_directory_is_private_and_named_by_a_locked_random_id() {
        let root = tempfile::tempdir().unwrap();
        let a = WorkDir::create(root.path()).unwrap();
        let b = WorkDir::create(root.path()).unwrap();
        assert_ne!(a.instance_id(), b.instance_id());
        assert_eq!(a.instance_id().len(), 32);
        assert!(a.instance_id().bytes().all(|c| c.is_ascii_hexdigit()));
        let lock = root.path().join(format!("{}.lock", a.instance_id()));
        let other = File::open(&lock).unwrap();
        assert!(!try_lock(&other).unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode(&a.dir), 0o700);
            assert_eq!(mode(a.scratch().unwrap().path()), 0o700);
        }
    }

    #[test]
    fn cleaning_removes_what_gone_processes_left_and_nothing_else() {
        let root = tempfile::tempdir().unwrap();
        let ours = WorkDir::create(root.path()).unwrap();
        let alive = WorkDir::create(root.path()).unwrap();
        let gone = WorkDir::create(root.path()).unwrap();
        let gone_id = gone.instance_id().to_string();
        std::fs::write(gone.dir.join("left.so"), b"x").unwrap();
        drop(gone);
        let ours_scratch = ours.scratch().unwrap();
        // Neither lock file nor directory of an instance: not conductor's to remove.
        std::fs::create_dir(root.path().join("no-lock-file")).unwrap();
        std::fs::write(root.path().join("notes.txt"), b"x").unwrap();

        assert_eq!(ours.clean_stale().unwrap(), 1);
        let mut expected = vec![
            ours.instance_id().to_string(),
            format!("{}.lock", ours.instance_id()),
            alive.instance_id().to_string(),
            format!("{}.lock", alive.instance_id()),
            "no-lock-file".to_string(),
            "notes.txt".to_string(),
        ];
        expected.sort();
        assert_eq!(entries(root.path()), expected);
        assert!(!root.path().join(&gone_id).exists());
        assert!(ours_scratch.path().exists());
        assert_eq!(ours.clean_stale().unwrap(), 0);
    }

    #[test]
    fn only_the_form_of_an_instance_id_is_one() {
        let id = "0123456789abcdef0123456789abcdef";
        assert!(is_instance_id(id));
        assert!(is_instance_id(&format!("{:032x}", 0u128)));
        for odd in [
            "",
            ".",
            "..",
            "x",
            &id.to_uppercase(),
            &id[1..],
            &format!("{id}0"),
            &format!("{}g", &id[1..]),
            &format!("{}/", &id[1..]),
        ] {
            assert!(!is_instance_id(odd), "{odd}");
        }
    }

    #[test]
    fn cleaning_leaves_lock_files_not_named_by_an_instance_id_and_what_they_would_name() {
        let id = "0123456789abcdef0123456789abcdef";
        // Each odd lock file, and the directory its name would point at when it has one of its
        // own (`.` and `..` point at the root and its parent).
        let named = |dir: String| (format!("{dir}{LOCK_SUFFIX}"), Some(dir));
        let cases = [
            ("...lock".to_string(), None),
            ("..lock".to_string(), None),
            (".lock".to_string(), None),
            named("x".to_string()),
            named(id.to_uppercase()),
            named(id[1..].to_string()),
            named(format!("{id}0")),
        ];
        for (lock_name, named_dir) in cases {
            let lock_name = lock_name.as_str();
            let parent = tempfile::tempdir().unwrap();
            std::fs::write(parent.path().join("marker"), b"x").unwrap();
            let root = parent.path().join("plugins");
            let ours = WorkDir::create(&root).unwrap();
            std::fs::write(root.join(lock_name), b"").unwrap();
            if let Some(dir) = &named_dir {
                std::fs::create_dir(root.join(dir)).unwrap();
                std::fs::write(root.join(dir).join("kept"), b"x").unwrap();
            }

            assert_eq!(ours.clean_stale().unwrap(), 0, "{lock_name}");
            let mut expected = vec![
                ours.instance_id().to_string(),
                format!("{}.lock", ours.instance_id()),
                lock_name.to_string(),
            ];
            expected.extend(named_dir.clone());
            expected.sort();
            assert_eq!(entries(&root), expected, "{lock_name}");
            assert_eq!(entries(parent.path()), ["marker", "plugins"], "{lock_name}");
            if let Some(dir) = &named_dir {
                assert!(root.join(dir).join("kept").exists(), "{lock_name}");
            }
        }
    }

    #[cfg(unix)]
    fn mode(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[cfg(unix)]
    #[test]
    fn a_root_open_to_others_is_made_private() {
        use std::os::unix::fs::PermissionsExt;
        let parent = tempfile::tempdir().unwrap();
        let root = parent.path().join("plugins");
        std::fs::create_dir(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o777)).unwrap();
        assert_eq!(mode(&root), 0o777);
        WorkDir::create(&root).unwrap();
        assert_eq!(mode(&root), 0o700);
    }

    #[cfg(unix)]
    #[test]
    fn a_root_that_is_a_symbolic_link_is_refused() {
        let parent = tempfile::tempdir().unwrap();
        let real = parent.path().join("real");
        std::fs::create_dir(&real).unwrap();
        let root = parent.path().join("plugins");
        std::os::unix::fs::symlink(&real, &root).unwrap();
        let error = WorkDir::create(&root).unwrap_err();
        assert!(error.to_string().contains(WORK_DIR_ENV), "{error}");
        assert_eq!(entries(&real), Vec::<String>::new());
    }

    #[cfg(unix)]
    #[test]
    fn a_symbolic_link_root_with_trailing_slash_or_dot_is_refused() {
        use std::os::unix::fs::PermissionsExt;
        let parent = tempfile::tempdir().unwrap();
        let real = parent.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o755)).unwrap();
        let link = parent.path().join("plugins");
        std::os::unix::fs::symlink(&real, &link).unwrap();
        for suffix in ["/", "///", "/.", "/./"] {
            let root = PathBuf::from(format!("{}{suffix}", link.display()));
            let error = WorkDir::create(&root).unwrap_err();
            assert!(
                error.to_string().contains(WORK_DIR_ENV),
                "{suffix}: {error}"
            );
        }
        assert_eq!(mode(&real), 0o755);
        assert_eq!(entries(&real), Vec::<String>::new());

        // A real directory given with a trailing slash still works.
        let real_with_slash = PathBuf::from(format!("{}/", real.display()));
        WorkDir::create(&real_with_slash).unwrap();
        assert_eq!(mode(&real), 0o700);
    }

    #[cfg(unix)]
    #[test]
    fn a_root_that_is_a_file_or_a_link_to_one_is_refused_with_the_setting_named() {
        let parent = tempfile::tempdir().unwrap();
        let file = parent.path().join("file");
        std::fs::write(&file, b"x").unwrap();
        let link = parent.path().join("link");
        std::os::unix::fs::symlink(&file, &link).unwrap();
        for root in [&file, &link] {
            let error = WorkDir::create(root).unwrap_err();
            assert!(error.to_string().contains(WORK_DIR_ENV), "{error}");
        }
        assert_eq!(std::fs::read(&file).unwrap(), b"x");
    }
}
