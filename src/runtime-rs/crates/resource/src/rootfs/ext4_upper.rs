// Copyright (c) 2026 JD.com
// SPDX-License-Identifier: Apache-2.0

use anyhow::{ensure, Context, Result};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Component, Path, PathBuf};

/// How the independent writable image was created.
#[derive(Debug, PartialEq, Eq)]
pub enum UpperCloneMode {
    Reflink,
    Copy,
}

/// An explicitly owned upper file. Dropping this handle never unlinks a file
/// that might still be attached to a VMM; the caller must establish detachment.
#[derive(Debug)]
pub struct Ext4Upper {
    path: PathBuf,
    mode: UpperCloneMode,
    device: u64,
    inode: u64,
}

impl Ext4Upper {
    pub(crate) fn create(
        template: &Path,
        root: &Path,
        sid: &str,
        cid: &str,
        allow_copy: bool,
    ) -> Result<Self> {
        validate_id(sid)?;
        validate_id(cid)?;
        ensure!(
            template.is_absolute() && root.is_absolute(),
            "upper paths must be absolute"
        );
        let mut source = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(template)
            .context("open ext4 upper template")?;
        let metadata = source.metadata()?;
        ensure!(metadata.is_file(), "upper template must be a regular file");
        let mut magic = [0; 2];
        source
            .read_exact_at(&mut magic, 1080)
            .context("read ext4 superblock magic")?;
        ensure!(
            magic == [0x53, 0xef],
            "upper template has no ext4 superblock"
        );
        let root_metadata = fs::symlink_metadata(root)?;
        ensure!(
            root_metadata.is_dir(),
            "upper root must be a directory, not a symlink"
        );
        ensure!(
            allow_copy || root_metadata.dev() == metadata.dev(),
            "strict reflink requires template and upper directory on the same host filesystem"
        );
        let sandbox = root.join(sid);
        match DirBuilder::new().mode(0o700).create(&sandbox) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                ensure!(
                    fs::symlink_metadata(&sandbox)?.is_dir(),
                    "upper sandbox is not a directory"
                );
            }
            Err(e) => return Err(e).context("create upper sandbox directory"),
        }
        let container = sandbox.join(cid);
        // Reserve the entire instance directory. Never reuse or overwrite it.
        DirBuilder::new()
            .mode(0o700)
            .create(&container)
            .context("reserve upper instance directory")?;
        let path = container.join("upper.ext4");
        let result = (|| -> Result<Self> {
            let mut destination = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&path)?;
            nix::ioctl_write_int!(ficlone, 0x94, 9);
            // Both file descriptors remain open throughout the ioctl.
            let mode = match unsafe { ficlone(destination.as_raw_fd(), source.as_raw_fd() as _) } {
                Ok(_) => UpperCloneMode::Reflink,
                Err(e)
                    if allow_copy
                        && matches!(
                            e,
                            nix::errno::Errno::EOPNOTSUPP
                                | nix::errno::Errno::EXDEV
                                | nix::errno::Errno::ENOTTY
                                | nix::errno::Errno::EINVAL
                        ) =>
                {
                    let mut buffer = [0_u8; 1024 * 1024];
                    loop {
                        let count = io::Read::read(&mut source, &mut buffer)
                            .context("read ext4 upper template")?;
                        if count == 0 {
                            break;
                        }
                        io::Write::write_all(&mut destination, &buffer[..count])
                            .context("write ext4 upper template")?;
                    }
                    UpperCloneMode::Copy
                }
                Err(e) => {
                    return Err(e)
                        .context("reflink ext4 upper template (copy fallback disabled or unsafe)")
                }
            };
            destination.sync_all()?;
            let metadata = destination.metadata()?;
            info!(sl!(), "created ext4 upper"; "path" => path.display().to_string(), "mode" => format!("{mode:?}"));
            Ok(Self {
                path: path.clone(),
                mode,
                device: metadata.dev(),
                inode: metadata.ino(),
            })
        })();
        if let Err(error) = result {
            // Only this invocation can have created a file in the reserved directory.
            remove_if_present(&path, false).context(format!(
                "upper creation failed: {error:#}; remove partial file"
            ))?;
            remove_if_present(&container, true).context(format!(
                "upper creation failed: {error:#}; remove partial directory"
            ))?;
            return Err(error);
        }
        result
    }

    pub fn create_for_sandbox(
        template: &Path,
        root: &Path,
        sid: &str,
        allow_copy: bool,
    ) -> Result<Self> {
        // The ownership marker remains stable while containers change.
        Self::create(template, root, sid, "ext4-upper", allow_copy)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
    /// Call only after device removal has completed or the owning VMM has exited.
    pub fn cleanup(&self) -> Result<()> {
        debug!(sl!(), "cleaning ext4 upper"; "path" => self.path.display().to_string(), "mode" => format!("{:?}", self.mode));
        match fs::symlink_metadata(&self.path) {
            Ok(metadata) => {
                ensure!(
                    metadata.is_file()
                        && metadata.dev() == self.device
                        && metadata.ino() == self.inode,
                    "refuse to remove a replaced upper file"
                );
                fs::remove_file(&self.path).context("remove ext4 upper")?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).context("stat ext4 upper before cleanup"),
        }
        remove_if_present(self.path.parent().context("upper parent")?, true)
    }

    /// Clean up an upper created with `create_for_sandbox`, including its
    /// now-empty sandbox ownership directory. This deliberately uses
    /// `remove_dir` rather than recursive removal so unexpected residue is
    /// preserved and reported to the caller.
    pub(crate) fn cleanup_for_sandbox(&self) -> Result<()> {
        self.cleanup()?;
        let instance = self.path.parent().context("upper instance directory")?;
        let sandbox = instance.parent().context("upper sandbox directory")?;
        remove_if_present(sandbox, true).context("remove empty upper sandbox directory")
    }
}

fn remove_if_present(path: &Path, directory: bool) -> Result<()> {
    let result = if directory {
        fs::remove_dir(path)
    } else {
        fs::remove_file(path)
    };
    match result {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e).with_context(|| format!("remove {}", path.display())),
    }
}

pub(crate) fn validate_id(id: &str) -> Result<()> {
    ensure!(
        !id.is_empty()
            && !id.contains('/')
            && !id.contains('\0')
            && matches!(
                Path::new(id).components().next(),
                Some(Component::Normal(_))
            ),
        "sandbox/container ID must be one normal path component"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::{fs::symlink, fs::PermissionsExt};

    fn template(root: &Path) -> PathBuf {
        let path = root.join("template.ext4");
        let mut bytes = vec![0; 4096];
        bytes[1080..1082].copy_from_slice(&[0x53, 0xef]);
        fs::write(&path, bytes).unwrap();
        path
    }

    #[test]
    fn test_ext4_upper_copy_is_explicit_and_isolated() {
        let root = tempfile::tempdir_in("/dev/shm").unwrap();
        let src = template(root.path());
        let first = Ext4Upper::create(&src, root.path(), "sandbox", "one", true).unwrap();
        let second = Ext4Upper::create(&src, root.path(), "sandbox", "two", true).unwrap();
        assert_eq!(&first.mode, &UpperCloneMode::Copy);
        assert_eq!(
            fs::metadata(first.path()).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(fs::read(first.path()).unwrap(), fs::read(&src).unwrap());
        fs::write(first.path(), b"changed").unwrap();
        assert_eq!(fs::read(second.path()).unwrap(), fs::read(&src).unwrap());
        assert!(Ext4Upper::create(&src, root.path(), "sandbox", "one", true).is_err());
        first.cleanup().unwrap();
        first.cleanup().unwrap();
        assert!(second.path().exists());
        assert!(src.exists());
        second.cleanup().unwrap();
    }

    #[test]
    fn test_ext4_upper_strict_failure_leaves_no_instance() {
        let root = tempfile::tempdir_in("/dev/shm").unwrap();
        let src = template(root.path());
        assert!(Ext4Upper::create(&src, root.path(), "sandbox", "one", false).is_err());
        assert!(!root.path().join("sandbox/one").exists());
        // A failed strict attempt must not poison a later explicit copy attempt.
        let upper = Ext4Upper::create(&src, root.path(), "sandbox", "one", true).unwrap();
        upper.cleanup().unwrap();
    }

    #[test]
    fn test_ext4_upper_sandbox_cleanup_removes_empty_owner_directory() {
        let root = tempfile::tempdir_in("/dev/shm").unwrap();
        let src = template(root.path());
        let upper = Ext4Upper::create_for_sandbox(&src, root.path(), "sandbox", true).unwrap();

        upper.cleanup_for_sandbox().unwrap();

        assert!(!root.path().join("sandbox").exists());
        assert!(src.exists());
    }

    #[test]
    fn test_ext4_upper_sandbox_cleanup_preserves_unexpected_residue() {
        let root = tempfile::tempdir_in("/dev/shm").unwrap();
        let src = template(root.path());
        let upper = Ext4Upper::create_for_sandbox(&src, root.path(), "sandbox", true).unwrap();
        let residue = root.path().join("sandbox/unexpected");
        fs::write(&residue, b"preserve").unwrap();

        assert!(upper.cleanup_for_sandbox().is_err());

        assert_eq!(fs::read(&residue).unwrap(), b"preserve");
        assert!(!upper.path().exists());
    }

    #[test]
    fn test_ext4_upper_rejects_paths_and_invalid_template() {
        let root = tempfile::tempdir().unwrap();
        let src = template(root.path());
        for id in ["", ".", "..", "a/b", "/absolute"] {
            assert!(Ext4Upper::create(&src, root.path(), id, "c", true).is_err());
            assert!(Ext4Upper::create(&src, root.path(), "s", id, true).is_err());
        }
        symlink(root.path(), root.path().join("linked")).unwrap();
        assert!(Ext4Upper::create(&src, root.path(), "linked", "c", true).is_err());
        fs::write(&src, b"not ext4").unwrap();
        assert!(Ext4Upper::create(&src, root.path(), "s", "c", true).is_err());
    }

    #[test]
    #[ignore = "requires KATA_UPPER_TEST_ROOT on a reflink filesystem and a real ext4 template"]
    fn test_ext4_upper_real_reflink() {
        let root = PathBuf::from(std::env::var("KATA_UPPER_TEST_ROOT").unwrap());
        let src = PathBuf::from(std::env::var("KATA_UPPER_TEST_TEMPLATE").unwrap());
        let instances = tempfile::tempdir_in(root).unwrap();
        let upper = Ext4Upper::create(&src, instances.path(), "s", "c", false).unwrap();
        assert_eq!(&upper.mode, &UpperCloneMode::Reflink);
        assert_eq!(fs::read(&src).unwrap(), fs::read(upper.path()).unwrap());
        upper.cleanup().unwrap();
    }
}
