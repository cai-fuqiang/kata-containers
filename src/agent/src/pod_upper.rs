// Copyright (c) 2026 JD.com
// SPDX-License-Identifier: Apache-2.0

//! Ownership of retained container directories on the pod's ext4 upper.

use anyhow::{anyhow, ensure, Context, Result};
use std::{
    collections::HashMap,
    convert::TryFrom,
    fs::{DirBuilder, File},
    io,
    os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt},
    path::{Component, Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::Mutex;

static NEXT_EXPORT_ID: AtomicU64 = AtomicU64::new(1);

pub const KATA_POD_UPPER_DIR: &str = "io.katacontainers.volume.overlayfs.pod_upper_dir";

pub(crate) fn tracked_directory(driver_options: &[String], cid: &str) -> Result<Option<PathBuf>> {
    let Some(dir) = driver_options
        .iter()
        .find_map(|option| option.strip_prefix(&format!("{KATA_POD_UPPER_DIR}=")))
    else {
        return Ok(None);
    };
    ensure!(
        Path::new(cid).components().count() == 1
            && Path::new(cid).components().next()
                == Some(std::path::Component::Normal(cid.as_ref())),
        "container ID must be one path component"
    );
    let base = Path::new(dir);
    ensure!(base.is_absolute(), "pod upper directory must be absolute");
    if base.components().next_back() != Some(Component::Normal(cid.as_ref())) {
        return Err(anyhow!("pod upper directory does not match container"));
    }
    Ok(Some(base.to_path_buf()))
}

fn append_directory<W: io::Write>(
    builder: &mut tar::Builder<W>,
    directory: &Path,
    relative: &str,
    first_links: &mut HashMap<(u64, u64), String>,
) -> Result<()> {
    let mut entries = std::fs::read_dir(directory)?.collect::<io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        for flag in ["user.overlay.redirect", "user.overlay.metacopy"] {
            ensure!(
                xattr::get(entry.path(), flag)?.is_none(),
                "unsupported overlay feature {flag}"
            );
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| anyhow!("non-UTF8 file names are not supported by the OCI archive"))?;
        let relative_path = format!("{relative}{name}");
        let path = entry.path();
        let metadata = std::fs::symlink_metadata(&path)
            .with_context(|| format!("stat container upper entry {}", path.display()))?;
        let mut header = tar::Header::new_ustar();
        header.set_mode(metadata.mode());
        header.set_uid(metadata.uid().into());
        header.set_gid(metadata.gid().into());
        header.set_mtime(metadata.mtime() as u64);
        let attributes = xattr::list(&path)
            .with_context(|| format!("list xattrs on {}", path.display()))?
            .map(|name| {
                let name = name
                    .into_string()
                    .map_err(|_| anyhow!("non-UTF8 xattr name"))?;
                let value = xattr::get(&path, &name)?
                    .ok_or_else(|| anyhow!("xattr {name} disappeared during export"))?;
                Ok((format!("SCHILY.xattr.{name}"), value))
            })
            .collect::<Result<Vec<_>>>()?;
        builder.append_pax_extensions(
            attributes
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_slice())),
        )?;
        if metadata.file_type().is_symlink() {
            header.set_entry_type(tar::EntryType::Symlink);
            header.set_size(0);
            header.set_link_name(
                std::fs::read_link(&path)
                    .with_context(|| format!("read symlink {}", path.display()))?,
            )?;
            builder.append_data(&mut header, &relative_path, io::empty())?;
        } else if metadata.is_dir() {
            header.set_entry_type(tar::EntryType::Directory);
            header.set_size(0);
            let directory_path = format!("{relative_path}/");
            builder.append_data(&mut header, &directory_path, io::empty())?;
            append_directory(builder, &path, &directory_path, first_links)?;
        } else if metadata.file_type().is_char_device() {
            ensure!(metadata.rdev() == 0, "unsupported overlay character device");
            header.set_entry_type(tar::EntryType::Char);
            header.set_device_major(0)?;
            header.set_device_minor(0)?;
            header.set_size(0);
            builder.append_data(&mut header, &relative_path, io::empty())?;
        } else if metadata.is_file() {
            header.set_size(metadata.size());
            if metadata.nlink() > 1 {
                let key = (metadata.dev(), metadata.ino());
                if let Some(first) = first_links.get(&key) {
                    header.set_size(0);
                    header.set_entry_type(tar::EntryType::Link);
                    header.set_link_name(first)?;
                    builder.append_data(&mut header, &relative_path, io::empty())?;
                    continue;
                }
                first_links.insert(key, relative_path.clone());
            }
            builder.append_data(&mut header, &relative_path, File::open(&path)?)?;
        } else if metadata.file_type().is_fifo() {
            header.set_entry_type(tar::EntryType::Fifo);
            header.set_size(0);
            builder.append_data(&mut header, &relative_path, io::empty())?;
        } else {
            return Err(anyhow!("unsupported file type in container upper"));
        }
    }
    Ok(())
}

fn write_archive<W: io::Write>(writer: &mut W, directory: &Path) -> Result<()> {
    let mut builder = tar::Builder::new(writer);
    append_directory(&mut builder, directory, "", &mut HashMap::new())?;
    builder.finish().context("finish container upper archive")?;
    Ok(())
}

pub(crate) fn archive(directory: &Path, destination: &Path) -> Result<()> {
    let result = (|| -> Result<()> {
        let mut file = File::create_new(destination).context("create container upper archive")?;
        write_archive(&mut file, directory)?;
        file.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(destination);
    }
    result
}

fn retained_directory(sandbox: &crate::sandbox::Sandbox, cid: &str) -> Result<Option<PathBuf>> {
    let Some(directory) = sandbox.container_upper_dirs.get(cid).map(PathBuf::from) else {
        return Ok(None);
    };
    ensure!(
        directory
            .parent()
            .and_then(Path::file_name)
            .is_some_and(|d| d == "containers"),
        "unexpected retained upper directory"
    );
    let metadata = std::fs::symlink_metadata(&directory)?;
    ensure!(metadata.is_dir(), "upper directory must not be a symlink");
    Ok(Some(directory))
}

async fn scoped_export_dir(
    sandbox: &Arc<Mutex<crate::sandbox::Sandbox>>,
    cid: &str,
) -> Result<PathBuf> {
    ensure!(
        tracked_directory(&[format!("{KATA_POD_UPPER_DIR}=/containers/{cid}")], cid)?.is_some()
    );
    let dir = sandbox.lock().await.upper_export_root.join(cid);
    Ok(dir)
}

async fn create_export(
    sandbox: &Arc<Mutex<crate::sandbox::Sandbox>>,
    cid: &str,
) -> Result<(String, PathBuf)> {
    let directory = {
        let sandbox = sandbox.lock().await;
        retained_directory(&sandbox, cid)?
            .ok_or_else(|| anyhow!("container is not using the pod upper"))?
    };
    let cache_root = scoped_export_dir(sandbox, cid).await?;
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&cache_root)?;
    let id = format!(
        "{}-{}",
        std::process::id(),
        NEXT_EXPORT_ID.fetch_add(1, Ordering::Relaxed)
    );
    let session = cache_root.join(&id);
    DirBuilder::new().mode(0o700).create(&session)?;
    let archive_result = tokio::task::spawn_blocking({
        let source = directory.join("fs");
        let session = session.clone();
        move || archive(&source, &session.join("upper.tar"))
    })
    .await?;
    if let Err(error) = archive_result {
        let _ = std::fs::remove_dir_all(&session);
        return Err(error);
    }
    sandbox
        .lock()
        .await
        .upper_exports
        .insert(id.clone(), session.clone());
    Ok((id, session))
}

pub(crate) async fn operation_lock(
    sandbox: &Arc<Mutex<crate::sandbox::Sandbox>>,
    cid: &str,
) -> Arc<Mutex<()>> {
    sandbox
        .lock()
        .await
        .upper_operations
        .entry(cid.to_string())
        .or_default()
        .clone()
}

async fn export_session_for_container(
    sandbox: &Arc<Mutex<crate::sandbox::Sandbox>>,
    cid: &str,
    export_id: &str,
) -> Result<Option<PathBuf>> {
    let cache_root = scoped_export_dir(sandbox, cid).await?;
    let Some(session) = sandbox.lock().await.upper_exports.get(export_id).cloned() else {
        return Ok(None);
    };
    ensure!(
        session.parent() == Some(cache_root.as_path()),
        "export session does not belong to this container"
    );
    Ok(Some(session))
}

pub(crate) async fn read_export(
    sandbox: &Arc<Mutex<crate::sandbox::Sandbox>>,
    cid: &str,
    offset: u64,
    max_size: u32,
    export_id: &str,
) -> Result<(Vec<u8>, u64, String)> {
    ensure!(
        (1..=1024 * 1024).contains(&max_size),
        "read size is not supported"
    );
    ensure!(
        export_id.len() <= 128
            && export_id
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '-'),
        "invalid export ID"
    );
    let operation = operation_lock(sandbox, cid).await;
    let _guard = operation.lock().await;
    let (export_id, session) = if export_id.is_empty() {
        ensure!(offset == 0, "a new export must start at offset zero");
        create_export(sandbox, cid).await?
    } else {
        let session = export_session_for_container(sandbox, cid, export_id)
            .await?
            .ok_or_else(|| anyhow!("there is no completed export for this offset"))?;
        (export_id.to_owned(), session)
    };
    let path = session.join("upper.tar");
    use std::os::unix::fs::FileExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)?;
    let size = file.metadata()?.len();
    ensure!(size > 0, "empty export is invalid");
    ensure!(offset < size, "export offset is outside the archive");
    let mut data = vec![0; usize::try_from(max_size)?.min((size - offset) as usize)];
    let count = file.read_at(&mut data, offset)?;
    data.truncate(count);
    ensure!(
        offset + count as u64 <= size,
        "export changed while it was being read"
    );
    if offset + count as u64 == size {
        drop(_guard);
        discard_export_session(sandbox, cid, &export_id).await?;
    }
    Ok((data, size, export_id))
}

pub(crate) async fn discard_export_session(
    sandbox: &Arc<Mutex<crate::sandbox::Sandbox>>,
    cid: &str,
    export_id: &str,
) -> Result<()> {
    ensure!(!export_id.is_empty(), "export ID is required");
    let operation = operation_lock(sandbox, cid).await;
    let _guard = operation.lock().await;
    let Some(session) = export_session_for_container(sandbox, cid, export_id).await? else {
        return Ok(());
    };
    match std::fs::remove_dir_all(&session) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).context("remove pod upper export session"),
    }
    sandbox.lock().await.upper_exports.remove(export_id);
    Ok(())
}

async fn cleanup_export_cache(
    sandbox: &Arc<Mutex<crate::sandbox::Sandbox>>,
    cid: &str,
) -> Result<()> {
    let cache_root = scoped_export_dir(sandbox, cid).await?;
    match std::fs::remove_dir_all(&cache_root) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).context("remove pod upper export cache"),
    }
    sandbox
        .lock()
        .await
        .upper_exports
        .retain(|_, path| !path.starts_with(&cache_root));
    Ok(())
}

pub(crate) async fn remove(sandbox: &Arc<Mutex<crate::sandbox::Sandbox>>, cid: &str) -> Result<()> {
    let operation = operation_lock(sandbox, cid).await;
    let guard = operation.lock().await;
    {
        let sandbox = sandbox.lock().await;
        ensure!(
            !sandbox.containers.contains_key(cid),
            "container is still registered"
        );
        ensure!(
            !sandbox.container_mounts.contains_key(cid),
            "container storage is still mounted"
        );
    }
    let directory = {
        let sandbox = sandbox.lock().await;
        retained_directory(&sandbox, cid)
    };
    let directory = match directory {
        Ok(directory) => directory,
        Err(error) => {
            cleanup_export_cache(sandbox, cid).await?;
            if error
                .downcast_ref::<io::Error>()
                .is_none_or(|error| error.kind() != io::ErrorKind::NotFound)
            {
                return Err(error);
            }
            None
        }
    };
    if let Some(directory) = directory {
        std::fs::remove_dir_all(&directory).context("remove container pod upper")?;
    }
    cleanup_export_cache(sandbox, cid).await?;
    sandbox.lock().await.container_upper_dirs.remove(cid);
    drop(guard);
    sandbox.lock().await.upper_operations.remove(cid);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_the_matching_container_directory() {
        let options = vec![format!("{KATA_POD_UPPER_DIR}=/pod/containers/a")];
        assert!(tracked_directory(&options, "a").unwrap().is_some());
        assert!(tracked_directory(&options, "b").is_err());
        assert!(tracked_directory(&[], "a").unwrap().is_none());
        assert!(tracked_directory(&options, "../a").is_err());
    }

    #[test]
    fn ignores_unrelated_overlay_upper_directories() {
        let mount_options = vec!["upperdir=/tmp/test/upper".into()];
        assert_eq!(tracked_directory(&mount_options, "cid").unwrap(), None);
    }

    #[tokio::test]
    async fn concurrent_duplicate_removals_are_idempotent() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("containers/cid");
        std::fs::create_dir_all(path.join("fs")).unwrap();
        let sandbox = Arc::new(Mutex::new(
            crate::sandbox::Sandbox::new(&slog::Logger::root(slog::Discard, slog::o!())).unwrap(),
        ));
        sandbox.lock().await.upper_export_root = temp.path().join("exports");
        sandbox
            .lock()
            .await
            .container_upper_dirs
            .insert("cid".into(), path.display().to_string());
        let operation = sandbox
            .lock()
            .await
            .upper_operations
            .entry("cid".into())
            .or_default()
            .clone();
        let held = operation.lock_owned().await;
        let requests = (0..2)
            .map(|_| {
                let sandbox = Arc::clone(&sandbox);
                tokio::spawn(async move { remove(&sandbox, "cid").await })
            })
            .collect::<Vec<_>>();
        tokio::task::yield_now().await;
        drop(held);
        for request in requests {
            tokio::time::timeout(std::time::Duration::from_secs(1), request)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
        assert!(!path.exists());
        assert!(!sandbox.lock().await.upper_operations.contains_key("cid"));
    }

    #[test]
    fn archives_file_attributes_symlinks_and_hard_links() {
        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("file"), b"contents").unwrap();
        std::os::unix::fs::symlink("file", source.join("link")).unwrap();
        std::fs::hard_link(source.join("file"), source.join("other")).unwrap();
        std::os::unix::fs::symlink("/absolute/missing", source.join("broken")).unwrap();
        let destination = temp.path().join("upper.tar");
        archive(&source, &destination).unwrap();
        assert!(destination.metadata().unwrap().len() > 0);
        let mut entries = Vec::new();
        for entry in tar::Archive::new(File::open(destination).unwrap())
            .entries()
            .unwrap()
        {
            let entry = entry.unwrap();
            entries.push((
                entry.path().unwrap().into_owned(),
                entry.header().entry_type(),
            ));
        }
        assert!(entries
            .iter()
            .any(|(path, ty)| path.as_os_str() == "file" && ty.is_file()));
        assert!(entries
            .iter()
            .any(|(path, ty)| path.as_os_str() == "link" && ty.is_symlink()));
        assert!(entries
            .iter()
            .any(|(path, ty)| path.as_os_str() == "other" && ty.is_hard_link()));
        assert!(entries
            .iter()
            .any(|(path, ty)| path.as_os_str() == "broken" && ty.is_symlink()));
    }

    #[tokio::test]
    async fn exports_only_fs_and_deletes_the_retained_directory() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("containers/cid");
        std::fs::create_dir_all(path.join("fs")).unwrap();
        std::fs::create_dir_all(path.join("work")).unwrap();
        std::fs::write(path.join("fs/visible"), b"visible").unwrap();
        std::fs::write(path.join("work/internal"), b"internal").unwrap();
        let sandbox = Arc::new(Mutex::new(
            crate::sandbox::Sandbox::new(&slog::Logger::root(slog::Discard, slog::o!())).unwrap(),
        ));
        sandbox.lock().await.upper_export_root = temp.path().join("exports");
        sandbox
            .lock()
            .await
            .container_upper_dirs
            .insert("cid".into(), path.display().to_string());
        let (archive, size, export_id) = read_export(&sandbox, "cid", 0, 1024 * 1024, "")
            .await
            .unwrap();
        let read = std::io::Cursor::new(archive.clone());
        let entries = tar::Archive::new(read)
            .entries()
            .unwrap()
            .map(|entry| entry.unwrap().path().unwrap().into_owned())
            .collect::<Vec<_>>();
        assert!(entries.iter().any(|path| path.as_os_str() == "visible"));
        assert!(!entries
            .iter()
            .any(|path| path.to_string_lossy().contains("work")));
        assert_eq!(archive.len() as u64, size);
        assert!(!export_id.is_empty());
        remove(&sandbox, "cid").await.unwrap();
        assert!(!path.exists());
        remove(&sandbox, "cid").await.unwrap();
        assert!(!path.exists());
    }

    #[test]
    fn rejects_a_non_utf8_filename_without_leaving_an_archive() {
        use std::os::unix::ffi::OsStrExt;

        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join(std::ffi::OsStr::from_bytes(&[0xff])), b"data").unwrap();
        let archive_path = temp.path().join("upper.tar");
        assert!(archive(&source, &archive_path).is_err());
        assert!(!archive_path.exists());
    }

    #[tokio::test]
    async fn waited_deletion_rechecks_container_before_removal() {
        use std::future::Future;
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("containers/cid");
        std::fs::create_dir_all(path.join("fs")).unwrap();
        let sandbox = Arc::new(Mutex::new(
            crate::sandbox::Sandbox::new(&slog::Logger::root(slog::Discard, slog::o!())).unwrap(),
        ));
        sandbox.lock().await.upper_export_root = temp.path().join("exports");
        sandbox
            .lock()
            .await
            .container_upper_dirs
            .insert("cid".into(), path.display().to_string());
        let operation = sandbox
            .lock()
            .await
            .upper_operations
            .entry("cid".into())
            .or_default()
            .clone();
        let held = operation.clone().lock_owned().await;
        let mut removal = Box::pin(remove(&sandbox, "cid"));
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        for _ in 0..8 {
            assert!(removal.as_mut().poll(&mut context).is_pending());
        }

        sandbox
            .lock()
            .await
            .container_mounts
            .insert("cid".into(), vec!["mounted".into()]);
        drop(held);
        assert!(removal.await.is_err());
    }

    #[tokio::test]
    async fn concurrent_exports_have_independent_completion() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("containers/cid");
        std::fs::create_dir_all(path.join("fs/subdir")).unwrap();
        let payload: Vec<u8> = (0..2_000_000).map(|value| (value % 251) as u8).collect();
        std::fs::write(path.join("fs/subdir/payload"), &payload).unwrap();
        let sandbox = Arc::new(Mutex::new(
            crate::sandbox::Sandbox::new(&slog::Logger::root(slog::Discard, slog::o!())).unwrap(),
        ));
        sandbox.lock().await.upper_export_root = temp.path().join("exports");
        sandbox
            .lock()
            .await
            .container_upper_dirs
            .insert("cid".into(), path.display().to_string());
        let (first_a, size, session_a) = read_export(&sandbox, "cid", 0, 32 * 1024, "")
            .await
            .unwrap();
        let (first_b, other_size, session_b) = read_export(&sandbox, "cid", 0, 32 * 1024, "")
            .await
            .unwrap();
        assert_eq!(size, other_size);
        assert_eq!(first_a, first_b);
        assert_ne!(session_a, session_b);

        async fn finish(
            sandbox: Arc<Mutex<crate::sandbox::Sandbox>>,
            mut data: Vec<u8>,
            size: u64,
            export_id: &str,
        ) -> Result<Vec<u8>> {
            let mut offset = data.len() as u64;
            while offset < size {
                let (chunk, next_size, next_id) =
                    read_export(&sandbox, "cid", offset, 32 * 1024, export_id).await?;
                assert_eq!(next_id, export_id);
                assert_eq!(size, next_size);
                offset += chunk.len() as u64;
                data.extend(chunk);
            }
            assert_eq!(offset, size);
            Ok(data)
        }

        let (a, b) = tokio::join!(
            finish(sandbox.clone(), first_a, size, &session_a),
            finish(sandbox.clone(), first_b, size, &session_b)
        );
        assert!(a.is_ok(), "first export failed: {:?}", a);
        assert!(b.is_ok(), "second export failed: {:?}", b);
        assert_eq!(a.unwrap(), b.unwrap());
    }

    #[tokio::test]
    async fn removal_retries_after_fs_was_already_deleted() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("containers/cid");
        std::fs::create_dir_all(path.join("work")).unwrap();
        std::fs::write(path.join("work/retained"), b"data").unwrap();
        let sandbox = Arc::new(Mutex::new(
            crate::sandbox::Sandbox::new(&slog::Logger::root(slog::Discard, slog::o!())).unwrap(),
        ));
        sandbox.lock().await.upper_export_root = temp.path().join("exports");
        sandbox
            .lock()
            .await
            .container_upper_dirs
            .insert("cid".into(), path.display().to_string());
        remove(&sandbox, "cid").await.unwrap();
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn removal_cleans_cache_when_the_source_is_already_missing() {
        let temp = tempfile::tempdir().unwrap();
        let cache = temp.path().join("exports/cid/export-id");
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::write(cache.join("upper.tar"), b"temporary export").unwrap();
        let path = temp.path().join("containers/cid");
        let sandbox = Arc::new(Mutex::new(
            crate::sandbox::Sandbox::new(&slog::Logger::root(slog::Discard, slog::o!())).unwrap(),
        ));
        sandbox.lock().await.upper_export_root = temp.path().join("exports");
        sandbox
            .lock()
            .await
            .upper_exports
            .insert("export-id".into(), cache.clone());
        remove(&sandbox, "cid").await.unwrap();
        assert!(!cache.exists());
        assert!(!path.exists());
    }

    #[test]
    fn archive_reports_a_failed_final_tar_block() {
        struct ShortWriter {
            bytes: Vec<u8>,
            remaining: usize,
        }

        impl io::Write for ShortWriter {
            fn write(&mut self, data: &[u8]) -> io::Result<usize> {
                let count = self.remaining.min(data.len());
                self.bytes.extend_from_slice(&data[..count]);
                self.remaining -= count;
                if count == 0 {
                    return Err(io::Error::other("injected archive write failure"));
                }
                Ok(count)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        std::fs::write(source.join("file"), b"data").unwrap();
        let destination = temp.path().join("upper.tar");
        archive(&source, &destination).unwrap();
        let complete_length = destination.metadata().unwrap().len() as usize;
        let mut writer = ShortWriter {
            bytes: Vec::new(),
            remaining: complete_length - 1,
        };
        let error = write_archive(&mut writer, &source).unwrap_err();
        assert!(error.to_string().contains("finish container upper archive"));
        assert_eq!(writer.bytes.len(), complete_length - 1);
        assert_eq!(
            destination.metadata().unwrap().len() as usize,
            complete_length
        );
    }

    #[test]
    fn archive_preserves_fifos_and_finished_end_markers() {
        use nix::sys::stat::Mode;
        use nix::unistd::mkfifo;

        let temp = tempfile::tempdir().unwrap();
        let source = temp.path().join("source");
        std::fs::create_dir(&source).unwrap();
        mkfifo(&source.join("pipe"), Mode::S_IRUSR | Mode::S_IWUSR).unwrap();
        let destination = temp.path().join("upper.tar");
        archive(&source, &destination).unwrap();
        let archive_bytes = std::fs::read(&destination).unwrap();
        assert!(archive_bytes.len() >= 1024);
        assert_eq!(&archive_bytes[archive_bytes.len() - 1024..], &[0; 1024]);
        let mut archive = tar::Archive::new(archive_bytes.as_slice());
        let fifo = archive
            .entries()
            .unwrap()
            .map(|entry| entry.unwrap())
            .find(|entry| entry.path().unwrap() == Path::new("pipe"))
            .unwrap();
        assert_eq!(fifo.header().entry_type(), tar::EntryType::Fifo);
    }

    #[tokio::test]
    async fn export_session_can_only_be_read_by_its_container() {
        let temp = tempfile::tempdir().unwrap();
        let first = temp.path().join("containers/cid");
        let other = temp.path().join("containers/other");
        std::fs::create_dir_all(first.join("fs")).unwrap();
        std::fs::create_dir_all(other.join("fs")).unwrap();
        std::fs::write(first.join("fs/file"), b"container data").unwrap();
        let sandbox = Arc::new(Mutex::new(
            crate::sandbox::Sandbox::new(&slog::Logger::root(slog::Discard, slog::o!())).unwrap(),
        ));
        {
            let mut sandbox = sandbox.lock().await;
            sandbox.upper_export_root = temp.path().join("exports");
            sandbox
                .container_upper_dirs
                .insert("cid".into(), first.display().to_string());
            sandbox
                .container_upper_dirs
                .insert("other".into(), other.display().to_string());
        }
        let (_, _, export_id) = read_export(&sandbox, "cid", 0, 1, "").await.unwrap();
        let result = read_export(&sandbox, "other", 0, 1, &export_id).await;
        assert!(result.is_err());
        assert!(first.exists());
        discard_export_session(&sandbox, "cid", &export_id)
            .await
            .unwrap();
        discard_export_session(&sandbox, "cid", &export_id)
            .await
            .unwrap();
        assert!(first.exists());
        assert!(sandbox.lock().await.upper_exports.is_empty());
        remove(&sandbox, "cid").await.unwrap();
        assert!(!first.exists());
        assert!(other.exists());
    }
}
