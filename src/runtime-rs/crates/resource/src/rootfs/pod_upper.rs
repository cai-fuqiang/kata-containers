// Copyright (c) 2026 JD.com
// SPDX-License-Identifier: Apache-2.0

//! One reflink clone and one block device per sandbox instance.

use super::{
    ext4_upper::{validate_id, Ext4Upper},
    nydus_rootfs, Rootfs, TYPE_OVERLAY_FS,
};
use crate::block_device::agent_storage_source_from_block_config;
use crate::share_fs::{do_get_guest_path, do_get_host_path};
use agent::Storage;
use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use hypervisor::device::device_manager::DeviceManager;
use hypervisor::device::{DeviceConfig, DeviceType};
use hypervisor::{BlockConfigModern, BlockDeviceAio, BlockDeviceModern};
use kata_types::config::hypervisor::{BlockDeviceInfo, Hypervisor};
use kata_types::mount::{Mount, NydusExtraOptions, KATA_VOLUME_OVERLAYFS_CREATE_DIR};
use nix::sys::stat;
use std::{os::unix::fs::MetadataExt, path::Path, sync::Arc};
use tokio::sync::{Mutex, RwLock};

pub(crate) async fn prepare_pod_upper(
    device_manager: &Arc<RwLock<DeviceManager>>,
    sid: &str,
    config: &Hypervisor,
) -> Result<Arc<PodUpper>> {
    let backend = Arc::new(OwnedDeviceBackend {
        device_manager: Arc::clone(device_manager),
    });
    PodUpper::new(sid, config, backend).await
}

#[async_trait]
pub(crate) trait UpperDeviceBackend: Send + Sync {
    async fn block_device_info(&self) -> BlockDeviceInfo;
    async fn attach(&self, config: BlockConfigModern) -> Result<BlockDeviceModern>;
    async fn detach(&self, id: &str) -> Result<()>;
}

struct OwnedDeviceBackend {
    device_manager: Arc<RwLock<DeviceManager>>,
}

#[async_trait]
impl UpperDeviceBackend for OwnedDeviceBackend {
    async fn block_device_info(&self) -> BlockDeviceInfo {
        hypervisor::device::device_manager::get_block_device_info(&self.device_manager).await
    }

    async fn attach(&self, config: BlockConfigModern) -> Result<BlockDeviceModern> {
        match hypervisor::device::device_manager::do_handle_device(
            &self.device_manager,
            &DeviceConfig::BlockCfgModern(config),
        )
        .await?
        {
            DeviceType::BlockModern(device) => Ok(device.lock().await.clone()),
            _other => Err(anyhow!("unexpected non-block device returned for upper")),
        }
    }

    async fn detach(&self, id: &str) -> Result<()> {
        self.device_manager
            .write()
            .await
            .try_remove_device(id)
            .await
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AttachmentState {
    NotAttempted,
    Unknown,
    Attached,
    Detached,
}

struct UpperDeviceState {
    id: String,
    source: String,
    driver: String,
    attachment: AttachmentState,
}

/// A business container's overlay rootfs: the lower is the built-in Dragonball
/// Nydus RAFS mount and upper/work live under the Pod-shared ext4 device.
pub struct ContainerUpperRootfs {
    cid: String,
    lowerdir: String,
    upper: Arc<PodUpper>,
    mount_point: String,
}

#[async_trait]
impl Rootfs for ContainerUpperRootfs {
    async fn get_guest_rootfs_path(&self) -> Result<String> {
        Ok(self.mount_point.clone())
    }

    async fn get_rootfs_mount(&self) -> Result<Vec<oci_spec::runtime::Mount>> {
        Ok(vec![])
    }

    async fn get_storage(&self) -> Option<Vec<Storage>> {
        let base = format!("{}/containers/{}", self.upper.mount_point, self.cid);
        Some(vec![Storage {
            driver: "overlayfs".into(),
            source: TYPE_OVERLAY_FS.into(),
            fs_type: TYPE_OVERLAY_FS.into(),
            mount_point: self.mount_point.clone(),
            driver_options: vec![
                format!("{KATA_VOLUME_OVERLAYFS_CREATE_DIR}={base}/fs"),
                format!("{KATA_VOLUME_OVERLAYFS_CREATE_DIR}={base}/work"),
                format!("io.katacontainers.volume.overlayfs.pod_upper_dir={base}"),
            ],
            options: vec![
                format!("lowerdir={}", self.lowerdir),
                format!("workdir={base}/work"),
                format!("upperdir={base}/fs"),
                "index=off".into(),
            ],
            ..Default::default()
        }])
    }

    async fn cleanup(&self, _device_manager: &RwLock<DeviceManager>) -> Result<()> {
        // The built-in Nydus RAFS lower is owned by the VMM's inline virtio-fs
        // device and the ext4 upper is owned by PodUpper; there are no
        // per-container host shares to unmount here.
        Ok(())
    }

    async fn cleanup_on_sandbox(&self) -> Result<()> {
        Ok(())
    }

    async fn get_device_ids(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }
}

pub struct PodUpper {
    sid: String,
    upper: Ext4Upper,
    backend: Arc<dyn UpperDeviceBackend>,
    state: Mutex<UpperDeviceState>,
    pub mount_point: String,
}

impl PodUpper {
    pub(crate) async fn new<B: UpperDeviceBackend + 'static>(
        sid: &str,
        config: &Hypervisor,
        backend: Arc<B>,
    ) -> Result<Arc<Self>> {
        let mount_point = do_get_guest_path("pod-upper", sid, false, false);
        let host_mount_point = do_get_host_path("pod-upper", sid, sid, false, false);
        std::fs::create_dir_all(&host_mount_point)
            .with_context(|| format!("create pod upper mount point {host_mount_point}"))?;
        // Create the host clone only after the mount point exists so a mount
        // point failure cannot leak the reflink file.
        let upper = Ext4Upper::create_for_sandbox(
            Path::new(&config.ext4_upper_template),
            Path::new(&config.ext4_upper_dir),
            sid,
            config.ext4_upper_allow_copy,
        )?;
        Ok(Arc::new(Self {
            sid: sid.to_string(),
            upper,
            backend,
            state: Mutex::new(UpperDeviceState {
                id: String::new(),
                source: String::new(),
                driver: String::new(),
                attachment: AttachmentState::NotAttempted,
            }),
            mount_point,
        }))
    }

    pub(crate) async fn attach(&self) -> Result<()> {
        let metadata = self.upper.path().metadata()?;
        let info = self.backend.block_device_info().await;
        let block_config = BlockConfigModern {
            major: stat::major(metadata.dev()) as i64,
            minor: stat::minor(metadata.dev()) as i64,
            driver_option: info.block_device_driver.clone(),
            path_on_host: self.upper.path().display().to_string(),
            blkdev_aio: BlockDeviceAio::new(&info.block_device_aio),
            num_queues: info.num_queues,
            queue_size: info.queue_size,
            logical_sector_size: info.block_device_logical_sector_size,
            physical_sector_size: info.block_device_physical_sector_size,
            ..Default::default()
        };
        self.state.lock().await.attachment = AttachmentState::Unknown;
        let device = self.backend.attach(block_config).await?;
        let source = agent_storage_source_from_block_config(&device.config)?;
        *self.state.lock().await = UpperDeviceState {
            id: device.device_id,
            source,
            driver: device.config.driver_option,
            attachment: AttachmentState::Attached,
        };
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn prepare<B: UpperDeviceBackend + 'static>(
        sid: &str,
        config: &Hypervisor,
        backend: Arc<B>,
    ) -> Result<Arc<Self>> {
        let pod = Self::new(sid, config, backend).await?;
        pod.attach().await?;
        Ok(pod)
    }

    pub(crate) async fn get_storage(&self) -> Result<Storage> {
        let state = self.state.lock().await;
        if state.attachment != AttachmentState::Attached {
            return Err(anyhow!("pod upper device is not attached"));
        }
        Ok(Storage {
            driver: state.driver.clone(),
            source: state.source.clone(),
            fs_type: "ext4".into(),
            mount_point: self.mount_point.clone(),
            options: vec!["rw".into()],
            ..Default::default()
        })
    }

    /// Compose a container rootfs from an already prepared built-in Nydus lower.
    pub(crate) fn container_rootfs_with_lower(
        self: &Arc<Self>,
        cid: &str,
        lowerdir: String,
    ) -> Result<Arc<dyn Rootfs>> {
        validate_id(cid)?;
        Ok(Arc::new(ContainerUpperRootfs {
            cid: cid.to_owned(),
            lowerdir,
            upper: Arc::clone(self),
            mount_point: do_get_guest_path("rootfs", cid, false, false),
        }))
    }

    /// Mount the built-in Dragonball Nydus lower and compose a container rootfs
    /// whose upper and work directories live on this Pod's ext4 upper.
    pub(crate) async fn container_rootfs(
        self: &Arc<Self>,
        device_manager: &RwLock<DeviceManager>,
        h: &dyn hypervisor::Hypervisor,
        cid: &str,
        mount: &Mount,
    ) -> Result<Arc<dyn Rootfs>> {
        validate_id(cid)?;
        let extra_options =
            NydusExtraOptions::new(mount).context("failed to parse nydus extra options")?;
        let prefetch_list_path =
            nydus_rootfs::get_nydus_prefetch_files(h.hypervisor_config().await.prefetch_list_path)
                .await;
        let lowerdir = nydus_rootfs::prepare_inline_nydus_lower(
            device_manager,
            &self.sid,
            cid,
            &extra_options,
            prefetch_list_path,
        )
        .await
        .context("prepare built-in nydus lower")?;
        self.container_rootfs_with_lower(cid, lowerdir)
    }

    pub(crate) async fn cleanup(&self, vmm_exited: bool) -> Result<()> {
        let mut state = self.state.lock().await;
        if !vmm_exited {
            match state.attachment {
                AttachmentState::Attached => self.backend.detach(&state.id).await?,
                AttachmentState::Unknown => return Err(anyhow!("unknown attachment ownership")),
                AttachmentState::Detached | AttachmentState::NotAttempted => {}
            }
        }
        state.attachment = AttachmentState::Detached;
        drop(state);
        self.upper.cleanup_for_sandbox()
    }
}

#[cfg(test)]
mod tests {
    use super::{AttachmentState, PodUpper, UpperDeviceBackend};
    use crate::rootfs::nydus_rootfs::NYDUS_ROOTFS_TYPE;
    use crate::share_fs::{
        do_get_guest_path, do_get_host_path, get_host_ro_shared_path, MountedInfo, ShareFs,
        ShareFsMount, ShareFsMountResult, ShareFsRootfsConfig, ShareFsVolumeConfig,
    };
    use anyhow::{anyhow, Result};
    use hypervisor::{device::device_manager::DeviceManager, BlockDeviceModern, ShareFsConfig};
    use kata_types::{
        config::hypervisor::{BlockDeviceInfo, Hypervisor},
        mount::Mount,
    };
    use std::{
        collections::HashMap,
        convert::TryFrom,
        fs,
        path::{Path, PathBuf},
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc, Mutex,
        },
    };
    use tempfile::TempDir;
    use tokio::sync::RwLock;

    struct TestShareFsMount;

    #[async_trait::async_trait]
    impl ShareFsMount for TestShareFsMount {
        async fn share_rootfs(&self, config: &ShareFsRootfsConfig) -> Result<ShareFsMountResult> {
            Ok(ShareFsMountResult {
                guest_path: do_get_guest_path(&config.target, &config.cid, false, config.is_rafs),
                storages: vec![],
            })
        }

        async fn share_volume(&self, _config: &ShareFsVolumeConfig) -> Result<ShareFsMountResult> {
            unimplemented!()
        }

        async fn upgrade_to_rw(&self, _file_name: &str) -> Result<()> {
            Ok(())
        }

        async fn downgrade_to_ro(&self, _file_name: &str) -> Result<()> {
            Ok(())
        }

        async fn umount_volume(&self, _file_name: &str) -> Result<()> {
            Ok(())
        }

        async fn umount_rootfs(&self, _config: &ShareFsRootfsConfig) -> Result<()> {
            Ok(())
        }

        async fn cleanup(&self, _sid: &str) -> Result<()> {
            Ok(())
        }
    }

    struct TestShareFs {
        mount: Arc<TestShareFsMount>,
        mounted: Arc<tokio::sync::Mutex<HashMap<String, MountedInfo>>>,
    }

    impl TestShareFs {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                mount: Arc::new(TestShareFsMount),
                mounted: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            })
        }
    }

    #[async_trait::async_trait]
    impl ShareFs for TestShareFs {
        fn get_share_fs_mount(&self) -> Arc<dyn ShareFsMount> {
            self.mount.clone()
        }

        async fn setup_device_before_start_vm(
            &self,
            _h: &dyn hypervisor::Hypervisor,
            _d: &RwLock<DeviceManager>,
        ) -> Result<()> {
            Ok(())
        }

        async fn setup_device_after_start_vm(
            &self,
            _h: &dyn hypervisor::Hypervisor,
            _d: &RwLock<DeviceManager>,
        ) -> Result<()> {
            Ok(())
        }

        async fn get_storages(&self) -> Result<Vec<agent::Storage>> {
            Ok(vec![])
        }

        fn mounted_info_set(&self) -> Arc<tokio::sync::Mutex<HashMap<String, MountedInfo>>> {
            self.mounted.clone()
        }
    }

    fn fixture() -> (tempfile::TempDir, Hypervisor) {
        let dir = tempfile::tempdir().unwrap();
        let template = dir.path().join("template.ext4");
        let mut image = vec![0; 2048];
        image[1080..1082].copy_from_slice(&[0x53, 0xef]);
        fs::write(&template, image).unwrap();
        let root = dir.path().join("instances");
        fs::create_dir(&root).unwrap();
        let config = Hypervisor {
            ext4_upper_template: template.display().to_string(),
            ext4_upper_dir: root.display().to_string(),
            ext4_upper_allow_copy: true,
            blockdev_info: BlockDeviceInfo {
                block_device_driver: "blk".into(),
                ..Default::default()
            },
            shared_fs: kata_types::config::hypervisor::SharedFsInfo {
                shared_fs: Some("inline-virtio-fs".into()),
                ..Default::default()
            },
            ..Default::default()
        };
        (dir, config)
    }

    #[derive(Default)]
    pub(crate) struct RecordingBackend {
        info: BlockDeviceInfo,
        pub(crate) attach_config: Mutex<Option<hypervisor::BlockConfigModern>>,
        missing_pci_source: bool,
        fail_detach: AtomicBool,
        pub(crate) events: Mutex<Vec<String>>,
    }

    impl RecordingBackend {
        pub(crate) fn new(config: &Hypervisor, missing_pci_source: bool) -> Arc<Self> {
            Arc::new(Self {
                info: config.blockdev_info.clone(),
                missing_pci_source,
                ..Default::default()
            })
        }
    }

    #[async_trait::async_trait]
    impl UpperDeviceBackend for RecordingBackend {
        async fn block_device_info(&self) -> BlockDeviceInfo {
            self.info.clone()
        }

        async fn attach(&self, config: hypervisor::BlockConfigModern) -> Result<BlockDeviceModern> {
            *self.attach_config.lock().unwrap() = Some(config.clone());
            self.events.lock().unwrap().push("attach".into());
            let mut config = config;
            if self.missing_pci_source {
                config.pci_path = None;
            } else {
                config.pci_path =
                    Some(hypervisor::device::pci_path::PciPath::try_from(1u32).unwrap());
            }
            Ok(BlockDeviceModern {
                device_id: "instance-upper".into(),
                config,
                ..Default::default()
            })
        }

        async fn detach(&self, id: &str) -> Result<()> {
            self.events.lock().unwrap().push(format!("detach:{id}"));
            if self.fail_detach.load(Ordering::Relaxed) {
                return Err(anyhow!("injected detach failure"));
            }
            Ok(())
        }
    }

    lazy_static::lazy_static! {
        static ref ROOTLESS_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::new(());
    }

    struct RootlessGuard<'a> {
        previous: bool,
        _guard: tokio::sync::MutexGuard<'a, ()>,
    }

    impl Drop for RootlessGuard<'_> {
        fn drop(&mut self) {
            kata_types::rootless::set_rootless(self.previous);
        }
    }

    async fn isolated_rootless() -> RootlessGuard<'static> {
        let guard = ROOTLESS_LOCK.lock().await;
        let previous = kata_types::rootless::is_rootless();
        kata_types::rootless::set_rootless(true);
        RootlessGuard {
            previous,
            _guard: guard,
        }
    }

    struct PauseFixture {
        _temp: TempDir,
        root: PathBuf,
        template: PathBuf,
    }

    fn pause_fixture() -> PauseFixture {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("instances");
        let template = temp.path().join("template.ext4");
        fs::create_dir(&root).unwrap();
        let mut image = vec![0u8; 2048];
        image[1080..1082].copy_from_slice(&[0x53, 0xef]);
        fs::write(&template, image).unwrap();
        PauseFixture {
            _temp: temp,
            root,
            template,
        }
    }

    fn pause_config(template: &Path, root: &Path) -> Hypervisor {
        Hypervisor {
            ext4_upper_template: template.display().to_string(),
            ext4_upper_dir: root.display().to_string(),
            ext4_upper_allow_copy: true,
            blockdev_info: BlockDeviceInfo {
                block_device_driver: "mmioblk".into(),
                block_device_aio: "native".into(),
                ..Default::default()
            },
            shared_fs: kata_types::config::hypervisor::SharedFsInfo {
                shared_fs: Some("inline-virtio-fs".into()),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn nydus_mount() -> Mount {
        use base64::Engine;
        let extra_json = serde_json::json!({
            "source": "/unused/image.boot",
            "config": "{}",
            "snapshotdir": "/snapshot",
            "fs_version": "v6",
        });
        Mount {
            fs_type: NYDUS_ROOTFS_TYPE.to_string(),
            options: vec![format!(
                "extraoption={}",
                base64::engine::general_purpose::STANDARD.encode(extra_json.to_string())
            )],
            ..Default::default()
        }
    }

    async fn device_manager_with_share_fs(
        config: &Hypervisor,
        sid: &str,
    ) -> (Arc<hypervisor::remote::Remote>, Arc<RwLock<DeviceManager>>) {
        let h = Arc::new(hypervisor::remote::Remote::new());
        let topology = kata_types::config::hypervisor::TopologyConfigInfo {
            hypervisor_name: "qemu".to_string(),
            device_info: config.device_info.clone(),
        };
        h.set_hypervisor_config(config.clone()).await;
        let dm = Arc::new(RwLock::new(
            DeviceManager::new(h.clone(), Some(&topology))
                .await
                .unwrap(),
        ));
        hypervisor::device::device_manager::do_handle_device(
            dm.as_ref(),
            &hypervisor::device::DeviceConfig::ShareFsCfg(ShareFsConfig {
                host_shared_path: get_host_ro_shared_path(sid).display().to_string(),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        (h, dm)
    }

    #[tokio::test]
    async fn pause_nydus_rootfs_does_not_clone_another_upper() {
        let _rootless = isolated_rootless().await;
        let fixture = pause_fixture();
        let config = pause_config(&fixture.template, &fixture.root);
        let backend = RecordingBackend::new(&config, true);
        let pod = PodUpper::prepare("sandbox", &config, backend)
            .await
            .unwrap();
        let (h, device_manager) = device_manager_with_share_fs(&config, "sandbox").await;
        let share = TestShareFs::new();
        let resource = crate::rootfs::RootFsResource::new();
        let mount = nydus_mount();
        let root = oci_spec::runtime::Root::default();
        let rootfs = resource
            .handler_rootfs(
                &Some(share),
                &None,
                device_manager.as_ref(),
                h.as_ref(),
                Some(&pod),
                "sandbox",
                "sandbox",
                &root,
                "/unused/bundle",
                std::slice::from_ref(&mount),
                &std::collections::HashMap::new(),
            )
            .await
            .unwrap();

        let storage = rootfs.get_storage().await.unwrap();
        assert!(!storage.is_empty());
        assert!(storage
            .iter()
            .flat_map(|storage| storage.driver_options.iter())
            .all(|option| !option.contains("volume.overlayfs.pod_upper_dir")));
        assert!(!fixture.root.join("sandbox/sandbox/upper.ext4").exists());
    }

    #[tokio::test]
    async fn two_containers_share_one_device_and_keep_their_upper_paths() {
        let _rootless = isolated_rootless().await;
        let (_dir, config) = fixture();
        let backend = RecordingBackend::new(&config, false);
        let pod = PodUpper::prepare("sandbox", &config, backend.clone())
            .await
            .unwrap();
        let lower_a = do_get_guest_path("rootfs_lower", "a", false, true);
        let lower_b = do_get_guest_path("rootfs_lower", "b", false, true);
        let a = pod
            .container_rootfs_with_lower("a", lower_a.clone())
            .unwrap();
        let b = pod
            .container_rootfs_with_lower("b", lower_b.clone())
            .unwrap();
        assert_eq!(
            backend
                .events
                .lock()
                .unwrap()
                .iter()
                .filter(|e| *e == "attach")
                .count(),
            1
        );
        assert_eq!(a.get_storage().await.unwrap().len(), 1);
        let sa = a.get_storage().await.unwrap().remove(0);
        let sb = b.get_storage().await.unwrap().remove(0);
        assert_ne!(sa.driver_options, sb.driver_options);
        assert!(sa
            .options
            .iter()
            .any(|option| option == &format!("lowerdir={lower_a}")));
        assert!(sb
            .options
            .iter()
            .any(|option| option == &format!("lowerdir={lower_b}")));
        assert!(
            sa.driver_options
                .iter()
                .all(|option| option.contains("/a/") || option.ends_with("/a")),
            "{:?}",
            sa.driver_options
        );
        assert!(sb
            .driver_options
            .iter()
            .all(|option| option.contains("/b/") || option.ends_with("/b")));
        a.cleanup_on_sandbox().await.unwrap();
        assert!(backend
            .events
            .lock()
            .unwrap()
            .iter()
            .all(|e| *e != "detach:instance-upper"));
        b.cleanup_on_sandbox().await.unwrap();
        pod.cleanup(false).await.unwrap();
        assert_eq!(
            backend.events.lock().unwrap().last().unwrap(),
            "detach:instance-upper"
        );
        if let Some(path) = backend
            .attach_config
            .lock()
            .unwrap()
            .as_ref()
            .map(|c| &c.path_on_host)
        {
            assert!(!std::path::Path::new(path).exists());
        };
    }

    #[tokio::test]
    async fn builtin_nydus_lower_and_pod_upper_compose_container_rootfs() {
        let _rootless = isolated_rootless().await;
        let (_dir, config) = fixture();
        let backend = RecordingBackend::new(&config, false);
        let pod = PodUpper::prepare("sandbox", &config, backend)
            .await
            .unwrap();
        let (h, device_manager) = device_manager_with_share_fs(&config, "sandbox").await;
        let mount = nydus_mount();
        let rootfs = pod
            .container_rootfs(device_manager.as_ref(), h.as_ref(), "container", &mount)
            .await
            .unwrap();

        let storage = rootfs.get_storage().await.unwrap().remove(0);
        assert_eq!(storage.driver, "overlayfs");
        assert_eq!(storage.fs_type, "overlay");
        let lowerdir = do_get_guest_path("rootfs_lower", "container", false, true);
        assert!(storage
            .options
            .iter()
            .any(|option| option == &format!("lowerdir={lowerdir}")));
        let base = format!("{}/containers/container", pod.mount_point);
        assert!(storage
            .options
            .iter()
            .any(|option| option == &format!("upperdir={base}/fs")));
        assert!(storage
            .options
            .iter()
            .any(|option| option == &format!("workdir={base}/work")));
        assert!(storage
            .driver_options
            .iter()
            .any(|option| option
                == &format!("io.katacontainers.volume.overlayfs.pod_upper_dir={base}")));

        pod.cleanup(true).await.unwrap();
    }

    #[tokio::test]
    async fn a_failed_container_retains_the_pod_device() {
        let _rootless = isolated_rootless().await;
        let (_dir, config) = fixture();
        let backend = RecordingBackend::new(&config, false);
        let pod = PodUpper::prepare("sandbox", &config, backend.clone())
            .await
            .unwrap();
        assert!(PodUpper::prepare("sandbox2", &config, backend)
            .await
            .is_ok());
        pod.cleanup(true).await.unwrap();
    }

    #[tokio::test]
    async fn unknown_attach_keeps_the_upper_until_vm_exit() {
        let _rootless = isolated_rootless().await;
        let (_dir, config) = fixture();
        let backend = RecordingBackend::new(&config, false);
        let pod = PodUpper::new("sandbox", &config, backend.clone())
            .await
            .unwrap();
        pod.state.lock().await.attachment = AttachmentState::Unknown;
        let upper = Path::new(&config.ext4_upper_dir).join("sandbox/ext4-upper/upper.ext4");

        assert!(pod.cleanup(false).await.is_err());
        assert!(upper.exists());
        pod.cleanup(true).await.unwrap();
        assert!(!upper.exists());
        assert!(backend.events.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn detach_failure_keeps_the_upper_until_vm_exit() {
        let _rootless = isolated_rootless().await;
        let (_dir, config) = fixture();
        let backend = RecordingBackend::new(&config, false);
        let pod = PodUpper::prepare("sandbox", &config, backend.clone())
            .await
            .unwrap();
        backend.fail_detach.store(true, Ordering::Relaxed);
        let upper = Path::new(&config.ext4_upper_dir).join("sandbox/ext4-upper/upper.ext4");

        assert!(pod.cleanup(false).await.is_err());
        assert!(upper.exists());
        pod.cleanup(true).await.unwrap();
        assert!(!upper.exists());
    }

    #[tokio::test]
    async fn clone_does_not_create_storage_before_explicit_attach() {
        let _rootless = isolated_rootless().await;
        let (_dir, config) = fixture();
        let backend = RecordingBackend::new(&config, false);
        let pod = PodUpper::new("sandbox", &config, backend.clone())
            .await
            .unwrap();
        assert!(backend.events.lock().unwrap().is_empty());
        assert!(pod.get_storage().await.is_err());

        pod.attach().await.unwrap();
        let storage = pod.get_storage().await.unwrap();
        assert_eq!(storage.fs_type, "ext4");
        assert_eq!(storage.driver, "blk");
        assert_eq!(storage.options, ["rw"]);
        assert_eq!(
            storage.mount_point,
            do_get_guest_path("pod-upper", "sandbox", false, false)
        );
        assert!(Path::new(&do_get_host_path(
            "pod-upper",
            "sandbox",
            "sandbox",
            false,
            false
        ))
        .is_dir());
        assert_eq!(backend.events.lock().unwrap().as_slice(), ["attach"]);
    }

    #[tokio::test]
    async fn incomplete_upper_config_is_still_rejected() {
        let _rootless = isolated_rootless().await;
        let fixture = pause_fixture();
        let mut config = pause_config(&fixture.template, &fixture.root);
        config.ext4_upper_dir.clear();
        let share = TestShareFs::new();
        let resource = crate::rootfs::RootFsResource::new();
        let (h, device_manager) = device_manager_with_share_fs(&config, "sandbox").await;
        let mount = nydus_mount();
        let root = oci_spec::runtime::Root::default();

        let result = resource
            .handler_rootfs(
                &Some(share),
                &None,
                device_manager.as_ref(),
                h.as_ref(),
                None,
                "sandbox",
                "container",
                &root,
                "/unused/bundle",
                std::slice::from_ref(&mount),
                &std::collections::HashMap::new(),
            )
            .await;
        let message = result
            .err()
            .expect("incomplete upper configuration was accepted")
            .to_string();
        assert!(message.contains("must be configured together"));
    }
}
