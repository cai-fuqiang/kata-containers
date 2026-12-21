use super::*;

use anyhow::{anyhow, Result};
use async_trait::async_trait;
use common::{
    error::Error as ContainerError,
    types::{
        self, ContainerConfig, ContainerID, ExecProcessRequest, KillRequest, ResizePTYRequest,
        SandboxExitInfo, SandboxStatus, ShutdownRequest, StatsInfo, UpdateRequest, PID,
    },
    ContainerManager,
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Clone, Copy)]
enum DeleteFailure {
    Rootfs,
    ContainerNotFound,
}

struct TestContainerManager {
    failure: Option<DeleteFailure>,
    shutdown_required: bool,
}

#[async_trait]
impl ContainerManager for TestContainerManager {
    async fn create_container(&self, _config: ContainerConfig, _spec: oci::Spec) -> Result<PID> {
        unimplemented!()
    }

    async fn pause_container(&self, _container_id: &ContainerID) -> Result<()> {
        unimplemented!()
    }

    async fn resume_container(&self, _container_id: &ContainerID) -> Result<()> {
        unimplemented!()
    }

    async fn stats_container(&self, _container_id: &ContainerID) -> Result<StatsInfo> {
        unimplemented!()
    }

    async fn update_container(&self, _req: UpdateRequest) -> Result<()> {
        unimplemented!()
    }

    async fn connect_container(&self, _container_id: &ContainerID) -> Result<PID> {
        unimplemented!()
    }

    async fn close_process_io(&self, _process: &ContainerProcess) -> Result<()> {
        unimplemented!()
    }

    async fn delete_process(&self, process: &ContainerProcess) -> Result<types::ProcessStateInfo> {
        match self.failure {
            Some(DeleteFailure::Rootfs) => Err(anyhow!("injected rootfs detach failure")),
            Some(DeleteFailure::ContainerNotFound) => {
                Err(ContainerError::ContainerNotFound(process.container_id().to_string()).into())
            }
            None => unimplemented!(),
        }
    }

    async fn exec_process(&self, _req: ExecProcessRequest) -> Result<()> {
        unimplemented!()
    }

    async fn kill_process(&self, _req: &KillRequest) -> Result<()> {
        unimplemented!()
    }

    async fn resize_process_pty(&self, _req: &ResizePTYRequest) -> Result<()> {
        unimplemented!()
    }

    async fn start_process(&self, _process_id: &ContainerProcess) -> Result<PID> {
        unimplemented!()
    }

    async fn state_process(
        &self,
        _process_id: &ContainerProcess,
    ) -> Result<types::ProcessStateInfo> {
        unimplemented!()
    }

    async fn wait_process(
        &self,
        _process_id: &ContainerProcess,
    ) -> Result<types::ProcessExitStatus> {
        unimplemented!()
    }

    async fn pid(&self) -> Result<PID> {
        unimplemented!()
    }

    async fn need_shutdown_sandbox(&self, _req: &ShutdownRequest) -> bool {
        self.shutdown_required
    }

    async fn is_sandbox_container(&self, _process_id: &ContainerProcess) -> bool {
        unimplemented!()
    }
}

#[derive(Default)]
struct RecordingSandbox {
    shutdown_calls: AtomicUsize,
    fail_shutdown: AtomicBool,
}

#[async_trait]
impl Sandbox for RecordingSandbox {
    async fn start(&self) -> Result<()> {
        unimplemented!()
    }

    async fn start_template(&self) -> Result<()> {
        unimplemented!()
    }

    async fn stop(&self) -> Result<()> {
        unimplemented!()
    }

    async fn cleanup(&self) -> Result<()> {
        unimplemented!()
    }

    async fn shutdown(&self) -> Result<()> {
        self.shutdown_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_shutdown.load(Ordering::Relaxed) {
            return Err(anyhow!("injected sandbox shutdown failure"));
        }
        Ok(())
    }

    async fn status(&self) -> Result<SandboxStatus> {
        unimplemented!()
    }

    async fn wait(&self) -> Result<SandboxExitInfo> {
        unimplemented!()
    }

    async fn save_state(&self) -> Result<()> {
        unimplemented!()
    }

    async fn save_container_intents(&self, _spec: &oci::Spec) -> Result<()> {
        unimplemented!()
    }

    async fn set_iptables(&self, _is_ipv6: bool, _data: Vec<u8>) -> Result<Vec<u8>> {
        unimplemented!()
    }

    async fn get_iptables(&self, _is_ipv6: bool) -> Result<Vec<u8>> {
        unimplemented!()
    }

    async fn direct_volume_stats(&self, _volume_path: &str) -> Result<String> {
        unimplemented!()
    }

    async fn direct_volume_resize(&self, _req: agent::ResizeVolumeRequest) -> Result<()> {
        unimplemented!()
    }

    async fn agent_sock(&self) -> Result<String> {
        unimplemented!()
    }

    async fn wait_process(
        &self,
        _cm: Arc<dyn ContainerManager>,
        _process_id: ContainerProcess,
        _shim_pid: u32,
    ) -> Result<()> {
        unimplemented!()
    }

    async fn wait_exit_published(&self) {
        unimplemented!()
    }

    async fn rescan_network(&self) -> Result<()> {
        unimplemented!()
    }

    async fn agent_metrics(&self) -> Result<String> {
        unimplemented!()
    }

    async fn hypervisor_metrics(&self) -> Result<String> {
        unimplemented!()
    }

    async fn set_policy(&self, _policy: &str) -> Result<()> {
        unimplemented!()
    }
}

struct Fixture {
    manager: RuntimeHandlerManager,
    sandbox: Arc<RecordingSandbox>,
    _receiver: tokio::sync::mpsc::Receiver<Message>,
}

async fn fixture(failure: DeleteFailure, shutdown_required: bool, fail_shutdown: bool) -> Fixture {
    let (sender, receiver) = tokio::sync::mpsc::channel(1);
    let manager = RuntimeHandlerManager::new("sandbox", sender).unwrap();
    let sandbox = Arc::new(RecordingSandbox::default());
    sandbox
        .fail_shutdown
        .store(fail_shutdown, Ordering::Relaxed);
    let cm = Arc::new(TestContainerManager {
        failure: Some(failure),
        shutdown_required,
    });
    manager.inner.write().await.runtime_instance = Some(Arc::new(RuntimeInstance {
        sandbox: sandbox.clone(),
        container_manager: cm,
    }));
    Fixture {
        manager,
        sandbox,
        _receiver: receiver,
    }
}

async fn delete_error(fixture: &Fixture, cid: &str, exec_id: &str) -> anyhow::Error {
    let process = ContainerProcess::new(cid, exec_id).unwrap();
    fixture
        .manager
        .handler_task_request(TaskRequest::DeleteProcess(process))
        .await
        .unwrap_err()
}

#[tokio::test]
async fn main_container_delete_error_still_shuts_down() {
    let fixture = fixture(DeleteFailure::Rootfs, true, false).await;

    let error = delete_error(&fixture, "sandbox", "").await;

    assert!(error.to_string().contains("do delete"));
    assert!(format!("{error:#}").contains("injected rootfs detach failure"));
    assert_eq!(fixture.sandbox.shutdown_calls.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn sibling_delete_error_does_not_stop_running_sandbox() {
    let fixture = fixture(DeleteFailure::Rootfs, false, false).await;

    let error = delete_error(&fixture, "sibling", "").await;

    assert!(format!("{error:#}").contains("injected rootfs detach failure"));
    assert_eq!(fixture.sandbox.shutdown_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn missing_container_does_not_trigger_shutdown() {
    let fixture = fixture(DeleteFailure::ContainerNotFound, true, false).await;

    let error = delete_error(&fixture, "sandbox", "").await;

    assert!(format!("{error:#}").contains("failed to find container sandbox"));
    assert_eq!(fixture.sandbox.shutdown_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn exec_delete_error_does_not_trigger_shutdown() {
    let fixture = fixture(DeleteFailure::Rootfs, true, false).await;

    let error = delete_error(&fixture, "sandbox", "exec-1").await;

    assert!(format!("{error:#}").contains("injected rootfs detach failure"));
    assert_eq!(fixture.sandbox.shutdown_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn shutdown_error_is_secondary_to_delete_error() {
    let fixture = fixture(DeleteFailure::Rootfs, true, true).await;

    let error = delete_error(&fixture, "sandbox", "").await;

    let text = format!("{error:#}");
    assert!(text.contains("injected rootfs detach failure"));
    assert!(text.contains("injected sandbox shutdown failure"));
    assert!(text.contains("sandbox shutdown also failed"));
    assert_eq!(fixture.sandbox.shutdown_calls.load(Ordering::Relaxed), 1);
}
