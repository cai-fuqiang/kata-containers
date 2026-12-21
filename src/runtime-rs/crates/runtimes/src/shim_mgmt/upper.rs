// Copyright (c) 2026 JD.com
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use common::Sandbox;
use futures::channel::mpsc;
use http_body_util::{combinators::BoxBody, BodyExt, Full, Limited, StreamBody};
use hyper::body::Frame;
use hyper::{Method, Request, Response, StatusCode};
use serde::Deserialize;
use std::io;
use std::sync::Arc;

type ResponseBody = BoxBody<Bytes, io::Error>;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExportRequest {
    container_id: String,
}

fn full_response(response: Response<Full<Bytes>>) -> Response<ResponseBody> {
    response.map(|body| body.map_err(|never| match never {}).boxed())
}

fn text(status: StatusCode, message: &str) -> Response<ResponseBody> {
    full_response(
        Response::builder()
            .status(status)
            .body(Full::new(Bytes::from(message.to_owned())))
            .unwrap(),
    )
}

async fn read_limited_body<B>(body: B) -> Option<Bytes>
where
    B: http_body::Body<Data = Bytes>,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    Limited::new(body, 1024)
        .collect()
        .await
        .ok()
        .map(|collected| collected.to_bytes())
}

pub(crate) async fn export<B>(
    sandbox: Arc<dyn Sandbox>,
    request: Request<B>,
) -> Response<ResponseBody>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    if request
        .extensions()
        .get::<super::handlers::RootCaller>()
        .is_none()
    {
        return text(StatusCode::FORBIDDEN, "root is required");
    }
    if request.method() == Method::DELETE {
        return remove(sandbox, request).await;
    }
    if request.method() != Method::POST {
        return text(StatusCode::METHOD_NOT_ALLOWED, "POST or DELETE is required");
    }
    if !sandbox.uses_pod_upper().await {
        return text(StatusCode::NOT_FOUND, "pod upper is not configured");
    }
    let Some(bytes) = read_limited_body(request.into_body()).await else {
        return text(StatusCode::BAD_REQUEST, "invalid upper export request");
    };
    let cid = match serde_json::from_slice::<ExportRequest>(&bytes) {
        Ok(request)
            if std::path::Path::new(&request.container_id)
                .components()
                .count()
                == 1
                && request.container_id != "."
                && request.container_id != ".." =>
        {
            request.container_id
        }
        _ => return text(StatusCode::BAD_REQUEST, "invalid container ID"),
    };
    let first = sandbox
        .export_container_upper(agent::ExportContainerUpperRequest {
            container_id: cid.clone(),
            offset: 0,
            max_size: 512 * 1024,
            ..Default::default()
        })
        .await;
    let first = match first {
        Ok(response) => response,
        Err(error) => return text(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    };
    if first.data.is_empty() || first.archive_size == 0 || first.export_id.is_empty() {
        discard_export_session(sandbox, cid, first.export_id.clone()).await;
        return text(
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid initial upper export response",
        );
    }
    let export_id = first.export_id.clone();
    let archive_size = first.archive_size;
    let (tx, rx) = mpsc::unbounded::<Result<Frame<Bytes>, io::Error>>();
    tokio::spawn(async move {
        let mut offset = 0;
        let mut response = first;
        let mut failed = false;
        loop {
            if response.export_id != export_id {
                tracing::warn!("pod upper export failed: export session changed");
                failed = true;
                break;
            }
            if response.archive_size != archive_size {
                tracing::warn!("pod upper export failed: archive size changed");
                failed = true;
                break;
            }
            if response.data.is_empty() {
                if offset == archive_size {
                    break;
                }
                tracing::warn!(
                    "pod upper export failed: no archive progress at {offset} of {archive_size} bytes"
                );
                failed = true;
                break;
            }
            offset += response.data.len() as u64;
            if tx
                .unbounded_send(Ok(Frame::data(response.data.into())))
                .is_err()
            {
                failed = true;
                break;
            }
            if offset == archive_size {
                break;
            }
            if offset > archive_size {
                tracing::warn!(
                    "pod upper export failed: received {offset} bytes for a {archive_size} byte archive"
                );
                failed = true;
                break;
            }
            let next = sandbox
                .export_container_upper(agent::ExportContainerUpperRequest {
                    container_id: cid.clone(),
                    offset,
                    max_size: 512 * 1024,
                    export_id: export_id.clone(),
                    ..Default::default()
                })
                .await;
            response = match next {
                Ok(response) => response,
                Err(error) => {
                    tracing::warn!("pod upper export failed: {error:#}");
                    failed = true;
                    break;
                }
            };
        }
        if failed {
            let _ = tx.unbounded_send(Err(io::Error::other("pod upper export failed")));
        }
        discard_export_session(sandbox, cid, export_id).await;
    });
    Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "application/octet-stream")
        .body(StreamBody::new(rx).boxed())
        .unwrap()
}

async fn discard_export_session(sandbox: Arc<dyn Sandbox>, cid: String, export_id: String) {
    if export_id.is_empty() {
        return;
    }
    if let Err(error) = sandbox
        .remove_container_upper(agent::RemoveContainerUpperRequest {
            container_id: cid,
            export_id,
            ..Default::default()
        })
        .await
    {
        tracing::warn!("failed to discard pod upper export: {error:#}");
    }
}

async fn remove<B>(sandbox: Arc<dyn Sandbox>, request: Request<B>) -> Response<ResponseBody>
where
    B: http_body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let Some(bytes) = read_limited_body(request.into_body()).await else {
        return text(StatusCode::BAD_REQUEST, "invalid upper removal request");
    };
    let cid = match serde_json::from_slice::<ExportRequest>(&bytes) {
        Ok(request)
            if std::path::Path::new(&request.container_id)
                .components()
                .count()
                == 1
                && request.container_id != "."
                && request.container_id != ".." =>
        {
            request.container_id
        }
        _ => return text(StatusCode::BAD_REQUEST, "invalid container ID"),
    };
    let request = agent::RemoveContainerUpperRequest {
        container_id: cid,
        ..Default::default()
    };
    match sandbox.remove_container_upper(request).await {
        Ok(_) => text(StatusCode::OK, ""),
        Err(error) => text(StatusCode::INTERNAL_SERVER_ERROR, &error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use async_trait::async_trait;
    use common::{
        types::{ContainerProcess, SandboxExitInfo, SandboxStatus},
        ContainerManager,
    };
    use http_body_util::BodyExt;
    use std::collections::VecDeque;
    use tokio::sync::Mutex;

    struct TestSandbox {
        responses: Mutex<VecDeque<agent::ExportContainerUpperResponse>>,
        requests: Mutex<Vec<agent::ExportContainerUpperRequest>>,
        discard_requests: Mutex<Vec<agent::RemoveContainerUpperRequest>>,
    }

    impl TestSandbox {
        fn new(responses: Vec<agent::ExportContainerUpperResponse>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
                requests: Mutex::new(Vec::new()),
                discard_requests: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl Sandbox for TestSandbox {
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
            unimplemented!()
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

        async fn save_container_intents(&self, _spec: &oci_spec::runtime::Spec) -> Result<()> {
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

        async fn direct_volume_resize(&self, _request: agent::ResizeVolumeRequest) -> Result<()> {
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

        async fn export_container_upper(
            &self,
            request: agent::ExportContainerUpperRequest,
        ) -> Result<agent::ExportContainerUpperResponse> {
            self.requests.lock().await.push(request);
            self.responses
                .lock()
                .await
                .pop_front()
                .ok_or_else(|| anyhow::anyhow!("unexpected upper export request"))
        }

        async fn remove_container_upper(
            &self,
            request: agent::RemoveContainerUpperRequest,
        ) -> Result<agent::Empty> {
            self.discard_requests.lock().await.push(request);
            Ok(agent::Empty::new())
        }

        async fn uses_pod_upper(&self) -> bool {
            true
        }
    }

    fn upper_response(
        data: &[u8],
        archive_size: u64,
        export_id: &str,
    ) -> agent::ExportContainerUpperResponse {
        agent::ExportContainerUpperResponse {
            data: data.to_vec(),
            archive_size,
            export_id: export_id.to_owned(),
            ..Default::default()
        }
    }

    async fn export_response(sandbox: Arc<TestSandbox>) -> Response<ResponseBody> {
        let mut request = Request::builder()
            .method(Method::POST)
            .body(Full::new(Bytes::from(r#"{"containerId":"container"}"#)))
            .unwrap();
        request
            .extensions_mut()
            .insert(super::super::handlers::RootCaller);
        export(sandbox, request).await
    }

    async fn next_chunk(body: &mut ResponseBody) -> Option<Result<Bytes, io::Error>> {
        loop {
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        return Some(Ok(data));
                    }
                }
                Some(Err(error)) => return Some(Err(error)),
                None => return None,
            }
        }
    }

    #[tokio::test]
    async fn rejects_invalid_first_responses() {
        for first in [
            upper_response(b"", 10, "session"),
            upper_response(b"data", 0, "session"),
            upper_response(b"data", 4, ""),
        ] {
            let response = export_response(Arc::new(TestSandbox::new(vec![first]))).await;
            assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        }
    }

    #[tokio::test]
    async fn continues_with_the_assigned_export_session() {
        let sandbox = Arc::new(TestSandbox::new(vec![
            upper_response(b"first", 9, "session"),
            upper_response(b"last", 9, "session"),
        ]));
        let mut response = export_response(sandbox.clone()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.body_mut();
        assert_eq!(next_chunk(body).await.unwrap().unwrap(), "first");
        assert_eq!(next_chunk(body).await.unwrap().unwrap(), "last");
        assert!(next_chunk(body).await.is_none());

        let requests = sandbox.requests.lock().await;
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].container_id, "container");
        assert_eq!(requests[0].offset, 0);
        assert_eq!(requests[0].max_size, 512 * 1024);
        assert!(requests[0].export_id.is_empty());
        assert_eq!(requests[1].offset, 5);
        assert_eq!(requests[1].max_size, 512 * 1024);
        assert_eq!(requests[1].export_id, "session");
    }

    #[tokio::test]
    async fn accepts_a_chunk_that_reaches_exactly_the_archive_size() {
        let sandbox = Arc::new(TestSandbox::new(vec![upper_response(
            b"first", 5, "session",
        )]));
        let mut response = export_response(sandbox).await;
        let body = response.body_mut();
        assert_eq!(next_chunk(body).await.unwrap().unwrap(), "first");
        assert!(next_chunk(body).await.is_none());
    }

    #[tokio::test]
    async fn aborts_when_an_intermediate_chunk_is_empty_or_makes_no_progress() {
        let sandbox = Arc::new(TestSandbox::new(vec![
            upper_response(b"first", 9, "session"),
            upper_response(b"", 9, "session"),
        ]));
        let mut response = export_response(sandbox).await;
        let body = response.body_mut();
        assert_eq!(next_chunk(body).await.unwrap().unwrap(), "first");
        assert!(next_chunk(body).await.unwrap().is_err());
    }

    #[tokio::test]
    async fn aborts_when_export_session_or_archive_size_changes() {
        for second in [
            upper_response(b"last", 9, "other-session"),
            upper_response(b"last", 10, "session"),
        ] {
            let sandbox = Arc::new(TestSandbox::new(vec![
                upper_response(b"first", 9, "session"),
                second,
            ]));
            let mut response = export_response(sandbox).await;
            let body = response.body_mut();
            assert_eq!(next_chunk(body).await.unwrap().unwrap(), "first");
            assert!(next_chunk(body).await.unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn sends_the_last_chunk_before_aborting_an_incorrect_archive_size() {
        let sandbox = Arc::new(TestSandbox::new(vec![
            upper_response(b"first", 8, "session"),
            upper_response(b"last", 8, "session"),
        ]));
        let mut response = export_response(sandbox).await;
        let body = response.body_mut();
        assert_eq!(next_chunk(body).await.unwrap().unwrap(), "first");
        assert_eq!(next_chunk(body).await.unwrap().unwrap(), "last");
        assert!(next_chunk(body).await.unwrap().is_err());
    }

    #[tokio::test]
    async fn dropping_a_download_discards_its_export_session() {
        let sandbox = Arc::new(TestSandbox::new(vec![upper_response(
            b"first", 5, "session",
        )]));
        let sandbox_clone = sandbox.clone();
        let response = export_response(sandbox).await;
        assert_eq!(response.status(), StatusCode::OK);
        drop(response);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if !sandbox_clone.discard_requests.lock().await.is_empty() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let requests = sandbox_clone.discard_requests.lock().await;
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].container_id, "container");
        assert_eq!(requests[0].export_id, "session");
    }
}
