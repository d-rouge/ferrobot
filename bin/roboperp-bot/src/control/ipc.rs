//! Opt-in local read-only IPC for synthetic profiles.
//!
//! This is not enabled by either runtime entrypoint. Same-UID access does not
//! isolate an agent from the bot and is not qualified for real data.
use std::{io, path::Path, sync::Arc, time::Duration};

use control_contract::{
    ApplicationSchema, DataSource, ErrorCode, OpaqueId, Outcome, Provenance, ReadData, ReadRequest,
    Request, Response,
};
use control_socket::{current_uid, DirectoryPolicy, SocketPath};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::{oneshot, Semaphore},
    task::JoinHandle,
};

use super::ControlService;

const MAX_FRAME: u64 = 16 * 1024;
const MAX_CONNECTIONS: usize = 8;
const IO_TIMEOUT: Duration = Duration::from_secs(2);

fn denied() -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, "invalid private listener")
}

/// The generation is unique to this listener lifetime. Revisions identify only
/// the filtered observation; they are not configuration concurrency tokens.
#[derive(Clone)]
struct Endpoint {
    service: ControlService,
    instance_id: OpaqueId,
    generation: OpaqueId,
    peer_uid: u32,
}

impl Endpoint {
    /// The revision is the digest of the projection returned to the caller.
    fn provenance(&self, view: &impl Serialize, now_ms: i64) -> io::Result<Provenance> {
        let encoded = serde_json::to_vec(view).map_err(io::Error::other)?;
        Ok(Provenance {
            instance_id: self.instance_id.clone(),
            generation: self.generation.clone(),
            revision: OpaqueId::new(hex::encode(Sha256::digest(encoded)))
                .map_err(io::Error::other)?,
            source: DataSource::SyntheticRuntime,
            observed_at_ms: now_ms,
        })
    }

    fn read_at(&self, request: Request, now_ms: i64) -> io::Result<Response> {
        let requested_id = match &request.request {
            ReadRequest::BotLive { instance_id }
            | ReadRequest::BotHealth { instance_id }
            | ReadRequest::PortfolioGet { instance_id } => instance_id,
        };
        let outcome = if requested_id != &self.instance_id {
            Outcome::Failed {
                error: ErrorCode::Forbidden,
                retryable: false,
            }
        } else {
            let data = match request.request {
                ReadRequest::BotLive { .. } => {
                    let status = self.service.status(now_ms);
                    ReadData::BotLive {
                        provenance: self.provenance(&status, now_ms)?,
                        process_live: status.process_live,
                        online: status.owner_online,
                    }
                }
                ReadRequest::BotHealth { .. } => {
                    let status = self.service.status(now_ms);
                    ReadData::BotHealth {
                        provenance: self.provenance(&status, now_ms)?,
                        ready: status.ready,
                        entries_allowed: status.entries_allowed,
                        operator_paused: status.operator_paused,
                    }
                }
                ReadRequest::PortfolioGet { .. } => {
                    let portfolio = self.service.portfolio();
                    ReadData::Portfolio {
                        provenance: self.provenance(&portfolio, now_ms)?,
                        allowed: portfolio.allowed,
                        reason: portfolio.reason,
                        fresh: portfolio.fresh,
                        exposure_known: portfolio.exposure_known,
                        protection_known: portfolio.protection_known,
                    }
                }
            };
            Outcome::Succeeded { data }
        };
        Ok(Response {
            schema: ApplicationSchema::V1,
            request_id: request.request_id,
            as_of_ms: now_ms,
            outcome,
        })
    }
}

async fn handle(stream: UnixStream, endpoint: Endpoint) -> io::Result<()> {
    if stream.peer_cred()?.uid() != endpoint.peer_uid {
        return Err(denied());
    }
    let (read, mut write) = stream.into_split();
    let mut input = BufReader::new(read.take(MAX_FRAME + 1));
    let mut frame = Vec::new();
    tokio::time::timeout(IO_TIMEOUT, input.read_until(b'\n', &mut frame))
        .await
        .map_err(|_| io::ErrorKind::TimedOut)??;
    if frame.len() as u64 > MAX_FRAME || !frame.ends_with(b"\n") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid request frame",
        ));
    }
    let request: Request = serde_json::from_slice(&frame)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid request"))?;
    let response = endpoint.read_at(request, chrono::Utc::now().timestamp_millis())?;
    let mut output = serde_json::to_vec(&response).map_err(io::Error::other)?;
    if output.len() as u64 >= MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "response too large",
        ));
    }
    output.push(b'\n');
    tokio::time::timeout(IO_TIMEOUT, write.write_all(&output))
        .await
        .map_err(|_| io::ErrorKind::TimedOut)??;
    Ok(())
}

/// Experimental listener handle. Call `shutdown` before releasing the runtime.
pub struct Listener {
    generation: OpaqueId,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl Listener {
    /// Listener-lifetime identity for a trusted supervisor's registration.
    pub fn generation(&self) -> &OpaqueId {
        &self.generation
    }

    pub async fn shutdown(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        let _ = (&mut self.task).await;
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        self.task.abort();
    }
}

/// Bind an experimental same-UID listener. Existing paths are never replaced.
/// Only synthetic data may be connected until process isolation is implemented.
pub fn listen(path: &Path, instance_id: OpaqueId, service: ControlService) -> io::Result<Listener> {
    listen_with_peer(path, instance_id, service, current_uid(), None)
}

/// Experimental synthetic-only listener for a different gateway UID. The
/// operator must provision a setgid directory with group traversal only.
pub fn listen_isolated_demo(
    path: &Path,
    instance_id: OpaqueId,
    service: ControlService,
    peer_uid: u32,
    shared_gid: u32,
) -> io::Result<Listener> {
    listen_with_peer(path, instance_id, service, peer_uid, Some(shared_gid))
}

fn listen_with_peer(
    path: &Path,
    instance_id: OpaqueId,
    service: ControlService,
    peer_uid: u32,
    shared_gid: Option<u32>,
) -> io::Result<Listener> {
    let runtime = tokio::runtime::Handle::try_current()
        .map_err(|_| io::Error::other("runtime unavailable"))?;
    let socket = SocketPath::prepare(
        path,
        DirectoryPolicy {
            owner_uid: current_uid(),
            shared_gid,
        },
    )?;
    let mut random = [0_u8; 16];
    getrandom::fill(&mut random).map_err(|_| io::Error::other("generation unavailable"))?;
    let generation = OpaqueId::new(hex::encode(random)).map_err(io::Error::other)?;
    let endpoint = Endpoint {
        service,
        instance_id,
        generation: generation.clone(),
        peer_uid,
    };
    let listener = UnixListener::bind(socket.path())?;
    socket.secure_new_socket()?;
    let (shutdown, mut shutdown_rx) = oneshot::channel();
    let task = runtime.spawn(async move {
        let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
        let mut clients = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = &mut shutdown_rx => break,
                _ = clients.join_next(), if !clients.is_empty() => {},
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break; };
                    let Ok(permit) = permits.clone().try_acquire_owned() else { continue; };
                    let endpoint = endpoint.clone();
                    clients.spawn(async move {
                        let _permit = permit;
                        let _ = handle(stream, endpoint).await;
                    });
                }
            }
        }
        clients.abort_all();
        while clients.join_next().await.is_some() {}
    });
    Ok(Listener {
        generation,
        shutdown: Some(shutdown),
        task,
    })
}
