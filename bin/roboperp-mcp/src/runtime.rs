//! Bounded client for the experimental, same-UID synthetic runtime channel.
use std::{path::PathBuf, time::Duration};

use control_contract::{DataSource, OpaqueId, Outcome, ReadData, ReadRequest, Request, Response};
use control_socket::{DirectoryPolicy, SocketPath};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixStream,
};

const MAX_FRAME: u64 = 16 * 1024;
const MAX_AGE_MS: i64 = 15_000;
const IO_TIMEOUT: Duration = Duration::from_secs(2);

/// Errors contain no path, account, driver detail or peer-provided text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeError {
    Unavailable,
    InvalidResponse,
    ScopeMismatch,
}

/// An administrator-configured, explicit instance binding.
#[derive(Clone, Debug)]
pub struct RuntimeClient {
    path: PathBuf,
    instance_id: OpaqueId,
    generation: OpaqueId,
    owner_uid: u32,
    shared_gid: Option<u32>,
}

impl RuntimeClient {
    pub fn new(path: PathBuf, instance_id: OpaqueId, generation: OpaqueId) -> Self {
        Self {
            path,
            instance_id,
            generation,
            owner_uid: rustix::process::geteuid().as_raw(),
            shared_gid: None,
        }
    }

    /// Experimental synthetic-only connection to a separately owned runtime.
    pub fn new_isolated_demo(
        path: PathBuf,
        instance_id: OpaqueId,
        generation: OpaqueId,
        owner_uid: u32,
        shared_gid: u32,
    ) -> Self {
        Self {
            path,
            instance_id,
            generation,
            owner_uid,
            shared_gid: Some(shared_gid),
        }
    }

    pub fn instance_id(&self) -> &OpaqueId {
        &self.instance_id
    }

    pub fn generation(&self) -> &OpaqueId {
        &self.generation
    }

    /// One request per connection. Never retries or forwards arbitrary paths.
    pub async fn read(&self, request: Request) -> Result<Response, RuntimeError> {
        let requested_id = match &request.request {
            ReadRequest::BotLive { instance_id }
            | ReadRequest::BotHealth { instance_id }
            | ReadRequest::PortfolioGet { instance_id } => instance_id,
        };
        if requested_id != &self.instance_id {
            return Err(RuntimeError::ScopeMismatch);
        }
        tokio::time::timeout(IO_TIMEOUT, self.exchange(request))
            .await
            .map_err(|_| RuntimeError::Unavailable)?
    }

    async fn exchange(&self, request: Request) -> Result<Response, RuntimeError> {
        let socket = SocketPath::prepare(
            &self.path,
            DirectoryPolicy {
                owner_uid: self.owner_uid,
                shared_gid: self.shared_gid,
            },
        )
        .map_err(|_| RuntimeError::Unavailable)?;
        socket
            .verify_socket()
            .map_err(|_| RuntimeError::Unavailable)?;
        let mut stream = UnixStream::connect(socket.path())
            .await
            .map_err(|_| RuntimeError::Unavailable)?;
        let peer = stream.peer_cred().map_err(|_| RuntimeError::Unavailable)?;
        if peer.uid() != self.owner_uid {
            return Err(RuntimeError::Unavailable);
        }
        let mut bytes = serde_json::to_vec(&request).map_err(|_| RuntimeError::Unavailable)?;
        if bytes.len() as u64 >= MAX_FRAME {
            return Err(RuntimeError::Unavailable);
        }
        bytes.push(b'\n');
        stream
            .write_all(&bytes)
            .await
            .map_err(|_| RuntimeError::Unavailable)?;
        let mut response = Vec::new();
        BufReader::new(stream.take(MAX_FRAME + 1))
            .read_until(b'\n', &mut response)
            .await
            .map_err(|_| RuntimeError::Unavailable)?;
        if response.len() as u64 > MAX_FRAME || !response.ends_with(b"\n") {
            return Err(RuntimeError::InvalidResponse);
        }
        let response: Response =
            serde_json::from_slice(&response).map_err(|_| RuntimeError::InvalidResponse)?;
        self.validate(&request, &response, chrono::Utc::now().timestamp_millis())?;
        Ok(response)
    }

    fn validate(
        &self,
        request: &Request,
        response: &Response,
        now_ms: i64,
    ) -> Result<(), RuntimeError> {
        if response.request_id != request.request_id
            || response.as_of_ms < 0
            || response.as_of_ms > now_ms
            || now_ms.saturating_sub(response.as_of_ms) > MAX_AGE_MS
        {
            return Err(RuntimeError::InvalidResponse);
        }
        if let Outcome::Succeeded { data } = &response.outcome {
            let (provenance, kind_matches) = match (data, &request.request) {
                (ReadData::BotLive { provenance, .. }, ReadRequest::BotLive { .. })
                | (ReadData::BotHealth { provenance, .. }, ReadRequest::BotHealth { .. })
                | (ReadData::Portfolio { provenance, .. }, ReadRequest::PortfolioGet { .. }) => {
                    (provenance, true)
                }
                (ReadData::BotLive { provenance, .. }, _)
                | (ReadData::BotHealth { provenance, .. }, _)
                | (ReadData::Portfolio { provenance, .. }, _) => (provenance, false),
                _ => return Err(RuntimeError::InvalidResponse),
            };
            if !kind_matches
                || provenance.instance_id != self.instance_id
                || provenance.generation != self.generation
                || provenance.source != DataSource::SyntheticRuntime
                || provenance.observed_at_ms < 0
                || provenance.observed_at_ms > response.as_of_ms
                || now_ms.saturating_sub(provenance.observed_at_ms) > MAX_AGE_MS
            {
                return Err(RuntimeError::InvalidResponse);
            }
        }
        Ok(())
    }
}
