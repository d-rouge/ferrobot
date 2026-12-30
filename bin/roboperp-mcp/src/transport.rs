//! Same-UID local transport. The private parent directory is operator managed.
use control_socket::{current_uid, DirectoryPolicy, SocketPath};
use rmcp::{transport::async_rw::AsyncRwTransport, RoleServer, ServiceExt};
use std::{
    io::{self, Read, Write},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::Semaphore,
};

const MAX_FRAME_BYTES: usize = 1_048_576;
const MAX_CONNECTIONS: usize = 32;
const START_TIMEOUT: Duration = Duration::from_secs(10);

fn denied() -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        "invalid local socket configuration",
    )
}

fn verify_peer(stream: &UnixStream, expected_uid: u32) -> io::Result<()> {
    if stream.peer_cred()?.uid() != expected_uid {
        return Err(denied());
    }
    Ok(())
}

pub async fn serve(path: PathBuf, gateway: super::Gateway) -> io::Result<()> {
    serve_with_peer(path, gateway, current_uid(), None).await
}

pub async fn serve_isolated_demo(
    path: PathBuf,
    gateway: super::Gateway,
    peer_uid: u32,
    shared_gid: u32,
) -> io::Result<()> {
    serve_with_peer(path, gateway, peer_uid, Some(shared_gid)).await
}

async fn serve_with_peer(
    path: PathBuf,
    gateway: super::Gateway,
    peer_uid: u32,
    shared_gid: Option<u32>,
) -> io::Result<()> {
    let socket = SocketPath::prepare(
        &path,
        DirectoryPolicy {
            owner_uid: current_uid(),
            shared_gid,
        },
    )?;
    // bind fails if the name exists. Never unlink a socket owned by another process.
    let listener = UnixListener::bind(socket.path())?;
    socket.secure_new_socket()?;
    let capacity = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let (stream, _) = listener.accept().await?;
        if verify_peer(&stream, peer_uid).is_err() {
            continue;
        }
        let Ok(permit) = capacity.clone().try_acquire_owned() else {
            continue;
        };
        let gateway = gateway.clone();
        tokio::spawn(async move {
            let _permit = permit;
            let (read, write) = stream.into_split();
            let (mut bridge_write, bridge_read) = tokio::io::duplex(8192);
            let feeder = tokio::spawn(async move {
                let mut reader = BufReader::new(read);
                let mut line = Vec::new();
                let mut discarding = false;
                loop {
                    let (consumed, complete) = {
                        let Ok(buffer) = reader.fill_buf().await else {
                            break;
                        };
                        if buffer.is_empty() {
                            break;
                        }
                        match buffer.iter().position(|byte| *byte == b'\n') {
                            Some(position) => {
                                if !discarding {
                                    if let Some(prefix) = buffer.get(..position) {
                                        if line.len().saturating_add(prefix.len()) < MAX_FRAME_BYTES
                                        {
                                            line.extend_from_slice(prefix);
                                        } else {
                                            discarding = true;
                                            line.clear();
                                            line.shrink_to(8192);
                                        }
                                    } else {
                                        break;
                                    }
                                }
                                (position + 1, true)
                            }
                            None => {
                                if !discarding {
                                    if line.len().saturating_add(buffer.len()) < MAX_FRAME_BYTES {
                                        line.extend_from_slice(buffer);
                                    } else {
                                        discarding = true;
                                        line.clear();
                                        line.shrink_to(8192);
                                    }
                                }
                                (buffer.len(), false)
                            }
                        }
                    };
                    reader.consume(consumed);
                    if complete {
                        if !discarding {
                            let Ok(text) = std::str::from_utf8(&line) else {
                                break;
                            };
                            if !super::strict::validate(text) {
                                break;
                            }
                            if bridge_write.write_all(&line).await.is_err()
                                || bridge_write.write_all(b"\n").await.is_err()
                            {
                                break;
                            }
                        }
                        line.clear();
                        line.shrink_to(8192);
                        discarding = false;
                    }
                }
            });
            let transport = AsyncRwTransport::<RoleServer, _, _>::new(bridge_read, write)
                .with_max_line_length(MAX_FRAME_BYTES);
            if let Ok(Ok(service)) =
                tokio::time::timeout(START_TIMEOUT, gateway.serve(transport)).await
            {
                let _ = service.waiting().await;
            }
            feeder.abort();
        });
    }
}

pub async fn connect(path: PathBuf) -> io::Result<()> {
    connect_to_peer(path, current_uid(), None).await
}

pub async fn connect_isolated_demo(
    path: PathBuf,
    owner_uid: u32,
    shared_gid: u32,
) -> io::Result<()> {
    connect_to_peer(path, owner_uid, Some(shared_gid)).await
}

async fn connect_to_peer(path: PathBuf, owner_uid: u32, shared_gid: Option<u32>) -> io::Result<()> {
    let socket = SocketPath::prepare(
        &path,
        DirectoryPolicy {
            owner_uid,
            shared_gid,
        },
    )?;
    socket.verify_socket()?;
    let stream = UnixStream::connect(socket.path()).await?;
    verify_peer(&stream, owner_uid)?;
    let (mut read, mut write) = stream.into_split();
    let (send, mut receive) = tokio::sync::mpsc::channel::<io::Result<Vec<u8>>>(2);
    // Tokio's stdin uses a blocking task that can hold runtime shutdown open
    // after the server disconnects. A detached thread exits with this short-
    // lived connector process and keeps at most two bounded chunks in flight.
    std::thread::Builder::new()
        .name("mcp-stdin".into())
        .spawn(move || {
            let stdin = std::io::stdin();
            let mut input = stdin.lock();
            loop {
                let mut chunk = vec![0_u8; 8192];
                match input.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(size) => {
                        chunk.truncate(size);
                        if send.blocking_send(Ok(chunk)).is_err() {
                            break;
                        }
                    }
                    Err(error) => {
                        let _ = send.blocking_send(Err(error));
                        break;
                    }
                }
            }
        })?;
    let input = async {
        while let Some(chunk) = receive.recv().await {
            write.write_all(&chunk?).await?;
        }
        Ok::<(), io::Error>(())
    };
    let (send_output, mut receive_output) =
        tokio::sync::mpsc::channel::<(Vec<u8>, tokio::sync::oneshot::Sender<io::Result<()>>)>(1);
    std::thread::Builder::new()
        .name("mcp-stdout".into())
        .spawn(move || {
            let stdout = std::io::stdout();
            let mut output = stdout.lock();
            while let Some((chunk, acknowledge)) = receive_output.blocking_recv() {
                let result = output.write_all(&chunk).and_then(|()| output.flush());
                let failed = result.is_err();
                let _ = acknowledge.send(result);
                if failed {
                    break;
                }
            }
        })?;
    let output = async {
        loop {
            let mut chunk = vec![0_u8; 8192];
            let size = read.read(&mut chunk).await?;
            if size == 0 {
                break;
            }
            chunk.truncate(size);
            let (acknowledge, completed) = tokio::sync::oneshot::channel();
            send_output
                .send((chunk, acknowledge))
                .await
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            completed.await.map_err(|_| io::ErrorKind::BrokenPipe)??;
        }
        Ok::<(), io::Error>(())
    };
    tokio::select! {
        result = input => result?,
        result = output => result?,
    }
    Ok(())
}
