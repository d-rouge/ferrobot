//! Exclusive signer ownership and nonce sharing.

use super::*;

/// Share a file description across local connections. Keep the inode in place
/// so a new process cannot lock a replacement while the old one is in use.
pub(super) fn lock_signer(
    directory: &std::path::Path,
    chain: Chain,
    signer: Address,
) -> Result<Arc<std::fs::File>, ExchangeError> {
    use sha2::{Digest, Sha256};
    use std::{fs::File, path::PathBuf, sync::OnceLock};
    static LOCKS: OnceLock<Mutex<HashMap<PathBuf, Weak<File>>>> = OnceLock::new();
    let digest = Sha256::new()
        .chain_update([u8::from(chain.is_mainnet())])
        .chain_update(signer.as_slice())
        .finalize();
    let path = directory.join(format!("{digest:x}.lock"));
    let mut locks = lock(LOCKS.get_or_init(|| Mutex::new(HashMap::new())));
    if let Some(file) = locks.get(&path).and_then(Weak::upgrade) {
        return Ok(file);
    }
    let unavailable = |_| ExchangeError::Transport {
        message: "cannot open signer lock directory or file".into(),
    };
    std::fs::create_dir_all(directory).map_err(unavailable)?;
    let file = File::options()
        .create(true)
        .append(true)
        .open(&path)
        .map_err(unavailable)?;
    file.try_lock().map_err(|error| ExchangeError::Transport {
        message: match error {
            std::fs::TryLockError::WouldBlock => "signer already in use for this network",
            std::fs::TryLockError::Error(_) => "cannot acquire signer lock",
        }
        .into(),
    })?;
    let file = Arc::new(file);
    locks.insert(path, Arc::downgrade(&file));
    Ok(file)
}

/// One nonce allocator per (network, signer) for the whole process.
///
/// Hyperliquid keeps a nonce window per signer, not per connection: two
/// adapters created for the same agent must not allocate the same nonce.
pub(super) fn shared_nonces(chain: Chain, signer: Address) -> Arc<hypercore::NonceHandler> {
    use std::sync::OnceLock;

    type NonceRegistry = Mutex<HashMap<(bool, Address), Arc<hypercore::NonceHandler>>>;
    static REGISTRY: OnceLock<NonceRegistry> = OnceLock::new();
    let registry = REGISTRY.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (chain.is_mainnet(), signer);
    let mut entries = lock(registry);
    entries
        .entry(key)
        .or_insert_with(|| Arc::new(hypercore::NonceHandler::default()))
        .clone()
}
