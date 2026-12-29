use std::io::{Read, Write};
use std::path::Path;

use aes_gcm::{
    aead::{Aead, KeyInit, Payload},
    Aes256Gcm, Nonce,
};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use rand::{rngs::OsRng, RngCore};
use vms_core::{
    action::EncryptConfig,
    node::{NodeInput, NodeOutput},
    pipeline::NodeId,
    VmsError,
};

use crate::dispatcher::ActionContext;

// -- File format --
//
// Header (9 bytes):
//   magic       : b"RFFE"   (4 bytes)
//   version     : 0x02      (1 byte)
//   chunk_size  : u32 BE    (4 bytes), plaintext bytes per chunk
//
// Chunk (repeated until EOF; an empty input still has one empty chunk):
//   nonce         : 12 bytes  (random per chunk)
//   ciphertext_len: u32 BE    (4 bytes)
//   ciphertext+tag: ciphertext_len bytes
//
// Each chunk's AAD is the header, its index (u64 BE) and a final flag (1 on
// the last chunk), so chunks can't be reordered, dropped or cut off unnoticed.

const MAGIC: &[u8; 4] = b"RFFE";
const FORMAT_VERSION: u8 = 0x02;
const CHUNK_SIZE: usize = 64 * 1024;
const HEADER_LEN: usize = 9;

fn header() -> [u8; HEADER_LEN] {
    let mut h = [0u8; HEADER_LEN];
    h[..4].copy_from_slice(MAGIC);
    h[4] = FORMAT_VERSION;
    h[5..].copy_from_slice(&(CHUNK_SIZE as u32).to_be_bytes());
    h
}

fn chunk_aad(header: &[u8], index: u64, last: bool) -> Vec<u8> {
    let mut aad = header.to_vec();
    aad.extend_from_slice(&index.to_be_bytes());
    aad.push(u8::from(last));
    aad
}

// -- Handler --

pub async fn execute(
    node_id: NodeId,
    cfg: &EncryptConfig,
    input: &NodeInput,
    ctx: &ActionContext,
) -> NodeOutput {
    let Some(input_path) = input.first_artifact() else {
        return NodeOutput::failure(node_id, "encrypt: no upstream artifact");
    };

    if let Err(e) = tokio::fs::create_dir_all(&ctx.recording_dir).await {
        return NodeOutput::failure(node_id, format!("encrypt: create output dir: {e}"));
    }

    let stem = input_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("artifact");
    let output_path = ctx.recording_dir.join(format!("{stem}.enc"));

    let in_path = input_path.clone();
    let out_path = output_path.clone();
    let key_ref = cfg.key_ref.clone();
    let default_key = ctx.encryption_key; // Option<[u8; 32]> is Copy, so it can move into the task

    let result = tokio::task::spawn_blocking(move || {
        let key = resolve_key(&key_ref, default_key)?;
        encrypt_file_blocking(&in_path, &key, &out_path)
    })
    .await
    .map_err(|e| format!("encrypt task panic: {e}"))
    .and_then(|r| r.map_err(|e| e.to_string()));

    match result {
        Ok(()) => {
            tracing::info!(
                node_id = %node_id,
                algorithm = ?cfg.algorithm,
                path = %output_path.display(),
                "Encrypt: done"
            );
            NodeOutput::success(node_id).with_artifact(output_path)
        }
        Err(e) => NodeOutput::failure(node_id, format!("encrypt: {e}")),
    }
}

// -- Key resolution --

/// The key `key_ref` names: `default` is the daemon's file key, any other
/// name a base64 key file under `/etc/reeframe/keys/`. Reads the file.
pub fn resolve_key(key_ref: &str, default_key: Option<[u8; 32]>) -> Result<[u8; 32], VmsError> {
    if key_ref == "default" {
        return default_key
            .ok_or_else(|| VmsError::Config("no default encryption key configured".into()));
    }

    vms_core::action::check_key_ref(key_ref).map_err(VmsError::Config)?;
    let path = format!("/etc/reeframe/keys/{key_ref}");
    let raw = std::fs::read_to_string(&path)
        .map_err(|e| VmsError::Config(format!("read key file {path}: {e}")))?;
    let bytes = STANDARD
        .decode(raw.trim())
        .map_err(|e| VmsError::Config(format!("key file {path} invalid base64: {e}")))?;
    if bytes.len() != 32 {
        return Err(VmsError::Config(format!(
            "key file {path} must decode to 32 bytes, got {}",
            bytes.len()
        )));
    }
    let mut key = [0u8; 32];
    key.copy_from_slice(&bytes);
    Ok(key)
}

// -- Blocking implementation --

fn encrypt_file_blocking(input: &Path, key: &[u8; 32], output: &Path) -> Result<(), VmsError> {
    let cipher = Aes256Gcm::new_from_slice(key)
        .map_err(|_| VmsError::Encryption("failed to initialise cipher".into()))?;

    let mut in_file =
        std::fs::File::open(input).map_err(|e| VmsError::Media(format!("open input: {e}")))?;
    let mut out_file = std::fs::File::create(output)
        .map_err(|e| VmsError::Media(format!("create output: {e}")))?;

    let header = header();
    out_file
        .write_all(&header)
        .map_err(|e| VmsError::Media(format!("write header: {e}")))?;

    // One chunk is read ahead, so the last one is known when it is sealed.
    let mut buf = vec![0u8; CHUNK_SIZE];
    let mut next = vec![0u8; CHUNK_SIZE];
    let mut n = read_chunk(&mut in_file, &mut buf)
        .map_err(|e| VmsError::Media(format!("read chunk: {e}")))?;
    for index in 0u64.. {
        let next_n = if n == CHUNK_SIZE {
            read_chunk(&mut in_file, &mut next)
                .map_err(|e| VmsError::Media(format!("read chunk: {e}")))?
        } else {
            0
        };
        let last = next_n == 0;

        let mut nonce_bytes = [0u8; 12];
        OsRng.fill_bytes(&mut nonce_bytes);
        let ciphertext = cipher
            .encrypt(
                Nonce::from_slice(&nonce_bytes),
                Payload {
                    msg: &buf[..n],
                    aad: &chunk_aad(&header, index, last),
                },
            )
            .map_err(|_| VmsError::Encryption("chunk encryption failed".into()))?;

        out_file
            .write_all(&nonce_bytes)
            .map_err(|e| VmsError::Media(format!("write nonce: {e}")))?;
        out_file
            .write_all(&(ciphertext.len() as u32).to_be_bytes())
            .map_err(|e| VmsError::Media(format!("write ciphertext_len: {e}")))?;
        out_file
            .write_all(&ciphertext)
            .map_err(|e| VmsError::Media(format!("write ciphertext: {e}")))?;

        if last {
            break;
        }
        std::mem::swap(&mut buf, &mut next);
        n = next_n;
    }

    Ok(())
}

/// Decrypts a file written by [`encrypt_file_blocking`] into memory.
pub fn decrypt_file(data: &[u8], key: &[u8; 32]) -> Result<Vec<u8>, VmsError> {
    let bad = |m: &str| VmsError::Encryption(format!("encrypted file: {m}"));
    if data.len() < HEADER_LEN || &data[..4] != MAGIC {
        return Err(bad("not an RFFE file"));
    }
    if data[4] != FORMAT_VERSION {
        return Err(bad("unsupported format version"));
    }
    let header = &data[..HEADER_LEN];
    let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| bad("bad key"))?;
    let mut rest = &data[HEADER_LEN..];
    let mut out = Vec::new();
    for index in 0u64.. {
        if rest.len() < 16 {
            return Err(bad("truncated"));
        }
        let (nonce, tail) = rest.split_at(12);
        let len = u32::from_be_bytes(tail[..4].try_into().unwrap()) as usize;
        let tail = &tail[4..];
        if tail.len() < len {
            return Err(bad("truncated"));
        }
        let (ct, after) = tail.split_at(len);
        let last = after.is_empty();
        let plain = cipher
            .decrypt(
                Nonce::from_slice(nonce),
                Payload {
                    msg: ct,
                    aad: &chunk_aad(header, index, last),
                },
            )
            .map_err(|_| bad("chunk failed to decrypt; wrong key, or reordered or cut off"))?;
        out.extend_from_slice(&plain);
        if last {
            break;
        }
        rest = after;
    }
    Ok(out)
}

fn read_chunk(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut total = 0;
    while total < buf.len() {
        match reader.read(&mut buf[total..]) {
            Ok(0) => break,
            Ok(n) => total += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}

// -- Tests --

#[cfg(test)]
mod tests {
    use super::*;

    fn test_key() -> [u8; 32] {
        [0x42u8; 32]
    }

    fn write_temp(name: &str, content: &[u8]) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, content).unwrap();
        path
    }

    #[test]
    fn round_trip_small() {
        let key = test_key();
        let plaintext = b"hello world - encrypt me";
        let input = write_temp("encrypt_test_input.bin", plaintext);
        let output = std::env::temp_dir().join("encrypt_test_input.bin.enc");

        encrypt_file_blocking(&input, &key, &output).unwrap();

        let raw = std::fs::read(&output).unwrap();
        assert_eq!(&raw[..4], MAGIC);
        assert_eq!(raw[4], FORMAT_VERSION);
        assert_eq!(decrypt_file(&raw, &key).unwrap(), plaintext);

        std::fs::remove_file(&input).ok();
        std::fs::remove_file(&output).ok();
    }

    #[test]
    fn multi_chunk_produces_enc_file() {
        let key = test_key();
        // 2.5 chunks worth of data
        let plaintext = vec![0xABu8; CHUNK_SIZE * 2 + CHUNK_SIZE / 2];
        let input = write_temp("encrypt_multi_chunk.bin", &plaintext);
        let output = std::env::temp_dir().join("encrypt_multi_chunk.bin.enc");

        encrypt_file_blocking(&input, &key, &output).unwrap();

        let raw = std::fs::read(&output).unwrap();
        assert_eq!(decrypt_file(&raw, &key).unwrap(), plaintext);

        std::fs::remove_file(&input).ok();
        std::fs::remove_file(&output).ok();
    }

    /// Byte ranges of each sealed chunk (nonce, length and ciphertext).
    fn chunks(raw: &[u8]) -> Vec<std::ops::Range<usize>> {
        let mut at = HEADER_LEN;
        let mut out = Vec::new();
        while at < raw.len() {
            let len = u32::from_be_bytes(raw[at + 12..at + 16].try_into().unwrap()) as usize;
            out.push(at..at + 16 + len);
            at += 16 + len;
        }
        out
    }

    #[test]
    fn reordered_dropped_or_cut_off_chunks_are_refused() {
        let key = test_key();
        let plaintext: Vec<u8> = (0..CHUNK_SIZE * 3).map(|i| i as u8).collect();
        let input = write_temp("encrypt_tamper.bin", &plaintext);
        let output = std::env::temp_dir().join("encrypt_tamper.bin.enc");
        encrypt_file_blocking(&input, &key, &output).unwrap();
        let raw = std::fs::read(&output).unwrap();
        let c = chunks(&raw);
        assert_eq!(c.len(), 3);
        assert_eq!(decrypt_file(&raw, &key).unwrap(), plaintext);

        let head = &raw[..HEADER_LEN];
        let join = |parts: &[&std::ops::Range<usize>]| {
            let mut v = head.to_vec();
            for r in parts {
                v.extend_from_slice(&raw[(*r).clone()]);
            }
            v
        };
        assert!(decrypt_file(&join(&[&c[1], &c[0], &c[2]]), &key).is_err());
        assert!(decrypt_file(&join(&[&c[0], &c[2]]), &key).is_err());
        assert!(decrypt_file(&join(&[&c[0], &c[1]]), &key).is_err());
        assert!(decrypt_file(&raw, &[0x11u8; 32]).is_err());

        std::fs::remove_file(&input).ok();
        std::fs::remove_file(&output).ok();
    }

    #[test]
    fn an_empty_file_has_one_final_chunk() {
        let key = test_key();
        let input = write_temp("encrypt_empty.bin", b"");
        let output = std::env::temp_dir().join("encrypt_empty.bin.enc");
        encrypt_file_blocking(&input, &key, &output).unwrap();
        let raw = std::fs::read(&output).unwrap();
        assert_eq!(chunks(&raw).len(), 1);
        assert!(decrypt_file(&raw, &key).unwrap().is_empty());
        assert!(decrypt_file(&raw[..HEADER_LEN], &key).is_err());
        std::fs::remove_file(&input).ok();
        std::fs::remove_file(&output).ok();
    }

    #[test]
    fn key_refs_are_plain_names() {
        let check = vms_core::action::check_key_ref;
        for ok in ["default", "site-key_2", "A1"] {
            assert!(check(ok).is_ok(), "{ok}");
        }
        for bad in [
            "",
            "../etc/passwd",
            "a/b",
            "key.b64",
            "with space",
            &"k".repeat(65),
        ] {
            assert!(check(bad).is_err(), "{bad}");
        }
        assert!(resolve_key("../x", Some(test_key())).is_err());
    }

    #[test]
    fn different_keys_produce_different_output() {
        let key_a = [0xAAu8; 32];
        let key_b = [0xBBu8; 32];
        let plaintext = b"determinism check";
        let input = write_temp("encrypt_key_diff.bin", plaintext);
        let out_a = std::env::temp_dir().join("encrypt_key_diff_a.bin.enc");
        let out_b = std::env::temp_dir().join("encrypt_key_diff_b.bin.enc");

        encrypt_file_blocking(&input, &key_a, &out_a).unwrap();
        encrypt_file_blocking(&input, &key_b, &out_b).unwrap();

        let bytes_a = std::fs::read(&out_a).unwrap();
        let bytes_b = std::fs::read(&out_b).unwrap();
        // Nonces are random per chunk, so two encryptions of the same input differ.
        assert_ne!(bytes_a, bytes_b);

        std::fs::remove_file(&input).ok();
        std::fs::remove_file(&out_a).ok();
        std::fs::remove_file(&out_b).ok();
    }
}
