//! RFC 8032 Ed25519 signature verification (via `ring`) and trusted producer
//! key loading (`sandboxes/environment_config.py::load_trusted_keys`).

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

use ring::signature::{ED25519, UnparsedPublicKey};
use sha2::{Digest, Sha256};

const MAX_TRUSTED_KEYS_BYTES: u64 = 64 * 1024;

/// Verify an RFC 8032 Ed25519 signature.
pub fn verify(public_key: &[u8; 32], message: &[u8], signature: &[u8; 64]) -> bool {
    UnparsedPublicKey::new(&ED25519, public_key).verify(message, signature).is_ok()
}

/// Strict RFC 4648 base64 decoder (`base64.b64decode(..., validate=True)`).
pub fn decode_base64_strict(input: &str) -> Result<Vec<u8>, String> {
    let bytes = input.as_bytes();
    if bytes.len() % 4 != 0 {
        return Err("invalid base64 length".into());
    }
    let decode_char = |b: u8| -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' => Some(62),
            b'/' => Some(63),
            _ => None,
        }
    };
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for (idx, chunk) in bytes.chunks_exact(4).enumerate() {
        let is_last = (idx + 1) * 4 == bytes.len();
        let a = decode_char(chunk[0]).ok_or("invalid base64 character")?;
        let b = decode_char(chunk[1]).ok_or("invalid base64 character")?;
        match (chunk[2], chunk[3]) {
            (b'=', b'=') if is_last => {
                out.push((a << 2) | (b >> 4));
            }
            (c, b'=') if is_last => {
                let c = decode_char(c).ok_or("invalid base64 character")?;
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
            }
            (c, d) => {
                let c = decode_char(c).ok_or("invalid base64 character")?;
                let d = decode_char(d).ok_or("invalid base64 character")?;
                out.push((a << 2) | (b >> 4));
                out.push((b << 4) | (c >> 2));
                out.push((c << 6) | d);
            }
        }
    }
    Ok(out)
}

pub fn content_digest(bytes: &[u8]) -> String {
    let hex: String = Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect();
    format!("sha256:{hex}")
}

/// Port of `sandboxes/environment_config.py::load_trusted_keys`.
pub fn load_trusted_keys(path: &Path) -> Result<HashMap<String, [u8; 32]>, String> {
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|e| format!("cannot open trusted keys {}: {e}", path.display()))?;
    let meta = file.metadata().map_err(|e| e.to_string())?;
    let euid = unsafe { libc::geteuid() };
    if !meta.file_type().is_file() || (meta.uid() != 0 && meta.uid() != euid) || (meta.mode() & 0o022 != 0) {
        return Err("environment producer trust file must be owned and not writable by others".into());
    }
    let mut data = Vec::new();
    file.by_ref()
        .take(MAX_TRUSTED_KEYS_BYTES + 1)
        .read_to_end(&mut data)
        .map_err(|e| e.to_string())?;
    if data.len() as u64 > MAX_TRUSTED_KEYS_BYTES {
        return Err("environment producer trust file exceeds its bound".into());
    }
    let raw: serde_json::Value =
        serde_json::from_slice(&data).map_err(|e| format!("invalid trusted keys JSON: {e}"))?;
    let Some(map) = raw.as_object() else {
        return Err("environment producer trust must be a nonempty key mapping".into());
    };
    if map.is_empty() {
        return Err("environment producer trust must be a nonempty key mapping".into());
    }
    let mut keys = HashMap::with_capacity(map.len());
    for (identity, value) in map {
        let Some(encoded) = value.as_str() else {
            return Err("environment producer key must be a base64 string".into());
        };
        let decoded = decode_base64_strict(encoded)?;
        if decoded.len() != 32 || content_digest(&decoded) != *identity {
            return Err("environment producer key identity mismatch".into());
        }
        let key: [u8; 32] = decoded.try_into().unwrap();
        keys.insert(identity.clone(), key);
    }
    Ok(keys)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
    }

    #[test]
    fn rfc8032_test_vectors_verify_and_mutations_fail() {
        // RFC 8032 §7.1 TEST 1 (empty message)
        let pk1: [u8; 32] = hex("d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a").try_into().unwrap();
        let sig1: [u8; 64] = hex(
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155\
             5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
        )
        .try_into()
        .unwrap();
        assert!(verify(&pk1, b"", &sig1));
        assert!(!verify(&pk1, b"x", &sig1));
        let mut bad_sig = sig1;
        bad_sig[0] ^= 1;
        assert!(!verify(&pk1, b"", &bad_sig));

        // RFC 8032 §7.1 TEST 2 (1-byte message 0x72)
        let pk2: [u8; 32] = hex("3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c").try_into().unwrap();
        let sig2: [u8; 64] = hex(
            "92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da\
             085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00",
        )
        .try_into()
        .unwrap();
        assert!(verify(&pk2, &[0x72], &sig2));
        assert!(!verify(&pk2, &[0x73], &sig2));

        // RFC 8032 §7.1 TEST 3 (2-byte message 0xaf 0x82)
        let pk3: [u8; 32] = hex("fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025").try_into().unwrap();
        let sig3: [u8; 64] = hex(
            "6291d657deec24024827e69c3abe01a30ce548a284743a445e3680d7db5ac3ac\
             18ff9b538d16f290ae67f760984dc6594a7c15e9716ed28dc027beceea1ec40a",
        )
        .try_into()
        .unwrap();
        assert!(verify(&pk3, &[0xaf, 0x82], &sig3));

        // Non-canonical S == L must be rejected.
        const ORDER_L: [u8; 32] = [
            0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde, 0x14,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10,
        ];
        let mut bad_s = sig1;
        bad_s[32..64].copy_from_slice(&ORDER_L);
        assert!(!verify(&pk1, b"", &bad_s));
    }

    #[test]
    fn base64_and_trusted_keys_load() {
        assert_eq!(decode_base64_strict("SGVsbG8=").unwrap(), b"Hello");
        assert!(decode_base64_strict("not-base64!").is_err());
        let dir = std::env::temp_dir().join(format!("noded-keys-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let key_path = dir.join("trusted.json");
        let raw_key = [7u8; 32];
        let digest = content_digest(&raw_key);
        // Base64 of 32 bytes of 0x07
        let b64 = "BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=";
        assert_eq!(decode_base64_strict(b64).unwrap(), raw_key);
        std::fs::write(&key_path, format!("{{\"{digest}\":\"{b64}\"}}")).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        let keys = load_trusted_keys(&key_path).unwrap();
        assert_eq!(keys.get(&digest), Some(&raw_key));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
