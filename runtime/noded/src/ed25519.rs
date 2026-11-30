//! Pure-Rust RFC 8032 Ed25519 signature verification and trusted producer key
//! loading (`sandboxes/environment_config.py::load_trusted_keys`).
//!
//! Verification-only, built on `sha2::Sha512` with zero additional crate
//! dependencies.

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;

use sha2::{Digest, Sha256, Sha512};

const MAX_TRUSTED_KEYS_BYTES: u64 = 64 * 1024;

// --- Field element modulo p = 2^255 - 19 using 5 limbs of 51 bits ---

const MASK51: u64 = (1u64 << 51) - 1;

#[derive(Clone, Copy, Debug)]
struct Fe([u64; 5]);

impl Fe {
    const ZERO: Fe = Fe([0, 0, 0, 0, 0]);
    const ONE: Fe = Fe([1, 0, 0, 0, 0]);

    fn from_u64(v: u64) -> Fe {
        Fe([v & MASK51, v >> 51, 0, 0, 0])
    }

    /// Decode 32 little-endian bytes (clearing top bit 255 as per RFC 8032,
    /// returning `None` if the 255-bit integer is `>= p`).
    fn from_bytes_canonical(bytes: &[u8; 32]) -> Option<(Fe, u8)> {
        let sign = (bytes[31] >> 7) & 1;
        let mut b = *bytes;
        b[31] &= 0x7f;
        let load8 = |off: usize| -> u64 {
            u64::from_le_bytes(b[off..off + 8].try_into().unwrap())
        };
        let l0 = load8(0) & MASK51;
        let l1 = (load8(6) >> 3) & MASK51;
        let l2 = (load8(12) >> 6) & MASK51;
        let l3 = (load8(19) >> 1) & MASK51;
        let l4 = (load8(24) >> 12) & MASK51;
        // Canonical check: integer < 2^255 - 19.
        // If l1..l4 are all MASK51 and l0 >= MASK51 - 18 (= 2^51 - 19), reject.
        if l1 == MASK51 && l2 == MASK51 && l3 == MASK51 && l4 == MASK51 && l0 >= MASK51 - 18 {
            return None;
        }
        Some((Fe([l0, l1, l2, l3, l4]), sign))
    }

    fn reduce_partial(mut t: [u128; 5]) -> Fe {
        for _ in 0..2 {
            let c0 = t[0] >> 51;
            t[0] &= u128::from(MASK51);
            t[1] += c0;
            let c1 = t[1] >> 51;
            t[1] &= u128::from(MASK51);
            t[2] += c1;
            let c2 = t[2] >> 51;
            t[2] &= u128::from(MASK51);
            t[3] += c2;
            let c3 = t[3] >> 51;
            t[3] &= u128::from(MASK51);
            t[4] += c3;
            let c4 = t[4] >> 51;
            t[4] &= u128::from(MASK51);
            t[0] += c4 * 19;
        }
        Fe([t[0] as u64, t[1] as u64, t[2] as u64, t[3] as u64, t[4] as u64])
    }

    fn canonical(self) -> [u64; 5] {
        let mut h = Self::reduce_partial([
            u128::from(self.0[0]),
            u128::from(self.0[1]),
            u128::from(self.0[2]),
            u128::from(self.0[3]),
            u128::from(self.0[4]),
        ])
        .0;
        // Compute q = (h + 19) >> 255
        let mut q = (h[0] + 19) >> 51;
        q = (h[1] + q) >> 51;
        q = (h[2] + q) >> 51;
        q = (h[3] + q) >> 51;
        q = (h[4] + q) >> 51;
        h[0] += 19 * q;
        let c0 = h[0] >> 51;
        h[0] &= MASK51;
        h[1] += c0;
        let c1 = h[1] >> 51;
        h[1] &= MASK51;
        h[2] += c1;
        let c2 = h[2] >> 51;
        h[2] &= MASK51;
        h[3] += c2;
        let c3 = h[3] >> 51;
        h[3] &= MASK51;
        h[4] += c3;
        h[4] &= MASK51;
        h
    }

    fn to_bytes(self) -> [u8; 32] {
        let h = self.canonical();
        let mut out = [0u8; 32];
        let mut acc: u128 = 0;
        let mut bits = 0u32;
        let mut idx = 0usize;
        for limb in h {
            acc |= u128::from(limb) << bits;
            bits += 51;
            while bits >= 8 && idx < 32 {
                out[idx] = (acc & 0xff) as u8;
                acc >>= 8;
                bits -= 8;
                idx += 1;
            }
        }
        if idx < 32 {
            out[idx] = (acc & 0xff) as u8;
        }
        out
    }

    fn is_zero(self) -> bool {
        self.canonical() == [0, 0, 0, 0, 0]
    }

    fn is_odd(self) -> u8 {
        (self.canonical()[0] & 1) as u8
    }

    fn eq_fe(self, other: Fe) -> bool {
        self.canonical() == other.canonical()
    }

    fn add(self, rhs: Fe) -> Fe {
        Self::reduce_partial([
            u128::from(self.0[0]) + u128::from(rhs.0[0]),
            u128::from(self.0[1]) + u128::from(rhs.0[1]),
            u128::from(self.0[2]) + u128::from(rhs.0[2]),
            u128::from(self.0[3]) + u128::from(rhs.0[3]),
            u128::from(self.0[4]) + u128::from(rhs.0[4]),
        ])
    }

    fn sub(self, rhs: Fe) -> Fe {
        // Add 2*p before subtracting rhs (each limb of rhs < 2^52).
        const TWO_P: [u128; 5] = [
            2 * ((1u128 << 51) - 19),
            2 * ((1u128 << 51) - 1),
            2 * ((1u128 << 51) - 1),
            2 * ((1u128 << 51) - 1),
            2 * ((1u128 << 51) - 1),
        ];
        Self::reduce_partial([
            u128::from(self.0[0]) + TWO_P[0] - u128::from(rhs.0[0]),
            u128::from(self.0[1]) + TWO_P[1] - u128::from(rhs.0[1]),
            u128::from(self.0[2]) + TWO_P[2] - u128::from(rhs.0[2]),
            u128::from(self.0[3]) + TWO_P[3] - u128::from(rhs.0[3]),
            u128::from(self.0[4]) + TWO_P[4] - u128::from(rhs.0[4]),
        ])
    }

    fn neg(self) -> Fe {
        Fe::ZERO.sub(self)
    }

    fn mul(self, rhs: Fe) -> Fe {
        let a = self.0.map(u128::from);
        let b = rhs.0.map(u128::from);
        let b1_19 = b[1] * 19;
        let b2_19 = b[2] * 19;
        let b3_19 = b[3] * 19;
        let b4_19 = b[4] * 19;
        let t = [
            a[0] * b[0] + a[1] * b4_19 + a[2] * b3_19 + a[3] * b2_19 + a[4] * b1_19,
            a[0] * b[1] + a[1] * b[0] + a[2] * b4_19 + a[3] * b3_19 + a[4] * b2_19,
            a[0] * b[2] + a[1] * b[1] + a[2] * b[0] + a[3] * b4_19 + a[4] * b3_19,
            a[0] * b[3] + a[1] * b[2] + a[2] * b[1] + a[3] * b[0] + a[4] * b4_19,
            a[0] * b[4] + a[1] * b[3] + a[2] * b[2] + a[3] * b[1] + a[4] * b[0],
        ];
        Self::reduce_partial(t)
    }

    fn square(self) -> Fe {
        self.mul(self)
    }

    fn pow_bytes_le(self, exp: &[u8; 32]) -> Fe {
        let mut acc = Fe::ONE;
        let mut base = self;
        for &byte in exp {
            for bit in 0..8 {
                if (byte >> bit) & 1 == 1 {
                    acc = acc.mul(base);
                }
                base = base.square();
            }
        }
        acc
    }

    /// Multiplicative inverse: `self^(p - 2) mod p`.
    fn invert(self) -> Fe {
        // p - 2 = 2^255 - 21
        let mut exp = [0xffu8; 32];
        exp[0] = 0xeb; // 256 - 21 = 235 = 0xeb
        exp[31] = 0x7f;
        self.pow_bytes_le(&exp)
    }
}

fn fe_d() -> Fe {
    // d = -121665 / 121666 mod p
    Fe::from_u64(121_665).neg().mul(Fe::from_u64(121_666).invert())
}

fn fe_sqrt_m1() -> Fe {
    // sqrt(-1) = 2^((p - 1) / 4) mod p = 2^(2^253 - 5) mod p
    let mut exp = [0xffu8; 32];
    exp[0] = 0xfb; // 256 - 5 = 251 = 0xfb
    exp[31] = 0x1f;
    Fe::from_u64(2).pow_bytes_le(&exp)
}

// --- Extended twisted Edwards coordinates (X:Y:Z:T) where x=X/Z, y=Y/Z, xy=T/Z ---

#[derive(Clone, Copy)]
struct Point {
    x: Fe,
    y: Fe,
    z: Fe,
    t: Fe,
}

impl Point {
    const IDENTITY: Point = Point { x: Fe::ZERO, y: Fe::ONE, z: Fe::ONE, t: Fe::ZERO };

    fn base() -> Point {
        // B_y = 4/5 mod p, B_x even (sign bit 0).
        let y = Fe::from_u64(4).mul(Fe::from_u64(5).invert());
        let mut bytes = y.to_bytes();
        bytes[31] &= 0x7f;
        Point::decompress(&bytes).expect("RFC 8032 base point")
    }

    fn decompress(bytes: &[u8; 32]) -> Option<Point> {
        let (y, sign) = Fe::from_bytes_canonical(bytes)?;
        let y2 = y.square();
        let u = y2.sub(Fe::ONE);
        let v = fe_d().mul(y2).add(Fe::ONE);
        // Candidate x = u * v^3 * (u * v^7)^((p - 5) / 8)
        let v3 = v.square().mul(v);
        let v7 = v3.square().mul(v);
        let mut exp = [0xffu8; 32];
        exp[0] = 0xfd; // (2^255 - 24) / 8 = 2^252 - 3 -> low byte 0xfd, high byte 0x0f
        exp[31] = 0x0f;
        let mut x = u.mul(v3).mul(u.mul(v7).pow_bytes_le(&exp));
        let vx2 = v.mul(x.square());
        if !vx2.eq_fe(u) {
            if vx2.eq_fe(u.neg()) {
                x = x.mul(fe_sqrt_m1());
            } else {
                return None;
            }
        }
        if x.is_zero() && sign == 1 {
            return None;
        }
        if x.is_odd() != sign {
            x = x.neg();
        }
        Some(Point { x, y, z: Fe::ONE, t: x.mul(y) })
    }

    fn add(self, other: Point) -> Point {
        // RFC 8032 §5.1.4 unified extended coordinates addition.
        let a = self.y.sub(self.x).mul(other.y.sub(other.x));
        let b = self.y.add(self.x).mul(other.y.add(other.x));
        let c = self.t.mul(fe_d().add(fe_d())).mul(other.t);
        let d = self.z.add(self.z).mul(other.z);
        let e = b.sub(a);
        let f = d.sub(c);
        let g = d.add(c);
        let h = b.add(a);
        Point { x: e.mul(f), y: g.mul(h), z: f.mul(g), t: e.mul(h) }
    }

    fn double(self) -> Point {
        self.add(self)
    }

    fn scalar_mul_le(self, scalar: &[u8]) -> Point {
        let mut acc = Point::IDENTITY;
        let mut cur = self;
        for &byte in scalar {
            for bit in 0..8 {
                if (byte >> bit) & 1 == 1 {
                    acc = acc.add(cur);
                }
                cur = cur.double();
            }
        }
        acc
    }

    fn eq_point(self, other: Point) -> bool {
        // X1*Z2 == X2*Z1 and Y1*Z2 == Y2*Z1
        self.x.mul(other.z).eq_fe(other.x.mul(self.z)) && self.y.mul(other.z).eq_fe(other.y.mul(self.z))
    }
}

/// Group order L in little-endian bytes.
const ORDER_L: [u8; 32] = [
    0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde, 0x14,
    0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10,
];

fn scalar_less_than_l(s: &[u8; 32]) -> bool {
    for i in (0..32).rev() {
        if s[i] < ORDER_L[i] {
            return true;
        }
        if s[i] > ORDER_L[i] {
            return false;
        }
    }
    false
}

/// Verify an RFC 8032 Ed25519 signature.
pub fn verify(public_key: &[u8; 32], message: &[u8], signature: &[u8; 64]) -> bool {
    let r_bytes: [u8; 32] = signature[0..32].try_into().unwrap();
    let s_bytes: [u8; 32] = signature[32..64].try_into().unwrap();
    if !scalar_less_than_l(&s_bytes) {
        return false;
    }
    let Some(a) = Point::decompress(public_key) else { return false };
    let Some(r) = Point::decompress(&r_bytes) else { return false };

    let mut hasher = Sha512::new();
    hasher.update(r_bytes);
    hasher.update(public_key);
    hasher.update(message);
    let h = hasher.finalize();

    // Check [8]([S]B) == [8](R + [h]A) (cofactorless RFC 8032 equation; since
    // [8]([L]P) == O for every curve point P, 512-bit h needs no reduction).
    let lhs = Point::base().scalar_mul_le(&s_bytes).double().double().double();
    let rhs = r.add(a.scalar_mul_le(&h)).double().double().double();
    lhs.eq_point(rhs)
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
