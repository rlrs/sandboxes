//! Incremental UTF-8 decoding with replacement, as CPython's
//! `codecs.getincrementaldecoder("utf-8")(errors="replace")` does it.
//!
//! Both follow Unicode's "substitution of maximal subparts": each maximal
//! invalid subsequence becomes one U+FFFD (`Utf8Error::error_len` is that
//! length). A valid but incomplete sequence at the end of a chunk waits for the
//! next chunk, and becomes one U+FFFD at end of stream. CPython also holds
//! back a truncated surrogate (`ED A0..BF`), so this does too: the text is the
//! same either way, but its split across chunks (events) would differ.

#[derive(Debug, PartialEq, Eq)]
pub struct DecodedChunk {
    pub text: String,
    /// Present only when invalid UTF-8 bytes were replaced in `text`,
    /// preserving the exact raw bytes consumed for this chunk.
    pub raw: Option<Vec<u8>>,
}

#[derive(Debug, Default)]
pub struct Utf8Decoder {
    pending: Vec<u8>,
}

impl Utf8Decoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Decode one chunk; an incomplete trailing sequence is held back.
    pub fn decode(&mut self, input: &[u8]) -> String {
        self.decode_chunk(input).text
    }

    /// End of stream: whatever is held back is replaced.
    pub fn finish(&mut self) -> String {
        self.finish_chunk().text
    }

    /// Decode one chunk and retain raw bytes whenever replacement occurred.
    pub fn decode_chunk(&mut self, input: &[u8]) -> DecodedChunk {
        self.run(input, false)
    }

    /// End of stream: flush any trailing incomplete bytes with raw bytes retained.
    pub fn finish_chunk(&mut self) -> DecodedChunk {
        self.run(&[], true)
    }

    fn run(&mut self, input: &[u8], last: bool) -> DecodedChunk {
        let joined;
        let bytes: &[u8] = if self.pending.is_empty() {
            input
        } else {
            let mut buffer = std::mem::take(&mut self.pending);
            buffer.extend_from_slice(input);
            joined = buffer;
            &joined
        };
        let mut out = String::with_capacity(bytes.len());
        let mut had_replacement = false;
        let mut rest = bytes;
        loop {
            match std::str::from_utf8(rest) {
                Ok(text) => {
                    out.push_str(text);
                    break;
                }
                Err(error) => {
                    let (valid, after) = rest.split_at(error.valid_up_to());
                    out.push_str(std::str::from_utf8(valid).expect("validated prefix"));
                    match error.error_len() {
                        // CPython buffers a truncated surrogate (`ED A0..BF`)
                        // at the end of a non-final chunk (for `surrogatepass`);
                        // it is replaced only once the next byte arrives.
                        Some(_) if !last && after.len() == 2 && after[0] == 0xED && after[1] >= 0xA0 => {
                            self.pending = after.to_vec();
                            break;
                        }
                        Some(length) => {
                            out.push('\u{FFFD}');
                            had_replacement = true;
                            rest = &after[length..];
                        }
                        None if last => {
                            out.push('\u{FFFD}');
                            had_replacement = true;
                            break;
                        }
                        None => {
                            self.pending = after.to_vec();
                            break;
                        }
                    }
                }
            }
        }
        let raw = had_replacement.then(|| bytes[..bytes.len() - self.pending.len()].to_vec());
        DecodedChunk { text: out, raw }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn whole(chunks: &[&[u8]]) -> String {
        let mut decoder = Utf8Decoder::new();
        let mut out = String::new();
        for chunk in chunks {
            out.push_str(&decoder.decode(chunk));
        }
        out + &decoder.finish()
    }

    #[test]
    fn split_code_points_survive() {
        let euro = "€".as_bytes();
        assert_eq!(whole(&[&euro[..1], &euro[1..2], &euro[2..]]), "€");
        assert_eq!(whole(&[b"a\xf0\x9f", b"\x98\x80b"]), "a😀b");
    }

    #[test]
    fn invalid_bytes_are_replaced_by_maximal_subpart() {
        assert_eq!(whole(&[b"\xff"]), "\u{FFFD}");
        // A truncated sequence followed by an ASCII byte is one replacement.
        assert_eq!(whole(&[b"\xe2\x82", b"A"]), "\u{FFFD}A");
        // Surrogates are three replacements.
        assert_eq!(whole(&[b"\xed\xa0\x80"]), "\u{FFFD}\u{FFFD}\u{FFFD}");
        // Truncated at end of stream: one replacement.
        assert_eq!(whole(&[b"x\xf0\x9f\x98"]), "x\u{FFFD}");
    }

    #[test]
    fn decode_chunk_preserves_exact_raw_bytes_across_splits() {
        let chunks: &[&[u8]] = &[b"\x00\x00\x00\x9e\xe2\x82", b"\xac\xed\xa0", b"\x80tail\xf0\x9f"];
        let mut decoder = Utf8Decoder::new();
        let mut reconstructed = Vec::new();
        let mut saw_raw = false;
        let mut saw_plain_utf8 = false;
        for chunk in chunks {
            let decoded = decoder.decode_chunk(chunk);
            if let Some(raw) = decoded.raw {
                saw_raw = true;
                reconstructed.extend_from_slice(&raw);
            } else {
                if !decoded.text.is_empty() {
                    saw_plain_utf8 = true;
                }
                reconstructed.extend_from_slice(decoded.text.as_bytes());
            }
        }
        let tail = decoder.finish_chunk();
        assert!(tail.raw.is_some());
        reconstructed.extend_from_slice(&tail.raw.unwrap());
        let expected: Vec<u8> = chunks.iter().flat_map(|c| c.iter().copied()).collect();
        assert_eq!(reconstructed, expected);
        assert!(saw_raw);
        assert!(saw_plain_utf8);
    }
}
