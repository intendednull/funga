//! Pure-Rust, zero-dependency BLAKE3-256 and attachment Merkle tree.
//!
//! Compiles identically on native targets and `wasm32-unknown-unknown` with panic and indexing
//! lints denied.

const IV: [u32; 8] = [
    0x6A09_E667,
    0xBB67_AE85,
    0x3C6E_F372,
    0xA54F_F53A,
    0x510E_527F,
    0x9B05_688C,
    0x1F83_D9AB,
    0x5BE0_CD19,
];

const CHUNK_START: u32 = 1 << 0;
const CHUNK_END: u32 = 1 << 1;
const PARENT: u32 = 1 << 2;
const ROOT: u32 = 1 << 3;

const BLOCK_LEN: usize = 64;
const CHUNK_LEN: usize = 1024;

#[inline]
fn g(a: &mut u32, b: &mut u32, c: &mut u32, d: &mut u32, mx: u32, my: u32) {
    *a = a.wrapping_add(*b).wrapping_add(mx);
    *d = (*d ^ *a).rotate_right(16);
    *c = c.wrapping_add(*d);
    *b = (*b ^ *c).rotate_right(12);
    *a = a.wrapping_add(*b).wrapping_add(my);
    *d = (*d ^ *a).rotate_right(8);
    *c = c.wrapping_add(*d);
    *b = (*b ^ *c).rotate_right(7);
}

#[inline]
fn round(s: &mut [u32; 16], m: &[u32; 16]) {
    let [
        mut s0,
        mut s1,
        mut s2,
        mut s3,
        mut s4,
        mut s5,
        mut s6,
        mut s7,
        mut s8,
        mut s9,
        mut s10,
        mut s11,
        mut s12,
        mut s13,
        mut s14,
        mut s15,
    ] = *s;
    let [m0, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15] = *m;

    // Columns
    g(&mut s0, &mut s4, &mut s8, &mut s12, m0, m1);
    g(&mut s1, &mut s5, &mut s9, &mut s13, m2, m3);
    g(&mut s2, &mut s6, &mut s10, &mut s14, m4, m5);
    g(&mut s3, &mut s7, &mut s11, &mut s15, m6, m7);
    // Diagonals
    g(&mut s0, &mut s5, &mut s10, &mut s15, m8, m9);
    g(&mut s1, &mut s6, &mut s11, &mut s12, m10, m11);
    g(&mut s2, &mut s7, &mut s8, &mut s13, m12, m13);
    g(&mut s3, &mut s4, &mut s9, &mut s14, m14, m15);

    *s = [s0, s1, s2, s3, s4, s5, s6, s7, s8, s9, s10, s11, s12, s13, s14, s15];
}

#[inline]
fn permute(m: [u32; 16]) -> [u32; 16] {
    let [m0, m1, m2, m3, m4, m5, m6, m7, m8, m9, m10, m11, m12, m13, m14, m15] = m;
    // MSG_PERMUTATION = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8]
    [m2, m6, m3, m10, m7, m0, m4, m13, m1, m11, m12, m5, m9, m14, m15, m8]
}

#[inline]
fn compress(cv: &[u32; 8], block_words: &[u32; 16], counter: u64, block_len: u32, flags: u32) -> [u32; 16] {
    let [c0, c1, c2, c3, c4, c5, c6, c7] = *cv;
    let [iv0, iv1, iv2, iv3, _, _, _, _] = IV;
    let mut state = [
        c0,
        c1,
        c2,
        c3,
        c4,
        c5,
        c6,
        c7,
        iv0,
        iv1,
        iv2,
        iv3,
        counter as u32,
        (counter >> 32) as u32,
        block_len,
        flags,
    ];
    let mut block = *block_words;
    round(&mut state, &block);
    block = permute(block);
    round(&mut state, &block);
    block = permute(block);
    round(&mut state, &block);
    block = permute(block);
    round(&mut state, &block);
    block = permute(block);
    round(&mut state, &block);
    block = permute(block);
    round(&mut state, &block);
    block = permute(block);
    round(&mut state, &block);

    let [
        mut s0,
        mut s1,
        mut s2,
        mut s3,
        mut s4,
        mut s5,
        mut s6,
        mut s7,
        mut s8,
        mut s9,
        mut s10,
        mut s11,
        mut s12,
        mut s13,
        mut s14,
        mut s15,
    ] = state;
    s0 ^= s8;
    s1 ^= s9;
    s2 ^= s10;
    s3 ^= s11;
    s4 ^= s12;
    s5 ^= s13;
    s6 ^= s14;
    s7 ^= s15;
    s8 ^= c0;
    s9 ^= c1;
    s10 ^= c2;
    s11 ^= c3;
    s12 ^= c4;
    s13 ^= c5;
    s14 ^= c6;
    s15 ^= c7;
    [s0, s1, s2, s3, s4, s5, s6, s7, s8, s9, s10, s11, s12, s13, s14, s15]
}

#[inline]
fn first_8_words(out: [u32; 16]) -> [u32; 8] {
    let [w0, w1, w2, w3, w4, w5, w6, w7, ..] = out;
    [w0, w1, w2, w3, w4, w5, w6, w7]
}

#[inline]
fn words_from_le_bytes(block: &[u8; BLOCK_LEN]) -> [u32; 16] {
    let mut words = [0u32; 16];
    let (chunks, _) = block.as_chunks::<4>();
    for (dst, chunk) in words.iter_mut().zip(chunks) {
        *dst = u32::from_le_bytes(*chunk);
    }
    words
}

#[inline]
fn words_to_hash(words: [u32; 8]) -> [u8; 32] {
    let mut out = [0u8; 32];
    let (chunks, _) = out.as_chunks_mut::<4>();
    for (dst, w) in chunks.iter_mut().zip(words) {
        *dst = w.to_le_bytes();
    }
    out
}

#[derive(Clone)]
struct Output {
    input_cv: [u32; 8],
    block_words: [u32; 16],
    counter: u64,
    block_len: u32,
    flags: u32,
}

impl Output {
    fn chaining_value(&self) -> [u32; 8] {
        first_8_words(compress(
            &self.input_cv,
            &self.block_words,
            self.counter,
            self.block_len,
            self.flags,
        ))
    }

    fn root_hash(&self) -> [u8; 32] {
        words_to_hash(first_8_words(compress(
            &self.input_cv,
            &self.block_words,
            self.counter,
            self.block_len,
            self.flags | ROOT,
        )))
    }
}

fn parent_output(left: [u32; 8], right: [u32; 8]) -> Output {
    let [l0, l1, l2, l3, l4, l5, l6, l7] = left;
    let [r0, r1, r2, r3, r4, r5, r6, r7] = right;
    Output {
        input_cv: IV,
        block_words: [l0, l1, l2, l3, l4, l5, l6, l7, r0, r1, r2, r3, r4, r5, r6, r7],
        counter: 0,
        block_len: BLOCK_LEN as u32,
        flags: PARENT,
    }
}

fn parent_cv(left: [u32; 8], right: [u32; 8]) -> [u32; 8] {
    parent_output(left, right).chaining_value()
}

struct ChunkState {
    cv: [u32; 8],
    chunk_counter: u64,
    block: [u8; BLOCK_LEN],
    block_len: u8,
    blocks_compressed: u8,
}

impl ChunkState {
    fn new(chunk_counter: u64) -> Self {
        Self {
            cv: IV,
            chunk_counter,
            block: [0u8; BLOCK_LEN],
            block_len: 0,
            blocks_compressed: 0,
        }
    }

    fn len(&self) -> usize {
        BLOCK_LEN
            .saturating_mul(usize::from(self.blocks_compressed))
            .saturating_add(usize::from(self.block_len))
    }

    fn start_flag(&self) -> u32 {
        if self.blocks_compressed == 0 { CHUNK_START } else { 0 }
    }

    fn update(&mut self, mut input: &[u8]) {
        while !input.is_empty() {
            if usize::from(self.block_len) == BLOCK_LEN {
                let words = words_from_le_bytes(&self.block);
                self.cv = first_8_words(compress(
                    &self.cv,
                    &words,
                    self.chunk_counter,
                    BLOCK_LEN as u32,
                    self.start_flag(),
                ));
                self.blocks_compressed = self.blocks_compressed.saturating_add(1);
                self.block = [0u8; BLOCK_LEN];
                self.block_len = 0;
            }
            let want = BLOCK_LEN.saturating_sub(usize::from(self.block_len));
            let take = want.min(input.len());
            let bl = usize::from(self.block_len);
            if let (Some(dst), Some(src)) = (self.block.get_mut(bl..bl + take), input.get(..take)) {
                dst.copy_from_slice(src);
            }
            self.block_len = self.block_len.saturating_add(take as u8);
            input = input.get(take..).unwrap_or_default();
        }
    }

    fn output(&self) -> Output {
        Output {
            input_cv: self.cv,
            block_words: words_from_le_bytes(&self.block),
            counter: self.chunk_counter,
            block_len: u32::from(self.block_len),
            flags: self.start_flag() | CHUNK_END,
        }
    }
}

/// Streaming pure-Rust BLAKE3-256 hasher.
pub struct Blake3Hasher {
    chunk_state: ChunkState,
    cv_stack: Vec<[u32; 8]>,
}

impl Default for Blake3Hasher {
    fn default() -> Self {
        Self::new()
    }
}

impl Blake3Hasher {
    pub fn new() -> Self {
        Self {
            chunk_state: ChunkState::new(0),
            cv_stack: Vec::with_capacity(54),
        }
    }

    fn add_chunk_cv(&mut self, mut new_cv: [u32; 8], mut total_chunks: u64) {
        while total_chunks & 1 == 0 {
            if let Some(left) = self.cv_stack.pop() {
                new_cv = parent_cv(left, new_cv);
            } else {
                break;
            }
            total_chunks >>= 1;
        }
        self.cv_stack.push(new_cv);
    }

    pub fn update(&mut self, mut input: &[u8]) {
        while !input.is_empty() {
            if self.chunk_state.len() == CHUNK_LEN {
                let cv = self.chunk_state.output().chaining_value();
                let total_chunks = self.chunk_state.chunk_counter.saturating_add(1);
                self.add_chunk_cv(cv, total_chunks);
                self.chunk_state = ChunkState::new(total_chunks);
            }
            let want = CHUNK_LEN.saturating_sub(self.chunk_state.len());
            let take = want.min(input.len());
            let slice = input.get(..take).unwrap_or_default();
            self.chunk_state.update(slice);
            input = input.get(take..).unwrap_or_default();
        }
    }

    pub fn finalize(&self) -> [u8; 32] {
        let mut output = self.chunk_state.output();
        for &left in self.cv_stack.iter().rev() {
            output = parent_output(left, output.chaining_value());
        }
        output.root_hash()
    }
}

/// Compute 32-byte BLAKE3 hash of `data`.
pub fn blake3_hash(data: &[u8]) -> [u8; 32] {
    let mut h = Blake3Hasher::new();
    h.update(data);
    h.finalize()
}

// Attachment Merkle tree:
// Leaves are H(0x00 || chunk_i), internal nodes are H(0x01 || left || right), an unpaired last
// node at any level is carried up unchanged, and root = H(0x02 || LE64(size) || tree_root).

/// Leaf hash `l_i = H(0x00 || chunk_i)`.
pub fn leaf_hash(chunk: &[u8]) -> [u8; 32] {
    let mut h = Blake3Hasher::new();
    h.update(&[0x00]);
    h.update(chunk);
    h.finalize()
}

/// Internal node hash `H(0x01 || left || right)`.
pub fn node_hash(left: &[u8; 32], right: &[u8; 32]) -> [u8; 32] {
    let mut h = Blake3Hasher::new();
    h.update(&[0x01]);
    h.update(left);
    h.update(right);
    h.finalize()
}

/// Root hash `root = H(0x02 || LE64(size) || tree_root)`.
pub fn root_hash(size: u64, tree_root: &[u8; 32]) -> [u8; 32] {
    let mut h = Blake3Hasher::new();
    h.update(&[0x02]);
    h.update(&size.to_le_bytes());
    h.update(tree_root);
    h.finalize()
}

/// Expected byte length of chunk `idx` for a well-formed attachment descriptor.
/// Every chunk except the last has length `chunk_size`; the last has length
/// `size - (n_chunks - 1) * chunk_size`. Returns `None` if `size == 0`, `chunk_size == 0`,
/// `n_chunks != ceil(size / chunk_size)`, or `idx >= n_chunks`.
pub fn expected_chunk_len(size: u64, chunk_size: u64, n_chunks: u64, idx: u64) -> Option<usize> {
    if size == 0 || chunk_size == 0 {
        return None;
    }
    let expected_n = size.div_ceil(chunk_size);
    if n_chunks != expected_n || idx >= n_chunks {
        return None;
    }
    let len_u64 = if idx.saturating_add(1) < n_chunks {
        chunk_size
    } else {
        size.saturating_sub(n_chunks.saturating_sub(1).saturating_mul(chunk_size))
    };
    usize::try_from(len_u64).ok()
}

/// Tree levels from leaves up to the root hash.
pub type MerkleLevels = Vec<Vec<[u8; 32]>>;

/// Per-chunk `(chunk_bytes, sibling_proof)` entries for an attachment.
pub type ChunkProofEntry = (Vec<u8>, Vec<[u8; 32]>);

/// Build all Merkle tree levels bottom-up from `leaves` (unpaired last node carried up unchanged).
/// Returns `(tree_root, levels)` where `levels[0] == leaves`. Returns `None` if `leaves` is empty.
pub fn build_merkle_levels(leaves: Vec<[u8; 32]>) -> Option<([u8; 32], MerkleLevels)> {
    if leaves.is_empty() {
        return None;
    }
    let mut levels: MerkleLevels = Vec::new();
    levels.push(leaves);
    while let Some(last) = levels.last() {
        if last.len() <= 1 {
            break;
        }
        let mut next = Vec::with_capacity(last.len().div_ceil(2));
        for pair in last.chunks(2) {
            match (pair.first(), pair.get(1)) {
                (Some(l), Some(r)) => next.push(node_hash(l, r)),
                (Some(only), None) => next.push(*only),
                _ => {}
            }
        }
        levels.push(next);
    }
    let tree_root = levels.last().and_then(|l| l.first()).copied()?;
    Some((tree_root, levels))
}

/// Extract the Merkle sibling proof for leaf `idx` from precomputed `levels` (leaf level first,
/// omitting levels at which the node has no sibling).
pub fn proof_from_levels(levels: &[Vec<[u8; 32]>], mut idx: usize) -> Vec<[u8; 32]> {
    let mut proof = Vec::new();
    for level in levels {
        if level.len() <= 1 {
            break;
        }
        if idx.is_multiple_of(2) {
            if let Some(right) = level.get(idx.saturating_add(1)) {
                proof.push(*right);
            }
        } else if let Some(left) = level.get(idx.saturating_sub(1)) {
            proof.push(*left);
        }
        idx /= 2;
    }
    proof
}

/// Verify chunk `idx` and its sibling `proof` against `expected_root` and descriptor parameters.
/// Sibling positions are determined by the bits of `idx`, omitting levels with no sibling.
pub fn verify_chunk_proof(
    expected_root: &[u8; 32],
    size: u64,
    chunk_size: u64,
    n_chunks: u64,
    idx: u64,
    chunk: &[u8],
    proof: &[[u8; 32]],
) -> bool {
    let Some(want_len) = expected_chunk_len(size, chunk_size, n_chunks, idx) else {
        return false;
    };
    if chunk.len() != want_len || proof.len() > 64 {
        return false;
    }
    let mut cur = leaf_hash(chunk);
    let mut pos = idx;
    let mut width = n_chunks;
    let mut proof_i: usize = 0;
    while width > 1 {
        if pos.is_multiple_of(2) {
            if pos.saturating_add(1) < width {
                let Some(sib) = proof.get(proof_i) else {
                    return false;
                };
                proof_i = proof_i.saturating_add(1);
                cur = node_hash(&cur, sib);
            }
        } else {
            let Some(sib) = proof.get(proof_i) else {
                return false;
            };
            proof_i = proof_i.saturating_add(1);
            cur = node_hash(sib, &cur);
        }
        pos /= 2;
        width = width.div_ceil(2);
    }
    if proof_i != proof.len() {
        return false;
    }
    &root_hash(size, &cur) == expected_root
}

/// Compute `root` and all per-chunk `(chunk_bytes, proof)` entries for an in-memory attachment slice.
/// Used for small test/driver attachments (large attachments stream via `FileIo` without buffering).
pub fn build_attachment_tree_in_memory(data: &[u8], chunk_size: usize) -> Option<([u8; 32], Vec<ChunkProofEntry>)> {
    if data.is_empty() || chunk_size == 0 {
        return None;
    }
    let chunks: Vec<&[u8]> = data.chunks(chunk_size).collect();
    let leaves: Vec<[u8; 32]> = chunks.iter().map(|c| leaf_hash(c)).collect();
    let (tree_root, levels) = build_merkle_levels(leaves)?;
    let root = root_hash(data.len() as u64, &tree_root);
    let entries = chunks
        .into_iter()
        .enumerate()
        .map(|(i, c)| (c.to_vec(), proof_from_levels(&levels, i)))
        .collect();
    Some((root, entries))
}

// Hex helpers

pub fn hex_encode(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for &b in bytes {
        let hi = usize::from(b >> 4);
        let lo = usize::from(b & 0x0F);
        if let (Some(&c1), Some(&c2)) = (DIGITS.get(hi), DIGITS.get(lo)) {
            out.push(char::from(c1));
            out.push(char::from(c2));
        }
    }
    out
}

pub fn hex_decode(s: &str) -> Result<Vec<u8>, String> {
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return Err(format!("odd hex length {}", bytes.len()));
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let (pairs, _) = bytes.as_chunks::<2>();
    for &[a, b] in pairs {
        let hi = hex_nibble(a).ok_or_else(|| format!("invalid hex byte {a}"))?;
        let lo = hex_nibble(b).ok_or_else(|| format!("invalid hex byte {b}"))?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

pub fn hex_decode_32(s: &str) -> Result<[u8; 32], String> {
    let v = hex_decode(s)?;
    <[u8; 32]>::try_from(v.as_slice()).map_err(|_| format!("expected 32-byte (64-hex) hash, got {} bytes", v.len()))
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pattern_bytes(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    #[test]
    fn blake3_official_test_vectors() -> Result<(), String> {
        let cases: &[(usize, &str)] = &[
            (0, "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"),
            (1, "2d3adedff11b61f14c886e35afa036736dcd87a74d27b5c1510225d0f592e213"),
            (63, "e9bc37a594daad83be9470df7f7b3798297c3d834ce80ba85d6e207627b7db7b"),
            (64, "4eed7141ea4a5cd4b788606bd23f46e212af9cacebacdc7d1f4c6dc7f2511b98"),
            (65, "de1e5fa0be70df6d2be8fffd0e99ceaa8eb6e8c93a63f2d8d1c30ecb6b263dee"),
            (1023, "10108970eeda3eb932baac1428c7a2163b0e924c9a9e25b35bba72b28f70bd11"),
            (1024, "42214739f095a406f3fc83deb889744ac00df831c10daa55189b5d121c855af7"),
            (1025, "d00278ae47eb27b34faecf67b4fe263f82d5412916c1ffd97c8cb7fb814b8444"),
            (2048, "e776b6028c7cd22a4d0ba182a8bf62205d2ef576467e838ed6f2529b85fba24a"),
            (2049, "5f4d72f40d7a5f82b15ca2b2e44b1de3c2ef86c426c95c1af0b6879522563030"),
            (3073, "7124b49501012f81cc7f11ca069ec9226cecb8a2c850cfe644e327d22d3e1cd3"),
            (4097, "9b4052b38f1c5fc8b1f9ff7ac7b27cd242487b3d890d15c96a1c25b8aa0fb995"),
            (8193, "bab6c09cb8ce8cf459261398d2e7aef35700bf488116ceb94a36d0f5f1b7bc3b"),
            (
                31744,
                "62b6960e1a44bcc1eb1a611a8d6235b6b4b78f32e7abc4fb4c6cdcce94895c47",
            ),
        ];
        for &(len, expected) in cases {
            let got = hex_encode(&blake3_hash(&pattern_bytes(len)));
            if got != expected {
                return Err(format!("blake3(pattern({len})): got {got}, expected {expected}"));
            }
        }
        let abc = hex_encode(&blake3_hash(b"abc"));
        if abc != "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85" {
            return Err(format!("blake3(\"abc\") mismatch: {abc}"));
        }
        // Check attachment Merkle tree root and proof vectors on 8 distinct shapes
        let tree_cases: &[(usize, usize, &str, usize, &[&str])] = &[
            (
                1,
                1,
                "43d5d81d25e8b97796538e36728914bfd40c06fc2b90d5e10f215863e823bd8a",
                0,
                &[],
            ),
            (
                5,
                1,
                "16099bba7c8689eb046a85f96e13a0a94af10c5e1d2f7314d691f3e32cc0db4e",
                4,
                &["1ca3d0af7d87326223a1959c3a557cf4a73eb534e3d1aed29b1e61bcbf22a086"],
            ),
            (
                100,
                7,
                "2f209d8f6cbdbd3a090468c7e3d5cb9fd7feeb3679477936967031c41ba650b1",
                13,
                &[
                    "bc11ca0348c8e1c3ad529f8198a07e0b0b8027eea7dacec80746ac4aad44e38d",
                    "86472f338da5b197a2b9705b2c1d75377c42c4d6b8d83dcc8d62ae7fcf475b49",
                    "5e8e44c6140b885a389867497d05d95bdfe698dd43f4083f67eae8c2dfbc495a",
                    "5d87da72bd335047e9d4afec747cf378df7490b7f2b0b3fce264cb4de502778e",
                ],
            ),
            (
                65,
                64,
                "683743bf750de54d7496a06199ba3e53a0b942a0288b21a40924596d5db14376",
                1,
                &["337aa8b86bb4ec4057747a2c98a2737f12e764d1385bc8d84ab3553f99494332"],
            ),
            (
                300,
                32,
                "f79caf959094c2ee0889b21fdf939985f8ec8db4d5e6a55f1185cab0d7cf2d6c",
                8,
                &[
                    "cdfa6e132c1437bfea316f35c9d11154be80a8f0ecd4299e5d489a8b500b583a",
                    "3d9bd13fa3bba10df12844025a318f9ee44e1f2f499fa8a6a821e0609aefdecf",
                ],
            ),
            (
                1000,
                96,
                "8f4fdd8c54833be3016c55388451b6358a1d6a412ad1a88928086190a1e8a6b9",
                6,
                &[
                    "f2786dde668c208da2bf463c80d3279b93be51d57da5f51d9c4b947c60ecc1ae",
                    "7ce266900f498e28a7e0bae808f4283034cae385f704af4b4a8452a20f67f76c",
                    "b63fdd2f7923c4c3f56592f1592efe5e62e0dcef1d06f1234fd7ffc1dafbe8c1",
                    "e4414936e6ab8cc76b4b776be2ba610742fefcc62c34ecf3fdcdb31faa01d733",
                ],
            ),
            (
                2049,
                1024,
                "1293c721be1289f1c9984d00b2d8ee3f0f25bd0be903b8ce09fd04876e2ff3ac",
                2,
                &["749c070fcb774ebaa2368a1dc88830a8d0f66c22eee408897209991437f95971"],
            ),
            (
                4096,
                1500,
                "1330db396ac3d700d6d1c853e1052121e52fbb5862f58397af1de6af0a730918",
                1,
                &[
                    "2ee696afa1b361b678774c3884b767666b4278f8fe5da972c179dbe218fee12f",
                    "b4cfd7ab0dd5e20ad065ac48ac3fd16bd8849decde51bd044b3a87bfc537cb95",
                ],
            ),
        ];
        for &(n, cs, want_root, k, want_proof) in tree_cases {
            let data = pattern_bytes(n);
            let (root, entries) =
                build_attachment_tree_in_memory(&data, cs).ok_or_else(|| format!("tree build failed n={n} cs={cs}"))?;
            let got_root = hex_encode(&root);
            if got_root != want_root {
                return Err(format!(
                    "tree root mismatch n={n} cs={cs}: got {got_root}, want {want_root}"
                ));
            }
            let Some((_, proof)) = entries.get(k) else {
                return Err(format!("missing entry k={k} for n={n} cs={cs}"));
            };
            let got_proof: Vec<String> = proof.iter().map(|h| hex_encode(h)).collect();
            let want_vec: Vec<String> = want_proof.iter().map(|s| (*s).to_string()).collect();
            if got_proof != want_vec {
                return Err(format!(
                    "proof mismatch n={n} cs={cs} k={k}: got {got_proof:?}, want {want_vec:?}"
                ));
            }
        }
        Ok(())
    }

    #[test]
    fn merkle_tree_shapes_and_all_6_corruptions() -> Result<(), String> {
        for &(size, chunk_size) in &[(1usize, 64usize), (64, 64), (65, 64), (193, 64), (500, 64), (1000, 64)] {
            let data = pattern_bytes(size);
            let (root, entries) = build_attachment_tree_in_memory(&data, chunk_size)
                .ok_or_else(|| format!("tree build failed for size={size}"))?;
            let n_chunks = entries.len() as u64;
            for (i, (bytes, proof)) in entries.iter().enumerate() {
                let idx = i as u64;
                if !verify_chunk_proof(&root, size as u64, chunk_size as u64, n_chunks, idx, bytes, proof) {
                    return Err(format!("valid chunk failed verify: size={size} idx={idx}"));
                }
                // 1. flip
                let mut flipped = bytes.clone();
                if let Some(b0) = flipped.first_mut() {
                    *b0 ^= 0x01;
                }
                if verify_chunk_proof(&root, size as u64, chunk_size as u64, n_chunks, idx, &flipped, proof) {
                    return Err(format!("flip accepted for size={size} idx={idx}"));
                }
                // 2. truncate
                let mut trunc = bytes.clone();
                let _ = trunc.pop();
                if verify_chunk_proof(&root, size as u64, chunk_size as u64, n_chunks, idx, &trunc, proof) {
                    return Err(format!("truncate accepted for size={size} idx={idx}"));
                }
                // 3. extend
                let mut ext = bytes.clone();
                ext.push(0x00);
                if verify_chunk_proof(&root, size as u64, chunk_size as u64, n_chunks, idx, &ext, proof) {
                    return Err(format!("extend accepted for size={size} idx={idx}"));
                }
                // 4. index
                if verify_chunk_proof(&root, size as u64, chunk_size as u64, n_chunks, idx + 1, bytes, proof) {
                    return Err(format!("wrong index accepted for size={size} idx={idx}"));
                }
                // 5. past_end
                if verify_chunk_proof(&root, size as u64, chunk_size as u64, n_chunks, 1_000_000, bytes, proof) {
                    return Err(format!("past_end accepted for size={size} idx={idx}"));
                }
                // 6. proof
                let mut bad_proof = proof.clone();
                if let Some(first) = bad_proof.first_mut() {
                    if let Some(b0) = first.first_mut() {
                        *b0 ^= 0x01;
                    }
                } else {
                    bad_proof.push([0u8; 32]);
                }
                if verify_chunk_proof(&root, size as u64, chunk_size as u64, n_chunks, idx, bytes, &bad_proof) {
                    return Err(format!("bad proof accepted for size={size} idx={idx}"));
                }
            }
        }
        Ok(())
    }
}
