pub(crate) mod block;
pub(crate) mod block_v2;
pub(crate) mod row;
pub(crate) mod row_codec_v2;
pub(crate) mod sst;
pub(crate) mod sst_index;

/// Returns the length of the common prefix of two byte slices.
///
/// It first compares 128-byte chunks, then the bytes of the first chunk that
/// differs. This is faster than a byte-by-byte compare for long prefixes.
/// Details: https://users.rust-lang.org/t/how-to-find-common-prefix-of-two-byte-slices-effectively/25815/4
pub(crate) fn compute_prefix(lhs: &[u8], rhs: &[u8]) -> usize {
    compute_prefix_chunks::<128>(lhs, rhs)
}

fn compute_prefix_chunks<const N: usize>(lhs: &[u8], rhs: &[u8]) -> usize {
    let off = std::iter::zip(lhs.chunks_exact(N), rhs.chunks_exact(N))
        .take_while(|(a, b)| a == b)
        .count()
        * N;
    off + std::iter::zip(&lhs[off..], &rhs[off..])
        .take_while(|(a, b)| a == b)
        .count()
}

#[cfg(test)]
mod tests {
    use super::compute_prefix;

    #[test]
    fn test_prefix_computing() {
        assert_eq!(compute_prefix(b"1", b"11"), 1);
        assert_eq!(compute_prefix(b"222", b"111"), 0);
        assert_eq!(compute_prefix(b"1234567", b"123456789"), 7);
        let long = [7u8; 300];
        let mut other = long;
        other[200] = 8;
        assert_eq!(compute_prefix(&long, &other), 200);
        assert_eq!(compute_prefix(&long, &long[..256]), 256);
    }
}
