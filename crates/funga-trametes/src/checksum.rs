//! The checksum of everything that is stored: CRC-32C (Castagnoli).

fn crc_table() -> &'static [u32; 256] {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    TABLE.get_or_init(|| {
        let mut table = [0u32; 256];
        for (i, slot) in table.iter_mut().enumerate() {
            let mut c = i as u32;
            for _ in 0..8 {
                c = if c & 1 != 0 { 0x82f6_3b78 ^ (c >> 1) } else { c >> 1 };
            }
            *slot = c;
        }
        table
    })
}

/// Of the parts as if they were one.
pub(crate) fn crc32c(parts: &[&[u8]]) -> u32 {
    let table = crc_table();
    let mut c = !0u32;
    for part in parts {
        for &b in *part {
            let i = ((c ^ u32::from(b)) & 0xff) as usize;
            c = table.get(i).copied().unwrap_or(0) ^ (c >> 8);
        }
    }
    !c
}

#[cfg(test)]
mod tests {
    #[test]
    fn it_is_crc_32c() {
        assert_eq!(super::crc32c(&[b"123456789"]), 0xe306_9283);
        assert_eq!(super::crc32c(&[b"1234", b"", b"56789"]), 0xe306_9283);
    }
}
