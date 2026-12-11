// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.
// Record framing and decoder contexts follow Mirakurun's GGuideDecoder.

use std::io::Read;

use des::cipher::{BlockDecrypt, KeyInit};
use flate2::read::ZlibDecoder;

const MAX_MODULE_BYTES: usize = 8 * 1024 * 1024;
const MAX_RECORD_BYTES: u64 = 4 * 1024 * 1024;
const MAX_DECODED_BYTES: usize = 32 * 1024 * 1024;

pub struct Record {
    pub offset: usize,
    pub kind: u8,
    pub metadata: Vec<u8>,
    pub plaintext: Vec<u8>,
}

// Match Mirakurun's obfuscated key material and its decoder contexts.
pub fn decoder_contexts() -> [[u8; 8]; 3] {
    let mut primary = [0xb1u8, 0x38, 0x97, 0x43, 0xb0, 0xa9, 0xdb, 0x8f];
    primary.reverse();
    for (index, byte) in primary.iter_mut().enumerate() {
        *byte ^= 0xa5 ^ (0x39u8.wrapping_add((index as u8).wrapping_mul(17)));
    }
    let mut contexts = [primary; 3];
    contexts[1][6..].copy_from_slice(&(0x2701u16 ^ 0xa5a5).to_be_bytes());
    contexts[2][6..].copy_from_slice(&(0xa7c1u16 ^ 0xa5a5).to_be_bytes());
    contexts
}

pub fn decode_records(data: &[u8]) -> anyhow::Result<Vec<Record>> {
    anyhow::ensure!(
        data.len() <= MAX_MODULE_BYTES,
        "G Guide module exceeds size limit"
    );
    if data.len() < 28
        || u16::from_be_bytes([data[0], data[1]]) != 14
        || !data[4..15]
            .iter()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
    {
        return Ok(Vec::new());
    }
    anyhow::ensure!(
        data[16..18] == [0x0d, 0x7f],
        "invalid G Guide module prefix"
    );
    let contexts = decoder_contexts();
    let mut selected = 0;
    // An uncompressed channel index identifies the active context before
    // other uncompressed records are decoded, as in Mirakurun.
    let mut position = 28;
    while position + 15 <= data.len() && data[position] == 0x0d {
        let metadata_len = data[position + 8] as usize;
        let start = position + 15 + metadata_len;
        if metadata_len > 8 || start > data.len() {
            break;
        }
        let flags = u16::from_be_bytes([
            data[position + 9 + metadata_len],
            data[position + 10 + metadata_len],
        ]);
        let end = start + (flags as usize & 0x3fff) * 8;
        if end > data.len() || end <= start {
            break;
        }
        if data[position + 1] == 0xf3 && flags >> 14 == 0 {
            let logical_len = u16::from_be_bytes([
                data[position + 13 + metadata_len],
                data[position + 14 + metadata_len],
            ]) as usize;
            if logical_len > end - start {
                break;
            }
            let mut best = 0;
            for index in 0..contexts.len() {
                let mut plaintext = data[start..end].to_vec();
                let cipher = des::Des::new_from_slice(&contexts[index]).unwrap();
                for block in plaintext.chunks_exact_mut(8) {
                    cipher.decrypt_block(block.into());
                }
                let count = channel_index_count(&plaintext[..logical_len]);
                if count > best {
                    best = count;
                    selected = index;
                }
            }
            break;
        }
        position = end;
    }
    let mut records = Vec::new();
    let mut offset = 28;
    let mut decoded_bytes = 0;
    while offset < data.len() {
        anyhow::ensure!(
            offset + 15 <= data.len()
                && data[offset] == 0x0d
                && data[offset + 2..offset + 4] == [0x41, 0x51],
            "invalid G Guide record at {offset}"
        );
        let metadata_len = data[offset + 8] as usize;
        let header_end = offset + 15 + metadata_len;
        anyhow::ensure!(
            metadata_len <= 8 && header_end <= data.len(),
            "invalid G Guide record metadata at {offset}"
        );
        let flags = u16::from_be_bytes([
            data[offset + 9 + metadata_len],
            data[offset + 10 + metadata_len],
        ]);
        let stored_len = (flags as usize & 0x3fff) * 8;
        let logical_len = u16::from_be_bytes([
            data[offset + 13 + metadata_len],
            data[offset + 14 + metadata_len],
        ]) as usize;
        let end = header_end + stored_len;
        anyhow::ensure!(
            stored_len > 0
                && logical_len <= stored_len
                && stored_len - logical_len <= 7
                && end <= data.len(),
            "invalid G Guide record length at {offset}"
        );
        let decrypt = |index: usize| {
            let cipher = des::Des::new_from_slice(&contexts[index]).unwrap();
            let mut bytes = data[header_end..end].to_vec();
            for block in bytes.chunks_exact_mut(8) {
                cipher.decrypt_block(block.into());
            }
            bytes.truncate(logical_len);
            bytes
        };
        let plaintext = if flags >> 14 == 0 {
            decrypt(selected)
        } else {
            let mut result = None;
            for index in
                std::iter::once(selected).chain((0..contexts.len()).filter(|i| *i != selected))
            {
                let bytes = decrypt(index);
                if bytes.len() < 3 {
                    continue;
                }
                let mut plaintext = Vec::new();
                if ZlibDecoder::new(&bytes[2..])
                    .take(MAX_RECORD_BYTES + 1)
                    .read_to_end(&mut plaintext)
                    .is_ok()
                    && plaintext.len() <= MAX_RECORD_BYTES as usize
                {
                    selected = index;
                    result = Some(plaintext);
                    break;
                }
            }
            result.ok_or_else(|| anyhow::anyhow!("G Guide inflation failed at {offset}"))?
        };
        decoded_bytes += plaintext.len();
        anyhow::ensure!(
            decoded_bytes <= MAX_DECODED_BYTES,
            "G Guide decoded module exceeds size limit"
        );
        records.push(Record {
            offset,
            kind: data[offset + 1],
            metadata: data[offset + 9..offset + 9 + metadata_len].to_vec(),
            plaintext,
        });
        offset = end;
    }
    Ok(records)
}

fn channel_index_count(data: &[u8]) -> usize {
    let mut pos = 0;
    let mut count = 0;
    while pos < data.len() {
        let mut len = data[pos] as usize;
        pos += 1;
        if len == 255 {
            if pos == data.len() {
                break;
            }
            len += data[pos] as usize;
            pos += 1;
        }
        if len == 0 || pos + len > data.len() {
            break;
        }
        let entry = &data[pos..pos + len];
        let mut i = 2;
        while i < entry.len() {
            let token = entry[i] & 0x7f;
            if token == 0x40 {
                if i + 5 <= entry.len() {
                    count += 1;
                }
                i += 5;
            } else {
                i += if token >= 0x50 { 2 } else { 1 };
            }
        }
        pos += len;
    }
    count
}
