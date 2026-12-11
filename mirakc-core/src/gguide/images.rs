// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.
// Image extraction follows Mirakurun's GGuideDecoder.

use flate2::read::ZlibDecoder;
use serde::{Deserialize, Serialize};
use std::io::Read;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Image {
    pub data: Vec<u8>,
    pub mime_type: String,
    pub width: u32,
    pub height: u32,
    pub displayable: bool,
    pub unsupported_reason: Option<String>,
    pub record_offset: usize,
    pub record_type: u8,
    pub image_offset: usize,
}

pub fn extract(data: &[u8], record_offset: usize, record_type: u8) -> Vec<Image> {
    let mut images = Vec::new();
    let mut offset = 0;
    while offset + 2 < data.len() {
        let parsed = if data[offset] == 0x89 {
            png(data, offset)
        } else if data[offset..offset + 2] == [0xff, 0xd8] {
            jpeg(data, offset)
        } else {
            None
        };
        if let Some((end, mime, width, height, displayable)) = parsed {
            images.push(Image {
                data: data[offset..end].to_vec(),
                mime_type: mime.into(),
                width,
                height,
                displayable,
                unsupported_reason: (!displayable).then(|| "missing-palette".into()),
                record_offset,
                record_type,
                image_offset: offset,
            });
            offset = end;
        } else {
            offset += 1;
        }
    }
    images
}

fn png(data: &[u8], start: usize) -> Option<(usize, &'static str, u32, u32, bool)> {
    if !data.get(start..)?.starts_with(b"\x89PNG\r\n\x1a\n") {
        return None;
    }
    let mut pos = start + 8;
    let (mut width, mut height, mut depth, mut color, mut interlace) = (0u32, 0u32, 0u8, 0u8, 0u8);
    let (mut header, mut palette, mut saw_data, mut data_ended) = (false, false, false, false);
    let mut compressed = Vec::new();
    while pos + 12 <= data.len() {
        let length = u32::from_be_bytes(data[pos..pos + 4].try_into().ok()?) as usize;
        let end = pos.checked_add(8)?.checked_add(length)?;
        if end.checked_add(4)? > data.len() {
            return None;
        }
        let kind = &data[pos + 4..pos + 8];
        if crc32(&data[pos + 4..end]) != u32::from_be_bytes(data[end..end + 4].try_into().ok()?) {
            return None;
        }
        let chunk = &data[pos + 8..end];
        if !header {
            if kind != b"IHDR" || length != 13 {
                return None;
            }
            width = u32::from_be_bytes(chunk[..4].try_into().ok()?);
            height = u32::from_be_bytes(chunk[4..8].try_into().ok()?);
            depth = chunk[8];
            color = chunk[9];
            interlace = chunk[12];
            let valid = match color {
                0 => [1, 2, 4, 8, 16].contains(&depth),
                2 | 4 | 6 => [8, 16].contains(&depth),
                3 => [1, 2, 4, 8].contains(&depth),
                _ => false,
            };
            if width == 0
                || height == 0
                || width > 16384
                || height > 16384
                || !valid
                || interlace > 1
                || chunk[10] != 0
                || chunk[11] != 0
            {
                return None;
            }
            header = true;
        } else if kind == b"IHDR" {
            return None;
        } else if kind == b"PLTE" {
            if palette
                || saw_data
                || matches!(color, 0 | 4)
                || length == 0
                || length % 3 != 0
                || length > 768
                || (color == 3 && length / 3 > 1 << depth)
            {
                return None;
            }
            palette = true;
        } else if kind == b"IDAT" {
            if data_ended {
                return None;
            }
            saw_data = true;
            compressed.extend_from_slice(chunk);
        } else if kind == b"IEND" {
            if length != 0 || !saw_data {
                return None;
            }
            let mut inflated = Vec::new();
            ZlibDecoder::new(compressed.as_slice())
                .take(4 * 1024 * 1024 + 1)
                .read_to_end(&mut inflated)
                .ok()?;
            if inflated.len() > 4 * 1024 * 1024 {
                return None;
            }
            if interlace == 0 {
                let channels = match color {
                    0 | 3 => 1,
                    2 => 3,
                    4 => 2,
                    _ => 4,
                };
                let expected = height as usize
                    * (1 + (width as usize * channels * depth as usize).div_ceil(8));
                if inflated.len() != expected {
                    return None;
                }
            }
            return Some((end + 4, "image/png", width, height, color != 3 || palette));
        } else if saw_data {
            data_ended = true;
        }
        pos = end + 4;
    }
    None
}

fn jpeg(data: &[u8], start: usize) -> Option<(usize, &'static str, u32, u32, bool)> {
    if !data.get(start..)?.starts_with(&[0xff, 0xd8, 0xff]) {
        return None;
    }
    let mut pos = start + 2;
    let (mut width, mut height) = (0, 0);
    let mut saw_frame = false;
    while pos < data.len() {
        if data[pos] != 0xff {
            return None;
        }
        pos += 1;
        while data.get(pos) == Some(&0xff) {
            pos += 1;
        }
        let marker = *data.get(pos)?;
        pos += 1;
        if matches!(marker, 0 | 1 | 0xd8 | 0xd0..=0xd7 | 0xd9) {
            return None;
        }
        let length = u16::from_be_bytes(data.get(pos..pos + 2)?.try_into().ok()?) as usize;
        if length < 2 || pos + length > data.len() {
            return None;
        }
        if matches!(marker, 0xc0..=0xc3 | 0xc5..=0xc7 | 0xc9..=0xcb | 0xcd..=0xcf) {
            if length < 8 {
                return None;
            }
            height = u16::from_be_bytes(data[pos + 3..pos + 5].try_into().ok()?) as u32;
            width = u16::from_be_bytes(data[pos + 5..pos + 7].try_into().ok()?) as u32;
            if width == 0 || height == 0 || width > 16384 || height > 16384 {
                return None;
            }
            saw_frame = true;
        }
        pos += length;
        if marker == 0xda {
            while pos + 1 < data.len() {
                if data[pos] != 0xff {
                    pos += 1;
                    continue;
                }
                let next = data[pos + 1];
                pos += 2;
                if next == 0 || (0xd0..=0xd7).contains(&next) {
                    continue;
                }
                return (next == 0xd9 && saw_frame).then_some((
                    pos,
                    "image/jpeg",
                    width,
                    height,
                    true,
                ));
            }
            return None;
        }
    }
    None
}

pub(crate) fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for byte in data {
        crc ^= *byte as u32;
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 != 0 { 0xedb8_8320 } else { 0 };
        }
    }
    crc ^ 0xffff_ffff
}
