// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.
// Based on Mirakurun's GGuideBindings.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::images::{Image, crc32};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Member {
    pub role: String,
    pub object_id: Option<u32>,
    pub asset_id: Option<String>,
    pub uri: Option<String>,
    pub mime_type: Option<String>,
    pub image_offset: Option<usize>,
    pub order: Option<usize>,
    pub text: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Binding {
    pub kind: String,
    pub object_id: u32,
    pub members: Vec<Member>,
    pub start_raw: Option<u32>,
    pub end_raw: Option<u32>,
    pub raw_controls: String,
}

struct Tlv<'a> {
    tag: u16,
    payload: &'a [u8],
    start: usize,
    end: usize,
}

fn tlvs(data: &[u8], mut offset: usize) -> Vec<Tlv<'_>> {
    let mut result = Vec::new();
    while offset + 4 <= data.len() {
        let length = u16::from_be_bytes([data[offset], data[offset + 1]]) as usize;
        if length < 2 || offset + 2 + length > data.len() {
            break;
        }
        result.push(Tlv {
            tag: u16::from_be_bytes([data[offset + 2], data[offset + 3]]),
            payload: &data[offset + 4..offset + 2 + length],
            start: offset,
            end: offset + 2 + length,
        });
        offset += 2 + length;
    }
    result
}

fn u32be(data: &[u8]) -> u32 {
    u32::from_be_bytes(data[..4].try_into().unwrap())
}
fn hex(data: &[u8]) -> String {
    data.iter().map(|b| format!("{b:02x}")).collect()
}

fn member(role: &str, image: &Image, order: usize) -> Member {
    Member {
        role: role.into(),
        object_id: None,
        asset_id: Some(hex(&Sha256::digest(&image.data))),
        uri: None,
        mime_type: Some(image.mime_type.clone()),
        image_offset: Some(image.image_offset),
        order: Some(order),
        text: None,
    }
}

pub fn apply_pap_palette(data: &[u8], images: &mut [Image]) {
    let top = tlvs(data, 5);
    let Some(visual) = top.iter().find(|x| x.tag == 2) else {
        return;
    };
    if visual.payload.len() < 3 || visual.payload[..3] != [0, 8, 0xff] {
        return;
    }
    let children = tlvs(visual.payload, 3);
    let Some(palette) = children.iter().find(|x| x.tag == 1).map(|x| x.payload) else {
        return;
    };
    if palette.len() < 4 {
        return;
    }
    let count = u32be(palette) as usize;
    if count == 0 || count > 256 || palette.len() != 4 + count * 3 {
        return;
    }
    for child in children.iter().filter(|x| matches!(x.tag, 3 | 4 | 6)) {
        for image in images.iter_mut().filter(|x| {
            x.mime_type == "image/png"
                && x.image_offset >= visual.start + 4 + child.start
                && x.image_offset < visual.start + 4 + child.end
        }) {
            let mut pos = 8;
            while pos + 12 <= image.data.len() {
                let len = u32be(&image.data[pos..]) as usize;
                if pos + 12 + len > image.data.len() {
                    break;
                }
                let kind = &image.data[pos + 4..pos + 8];
                if kind == b"PLTE" {
                    break;
                }
                if kind == b"IDAT" {
                    let mut chunk = Vec::new();
                    chunk.extend_from_slice(&((count * 3) as u32).to_be_bytes());
                    chunk.extend_from_slice(b"PLTE");
                    chunk.extend_from_slice(&palette[4..]);
                    chunk.extend_from_slice(&crc32(&chunk[4..]).to_be_bytes());
                    image.data.splice(pos..pos, chunk);
                    image.displayable = true;
                    image.unsupported_reason = None;
                    break;
                }
                pos += 12 + len;
            }
        }
    }
}

pub fn parse(kind: u8, plaintext: &[u8], images: &[Image]) -> Option<Binding> {
    let entries = tlvs(plaintext, if matches!(kind, 0xf9 | 0x56) { 5 } else { 3 });
    let identity = entries.iter().find(|entry| entry.tag == 1)?.payload;
    match kind {
        0xf9 if identity.len() == 18 => {
            let object_id = u32be(identity);
            let mut members = Vec::new();
            let mut pos = 0;
            while pos < plaintext.len() {
                let start = (pos..plaintext.len()).find(|&i| {
                    plaintext[i..].starts_with(b"http://")
                        || plaintext[i..].starts_with(b"https://")
                });
                let Some(start) = start else {
                    break;
                };
                let end = (start..plaintext.len())
                    .find(|&i| plaintext[i] <= 0x20)
                    .unwrap_or(plaintext.len());
                let Ok(uri) = std::str::from_utf8(&plaintext[start..end]) else {
                    pos = end;
                    continue;
                };
                let (role, target, order) = if uri.ends_with("net_top_img1.jpg") {
                    ("top", Some(object_id * 10), Some(0))
                } else if uri.ends_with("net_detail_img.jpg") {
                    ("detailImage", Some(object_id * 10 + 3), None)
                } else if uri.ends_with("net_detail_txt.gss") {
                    ("detailText", Some(object_id * 10 + 2), None)
                } else if uri.rsplit('/').next().is_some_and(|s| {
                    s.starts_with("netani_")
                        && s.ends_with(".zip")
                        && s[7..s.len() - 4].bytes().all(|b| b.is_ascii_digit())
                }) {
                    ("topAnimation", None, None)
                } else {
                    pos = end;
                    continue;
                };
                members.push(Member {
                    role: role.into(),
                    object_id: target,
                    asset_id: None,
                    uri: Some(uri.into()),
                    mime_type: None,
                    image_offset: None,
                    order,
                    text: None,
                });
                if role == "topAnimation" {
                    for order in 0..2 {
                        members.push(Member {
                            role: "top".into(),
                            object_id: Some(object_id * 10 + order as u32),
                            asset_id: None,
                            uri: None,
                            mime_type: None,
                            image_offset: None,
                            order: Some(order),
                            text: None,
                        });
                    }
                }
                pos = end;
            }
            if members.is_empty() {
                return None;
            }
            Some(Binding {
                kind: "nap".into(),
                object_id,
                members,
                start_raw: Some(u32be(&identity[4..])),
                end_raw: Some(u32be(&identity[8..])),
                raw_controls: hex(&identity[12..]),
            })
        }
        0xf5 if identity.len() >= 4 && !images.is_empty() => Some(Binding {
            kind: "obj12".into(),
            object_id: u32be(identity),
            members: images
                .iter()
                .enumerate()
                .map(|(i, image)| member("media", image, i))
                .collect(),
            start_raw: None,
            end_raw: None,
            raw_controls: hex(&identity[4..]),
        }),
        0x56 if identity.len() >= 16 => {
            let members: Vec<_> = images
                .iter()
                .filter(|x| x.mime_type == "image/png")
                .enumerate()
                .map(|(i, image)| member("frame", image, i))
                .collect();
            if members.is_empty() {
                return None;
            }
            Some(Binding {
                kind: "pap".into(),
                object_id: u32be(identity),
                members,
                start_raw: Some(u32be(&identity[8..])),
                end_raw: Some(u32be(&identity[12..])),
                raw_controls: format!("{}{}", hex(&identity[4..8]), hex(&identity[16..])),
            })
        }
        0xf8 if identity.len() >= 8 => {
            let validity = entries.iter().find(|entry| entry.tag == 2)?.payload;
            if validity.len() < 4 {
                return None;
            }
            let object_id = u32be(identity);
            let names = [
                (b"top1.jpg".as_slice(), "top", 0),
                (b"top2.jpg", "top", 1),
                (b"detail.jpg", "detailImage", 3),
                (b"detail.gss", "detailText", 2),
            ];
            let (_, role, slot) = names.into_iter().find(|(name, _, slot)| {
                object_id % 10 == *slot && plaintext.windows(name.len()).any(|w| w == *name)
            })?;
            let mut members: Vec<_> = images
                .iter()
                .enumerate()
                .map(|(i, image)| {
                    let mut item =
                        member(role, image, if role == "top" { slot as usize } else { i });
                    item.object_id = Some(object_id);
                    item
                })
                .collect();
            if members.is_empty() {
                let text = if role == "detailText" {
                    let envelope = b"\x01\x0a\x0adetail.gss\x00";
                    entries
                        .iter()
                        .find(|entry| entry.tag == 3)
                        .and_then(|entry| entry.payload.strip_prefix(envelope))
                        .and_then(|content| {
                            encoding_rs::SHIFT_JIS
                                .decode_without_bom_handling_and_without_replacement(content)
                        })
                        .map(|text| text.into_owned())
                } else {
                    None
                };
                members.push(Member {
                    role: role.into(),
                    object_id: Some(object_id),
                    asset_id: None,
                    uri: None,
                    mime_type: None,
                    image_offset: None,
                    order: (role == "top").then_some(slot as usize),
                    text,
                });
            }
            Some(Binding {
                kind: "nap".into(),
                object_id: object_id / 10,
                members,
                start_raw: Some(u32be(&identity[4..])),
                end_raw: Some(u32be(validity)),
                raw_controls: hex(&identity[8..]),
            })
        }
        _ => None,
    }
}

pub fn parse_obj12_index(data: &[u8]) -> Vec<Binding> {
    let mut result = Vec::new();
    for (needle, mime) in [
        (
            b"Image/G-Guide-OBJ12-PNG".as_slice(),
            "Image/G-Guide-OBJ12-PNG",
        ),
        (
            b"Image/G-Guide-OBJ12-JPEG".as_slice(),
            "Image/G-Guide-OBJ12-JPEG",
        ),
    ] {
        for (at, _) in data
            .windows(needle.len())
            .enumerate()
            .filter(|(_, value)| *value == needle)
        {
            let offset = at + needle.len();
            if at < 12 || offset >= data.len() {
                continue;
            }
            let end = offset + 1 + data[offset] as usize;
            if data[offset] == 0 || end + 4 > data.len() {
                continue;
            }
            let Ok(uri) = std::str::from_utf8(&data[offset + 1..end]) else {
                continue;
            };
            let Some((id, name)) = uri.strip_prefix("/OBJ12:").and_then(|s| s.split_once('/'))
            else {
                continue;
            };
            if name.is_empty()
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            {
                continue;
            }
            let Ok(object_id) = id.parse() else {
                continue;
            };
            result.push(Binding {
                kind: "obj12".into(),
                object_id,
                members: vec![Member {
                    role: "media".into(),
                    object_id: None,
                    asset_id: None,
                    uri: Some(uri.into()),
                    mime_type: Some(mime.into()),
                    image_offset: None,
                    order: None,
                    text: None,
                }],
                start_raw: None,
                end_raw: None,
                raw_controls: String::new(),
            });
        }
    }
    result
}
