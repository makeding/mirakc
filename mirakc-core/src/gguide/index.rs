// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.
// Based on Mirakurun's GGuideProgramIndex.

use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

use super::bindings::Binding;
use super::capture::Fact;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum IndexValue {
    Program {
        id: String,
        gcn: u16,
        program_key: String,
    },
    Media {
        id: String,
        object_id: u64,
    },
    Switch {
        id: String,
    },
    Link {
        id: String,
        from: String,
        to: String,
    },
    Channel {
        id: String,
        gcn: u16,
        network_id: u16,
        service_id: u16,
    },
    Schedule {
        id: String,
        gcn: u16,
        program_key: String,
        name: Option<String>,
        start_at: i64,
        duration: Option<u64>,
    },
}

fn hex(data: &[u8]) -> String {
    data.iter().map(|v| format!("{v:02x}")).collect()
}
fn word(data: &[u8]) -> u16 {
    u16::from_be_bytes([data[0], data[1]])
}

fn entries(data: &[u8], mut pos: usize) -> Vec<&[u8]> {
    let mut result = Vec::new();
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
        result.push(&data[pos..pos + len]);
        pos += len;
    }
    result
}

pub fn parse(kind: u8, metadata: &[u8], data: &[u8]) -> Vec<IndexValue> {
    let mut values = Vec::new();
    if kind == 0x51 {
        values.extend(parse_schedule(metadata, data));
    } else if kind == 0xf3 {
        for entry in entries(data, 0) {
            if entry.len() < 3 {
                continue;
            }
            let gcn = word(entry);
            let mut pos = 2;
            while pos < entry.len() {
                let token = entry[pos] & 0x7f;
                if token == 0x40 {
                    if pos + 5 <= entry.len() {
                        values.push(IndexValue::Channel {
                            id: gcn.to_string(),
                            gcn,
                            network_id: word(&entry[pos + 1..]),
                            service_id: word(&entry[pos + 3..]),
                        });
                    }
                    pos += 5;
                } else {
                    pos += if token >= 0x50 { 2 } else { 1 };
                }
            }
        }
    } else if kind == 0xdf && metadata.len() >= 2 && data.len() >= 4 {
        let category = word(metadata) & 0x7fff;
        for entry in entries(data, 4) {
            if entry.len() < 6 {
                continue;
            }
            let id = hex(&entry[..6]);
            if category >= 0x4000 && entry.len() >= 20 {
                let to = hex(&entry[6..12]);
                let link_id = if id <= to {
                    format!("{id}:{to}")
                } else {
                    format!("{to}:{id}")
                };
                values.push(IndexValue::Link {
                    id: link_id,
                    from: id,
                    to,
                });
            } else if category <= 1000 && entry.len() >= 11 {
                values.push(IndexValue::Program {
                    id,
                    gcn: word(&entry[6..]),
                    program_key: hex(&entry[8..11]),
                });
            } else if category == 1304 {
                values.push(IndexValue::Switch { id });
            } else if category == 1305 && entry.len() >= 10 {
                let mime_end = 8 + entry[7] as usize;
                if mime_end >= entry.len() {
                    continue;
                }
                let mime = &entry[8..mime_end];
                if !mime.eq_ignore_ascii_case(b"image/G-Guide-OBJ12-PNG")
                    && !mime.eq_ignore_ascii_case(b"image/G-Guide-OBJ12-JPEG")
                {
                    continue;
                }
                let uri_end = mime_end + 1 + entry[mime_end] as usize;
                if uri_end + 8 > entry.len() {
                    continue;
                }
                let Ok(uri) = std::str::from_utf8(&entry[mime_end + 1..uri_end]) else {
                    continue;
                };
                let Some((object, file)) =
                    uri.strip_prefix("/OBJ12:").and_then(|s| s.split_once('/'))
                else {
                    continue;
                };
                if file.is_empty()
                    || !file
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                {
                    continue;
                }
                if let Ok(object_id) = object.parse() {
                    values.push(IndexValue::Media { id, object_id });
                }
            }
        }
    }
    values
}

fn parse_schedule(metadata: &[u8], data: &[u8]) -> Vec<IndexValue> {
    if metadata.len() < 4 {
        return Vec::new();
    }
    let gcn = word(metadata);
    let mjd = word(&metadata[2..]).wrapping_sub(0x4213);
    let midnight = (i64::from(mjd) - 40587) * 86_400_000 - 9 * 3_600_000;
    let mut entries = Vec::new();
    let mut pos = 0;
    while pos < data.len() {
        let mut len = 0usize;
        loop {
            let Some(&byte) = data.get(pos) else {
                return Vec::new();
            };
            pos += 1;
            len += byte as usize;
            if byte != 0xff {
                break;
            }
        }
        if len == 0 {
            break;
        }
        if len < 8 || pos + len > data.len() {
            return Vec::new();
        }
        let entry = &data[pos..pos + len];
        if 8 + entry[7] as usize > entry.len() {
            return Vec::new();
        }
        entries.push(entry);
        pos += len;
    }
    entries
        .iter()
        .enumerate()
        .filter_map(|(i, entry)| {
            if entry[4..7] == [0xff, 0xff, 0xff] {
                return None;
            }
            let program_key = hex(&entry[4..7]);
            let start_at = midnight + i64::from(i16::from_be_bytes([entry[0], entry[1]])) * 60_000;
            let duration = entries
                .get(i + 1)
                .map(|next| u64::from(word(next).wrapping_sub(word(entry))) * 60_000);
            let decoded = arib::text::decode(&entry[8..8 + entry[7] as usize]);
            Some(IndexValue::Schedule {
                id: format!("{gcn}:{program_key}"),
                gcn,
                program_key,
                name: (!decoded.is_empty()).then_some(decoded),
                start_at,
                duration,
            })
        })
        .collect()
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ProgramAssociation {
    pub program_ggid: String,
    pub network_id: u16,
    pub service_id: u16,
    pub program_key: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration: Option<u64>,
}

// Associate only the observed media -> switch -> programme chain, within the
// same broadcast scope. Other graph paths do not establish a programme match.
pub fn resolve(
    bindings: &[Fact<Binding>],
    facts: &[Fact<IndexValue>],
) -> HashMap<String, Vec<ProgramAssociation>> {
    let mut result: HashMap<String, Vec<ProgramAssociation>> = HashMap::new();
    for binding in bindings.iter().filter(|b| b.value.kind == "obj12") {
        let scoped: Vec<_> = facts
            .iter()
            .filter(|f| {
                f.channel_type == binding.channel_type
                    && f.channel == binding.channel
                    && f.service_id == binding.service_id
            })
            .collect();
        let media: HashSet<_> = scoped
            .iter()
            .filter_map(|f| match &f.value {
                IndexValue::Media { id, object_id }
                    if *object_id == binding.value.object_id as u64 =>
                {
                    Some(id.as_str())
                }
                _ => None,
            })
            .collect();
        let switches: HashSet<_> = scoped
            .iter()
            .filter_map(|f| match &f.value {
                IndexValue::Switch { id } => Some(id.as_str()),
                _ => None,
            })
            .collect();
        let links: Vec<_> = scoped
            .iter()
            .filter_map(|f| match &f.value {
                IndexValue::Link { from, to, .. } => Some((from.as_str(), to.as_str())),
                _ => None,
            })
            .collect();
        let adjacent = |id: &str| -> Vec<&str> {
            links
                .iter()
                .filter_map(|(a, b)| {
                    if *a == id {
                        Some(*b)
                    } else if *b == id {
                        Some(*a)
                    } else {
                        None
                    }
                })
                .collect()
        };
        for id in media {
            for switch in adjacent(id).into_iter().filter(|id| switches.contains(id)) {
                for program_id in adjacent(switch) {
                    for fact in &scoped {
                        let IndexValue::Program {
                            id,
                            gcn,
                            program_key,
                        } = &fact.value
                        else {
                            continue;
                        };
                        if id != program_id {
                            continue;
                        }
                        let Some((network_id, service_id)) =
                            scoped.iter().find_map(|f| match &f.value {
                                IndexValue::Channel {
                                    gcn: channel_gcn,
                                    network_id,
                                    service_id,
                                    ..
                                } if channel_gcn == gcn => Some((*network_id, *service_id)),
                                _ => None,
                            })
                        else {
                            continue;
                        };
                        let schedule = scoped.iter().find_map(|f| match &f.value {
                            IndexValue::Schedule {
                                gcn: schedule_gcn,
                                program_key: schedule_key,
                                name,
                                start_at,
                                duration,
                                ..
                            } if schedule_gcn == gcn && schedule_key == program_key => {
                                Some((name.clone(), *start_at, *duration))
                            }
                            _ => None,
                        });
                        let association = ProgramAssociation {
                            program_ggid: id.clone(),
                            network_id,
                            service_id,
                            program_key: program_key.clone(),
                            name: schedule.as_ref().and_then(|(name, _, _)| name.clone()),
                            start_at: schedule.as_ref().map(|(_, start, _)| *start),
                            duration: schedule.and_then(|(_, _, duration)| duration),
                        };
                        for member in &binding.value.members {
                            if let Some(asset_id) = &member.asset_id {
                                let matches = result.entry(asset_id.clone()).or_default();
                                if !matches.contains(&association) {
                                    matches.push(association.clone());
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    result
}
