// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.
// Based on Mirakurun's GGuideReception.

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Window {
    pub preferred: bool,
    pub day: u8,
    pub start_minute: u16,
    pub duration_minutes: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Definition {
    pub id: String,
    pub windows: Vec<Window>,
}

pub fn parse(kind: u8, metadata: &[u8], data: &[u8]) -> Option<Definition> {
    if !matches!(kind, 0x75 | 0x85)
        || metadata.len() != 2
        || metadata[1] != 0x52
        || data.len() < 6
        || data[4] != 0x59
        || data.len() != 6 + data[5] as usize * 3
    {
        return None;
    }
    let mut windows = Vec::new();
    for slot in data[6..].chunks_exact(3) {
        let word = u16::from_be_bytes([slot[0], slot[1]]);
        let start_minute = word & 0x7ff;
        if start_minute >= 1440 || slot[2] == 0 {
            return None;
        }
        windows.push(Window {
            preferred: word & 0x8000 != 0,
            day: ((word >> 11) & 7) as u8,
            start_minute,
            duration_minutes: slot[2],
        });
    }
    let id = format!(
        "{kind}:{:02x}{:02x}:{:02x}{:02x}{:02x}{:02x}",
        metadata[0], metadata[1], data[0], data[1], data[2], data[3]
    );
    Some(Definition { id, windows })
}
