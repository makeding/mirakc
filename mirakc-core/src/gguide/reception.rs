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

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Progress {
    pub channel_type: String,
    pub channel: String,
    pub phase: String,
    pub cycle: i64,
    pub window_start: i64,
    pub attempted_at: i64,
    pub completed_at: Option<i64>,
}

#[derive(Clone, Debug)]
pub struct Slot {
    pub phase: String,
    pub cycle: i64,
    pub start_at: i64,
    pub end_at: i64,
}

pub fn due(
    plans: &[Definition],
    progress: &[Progress],
    now: i64,
    duration_seconds: u64,
) -> Option<Slot> {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeMap;
    const DAY: i64 = 86_400_000;
    let mut groups = BTreeMap::new();
    for plan in plans {
        let windows: Vec<_> = plan
            .windows
            .iter()
            .filter(|w| w.day == 0)
            .cloned()
            .collect();
        if windows.is_empty() {
            continue;
        }
        let mut starts: Vec<_> = windows
            .iter()
            .filter(|w| w.preferred)
            .map(|w| w.start_minute)
            .collect();
        if starts.is_empty() {
            starts = windows.iter().map(|w| w.start_minute).collect();
        }
        starts.sort_unstable();
        starts.dedup();
        let encoded = serde_json::to_vec(&starts).expect("window starts serialize");
        let phase: String = Sha256::digest(encoded)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        groups.insert(phase, windows);
    }
    if groups.is_empty() {
        if progress
            .iter()
            .find(|p| p.phase == "discovery")
            .is_some_and(|p| {
                now < p.attempted_at
                    + if p.completed_at.is_some() {
                        6 * 3_600_000
                    } else {
                        3_600_000
                    }
            })
        {
            return None;
        }
        return Some(Slot {
            phase: "discovery".into(),
            cycle: now,
            start_at: now,
            end_at: now + duration_seconds as i64 * 1000,
        });
    }
    let midnight = now.div_euclid(DAY) * DAY;
    let mut slots = Vec::new();
    for (phase, windows) in groups {
        let has_preferred = windows.iter().any(|w| w.preferred);
        let cycle = windows
            .iter()
            .filter(|w| !has_preferred || w.preferred)
            .map(|w| {
                let start = midnight + i64::from(w.start_minute) * 60_000;
                if start > now { start - DAY } else { start }
            })
            .max()?;
        let prior = progress.iter().find(|p| p.phase == phase);
        if prior.is_some_and(|p| p.cycle == cycle && p.completed_at.is_some()) {
            continue;
        }
        for window in &windows {
            for day in [midnight - DAY, midnight] {
                let start = day + i64::from(window.start_minute) * 60_000;
                let end = start + i64::from(window.duration_minutes) * 60_000;
                if start < cycle
                    || start > now
                    || end - now < 1000
                    || prior.is_some_and(|p| p.window_start == start)
                {
                    continue;
                }
                slots.push(Slot {
                    phase: phase.clone(),
                    cycle,
                    start_at: start,
                    end_at: end,
                });
            }
        }
    }
    slots.into_iter().min_by_key(|slot| slot.end_at)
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
