// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.
// Based on Mirakurun's GGuideCarousel.

use std::collections::{HashMap, HashSet};

const PACKET_SIZE: usize = 188;
const MAX_MODULE_BYTES: usize = 8 * 1024 * 1024;
const MAX_BUFFERED_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub struct Module {
    pub service_id: u16,
    pub pid: u16,
    pub download_id: u32,
    pub module_id: u16,
    pub version: u8,
    pub data: Vec<u8>,
}

#[derive(Default)]
struct SectionBuffer {
    data: Vec<u8>,
    continuity: Option<u8>,
}

type ModuleKey = (u16, u32, u16, u8);

struct Download {
    block_size: usize,
    data: Vec<u8>,
    blocks: HashSet<usize>,
}

pub struct Carousel {
    requested_service: Option<u16>,
    selected_service: Option<u16>,
    pmt_pid: Option<u16>,
    pmts: HashMap<u16, u16>,
    data_pids: HashSet<u16>,
    sections: HashMap<u16, SectionBuffer>,
    downloads: HashMap<ModuleKey, Download>,
    pending: Vec<u8>,
}

fn be16(bytes: &[u8]) -> u16 {
    u16::from_be_bytes([bytes[0], bytes[1]])
}
fn be32(bytes: &[u8]) -> u32 {
    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

impl Carousel {
    pub fn new(service_id: Option<u16>) -> Self {
        let requested_service = service_id.filter(|id| *id != 0);
        Self {
            requested_service,
            selected_service: requested_service,
            pmt_pid: None,
            pmts: HashMap::new(),
            data_pids: HashSet::new(),
            sections: HashMap::new(),
            downloads: HashMap::new(),
            pending: Vec::new(),
        }
    }

    pub fn write(&mut self, data: &[u8]) -> Vec<Module> {
        self.pending.extend_from_slice(data);
        let mut modules = Vec::new();
        let mut offset = 0;
        while self.pending.len() - offset >= PACKET_SIZE {
            if self.pending[offset] != 0x47 {
                offset += 1;
                continue;
            }
            let packet: [u8; PACKET_SIZE] = self.pending[offset..offset + PACKET_SIZE]
                .try_into()
                .unwrap();
            self.packet(&packet, &mut modules);
            offset += PACKET_SIZE;
        }
        self.pending.drain(..offset);
        modules
    }

    fn packet(&mut self, packet: &[u8; PACKET_SIZE], modules: &mut Vec<Module>) {
        let pid = be16(&packet[1..3]) & 0x1fff;
        if pid != 0 && !self.pmts.contains_key(&pid) && !self.data_pids.contains(&pid) {
            return;
        }
        let control = (packet[3] >> 4) & 3;
        if packet[1] & 0x80 != 0 || (control != 1 && control != 3) {
            return;
        }
        let offset = if control == 3 {
            5 + packet[4] as usize
        } else {
            4
        };
        if offset >= PACKET_SIZE {
            return;
        }
        let state = self.sections.entry(pid).or_default();
        let cc = packet[3] & 15;
        if state.continuity == Some(cc) {
            return;
        }
        if state.continuity.is_some_and(|last| cc != (last + 1) & 15) {
            state.data.clear();
            self.downloads.clear();
        }
        state.continuity = Some(cc);
        let payload = &packet[offset..];
        let mut complete = Vec::new();
        if packet[1] & 0x40 != 0 {
            let pointer = payload[0] as usize;
            if pointer + 1 > payload.len() {
                state.data.clear();
                return;
            }
            append_sections(&mut state.data, &payload[1..1 + pointer], &mut complete);
            state.data.clear();
            append_sections(&mut state.data, &payload[1 + pointer..], &mut complete);
        } else if !state.data.is_empty() {
            append_sections(&mut state.data, payload, &mut complete);
        }
        for section in complete {
            self.section(pid, &section, modules);
        }
    }

    fn section(&mut self, pid: u16, s: &[u8], modules: &mut Vec<Module>) {
        if s.len() < 12 || s[5] & 1 == 0 || crc32(s) != 0 {
            return;
        }
        match s[0] {
            0x00 if pid == 0 => self.pat(s),
            0x02 if self.pmts.contains_key(&pid) => self.pmt(pid, s),
            0x3b | 0x3c if self.data_pids.contains(&pid) => self.dsmcc(pid, s, modules),
            _ => {}
        }
    }

    fn pat(&mut self, s: &[u8]) {
        let mut next = HashMap::new();
        for entry in s[8..s.len() - 4].chunks_exact(4) {
            let service = be16(entry);
            if service != 0
                && self
                    .requested_service
                    .is_none_or(|wanted| wanted == service)
            {
                next.insert(be16(&entry[2..]) & 0x1fff, service);
            }
        }
        if self.pmt_pid.is_some_and(|pid| !next.contains_key(&pid)) {
            self.pmt_pid = None;
            self.selected_service = self.requested_service;
            self.data_pids.clear();
            self.downloads.clear();
        }
        self.pmts = next;
    }

    fn pmt(&mut self, pid: u16, s: &[u8]) {
        if s.len() < 16
            || self.pmts.get(&pid) != Some(&be16(&s[3..5]))
            || self.pmt_pid.is_some_and(|p| p != pid)
        {
            return;
        }
        let end = s.len() - 4;
        let mut pos = 12 + (be16(&s[10..12]) & 0x0fff) as usize;
        let mut next = HashSet::new();
        while pos + 5 <= end {
            let length = (be16(&s[pos + 3..pos + 5]) & 0x0fff) as usize;
            if pos + 5 + length > end {
                return;
            }
            let mut d = pos + 5;
            while d + 2 <= pos + 5 + length {
                let n = s[d + 1] as usize;
                if d + 2 + n > pos + 5 + length {
                    return;
                }
                if s[pos] == 0x0d && s[d] == 0xfd && n >= 2 && be16(&s[d + 2..d + 4]) == 0x000a {
                    next.insert(be16(&s[pos + 1..pos + 3]) & 0x1fff);
                }
                d += 2 + n;
            }
            pos += 5 + length;
        }
        if self.pmt_pid.is_none() {
            if next.is_empty() {
                return;
            }
            self.pmt_pid = Some(pid);
            self.selected_service = Some(be16(&s[3..5]));
            self.downloads.clear();
        }
        self.downloads.retain(|key, _| next.contains(&key.0));
        self.data_pids = next;
    }

    fn dsmcc(&mut self, pid: u16, s: &[u8], out: &mut Vec<Module>) {
        let m = &s[8..s.len() - 4];
        if m.len() < 12 || m[0..2] != [0x11, 3] {
            return;
        }
        let adaptation = m[9] as usize;
        let length = be16(&m[10..12]) as usize;
        if length < adaptation || 12 + length > m.len() {
            return;
        }
        let body = &m[12 + adaptation..12 + length];
        match (s[0], be16(&m[2..4])) {
            (0x3b, 0x1002) => self.dii(pid, body),
            (0x3c, 0x1003) if body.len() >= 6 => {
                let key = (pid, be32(&m[4..8]), be16(body), body[2]);
                let Some(download) = self.downloads.get_mut(&key) else {
                    return;
                };
                let block = be16(&body[4..6]) as usize;
                if download.blocks.contains(&block) {
                    return;
                }
                let offset = block * download.block_size;
                let expected = download
                    .data
                    .len()
                    .saturating_sub(offset)
                    .min(download.block_size);
                if expected == 0 || body.len() - 6 != expected {
                    self.downloads.remove(&key);
                    return;
                }
                download.data[offset..offset + expected].copy_from_slice(&body[6..]);
                download.blocks.insert(block);
                if download.blocks.len() == download.data.len().div_ceil(download.block_size) {
                    let download = self.downloads.remove(&key).unwrap();
                    if let Some(service_id) = self.selected_service {
                        out.push(Module {
                            service_id,
                            pid,
                            download_id: key.1,
                            module_id: key.2,
                            version: key.3,
                            data: download.data,
                        });
                    }
                }
            }
            _ => {}
        }
    }

    fn dii(&mut self, pid: u16, body: &[u8]) {
        if body.len() < 20 {
            return;
        }
        let download_id = be32(body);
        let block_size = be16(&body[4..6]) as usize;
        if !(1..=4096).contains(&block_size) {
            return;
        }
        let mut pos = 18 + be16(&body[16..18]) as usize;
        if pos + 2 > body.len() {
            return;
        }
        let count = be16(&body[pos..pos + 2]) as usize;
        pos += 2;
        if count > 1024 {
            return;
        }
        let mut inventory = Vec::new();
        for _ in 0..count {
            if pos + 8 > body.len() {
                return;
            }
            let size = be32(&body[pos + 2..pos + 6]) as usize;
            let info = body[pos + 7] as usize;
            if size == 0 || size > MAX_MODULE_BYTES || pos + 8 + info > body.len() {
                return;
            }
            inventory.push((
                (pid, download_id, be16(&body[pos..pos + 2]), body[pos + 6]),
                size,
            ));
            pos += 8 + info;
        }
        self.downloads
            .retain(|key, _| key.0 != pid || inventory.iter().any(|(k, _)| k == key));
        for (key, size) in inventory {
            if self
                .downloads
                .get(&key)
                .is_some_and(|d| d.data.len() == size && d.block_size == block_size)
            {
                continue;
            }
            self.downloads.remove(&key);
            if self.downloads.values().map(|d| d.data.len()).sum::<usize>() + size
                > MAX_BUFFERED_BYTES
            {
                return;
            }
            self.downloads.insert(
                key,
                Download {
                    block_size,
                    data: vec![0; size],
                    blocks: HashSet::new(),
                },
            );
        }
    }
}

fn append_sections(buffer: &mut Vec<u8>, mut data: &[u8], complete: &mut Vec<Vec<u8>>) {
    while !data.is_empty() {
        if buffer.is_empty() && data[0] == 0xff {
            break;
        }
        if buffer.len() < 3 {
            let n = (3 - buffer.len()).min(data.len());
            buffer.extend_from_slice(&data[..n]);
            data = &data[n..];
            if buffer.len() < 3 {
                break;
            }
        }
        let len = 3 + (be16(&buffer[1..3]) & 0x0fff) as usize;
        let n = (len - buffer.len()).min(data.len());
        buffer.extend_from_slice(&data[..n]);
        data = &data[n..];
        if buffer.len() == len {
            complete.push(std::mem::take(buffer));
        }
    }
}

fn crc32(data: &[u8]) -> u32 {
    let mut crc = 0xffff_ffffu32;
    for byte in data {
        crc ^= (*byte as u32) << 24;
        for _ in 0..8 {
            crc = if crc & 0x8000_0000 != 0 {
                (crc << 1) ^ 0x04c1_1db7
            } else {
                crc << 1
            };
        }
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::*;

    fn section(table: u8, payload: &[u8]) -> Vec<u8> {
        let mut data = vec![table, 0xb0, 0, 0, 1, 0xc1, 0, 0];
        data.extend_from_slice(payload);
        let len = data.len() + 1;
        data[1] |= (len >> 8) as u8;
        data[2] = len as u8;
        data.extend_from_slice(&crc32(&data).to_be_bytes());
        data
    }

    fn packet(pid: u16, section: &[u8]) -> [u8; 188] {
        let mut data = [0xff; 188];
        data[0] = 0x47;
        data[1] = 0x40 | (pid >> 8) as u8;
        data[2] = pid as u8;
        data[3] = 0x10;
        data[4] = 0;
        data[5..5 + section.len()].copy_from_slice(section);
        data
    }

    #[test]
    fn discovers_service_and_reassembles_module() {
        let pat = section(0, &[0, 1, 0xe1, 0]);
        let pmt = section(
            2,
            &[
                0xe1, 0xff, 0xf0, 0, 0x0d, 0xe1, 1, 0xf0, 4, 0xfd, 2, 0, 0x0a,
            ],
        );
        let mut dii = [0u8; 42];
        dii[..4].copy_from_slice(&[0x11, 3, 0x10, 2]);
        dii[10..12].copy_from_slice(&30u16.to_be_bytes());
        dii[12..16].copy_from_slice(&1u32.to_be_bytes());
        dii[16..18].copy_from_slice(&4u16.to_be_bytes());
        dii[30..32].copy_from_slice(&1u16.to_be_bytes());
        dii[32..34].copy_from_slice(&2u16.to_be_bytes());
        dii[34..38].copy_from_slice(&4u32.to_be_bytes());
        dii[38] = 1;
        let ddb = [
            0x11, 3, 0x10, 3, 0, 0, 0, 1, 0, 0, 0, 10, 0, 2, 1, 0, 0, 0, b't', b'e', b's', b't',
        ];
        let mut carousel = Carousel::new(Some(1));
        let mut result = Vec::new();
        for (pid, section) in [
            (0, pat),
            (0x100, pmt),
            (0x101, section(0x3b, &dii)),
            (0x101, section(0x3c, &ddb)),
        ] {
            let packet = packet(pid, &section);
            result.extend(carousel.write(&packet[..71]));
            result.extend(carousel.write(&packet[71..]));
        }
        assert_eq!(
            result,
            vec![Module {
                service_id: 1,
                pid: 0x101,
                download_id: 1,
                module_id: 2,
                version: 1,
                data: b"test".to_vec()
            }]
        );
    }
}
