use std::path::PathBuf;
use std::process::Stdio;

use base64::Engine;
use bytes::Bytes;
use serde::Deserialize;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

struct SdtParser {
    packets: Vec<u8>,
    section: Vec<u8>,
    continuity: Option<u8>,
    logos: PathBuf,
}

impl SdtParser {
    fn new(logos: PathBuf) -> Self {
        Self { packets: Vec::new(), section: Vec::new(), continuity: None, logos }
    }

    fn feed(&mut self, mut data: &[u8]) {
        while !self.packets.is_empty() {
            let n = (188 - self.packets.len()).min(data.len());
            self.packets.extend_from_slice(&data[..n]);
            data = &data[n..];
            if self.packets.len() < 188 { return; }
            if self.packets[0] != 0x47 {
                let skip = self.packets.iter().position(|byte| *byte == 0x47).unwrap_or(188);
                self.packets.drain(..skip);
                continue;
            }
            let mut packet = [0u8; 188];
            packet.copy_from_slice(&self.packets);
            self.packets.clear();
            self.feed_packet(&packet);
        }
        let mut pos = 0;
        while data.len() - pos >= 188 {
            if data[pos] != 0x47 {
                pos += 1;
                continue;
            }
            self.feed_packet(&data[pos..pos + 188]);
            pos += 188;
        }
        self.packets.extend_from_slice(&data[pos..]);
    }

    fn feed_packet(&mut self, packet: &[u8]) {
        if ((packet[1] as u16 & 0x1f) << 8 | packet[2] as u16) != 0x11 { return; }
        let control = (packet[3] >> 4) & 3;
        if control != 1 && control != 3 { return; }
        let offset = if control == 3 { 5 + packet[4] as usize } else { 4 };
        if offset >= 188 { return; }
        let cc = packet[3] & 15;
        if self.continuity == Some(cc) { return; }
        if self.continuity.is_some_and(|prev| cc != (prev + 1) & 15) {
            self.section.clear();
        }
        self.continuity = Some(cc);
        let payload = &packet[offset..];
        if packet[1] & 0x40 != 0 {
            let pointer = payload[0] as usize;
            if pointer + 1 > payload.len() { self.section.clear(); return; }
            self.append(&payload[1..1 + pointer]);
            self.section.clear();
            self.append(&payload[1 + pointer..]);
        } else if !self.section.is_empty() {
            self.append(payload);
        }
    }

    fn append(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            if self.section.is_empty() && data[0] == 0xff { break; }
            if self.section.len() < 3 {
                let n = (3 - self.section.len()).min(data.len());
                self.section.extend_from_slice(&data[..n]);
                data = &data[n..];
                if self.section.len() < 3 { break; }
            }
            let len = 3 + (((self.section[1] as usize) & 0xf) << 8 | self.section[2] as usize);
            let n = (len - self.section.len()).min(data.len());
            self.section.extend_from_slice(&data[..n]);
            data = &data[n..];
            if self.section.len() == len {
                self.save_mapping();
                self.section.clear();
            }
        }
    }

    fn save_mapping(&self) {
        let s = &self.section;
        if s.len() < 15 || !matches!(s[0], 0x42 | 0x46) || s[5] & 1 == 0 { return; }
        let mut crc = 0xffff_ffffu32;
        for byte in s {
            crc ^= (*byte as u32) << 24;
            for _ in 0..8 { crc = if crc & 0x8000_0000 != 0 { (crc << 1) ^ 0x04c1_1db7 } else { crc << 1 }; }
        }
        if crc != 0 { return; }
        let nid = u16::from_be_bytes([s[8], s[9]]) as u64;
        let mut i = 11;
        while i + 5 <= s.len() - 4 {
            let sid = u16::from_be_bytes([s[i], s[i + 1]]) as u64;
            let end = i + 5 + (((s[i + 3] as usize) & 15) << 8 | s[i + 4] as usize);
            if end > s.len() - 4 { break; }
            let mut d = i + 5;
            while d + 2 <= end {
                let next = d + 2 + s[d + 1] as usize;
                if next > end { break; }
                if s[d] == 0xcf && next >= d + 5 && matches!(s[d + 2], 1 | 2) {
                    let logo_id = ((s[d + 3] as u16 & 1) << 8) | s[d + 4] as u16;
                    let path = self.logos.join(format!("service-{}.logo-id", nid * 100_000 + sid));
                    let value = logo_id.to_string();
                    if std::fs::read_to_string(&path).ok().as_deref() != Some(value.as_str()) {
                        crate::file_util::save_data(value.as_bytes(), path);
                    }
                }
                d = next;
            }
            i = end;
        }
    }
}

#[derive(Deserialize)]
struct Logo {
    #[serde(rename = "type")]
    kind: u8,
    id: i16,
    nid: u16,
    data: String,
    #[serde(default)]
    services: Vec<LogoService>,
}

#[derive(Deserialize)]
struct LogoService {
    nid: u16,
    sid: u16,
}

pub(crate) async fn collect(cache_dir: PathBuf, mut chunks: mpsc::Receiver<Bytes>) -> anyhow::Result<()> {
    let mut child = tokio::process::Command::new("nice")
        .args(["-n", "10", "mirakc-arib"])
        .arg("collect-logos")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut input = child.stdin.take().unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let logos = cache_dir.join("logos");
    tokio::fs::create_dir_all(&logos).await?;
    let mut sdt = SdtParser::new(logos.clone());
    let writer = tokio::spawn(async move {
        while let Some(chunk) = chunks.recv().await {
            sdt.feed(&chunk);
            if input.write_all(&chunk).await.is_err() { break; }
        }
    });
    while let Some(line) = lines.next_line().await? {
        let logo: Logo = serde_json::from_str(&line)?;
        let encoded = logo.data.strip_prefix("data:image/png;base64,")
            .ok_or_else(|| anyhow::anyhow!("invalid logo data URI"))?;
        let data = base64::engine::general_purpose::STANDARD.decode(encoded)?;
        let path = logos.join(format!("broadcast-{}-{}-{}.png", logo.nid, logo.id, logo.kind));
        if std::fs::read(&path).ok().as_deref() != Some(data.as_slice()) {
            crate::file_util::save_data(data.as_slice(), path);
        }
        for service in logo.services {
            let path = logos.join(format!("service-{}.logo-id", service.nid as u64 * 100_000 + service.sid as u64));
            let value = logo.id.to_string();
            if std::fs::read_to_string(&path).ok().as_deref() != Some(value.as_str()) {
                crate::file_util::save_data(value.as_bytes(), path);
            }
        }
    }
    writer.abort();
    Ok(())
}
