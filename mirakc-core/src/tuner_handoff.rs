//! MPEG-TS packet buffering and PCR matching for tuner handoff.

use std::collections::VecDeque;

use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use std::time::Duration;

pub(crate) type Reader = Box<dyn AsyncRead + Send + Unpin>;

pub(crate) struct Candidate {
    pub reader: Reader,
    pub result: oneshot::Sender<bool>,
}

/// Keeps the broadcaster's input stable while the physical tuner changes.
pub(crate) async fn relay<W: AsyncWrite + Unpin>(
    mut source: Reader,
    mut output: W,
    mut requests: mpsc::Receiver<Candidate>,
) {
    let mut old_probe = HandoffBuffer::new();
    let mut data = vec![0; 32 * 1024];
    let mut pending = BytesMut::new();
    let mut aligned = false;
    loop {
        tokio::select! {
            read = source.read(&mut data) => {
                let Ok(n) = read else { break };
                if n == 0 { let _ = output.write_all(&pending).await; break; }
                if write_source(&mut output, &mut pending, &mut aligned, &mut old_probe, &data[..n]).await.is_err() { break; }
            }
            Some(mut candidate) = requests.recv() => {
                let mut buffer = HandoffBuffer::new();
                let mut next_data = vec![0; 32 * 1024];
                let deadline = tokio::time::sleep(Duration::from_secs(5));
                tokio::pin!(deadline);
                let switched = loop {
                    tokio::select! {
                        _ = &mut deadline => break false,
                        read = source.read(&mut data) => {
                            let Ok(n) = read else { break false };
                            if n == 0 { break false; }
                            if write_source(&mut output, &mut pending, &mut aligned, &mut old_probe, &data[..n]).await.is_err() { break false; }
                        }
                        read = candidate.reader.read(&mut next_data) => {
                            let Ok(n) = read else { break false };
                            if n == 0 { break false; }
                            buffer.push(&next_data[..n]);
                        }
                    }
                    if let Some(pcr) = old_probe.last_pcr() {
                        if let Some(buffered) = buffer.take_from(pcr, 100) {
                            if output.write_all(&buffered).await.is_err() { break false; }
                            pending = buffer.pending.split();
                            aligned = true;
                            break true;
                        }
                    }
                };
                if switched {
                    source = candidate.reader;
                    old_probe = buffer;
                }
                let _ = candidate.result.send(switched);
            }
        }
    }
}

async fn write_source<W: AsyncWrite + Unpin>(
    output: &mut W,
    pending: &mut BytesMut,
    aligned: &mut bool,
    probe: &mut HandoffBuffer,
    data: &[u8],
) -> std::io::Result<()> {
    pending.extend_from_slice(data);
    if !*aligned {
        let prefix = pending.iter().position(|byte| *byte == 0x47).unwrap_or(pending.len());
        output.write_all(&pending.split_to(prefix)).await?;
        *aligned = !pending.is_empty();
        if !*aligned { return Ok(()); }
    }
    // The held suffix has not reached subscribers, so the switch never
    // splices a new TS packet into the middle of an old one.
    let length = pending.len() / PACKET_SIZE * PACKET_SIZE;
    if length != 0 {
        let complete = pending.split_to(length);
        output.write_all(&complete).await?;
        probe.push(&complete);
        probe.discard_packets();
    }
    Ok(())
}

const PACKET_SIZE: usize = 188;
const PCR_WRAP: u64 = (1u64 << 33) * 300;
const MAX_PACKETS: usize = 256 * 1024;

/// Accumulates complete TS packets and retains their PCRs for stream alignment.
pub(crate) struct HandoffBuffer {
    pending: BytesMut,
    packets: VecDeque<(Bytes, Option<(u16, u64)>)>,
    last_pcr: Option<(u16, u64)>,
}

impl HandoffBuffer {
    pub(crate) fn new() -> Self {
        Self {
            pending: BytesMut::new(),
            packets: VecDeque::new(),
            last_pcr: None,
        }
    }

    pub(crate) fn push(&mut self, data: &[u8]) {
        self.pending.extend_from_slice(data);
        while self.pending.len() >= PACKET_SIZE {
            if self.pending[0] != 0x47 {
                self.pending.advance(1);
                continue;
            }
            let packet = self.pending.split_to(PACKET_SIZE).freeze();
            let pcr = read_pcr(&packet);
            if pcr.is_some() {
                self.last_pcr = pcr;
            }
            self.packets.push_back((packet, pcr));
            if self.packets.len() > MAX_PACKETS {
                self.packets.pop_front();
            }
        }
    }

    pub(crate) fn last_pcr(&self) -> Option<(u16, u64)> {
        self.last_pcr
    }

    fn discard_packets(&mut self) {
        self.packets.clear();
    }

    /// Return buffered packets from the first matching PCR at or after the
    /// source PCR plus the requested margin, including PCR wraparound.
    pub(crate) fn take_from(&mut self, source: (u16, u64), margin_ms: u64) -> Option<Bytes> {
        let target = (source.1 + margin_ms * 27_000) % PCR_WRAP;
        let index = self.packets.iter().position(|(_, pcr)| {
            pcr.is_some_and(|(pid, value)| {
                pid == source.0 && (value + PCR_WRAP - target) % PCR_WRAP < PCR_WRAP / 2
            })
        })?;
        self.packets.drain(..index);
        let mut output = BytesMut::with_capacity(self.packets.len() * PACKET_SIZE);
        for (packet, _) in self.packets.drain(..) {
            output.extend_from_slice(&packet);
        }
        Some(output.freeze())
    }
}

fn read_pcr(packet: &[u8]) -> Option<(u16, u64)> {
    let adaptation_control = (packet[3] >> 4) & 3;
    if !matches!(adaptation_control, 2 | 3) || packet[4] < 7 || packet[5] & 0x10 == 0 {
        return None;
    }
    let pid = ((packet[1] as u16 & 0x1f) << 8) | packet[2] as u16;
    let base = (packet[6] as u64) << 25
        | (packet[7] as u64) << 17
        | (packet[8] as u64) << 9
        | (packet[9] as u64) << 1
        | (packet[10] as u64) >> 7;
    let extension = ((packet[10] as u64 & 1) << 8) | packet[11] as u64;
    Some((pid, base * 300 + extension))
}

