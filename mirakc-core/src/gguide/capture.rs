// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.
// Based on Mirakurun's GGuideCapture.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{bindings, carousel, decoder, images, index, reception};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Source {
    pub channel_type: String,
    pub channel: String,
    pub service_id: u16,
    pub pid: u16,
    pub download_id: u32,
    pub module_id: u16,
    pub module_version: u8,
    pub module_hash: String,
    pub module_name: Option<String>,
    pub record_offset: usize,
    pub record_type: u8,
    pub image_offset: usize,
    pub metadata_hex: String,
    pub first_received_at: i64,
    pub last_received_at: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Asset {
    pub id: String,
    pub size: usize,
    pub image: images::Image,
    pub sources: Vec<Source>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Fact<T> {
    pub channel_type: String,
    pub channel: String,
    pub service_id: u16,
    pub first_received_at: i64,
    pub received_at: i64,
    pub value: T,
}

#[derive(Default, Serialize, Deserialize)]
pub struct Publication {
    pub assets: HashMap<String, Asset>,
    pub bindings: Vec<Fact<bindings::Binding>>,
    pub index: Vec<Fact<index::IndexValue>>,
    pub plans: Vec<Fact<reception::Definition>>,
}

pub struct Capture {
    carousel: carousel::Carousel,
    channel_type: String,
    channel: String,
    seen: HashSet<String>,
    pub publication: Publication,
}

fn digest(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl Capture {
    pub fn new(channel_type: String, channel: String, service_id: Option<u16>) -> Self {
        Self {
            carousel: carousel::Carousel::new(service_id),
            channel_type,
            channel,
            seen: HashSet::new(),
            publication: Publication::default(),
        }
    }

    pub fn write(&mut self, data: &[u8], received_at: i64) -> anyhow::Result<()> {
        for module in self.carousel.write(data) {
            let module_hash = digest(&module.data);
            if !self.seen.insert(module_hash.clone()) {
                continue;
            }
            anyhow::ensure!(
                self.seen.len() <= 8192,
                "G Guide module count limit exceeded"
            );
            let module_name = if module.data.len() >= 15
                && module.data[4..15]
                    .iter()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
            {
                Some(format!(
                    "{}.{}",
                    String::from_utf8_lossy(&module.data[4..12]),
                    String::from_utf8_lossy(&module.data[12..15])
                ))
            } else {
                None
            };
            for record in decoder::decode_records(&module.data)? {
                let mut images = images::extract(&record.plaintext, record.offset, record.kind);
                if record.kind == 0x56 {
                    bindings::apply_pap_palette(&record.plaintext, &mut images);
                }
                let fact = |value| Fact {
                    channel_type: self.channel_type.clone(),
                    channel: self.channel.clone(),
                    service_id: module.service_id,
                    first_received_at: received_at,
                    received_at,
                    value,
                };
                if let Some(binding) = bindings::parse(record.kind, &record.plaintext, &images) {
                    self.publication.bindings.push(fact(binding));
                }
                if record.kind == 0xdf {
                    for binding in bindings::parse_obj12_index(&record.plaintext) {
                        self.publication.bindings.push(fact(binding));
                    }
                }
                for value in index::parse(record.kind, &record.metadata, &record.plaintext) {
                    self.publication.index.push(Fact {
                        channel_type: self.channel_type.clone(),
                        channel: self.channel.clone(),
                        service_id: module.service_id,
                        first_received_at: received_at,
                        received_at,
                        value,
                    });
                }
                if let Some(value) =
                    reception::parse(record.kind, &record.metadata, &record.plaintext)
                {
                    self.publication.plans.push(Fact {
                        channel_type: self.channel_type.clone(),
                        channel: self.channel.clone(),
                        service_id: module.service_id,
                        first_received_at: received_at,
                        received_at,
                        value,
                    });
                }
                for image in images {
                    let id = digest(&image.data);
                    let source = Source {
                        channel_type: self.channel_type.clone(),
                        channel: self.channel.clone(),
                        service_id: module.service_id,
                        pid: module.pid,
                        download_id: module.download_id,
                        module_id: module.module_id,
                        module_version: module.version,
                        module_hash: module_hash.clone(),
                        module_name: module_name.clone(),
                        record_offset: image.record_offset,
                        record_type: image.record_type,
                        image_offset: image.image_offset,
                        metadata_hex: record
                            .metadata
                            .iter()
                            .map(|byte| format!("{byte:02x}"))
                            .collect(),
                        first_received_at: received_at,
                        last_received_at: received_at,
                    };
                    self.publication
                        .assets
                        .entry(id.clone())
                        .and_modify(|asset| asset.sources.push(source.clone()))
                        .or_insert(Asset {
                            id,
                            size: image.data.len(),
                            image,
                            sources: vec![source],
                        });
                }
            }
        }
        Ok(())
    }
}
