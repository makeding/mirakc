// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

use super::bindings::Binding;
use super::capture::{Asset, Fact, Publication};
use super::index::IndexValue;
use super::reception::Progress;

const RETENTION_MS: i64 = 7 * 24 * 60 * 60 * 1000;

pub struct Store {
    db: Connection,
    max_bytes: u64,
}

fn key(value: &impl Serialize) -> anyhow::Result<String> {
    Ok(Sha256::digest(serde_json::to_vec(value)?)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect())
}

impl Store {
    pub fn open(path: &Path, max_bytes: u64) -> anyhow::Result<Self> {
        let db = Connection::open(path)?;
        db.execute_batch("CREATE TABLE IF NOT EXISTS assets (id TEXT PRIMARY KEY, metadata TEXT NOT NULL, data BLOB NOT NULL, received_at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS facts (kind TEXT NOT NULL, id TEXT NOT NULL, metadata TEXT NOT NULL, received_at INTEGER NOT NULL, PRIMARY KEY(kind,id));
            CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS progress (channel_type TEXT NOT NULL, channel TEXT NOT NULL, phase TEXT NOT NULL, data TEXT NOT NULL, attempted_at INTEGER NOT NULL, PRIMARY KEY(channel_type,channel,phase));")?;
        Ok(Self { db, max_bytes })
    }

    pub fn enabled(&self) -> anyhow::Result<bool> {
        let value: Option<String> = self
            .db
            .query_row(
                "SELECT value FROM settings WHERE key='enabled'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        Ok(value.as_deref() != Some("false"))
    }

    pub fn counts(&self, now: i64) -> anyhow::Result<(usize, usize)> {
        let cutoff = now - RETENTION_MS;
        let assets = self.db.query_row(
            "SELECT COUNT(*) FROM assets WHERE received_at>?1",
            [cutoff],
            |row| row.get(0),
        )?;
        let bindings = self.db.query_row(
            "SELECT COUNT(*) FROM facts WHERE kind='binding' AND received_at>?1",
            [cutoff],
            |row| row.get(0),
        )?;
        Ok((assets, bindings))
    }

    pub fn set_enabled(&self, enabled: bool) -> anyhow::Result<()> {
        self.db.execute("INSERT INTO settings(key,value) VALUES('enabled',?1) ON CONFLICT(key) DO UPDATE SET value=excluded.value", [enabled.to_string()])?;
        Ok(())
    }

    pub fn save(&mut self, publication: Publication, now: i64) -> anyhow::Result<()> {
        let tx = self.db.transaction()?;
        let cutoff = now - RETENTION_MS;
        tx.execute("DELETE FROM assets WHERE received_at <= ?1", [cutoff])?;
        tx.execute("DELETE FROM facts WHERE received_at <= ?1", [cutoff])?;
        for (_, mut asset) in publication.assets {
            let prior: Option<String> = tx
                .query_row(
                    "SELECT metadata FROM assets WHERE id=?1",
                    [&asset.id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(prior) = prior {
                let prior: Asset = serde_json::from_str(&prior)?;
                for source in prior
                    .sources
                    .into_iter()
                    .filter(|source| source.last_received_at > cutoff)
                {
                    if let Some(next) = asset.sources.iter_mut().find(|next| {
                        next.channel_type == source.channel_type
                            && next.channel == source.channel
                            && next.service_id == source.service_id
                            && next.module_hash == source.module_hash
                            && next.record_offset == source.record_offset
                            && next.image_offset == source.image_offset
                    }) {
                        next.first_received_at =
                            next.first_received_at.min(source.first_received_at);
                        next.last_received_at = next.last_received_at.max(source.last_received_at);
                    } else {
                        asset.sources.push(source);
                    }
                }
            }
            let data = std::mem::take(&mut asset.image.data);
            let received_at = asset
                .sources
                .iter()
                .map(|s| s.last_received_at)
                .max()
                .unwrap_or(now);
            tx.execute("INSERT INTO assets(id,metadata,data,received_at) VALUES(?1,?2,?3,?4) ON CONFLICT(id) DO UPDATE SET metadata=excluded.metadata,data=excluded.data,received_at=excluded.received_at", params![asset.id, serde_json::to_string(&asset)?, data, received_at])?;
        }
        for mut fact in publication.bindings {
            let id = key(&(
                &fact.channel_type,
                &fact.channel,
                fact.service_id,
                &fact.value.kind,
                fact.value.object_id,
            ))?;
            let prior: Option<String> = tx
                .query_row(
                    "SELECT metadata FROM facts WHERE kind='binding' AND id=?1",
                    [&id],
                    |row| row.get(0),
                )
                .optional()?;
            if let Some(prior) = prior {
                let previous: Fact<Binding> = serde_json::from_str(&prior)?;
                fact.first_received_at = fact.first_received_at.min(previous.first_received_at);
                let mut members = previous.value.members;
                for incoming in fact.value.members {
                    if let Some(item) = members.iter_mut().find(|item| {
                        item.role == incoming.role
                            && item.order.unwrap_or(0) == incoming.order.unwrap_or(0)
                    }) {
                        item.object_id = incoming.object_id.or(item.object_id);
                        item.asset_id = incoming.asset_id.or_else(|| item.asset_id.take());
                        item.uri = incoming.uri.or_else(|| item.uri.take());
                        item.mime_type = incoming.mime_type.or_else(|| item.mime_type.take());
                        item.image_offset = incoming.image_offset.or(item.image_offset);
                        item.order = incoming.order.or(item.order);
                        item.text = incoming.text.or_else(|| item.text.take());
                    } else {
                        members.push(incoming);
                    }
                }
                fact.value.members = members;
                fact.value.start_raw = fact.value.start_raw.or(previous.value.start_raw);
                fact.value.end_raw = fact.value.end_raw.or(previous.value.end_raw);
                if fact.value.raw_controls.is_empty() {
                    fact.value.raw_controls = previous.value.raw_controls;
                }
                fact.received_at = fact.received_at.max(previous.received_at);
            }
            put_fact(&tx, "binding", &id, &fact)?;
        }
        for fact in publication.index {
            let value_id = match &fact.value {
                IndexValue::Program { id, .. }
                | IndexValue::Media { id, .. }
                | IndexValue::Switch { id }
                | IndexValue::Link { id, .. }
                | IndexValue::Channel { id, .. }
                | IndexValue::Schedule { id, .. } => id,
            };
            let kind = match &fact.value {
                IndexValue::Program { .. } => "program",
                IndexValue::Media { .. } => "media",
                IndexValue::Switch { .. } => "switch",
                IndexValue::Link { .. } => "link",
                IndexValue::Channel { .. } => "channel",
                IndexValue::Schedule { .. } => "schedule",
            };
            let id = key(&(
                &fact.channel_type,
                &fact.channel,
                fact.service_id,
                kind,
                value_id,
            ))?;
            put_fact(&tx, "index", &id, &fact)?;
        }
        for fact in publication.plans {
            let id = key(&(
                &fact.channel_type,
                &fact.channel,
                fact.service_id,
                &fact.value.id,
            ))?;
            put_fact(&tx, "plan", &id, &fact)?;
        }
        let bytes: u64 = tx.query_row("SELECT (SELECT COALESCE(SUM(length(metadata)+length(data)),0) FROM assets) + (SELECT COALESCE(SUM(length(metadata)),0) FROM facts)", [], |row| row.get(0))?;
        anyhow::ensure!(bytes <= self.max_bytes, "G Guide storage limit exceeded");
        tx.commit()?;
        Ok(())
    }

    pub fn clear(&self) -> anyhow::Result<()> {
        self.db.execute_batch(
            "BEGIN; DELETE FROM assets; DELETE FROM facts; DELETE FROM progress; COMMIT;",
        )?;
        Ok(())
    }

    pub fn progress(
        &self,
        channel_type: &str,
        channel: &str,
        now: i64,
    ) -> anyhow::Result<Vec<Progress>> {
        let mut query = self.db.prepare("SELECT data FROM progress WHERE channel_type=?1 AND channel=?2 AND attempted_at>?3 ORDER BY attempted_at DESC")?;
        let rows = query.query_map(params![channel_type, channel, now - RETENTION_MS], |row| {
            row.get::<_, String>(0)
        })?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }

    pub fn save_progress(&self, progress: &Progress) -> anyhow::Result<()> {
        self.db.execute("INSERT INTO progress(channel_type,channel,phase,data,attempted_at) VALUES(?1,?2,?3,?4,?5) ON CONFLICT(channel_type,channel,phase) DO UPDATE SET data=excluded.data,attempted_at=excluded.attempted_at", params![progress.channel_type, progress.channel, progress.phase, serde_json::to_string(progress)?, progress.attempted_at])?;
        Ok(())
    }

    pub fn load(&self, now: i64) -> anyhow::Result<Publication> {
        let cutoff = now - RETENTION_MS;
        let mut publication = Publication::default();
        let mut assets = self
            .db
            .prepare("SELECT metadata FROM assets WHERE received_at > ?1 ORDER BY id")?;
        let rows = assets.query_map([cutoff], |row| row.get::<_, String>(0))?;
        for row in rows {
            let mut asset: Asset = serde_json::from_str(&row?)?;
            asset
                .sources
                .retain(|source| source.last_received_at > cutoff);
            publication.assets.insert(asset.id.clone(), asset);
        }
        publication.bindings = self.load_facts("binding", cutoff)?;
        publication.index = self.load_facts("index", cutoff)?;
        publication.plans = self.load_facts("plan", cutoff)?;
        Ok(publication)
    }

    pub fn asset(&self, id: &str, now: i64) -> anyhow::Result<Option<Asset>> {
        let row: Option<(String, Vec<u8>)> = self
            .db
            .query_row(
                "SELECT metadata,data FROM assets WHERE id=?1 AND received_at>?2",
                params![id, now - RETENTION_MS],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        row.map(|(metadata, data)| {
            let mut asset: Asset = serde_json::from_str(&metadata)?;
            asset.image.data = data;
            Ok(asset)
        })
        .transpose()
    }

    fn load_facts<T: DeserializeOwned>(
        &self,
        kind: &str,
        cutoff: i64,
    ) -> anyhow::Result<Vec<Fact<T>>> {
        let mut statement = self
            .db
            .prepare("SELECT metadata FROM facts WHERE kind=?1 AND received_at > ?2 ORDER BY id")?;
        let rows = statement.query_map(params![kind, cutoff], |row| row.get::<_, String>(0))?;
        rows.map(|row| Ok(serde_json::from_str(&row?)?)).collect()
    }
}

fn put_fact<T: Serialize>(
    tx: &rusqlite::Transaction<'_>,
    kind: &str,
    id: &str,
    fact: &Fact<T>,
) -> anyhow::Result<()> {
    tx.execute("INSERT INTO facts(kind,id,metadata,received_at) VALUES(?1,?2,?3,?4) ON CONFLICT(kind,id) DO UPDATE SET metadata=excluded.metadata,received_at=excluded.received_at WHERE excluded.received_at >= facts.received_at", params![kind, id, serde_json::to_string(fact)?, fact.received_at])?;
    Ok(())
}
