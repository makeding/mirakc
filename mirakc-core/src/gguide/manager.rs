// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use actlet::prelude::*;
use serde::Serialize;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::config::{ChannelConfig, GGuideConfig};
use crate::tuner::{QueryTuners, StartStreaming, StopStreaming};

use super::{capture::Publication, collector, reception, store::Store};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub available: bool,
    pub enabled: bool,
    pub collecting: bool,
    pub retention_days: u8,
    pub max_storage_bytes: u64,
    pub asset_count: usize,
    pub binding_count: usize,
    pub passive_enabled: bool,
    pub passive_collections: usize,
    pub error: Option<String>,
}

struct State {
    store: Store,
    active: Option<JoinHandle<()>>,
    passive: HashMap<String, JoinHandle<()>>,
    passive_cooldown: HashMap<String, i64>,
    error: Option<String>,
}

#[derive(Clone)]
pub struct Manager {
    state: Arc<Mutex<State>>,
    max_bytes: u64,
    duration: u64,
}

impl Manager {
    pub fn open(config: &GGuideConfig) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.cache_dir.is_dir(),
            "G Guide cache directory does not exist"
        );
        anyhow::ensure!(
            (1..=1800).contains(&config.duration_seconds),
            "G Guide collection duration must be 1 to 1800 seconds"
        );
        let store = Store::open(
            &config.cache_dir.join("gguide.sqlite"),
            config.max_storage_bytes,
        )?;
        Ok(Self {
            state: Arc::new(Mutex::new(State {
                store,
                active: None,
                passive: HashMap::new(),
                passive_cooldown: HashMap::new(),
                error: None,
            })),
            max_bytes: config.max_storage_bytes,
            duration: config.duration_seconds,
        })
    }

    pub async fn status(&self) -> anyhow::Result<Status> {
        let state = self.state.lock().await;
        let (asset_count, binding_count) =
            state.store.counts(chrono::Utc::now().timestamp_millis())?;
        Ok(Status {
            available: true,
            enabled: state.store.enabled()?,
            collecting: state.active.is_some(),
            retention_days: 7,
            max_storage_bytes: self.max_bytes,
            asset_count,
            binding_count,
            passive_enabled: true,
            passive_collections: state.passive.len(),
            error: state.error.clone(),
        })
    }

    pub async fn load(&self) -> anyhow::Result<Publication> {
        self.state
            .lock()
            .await
            .store
            .load(chrono::Utc::now().timestamp_millis())
    }

    pub async fn asset(&self, id: &str) -> anyhow::Result<Option<super::capture::Asset>> {
        self.state
            .lock()
            .await
            .store
            .asset(id, chrono::Utc::now().timestamp_millis())
    }

    pub async fn set_enabled(&self, enabled: bool) -> anyhow::Result<()> {
        let mut state = self.state.lock().await;
        state.store.set_enabled(enabled)?;
        if !enabled {
            if let Some(active) = state.active.take() {
                active.abort();
            }
            for (_, task) in state.passive.drain() {
                task.abort();
            }
        }
        Ok(())
    }

    pub async fn clear(&self) -> anyhow::Result<()> {
        let mut state = self.state.lock().await;
        if let Some(active) = state.active.take() {
            active.abort();
        }
        for (_, task) in state.passive.drain() {
            task.abort();
        }
        state.passive_cooldown.clear();
        state.store.clear()?;
        state.error = None;
        Ok(())
    }

    pub async fn collect<T>(
        &self,
        tuner: T,
        channel: ChannelConfig,
        service_id: Option<u16>,
        duration: Option<u64>,
    ) -> anyhow::Result<bool>
    where
        T: Call<StartStreaming>
            + Call<QueryTuners>
            + TriggerFactory<StopStreaming>
            + Clone
            + Send
            + Sync
            + 'static,
    {
        self.start(tuner, channel, service_id, duration, None).await
    }

    async fn start<T>(
        &self,
        tuner: T,
        channel: ChannelConfig,
        service_id: Option<u16>,
        duration: Option<u64>,
        progress: Option<reception::Progress>,
    ) -> anyhow::Result<bool>
    where
        T: Call<StartStreaming>
            + Call<QueryTuners>
            + TriggerFactory<StopStreaming>
            + Clone
            + Send
            + Sync
            + 'static,
    {
        let duration = duration.unwrap_or(self.duration);
        anyhow::ensure!(
            (1..=1800).contains(&duration),
            "G Guide collection duration must be 1 to 1800 seconds"
        );
        let mut state = self.state.lock().await;
        anyhow::ensure!(state.store.enabled()?, "G Guide collection is disabled");
        if state.active.is_some() {
            return Ok(false);
        }
        for (_, task) in state.passive.drain() {
            task.abort();
        }
        if let Some(progress) = &progress {
            state.store.save_progress(progress)?;
        }
        let manager = self.clone();
        state.error = None;
        state.active = Some(tokio::spawn(async move {
            let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
            let capture = collector::collect(
                &tuner,
                &channel,
                service_id,
                Duration::from_secs(duration),
                sender,
            );
            tokio::pin!(capture);
            let foreground = wait_for_foreground(tuner.clone());
            tokio::pin!(foreground);
            let result = loop {
                tokio::select! {
                    biased;
                    Some(data) = receiver.recv() => {
                        if let Err(error) = manager.state.lock().await.store.save(data, chrono::Utc::now().timestamp_millis()) {
                            break Err(error);
                        }
                    },
                    result = &mut capture => break result,
                    result = &mut foreground, if progress.is_some() => break result.and_then(|()| Err(anyhow::anyhow!("G Guide collection yielded to playback"))),
                }
            };
            let mut state = manager.state.lock().await;
            let result = result.and_then(|data| {
                state
                    .store
                    .save(data, chrono::Utc::now().timestamp_millis())
            });
            let result = result.and_then(|()| {
                if let Some(mut progress) = progress {
                    progress.completed_at = Some(chrono::Utc::now().timestamp_millis());
                    state.store.save_progress(&progress)?;
                    if progress.phase == "discovery" {
                        let publication = state.store.load(progress.attempted_at)?;
                        let plans: Vec<_> = publication
                            .plans
                            .into_iter()
                            .filter(|plan| {
                                plan.channel_type == progress.channel_type
                                    && plan.channel == progress.channel
                            })
                            .map(|plan| plan.value)
                            .collect();
                        let history = state.store.progress(
                            &progress.channel_type,
                            &progress.channel,
                            progress.attempted_at,
                        )?;
                        if let Some(slot) =
                            reception::due(&plans, &history, progress.attempted_at, duration)
                        {
                            if slot.phase != "discovery" && slot.start_at <= progress.attempted_at {
                                state.store.save_progress(&reception::Progress {
                                    phase: slot.phase,
                                    cycle: slot.cycle,
                                    window_start: slot.start_at,
                                    ..progress
                                })?;
                            }
                        }
                    }
                }
                Ok(())
            });
            if let Err(error) = result {
                state.error = Some(error.to_string());
            }
            state.active = None;
        }));
        Ok(true)
    }

    pub fn start_scheduler<T>(&self, tuner: T, channels: Vec<ChannelConfig>)
    where
        T: Call<StartStreaming>
            + Call<QueryTuners>
            + TriggerFactory<StopStreaming>
            + Clone
            + Send
            + Sync
            + 'static,
    {
        let manager = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60));
            loop {
                interval.tick().await;
                if let Err(error) = manager.schedule_one(tuner.clone(), &channels).await {
                    tracing::warn!(%error, "G Guide scheduler failed");
                }
            }
        });
    }

    pub async fn start_passive(
        &self,
        channel: crate::epg::EpgChannel,
    ) -> Option<tokio::sync::mpsc::Sender<bytes::Bytes>> {
        let key = serde_json::to_string(&(
            channel.source.as_ref(),
            channel.channel_type.to_string(),
            &channel.channel,
        ))
        .ok()?;
        let now = chrono::Utc::now().timestamp_millis();
        let mut state = self.state.lock().await;
        if !state.store.enabled().ok()?
            || state.active.is_some()
            || state.passive.contains_key(&key)
            || state
                .passive_cooldown
                .get(&key)
                .is_some_and(|until| *until > now)
        {
            return None;
        }
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<bytes::Bytes>(128);
        let manager = self.clone();
        let task_key = key.clone();
        let duration = Duration::from_secs(self.duration);
        state
            .passive_cooldown
            .insert(key.clone(), now + 6 * 3_600_000);
        let task = tokio::spawn(async move {
            let result: anyhow::Result<()> = async {
                let mut capture = super::capture::Capture::new(channel.channel_type.to_string(), channel.channel, None);
                let deadline = tokio::time::Instant::now() + duration;
                let mut interval = tokio::time::interval(Duration::from_secs(2));
                interval.tick().await;
                loop {
                    tokio::select! {
                        chunk = receiver.recv() => match chunk {
                            Some(bytes) => capture.write(&bytes, chrono::Utc::now().timestamp_millis())?,
                            None => break,
                        },
                        _ = interval.tick() => {
                            let batch = std::mem::take(&mut capture.publication);
                            manager.state.lock().await.store.save(batch, chrono::Utc::now().timestamp_millis())?;
                        },
                        _ = tokio::time::sleep_until(deadline) => break,
                    }
                }
                manager.state.lock().await.store.save(capture.publication, chrono::Utc::now().timestamp_millis())?;
                Ok(())
            }.await;
            let mut state = manager.state.lock().await;
            state.passive.remove(&task_key);
            if let Err(error) = result {
                tracing::warn!(%error, "G Guide passive collection failed");
            }
        });
        state.passive.insert(key, task);
        Some(sender)
    }

    async fn schedule_one<T>(&self, tuner: T, channels: &[ChannelConfig]) -> anyhow::Result<()>
    where
        T: Call<StartStreaming>
            + Call<QueryTuners>
            + TriggerFactory<StopStreaming>
            + Clone
            + Send
            + Sync
            + 'static,
    {
        if foreground_active(&tuner).await? {
            return Ok(());
        }
        let state = self.state.lock().await;
        if state.active.is_some() || !state.store.enabled()? {
            return Ok(());
        }
        let now = chrono::Utc::now().timestamp_millis();
        let publication = state.store.load(now)?;
        let mut target = None;
        for channel in channels.iter().filter(|c| {
            c.channel_type == crate::models::ChannelType::GR
                && c.stream_format == crate::config::StreamFormat::Ts
        }) {
            let ty = channel.channel_type.to_string();
            let plans: Vec<_> = publication
                .plans
                .iter()
                .filter(|p| p.channel_type == ty && p.channel == channel.channel)
                .map(|p| p.value.clone())
                .collect();
            let progress = state.store.progress(&ty, &channel.channel, now)?;
            if let Some(slot) = reception::due(&plans, &progress, now, self.duration) {
                let duration = self.duration.min(((slot.end_at - now) / 1000) as u64);
                target = Some((
                    channel.clone(),
                    duration,
                    reception::Progress {
                        channel_type: ty,
                        channel: channel.channel.clone(),
                        phase: slot.phase,
                        cycle: slot.cycle,
                        window_start: slot.start_at,
                        attempted_at: now,
                        completed_at: None,
                    },
                ));
                break;
            }
        }
        drop(state);
        if let Some((channel, duration, progress)) = target {
            self.start(tuner, channel, None, Some(duration), Some(progress))
                .await?;
        }
        Ok(())
    }
}

async fn foreground_active<T: Call<QueryTuners>>(tuner: &T) -> anyhow::Result<bool> {
    let tuners = tuner.call(QueryTuners).await?;
    Ok(tuners
        .iter()
        .flat_map(|tuner| &tuner.users)
        .any(|user| !user.id.starts_with("job:") && !user.id.starts_with("onair-program-tracker:")))
}

async fn wait_for_foreground<T: Call<QueryTuners>>(tuner: T) -> anyhow::Result<()> {
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    loop {
        interval.tick().await;
        if foreground_active(&tuner).await? {
            return Ok(());
        }
    }
}
