// Copyright 2026 huggy
// Licensed under the Apache License, Version 2.0.

use std::time::Duration;

use actlet::prelude::*;
use tokio_stream::StreamExt;

use crate::config::ChannelConfig;
use crate::models::{TunerUser, TunerUserInfo};
use crate::tuner::{StartStreaming, StopStreaming};

use super::capture::{Capture, Publication};

pub async fn collect<T>(
    tuner_manager: &T,
    channel: &ChannelConfig,
    service_id: Option<u16>,
    duration: Duration,
    publication: tokio::sync::mpsc::Sender<Publication>,
) -> anyhow::Result<Publication>
where
    T: Call<StartStreaming> + TriggerFactory<StopStreaming>,
{
    let user = TunerUser {
        info: TunerUserInfo::Job("gguide.collect".into()),
        priority: (-1).into(),
    };
    let mut stream = tuner_manager
        .call(StartStreaming {
            channel: channel.clone().into(),
            user,
            stream_id: None,
        })
        .await??;
    let _stop = tuner_manager.trigger(StopStreaming { id: stream.id() });
    let mut capture = Capture::new(
        channel.channel_type.to_string(),
        channel.channel.clone(),
        service_id,
    );
    let deadline = tokio::time::Instant::now() + duration;
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    interval.tick().await;
    loop {
        tokio::select! {
            chunk = stream.next() => match chunk {
                Some(chunk) => capture.write(&chunk?, chrono::Utc::now().timestamp_millis())?,
                None => break,
            },
            _ = interval.tick() => {
                let data = std::mem::take(&mut capture.publication);
                publication.send(data).await?;
            },
            _ = tokio::time::sleep_until(deadline) => break,
        }
    }
    Ok(capture.publication)
}
