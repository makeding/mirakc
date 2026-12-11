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
    while let Ok(Some(chunk)) = tokio::time::timeout_at(deadline, stream.next()).await {
        let chunk = chunk?;
        capture.write(&chunk, chrono::Utc::now().timestamp_millis())?;
    }
    Ok(capture.publication)
}
