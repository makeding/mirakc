use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use actlet::prelude::*;
use indexmap::IndexMap;
use serde::Deserialize;
use tokio::io::AsyncReadExt;

#[cfg(test)]
use serde::Serialize;
use tracing::Instrument;

use crate::command_util;
use crate::config::ChannelConfig;
use crate::config::Config;
use crate::epg::*;
use crate::models::*;
use crate::tuner::*;

pub struct ServiceScanner<T> {
    config: Arc<Config>,
    tuner_manager: T,
}

// TODO: The following implementation has code clones similar to
//       ClockSynchronizer and EitCollector.

impl<T> ServiceScanner<T>
where
    T: Clone,
    T: Call<StartStreaming>,
    T: Call<QueryTuners>,
    T: TriggerFactory<StopStreaming>,
{
    const LABEL: &'static str = "epg.scan-services";

    pub fn new(config: Arc<Config>, tuner_manager: T) -> Self {
        ServiceScanner {
            config,
            tuner_manager,
        }
    }

    pub async fn scan_services<C: Spawn>(
        self,
        ctx: &C,
        yield_to_playback: bool,
    ) -> anyhow::Result<Option<Vec<(EpgChannel, Option<IndexMap<ServiceId, EpgService>>)>>>
    {
        let mut results = Vec::new();
        let mut satellite_networks: HashMap<ChannelType, Vec<NetworkTransport>> = HashMap::new();
        let cached_services: Vec<(ServiceId, EpgService)> = self.config.epg.cache_dir.as_ref()
            .and_then(|path| std::fs::read(path.join("services.json")).ok())
            .and_then(|data| serde_json::from_slice(&data).ok())
            .unwrap_or_default();

        for channel in self.config.channels.iter() {
            if yield_to_playback && playback_active(&self.tuner_manager).await? {
                return Ok(None);
            }
            if self.config.epg.fast_satellite_scan && channel.source.is_none()
                && channel.stream_format == crate::config::StreamFormat::Ts
                && matches!(channel.channel_type, ChannelType::BS | ChannelType::CS)
            {
                if !satellite_networks.contains_key(&channel.channel_type) {
                    let scan = Self::scan_network(channel, self.config.jobs.scan_services.timeout,
                        &self.tuner_manager, ctx);
                    let transports = if yield_to_playback {
                        tokio::select! {
                            result = scan => result?,
                            result = wait_for_playback(&self.tuner_manager) => {
                                result?;
                                return Ok(None);
                            },
                        }
                    } else { scan.await? };
                    satellite_networks.insert(channel.channel_type, transports);
                }
                let epg_channel: EpgChannel = channel.clone().into();
                let explicit_tsid = channel.channel.split_once('@')
                    .and_then(|(_, tsid)| tsid.parse::<u16>().ok());
                let frequency = satellite_frequency(channel);
                let transport = satellite_networks[&channel.channel_type].iter().find(|transport| {
                    frequency == Some(transport.frequency_hz) && (explicit_tsid == Some(transport.transport_stream_id)
                        || transport.services.iter().any(|service| {
                            let id = ServiceId::new(transport.original_network_id.into(), service.sid.into());
                            cached_services.iter().any(|(cached_id, cached)|
                                *cached_id == id && cached.channel == epg_channel)
                        }))
                });
                if let Some(transport) = transport.filter(|transport| !transport.services.is_empty()) {
                    let mut map = IndexMap::new();
                    for service in &transport.services {
                        let sid: Sid = service.sid.into();
                        if (!channel.services.is_empty() && !channel.services.contains(&sid))
                            || channel.excluded_services.contains(&sid) { continue; }
                        let ts = TsService {
                            nid: transport.original_network_id.into(),
                            tsid: transport.transport_stream_id.into(),
                            sid,
                            service_type: service.service_type,
                            logo_id: service.logo_id,
                            remote_control_key_id: transport.remote_control_key_id,
                            name: service.name.clone(),
                        };
                        let service = EpgService::from((channel, &ts));
                        map.insert(service.id, service);
                    }
                    results.push((epg_channel, Some(map)));
                    continue;
                }
            }
            let command = match channel.stream_format {
                crate::config::StreamFormat::Ts => &self.config.jobs.scan_services.command,
                crate::config::StreamFormat::Tlv => &self.config.jobs.scan_services.tlv_command,
            };
            let scan = Self::scan_services_in_channel(
                channel,
                command,
                self.config.jobs.scan_services.timeout,
                &self.tuner_manager,
                ctx,
            );
            let result = match if yield_to_playback {
                tokio::select! {
                    result = scan => result,
                    result = wait_for_playback(&self.tuner_manager) => {
                        result?;
                        return Ok(None);
                    },
                }
            } else {
                scan.await
            } {
                Ok(services) => {
                    let mut map = IndexMap::new();
                    for service in services.into_iter() {
                        map.insert(service.id, service.clone());
                    }
                    Some(map)
                }
                Err(err) => {
                    tracing::error!(%err, channel.name, "Failed to scan services");
                    None
                }
            };
            results.push((channel.clone().into(), result));
        }

        Ok(Some(results))
    }

    async fn scan_network<C: Spawn>(channel: &ChannelConfig, timeout: Duration,
        tuner_manager: &T, ctx: &C) -> anyhow::Result<Vec<NetworkTransport>> {
        let user = TunerUser {
            info: TunerUserInfo::Job(Self::LABEL.to_string()), priority: (-1).into(),
        };
        let stream = tuner_manager.call(StartStreaming {
            channel: channel.clone().into(), user, stream_id: None,
        }).await??;
        let stop_trigger = tuner_manager.trigger(StopStreaming { id: stream.id() });
        let mut pipeline = command_util::spawn_pipeline(
            vec!["mirakc-arib scan-network".to_string()], stream.id(), Self::LABEL, ctx)?;
        let (input, mut output) = pipeline.take_endpoints();
        let duration = if channel.channel_type == ChannelType::CS { 25 } else { 15 };
        let (handle, _) = ctx.spawn_task(async move {
            let _ = tokio::time::timeout(Duration::from_secs(duration),
                stream.pipe_psi(input, &[0x10, 0x11])).await;
        }.in_current_span());
        let mut buf = Vec::new();
        tokio::time::timeout(timeout, output.read_to_end(&mut buf)).await??;
        drop(stop_trigger);
        drop(pipeline);
        let _ = handle.await;
        Ok(serde_json::from_slice(&buf)?)
    }

    async fn scan_services_in_channel<C: Spawn>(
        channel: &ChannelConfig,
        command: &str,
        timeout: Duration,
        tuner_manager: &T,
        ctx: &C,
    ) -> anyhow::Result<Vec<EpgService>> {
        tracing::debug!(channel.name, "Scanning services...");

        let user = TunerUser {
            info: TunerUserInfo::Job(Self::LABEL.to_string()),
            priority: (-1).into(),
        };

        let stream = tuner_manager
            .call(StartStreaming {
                channel: channel.clone().into(),
                user,
                stream_id: None,
            })
            .await??;

        let msg = StopStreaming { id: stream.id() };
        let stop_trigger = tuner_manager.trigger(msg);

        let template = mustache::compile_str(command)?;
        let data = mustache::MapBuilder::new()
            .insert("sids", &channel.services)?
            .insert("xsids", &channel.excluded_services)?
            .build();
        let cmd = template.render_data_to_string(&data)?;

        let mut pipeline = command_util::spawn_pipeline(vec![cmd], stream.id(), Self::LABEL, ctx)?;

        let (input, mut output) = pipeline.take_endpoints();

        let is_ts = channel.stream_format == crate::config::StreamFormat::Ts;
        let (handle, _) = ctx.spawn_task(async move {
            if is_ts {
                stream.pipe_psi(input, &[0x00, 0x10, 0x11]).await;
            } else {
                stream.pipe(input).await;
            }
        }.in_current_span());

        let mut buf = Vec::new();
        tokio::time::timeout(timeout, output.read_to_end(&mut buf)).await??;

        drop(stop_trigger);

        // Explicitly dropping the output of the pipeline is needed.  The output
        // holds the child processes and it kills them when dropped.
        drop(pipeline);

        // Wait for the task so that the tuner is released before a request for
        // streaming in the next iteration.
        let _ = handle.await;

        anyhow::ensure!(!buf.is_empty(), "No service, maybe out of service");

        let services: Vec<TsService> = serde_json::from_slice(&buf)?;
        tracing::debug!(
            channel.name,
            services.len = services.len(),
            "Found services"
        );

        Ok(services
            .into_iter()
            .map(|sv| EpgService::from((channel, &sv)))
            .collect())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NetworkTransport {
    original_network_id: u16,
    transport_stream_id: u16,
    frequency_hz: u64,
    remote_control_key_id: u16,
    services: Vec<NetworkService>,
}

fn satellite_frequency(channel: &ChannelConfig) -> Option<u64> {
    let prefix = match channel.channel_type {
        ChannelType::BS => "BS",
        ChannelType::CS => "CS",
        _ => return None,
    };
    let number: u64 = channel.channel.strip_prefix(prefix)?
        .split(['_', '@', '-']).next()?.parse().ok()?;
    let if_khz = match channel.channel_type {
        ChannelType::BS if number % 2 == 1 && number <= 23 => 1_049_480 + 38_360 * (number / 2),
        ChannelType::CS if number >= 2 && number <= 24 && number % 2 == 0 => 1_613_000 + 40_000 * (number / 2 - 1),
        _ => return None,
    };
    Some((if_khz + 10_678_000) * 1000)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NetworkService {
    sid: u16,
    #[serde(rename = "type")]
    service_type: u16,
    logo_id: i16,
    name: String,
}

async fn wait_for_playback<T: Call<QueryTuners>>(tuner_manager: &T) -> actlet::Result<()> {
    loop {
        if playback_active(tuner_manager).await? {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[derive(Clone, Deserialize)]
#[cfg_attr(test, derive(Serialize))]
#[serde(rename_all = "camelCase")]
struct TsService {
    nid: Nid,
    #[allow(dead_code)]
    tsid: Tsid,
    sid: Sid,
    #[serde(rename = "type")]
    service_type: u16,
    #[serde(default)]
    logo_id: i16,
    #[serde(default)]
    remote_control_key_id: u16,
    name: String,
}

impl From<(&ChannelConfig, &TsService)> for EpgService {
    fn from((ch, sv): (&ChannelConfig, &TsService)) -> Self {
        EpgService {
            id: ServiceId::new(sv.nid, sv.sid),
            service_type: sv.service_type,
            logo_id: sv.logo_id,
            remote_control_key_id: sv.remote_control_key_id,
            name: sv.name.clone(),
            channel: ch.clone().into(),
            alternatives: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tuner::stub::TunerManagerStub;
    use assert_matches::assert_matches;
    use test_log::test;

    #[test(tokio::test)]
    async fn test_scan_services_in_channel() {
        let ctx = actlet::stubs::Context::default();

        let stub = TunerManagerStub::default();

        let expected = vec![TsService {
            nid: 1.into(),
            tsid: 2.into(),
            sid: 3.into(),
            service_type: 4,
            logo_id: 0,
            remote_control_key_id: 1,
            name: "service".to_string(),
        }];
        let config_yml = format!(
            r#"
            channels:
              - name: channel
                type: GR
                channel: '0'
            jobs:
              scan-services:
                command: echo '{}'
        "#,
            serde_json::to_string(&expected).unwrap()
        );
        let config = Arc::new(serde_norway::from_str::<Config>(&config_yml).unwrap());
        let result = ServiceScanner::scan_services_in_channel(
            &config.channels[0],
            &config.jobs.scan_services.command,
            config.jobs.scan_services.timeout,
            &stub,
            &ctx,
        )
        .await;
        assert_matches!(result, Ok(services) => {
            assert_eq!(services.len(), 1);
        });

        // Emulate out of services by using `false`
        let config = Arc::new(
            serde_norway::from_str::<Config>(
                r#"
            channels:
              - name: channel
                type: GR
                channel: '0'
            jobs:
              scan-services:
                command: false
        "#,
            )
            .unwrap(),
        );
        let result = ServiceScanner::scan_services_in_channel(
            &config.channels[0],
            &config.jobs.scan_services.command,
            config.jobs.scan_services.timeout,
            &stub,
            &ctx,
        )
        .await;
        assert_matches!(result, Err(err) => {
            assert_eq!(format!("{err}"), "No service, maybe out of service");
        });

        // Timed out
        let config = Arc::new(
            serde_norway::from_str::<Config>(
                r#"
            channels:
              - name: channel
                type: GR
                channel: '0'
            jobs:
              scan-services:
                command: sleep 10
                timeout: 10ms
        "#,
            )
            .unwrap(),
        );
        let result = ServiceScanner::scan_services_in_channel(
            &config.channels[0],
            &config.jobs.scan_services.command,
            config.jobs.scan_services.timeout,
            &stub,
            &ctx,
        )
        .await;
        assert_matches!(result, Err(err) => {
            assert!(err.is::<tokio::time::error::Elapsed>());
        });
    }
}
