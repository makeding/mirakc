use serde::Deserialize;
use url::Url;

use crate::config::StreamFormat;
use crate::epg::{EpgChannel, EpgService};
use crate::models::{ChannelType, ServiceId};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RemoteService {
    id: ServiceId,
    #[serde(rename = "type")]
    service_type: u16,
    logo_id: Option<i16>,
    remote_control_key_id: Option<u16>,
    name: String,
    channel: RemoteChannel,
}

#[derive(Deserialize)]
struct RemoteChannel {
    #[serde(rename = "type")]
    channel_type: String,
    channel: String,
}

pub async fn fetch(
    client: &reqwest::Client,
    endpoint: &Url,
    source: &str,
    format: StreamFormat,
) -> anyhow::Result<Vec<EpgService>> {
    let url = endpoint.join("/api/services")?;
    let services: Vec<RemoteService> = client.get(url).send().await?.error_for_status()?.json().await?;
    let mut result = Vec::new();
    for service in services {
        let channel_type = match service.channel.channel_type.as_str() {
            "GR" | "GR-ALT" => ChannelType::GR,
            "BS" => ChannelType::BS,
            "CS" => ChannelType::CS,
            "SKY" => ChannelType::SKY,
            "BS4K" => ChannelType::BS4K,
            other => anyhow::bail!("unsupported remote channel type: {other}"),
        };
        let source_hex: String = source.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
        let type_hex: String = service.channel.channel_type.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
        let channel_hex: String = service.channel.channel.as_bytes().iter().map(|b| format!("{b:02x}")).collect();
        let channel = EpgChannel {
            source: Some(source.to_string()),
            upstream_type: Some(service.channel.channel_type),
            upstream_channel: Some(service.channel.channel.clone()),
            name: service.channel.channel.clone(),
            channel_type,
            channel: format!("remote-{source_hex}-{type_hex}-{channel_hex}"),
            stream_format: if channel_type == ChannelType::BS4K { format } else { StreamFormat::Ts },
            extra_args: String::new(),
            services: Vec::new(),
            excluded_services: Vec::new(),
        };
        result.push(EpgService {
            id: service.id,
            service_type: service.service_type,
            logo_id: service.logo_id.unwrap_or_default(),
            remote_control_key_id: service.remote_control_key_id.unwrap_or_default(),
            name: service.name,
            channel,
            alternatives: Vec::new(),
        });
    }
    Ok(result)
}
