use std::path::PathBuf;

use reqwest::Client;
use url::Url;

use crate::config::Config;
use crate::models::ServiceId;

/// Explicit local logos always take precedence over imported images.
pub(crate) fn path(config: &Config, service: ServiceId, _logo_id: i16) -> Option<PathBuf> {
    if let Some(path) = config.resource.logos.get(&service) {
        return Some(PathBuf::from(path));
    }
    let logos = config.epg.cache_dir.as_ref()?.join("logos");
    if let Ok(value) = std::fs::read_to_string(logos.join(format!("service-{}.logo-id", service.value()))) {
        if let Ok(logo_id) = value.parse::<u16>() {
            for kind in [5, 2, 3, 4, 0, 1] {
                let local = logos.join(format!("broadcast-{}-{logo_id}-{kind}.png", service.nid().value()));
                if local.is_file() { return Some(local); }
            }
        }
    }
    let path = logos.join(format!("{}.png", service.value()));
    path.is_file().then_some(path)
}

/// Returns whether the source supplied a logo; no tuner is allocated.
pub(crate) async fn import(client: &Client, endpoint: &Url, cache_dir: &std::path::Path, service: ServiceId) -> anyhow::Result<bool> {
    let url = endpoint.join(&format!("/api/services/{}/logo", service.value()))?;
    let response = client.get(url).send().await?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(false);
    }
    let bytes = response.error_for_status()?.bytes().await?;
    let logos = cache_dir.join("logos");
    std::fs::create_dir_all(&logos)?;
    anyhow::ensure!(crate::file_util::save_data(&bytes, logos.join(format!("{}.png", service.value()))), "failed to save logo");
    Ok(true)
}
