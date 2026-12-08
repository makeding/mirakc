use indexmap::IndexMap;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::models::{MirakurunProgram, ServiceId};
use crate::models::ProgramId;

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProgramIndex {
    pub id: ProgramId,
    pub start_at: Option<i64>,
    pub duration: Option<i64>,
}

/// Source snapshots retain the complete upstream JSON, including fields not
/// represented by mirakc's Mirakurun DTO (such as audio componentTag).
#[derive(Clone, Default, Serialize, Deserialize)]
pub struct RemotePrograms {
    pub sources: IndexMap<String, IndexMap<ServiceId, Vec<String>>>,
    #[serde(skip)]
    pub indexes: IndexMap<String, IndexMap<ServiceId, Vec<ProgramIndex>>>,
}

impl RemotePrograms {
    pub fn replace_service(&mut self, source: String, service: ServiceId, programs: Vec<String>) -> bool {
        let services = self.sources.entry(source.clone()).or_default();
        if services.get(&service) == Some(&programs) {
            return false;
        }
        services.insert(service, programs);
        if let Some(indexes) = self.indexes.get_mut(&source) {
            indexes.shift_remove(&service);
        }
        true
    }
}

/// The service schedule API fetches metadata without allocating a tuner.
/// Mirakurun uses its filtered programme-list endpoint instead of mirakc's
/// per-service endpoint.
pub async fn fetch_service(
    client: &Client,
    endpoint: &Url,
    service: ServiceId,
) -> anyhow::Result<Vec<String>> {
    let url = endpoint.join(&format!("/api/services/{}/programs", service.value()))?;
    let response = client.get(url).send().await?;
    let response = if response.status() == reqwest::StatusCode::NOT_FOUND {
        let mut url = endpoint.join("/api/programs")?;
        url.query_pairs_mut()
            .append_pair("networkId", &service.nid().value().to_string())
            .append_pair("serviceId", &service.sid().value().to_string());
        client.get(url).send().await?
    } else {
        response
    };
    let values: Vec<Value> = response.error_for_status()?.json().await?;
    let mut result = Vec::new();
    for value in values {
        let program: MirakurunProgram = serde_json::from_value(value.clone())?;
        if ServiceId::from(program.id) == service {
            result.push(serde_json::to_string(&value)?);
        }
    }
    Ok(result)
}
