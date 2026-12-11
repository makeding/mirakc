use super::*;

use axum::body::Body;
use axum::http::header::CONTENT_TYPE;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::gguide::{index, manager::Manager};
use crate::web::GGuideExtractor;

type ApiError = (StatusCode, String);

fn manager(value: Option<Manager>) -> Result<Manager, ApiError> {
    value.ok_or((
        StatusCode::SERVICE_UNAVAILABLE,
        "G Guide is not configured".into(),
    ))
}

fn internal(error: anyhow::Error) -> ApiError {
    (StatusCode::INTERNAL_SERVER_ERROR, error.to_string())
}

pub(super) async fn status(
    State(GGuideExtractor(value)): State<GGuideExtractor>,
) -> Result<Json<crate::gguide::manager::Status>, ApiError> {
    Ok(Json(manager(value)?.status().await.map_err(internal)?))
}

#[derive(Deserialize)]
pub(super) struct Enabled {
    enabled: bool,
}

pub(super) async fn set_enabled(
    State(GGuideExtractor(value)): State<GGuideExtractor>,
    Json(body): Json<Enabled>,
) -> Result<Json<crate::gguide::manager::Status>, ApiError> {
    let manager = manager(value)?;
    manager.set_enabled(body.enabled).await.map_err(internal)?;
    Ok(Json(manager.status().await.map_err(internal)?))
}

pub(super) async fn clear(
    State(GGuideExtractor(value)): State<GGuideExtractor>,
) -> Result<Json<crate::gguide::manager::Status>, ApiError> {
    let manager = manager(value)?;
    manager.clear().await.map_err(internal)?;
    Ok(Json(manager.status().await.map_err(internal)?))
}

pub(super) async fn assets<E>(
    State(GGuideExtractor(value)): State<GGuideExtractor>,
    State(EpgExtractor(epg)): State<EpgExtractor<E>>,
) -> Result<Json<Vec<Value>>, ApiError>
where
    E: Call<epg::QueryPrograms> + Call<epg::QueryServices>,
{
    let publication = manager(value)?.load().await.map_err(internal)?;
    let matches = index::resolve(&publication.bindings, &publication.index);
    let services = epg
        .call(epg::QueryServices)
        .await
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut programmes = std::collections::HashMap::new();
    for association in matches.values().flatten() {
        let service_id =
            ServiceId::new(association.network_id.into(), association.service_id.into());
        if !programmes.contains_key(&service_id) {
            let value = epg
                .call(epg::QueryPrograms { service_id })
                .await
                .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
            programmes.insert(service_id, value);
        }
    }
    let mut assets: Vec<_> = publication.assets.into_values().map(|asset| {
        let first = asset.sources.iter().map(|source| source.first_received_at).min();
        let last = asset.sources.iter().map(|source| source.last_received_at).max();
        let advertisements: Vec<_> = publication.bindings.iter().filter(|binding|
            binding.value.kind == "nap" && binding.value.members.iter().any(|member| member.asset_id.as_deref() == Some(&asset.id)))
            .flat_map(|binding| binding.value.members.iter().filter_map(move |member| {
                if member.role != "detailText" { return None; }
                member.text.as_ref().filter(|text| !text.is_empty()).map(|text| json!({ "objectId": binding.value.object_id, "text": text }))
            })).collect();
        let programs: Vec<Value> = matches.get(&asset.id).into_iter().flatten().map(|association| {
            let service_id = ServiceId::new(association.network_id.into(), association.service_id.into());
            let mut value = serde_json::to_value(association).expect("association serializes");
            let object = value.as_object_mut().expect("association is an object");
            object.remove("programKey");
            if let Some(service) = services.get(&service_id) { object.insert("channelName".into(), json!(service.name)); }
            if let Some(start) = association.start_at {
                let candidates: Vec<_> = programmes[&service_id].values().filter(|program| {
                    program.start_at.is_some_and(|time| time.timestamp_millis() == start) &&
                        association.duration.is_none_or(|duration| program.duration.is_some_and(|d| d.num_milliseconds() == duration as i64))
                }).collect();
                if let [program] = candidates.as_slice() {
                    let wire = program.wire_value();
                    for (target, source) in [("programId", "id"), ("eventId", "eventId"), ("description", "description"), ("extended", "extended")] {
                        if let Some(field) = wire.get(source) { object.insert(target.into(), field.clone()); }
                    }
                    object.insert("program".into(), wire);
                }
            }
            value
        }).collect();
        json!({ "id": asset.id, "mimeType": asset.image.mime_type, "width": asset.image.width,
            "height": asset.image.height, "size": asset.size, "displayable": asset.image.displayable,
            "unsupportedReason": asset.image.unsupported_reason, "displayEligibility": "unknown",
            "firstReceivedAt": first, "lastReceivedAt": last, "sources": asset.sources,
            "programs": programs, "advertisements": advertisements })
    }).collect();
    assets.sort_by(|a, b| a["id"].as_str().cmp(&b["id"].as_str()));
    Ok(Json(assets))
}

pub(super) async fn asset(
    State(GGuideExtractor(value)): State<GGuideExtractor>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let asset = manager(value)?
        .asset(&id)
        .await
        .map_err(internal)?
        .ok_or((StatusCode::NOT_FOUND, "G Guide asset not found".into()))?;
    if !asset.image.displayable {
        return Err((
            StatusCode::UNPROCESSABLE_ENTITY,
            asset
                .image
                .unsupported_reason
                .unwrap_or_else(|| "Image requires external data".into()),
        ));
    }
    let etag = format!("\"{}\"", asset.id);
    if headers
        .get(axum::http::header::IF_NONE_MATCH)
        .is_some_and(|value| value.as_bytes() == etag.as_bytes())
    {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(axum::http::header::ETAG, etag)
            .body(Body::empty())
            .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()));
    }
    Response::builder()
        .header(CONTENT_TYPE, &asset.image.mime_type)
        .header(axum::http::header::ETAG, etag)
        .header(
            axum::http::header::CACHE_CONTROL,
            "private, max-age=604800, immutable",
        )
        .header(axum::http::header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .body(Body::from(asset.image.data.clone()))
        .map_err(|error| (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))
}

pub(super) async fn bindings(
    State(GGuideExtractor(value)): State<GGuideExtractor>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let publication = manager(value)?.load().await.map_err(internal)?;
    Ok(Json(
        publication
            .bindings
            .into_iter()
            .map(|fact| {
                let identity = json!([
                    fact.channel_type,
                    fact.channel,
                    fact.service_id,
                    fact.value.kind,
                    fact.value.object_id
                ]);
                let id: String = Sha256::digest(
                    serde_json::to_vec(&identity).expect("binding identity serializes"),
                )
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
                let mut value = serde_json::to_value(&fact.value).expect("binding serializes");
                let object = value.as_object_mut().expect("binding is an object");
                object.insert("id".into(), json!(id));
                object.insert("channelType".into(), json!(fact.channel_type));
                object.insert("channel".into(), json!(fact.channel));
                object.insert("serviceId".into(), json!(fact.service_id));
                object.insert("firstReceivedAt".into(), json!(fact.first_received_at));
                object.insert("lastReceivedAt".into(), json!(fact.received_at));
                value
            })
            .collect(),
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CollectionRequest {
    channel_type: String,
    channel: String,
    service_id: Option<u16>,
    duration_seconds: Option<u64>,
}

pub(super) async fn collect<T>(
    State(GGuideExtractor(value)): State<GGuideExtractor>,
    State(ConfigExtractor(config)): State<ConfigExtractor>,
    State(TunerManagerExtractor(tuner)): State<TunerManagerExtractor<T>>,
    Json(request): Json<CollectionRequest>,
) -> Result<StatusCode, ApiError>
where
    T: Call<tuner::StartStreaming>
        + Call<tuner::QueryTuners>
        + TriggerFactory<tuner::StopStreaming>
        + Clone
        + Send
        + Sync
        + 'static,
{
    let manager = manager(value)?;
    if request
        .duration_seconds
        .is_some_and(|duration| !(1..=1800).contains(&duration))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "durationSeconds must be 1 to 1800".into(),
        ));
    }
    let channel = config
        .channels
        .iter()
        .find(|channel| {
            channel.channel_type.to_string() == request.channel_type
                && channel.channel == request.channel
        })
        .cloned()
        .ok_or((StatusCode::NOT_FOUND, "Channel not found".into()))?;
    if channel.stream_format != crate::config::StreamFormat::Ts {
        return Err((
            StatusCode::BAD_REQUEST,
            "G Guide requires a TS channel".into(),
        ));
    }
    if !manager.status().await.map_err(internal)?.enabled {
        return Err((
            StatusCode::CONFLICT,
            "G Guide collection is disabled".into(),
        ));
    }
    if !manager
        .collect(tuner, channel, request.service_id, request.duration_seconds)
        .await
        .map_err(internal)?
    {
        return Err((
            StatusCode::CONFLICT,
            "G Guide collection is already running".into(),
        ));
    }
    Ok(StatusCode::ACCEPTED)
}
