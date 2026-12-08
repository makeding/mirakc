use std::sync::Arc;
use std::time::Duration;

use actlet::prelude::*;
use futures::StreamExt;
use reqwest_eventsource::Event;
use reqwest_eventsource::EventSource;

use crate::config::RemoteOnairProgramTrackerConfig;
use crate::epg::EpgProgram;
use crate::epg::QueryProgram;
use crate::epg::QueryService;
use crate::models::ServiceId;
use crate::web::WebOnairProgram;

use super::OnairProgramChanged;

pub struct RemoteTracker<E>(Arc<Inner<E>>);

impl<E> RemoteTracker<E> {
    pub fn new(
        name: String,
        config: Arc<RemoteOnairProgramTrackerConfig>,
        epg: E,
        emitter: Emitter<OnairProgramChanged>,
    ) -> Self {
        RemoteTracker(Arc::new(Inner {
            name,
            config,
            epg,
            emitter,
        }))
    }
}

// actor

#[async_trait]
impl<E> Actor for RemoteTracker<E>
where
    E: Clone + Send + Sync + 'static,
    E: Call<QueryProgram>,
    E: Call<QueryService>,
{
    async fn started(&mut self, ctx: &mut Context<Self>) {
        tracing::debug!(tracker.name = self.0.name, "Started");
        let tracker = self.0.clone();
        ctx.spawn_task(async move { tracker.run().await });
    }

    async fn stopping(&mut self, _ctx: &mut Context<Self>) {
        tracing::debug!(tracker.name = self.0.name, "Stopping...");
    }

    async fn stopped(&mut self, _ctx: &mut Context<Self>) {
        tracing::debug!(tracker.name = self.0.name, "Stopped");
    }
}

// helpers

struct Inner<E> {
    name: String,
    config: Arc<RemoteOnairProgramTrackerConfig>,
    epg: E,
    emitter: Emitter<OnairProgramChanged>,
}

impl<E> Inner<E>
where
    E: Clone + Send + Sync + 'static,
    E: Call<QueryProgram>,
    E: Call<QueryService>,
{
    async fn run(&self) {
        loop {
            self.process_events().await;
            tracing::debug!(tracker.name = self.name, "Reconnect after 10s");
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    }

    async fn process_events(&self) {
        let mut es = EventSource::get(self.config.events_url());
        while let Some(event) = es.next().await {
            match event {
                Ok(Event::Open) => {
                    tracing::debug!(tracker.name = self.name, "EventSource opened",);
                }
                Ok(Event::Message(message)) => {
                    if message.event != "onair.program-changed" {
                        continue;
                    }
                    tracing::debug!(tracker.name = self.name, "Message arrived",);
                    let service_id = match parse_message_data(&message.data) {
                        Ok(service_id) => service_id,
                        Err(err) => {
                            tracing::error!(
                                %err,
                                tracker.name = self.name,
                                message.data,
                                "Failed to parse JSON",
                            );
                            continue;
                        }
                    };
                    match self.epg.call(QueryService { service_id }).await {
                        Ok(Ok(_)) => (), // found in EPG
                        _ => continue,
                    }
                    let onair_program = match self.fetch_onair_program(service_id).await {
                        Ok(onair_program) => onair_program,
                        Err(err) => {
                            tracing::error!(
                                %err,
                                tracker.name = self.name,
                                %service_id,
                                "Failed to fetch on-air program",
                            );
                            continue;
                        }
                    };
                    self.emit(onair_program).await;
                }
                Err(err) => {
                    tracing::debug!(
                        %err,
                        tracker.name = self.name,
                        "Error, close EventSource",
                    );
                    es.close();
                }
            }
        }
    }

    async fn emit(&self, onair_program: WebOnairProgram) {
        if !self.config.matches(onair_program.service_id) {
            return;
        }

        if onair_program.is_empty() {
            // In this case, we cannot get TSID from MirakurunProgram.
            // It's needed for creating ServiceId.
            tracing::debug!(
                tracker.name = self.name,
                "No program contained in WebOnairProgram",
            );
            return;
        }

        let msg = OnairProgramChanged {
            service_id: onair_program.service_id,
            current: self.convert_program(onair_program.current).await,
            next: self.convert_program(onair_program.next).await,
        };
        self.emitter.emit(msg).await;
    }

    async fn convert_program(&self, program: Option<serde_json::Value>) -> Option<Arc<EpgProgram>> {
        let mut converted = match EpgProgram::from_remote(program?) {
            Ok(program) => program,
            Err(err) => {
                tracing::error!(%err, tracker.name = self.name, "Invalid remote on-air programme");
                return None;
            }
        };
        if let Ok(Ok(epg)) = self.epg.call(QueryProgram { program_id: converted.id }).await {
            converted.video = epg.video;
            converted.audios = epg.audios;
            converted.series = epg.series;
            converted.event_group = epg.event_group;
        }
        Some(Arc::new(converted))
    }

    async fn fetch_onair_program(&self, service_id: ServiceId) -> reqwest::Result<WebOnairProgram> {
        reqwest::get(self.config.onair_url_of(service_id))
            .await?
            .json::<WebOnairProgram>()
            .await
    }
}

fn parse_message_data(data: &str) -> Result<ServiceId, serde_json::Error> {
    use crate::events::OnairProgramChanged;
    let event: OnairProgramChanged = serde_json::from_str(data)?;
    Ok(event.service_id)
}

impl RemoteOnairProgramTrackerConfig {
    pub fn matches(&self, service_id: ServiceId) -> bool {
        if !self.services.is_empty() && !self.services.contains(&service_id) {
            return false;
        }
        if !self.excluded_services.is_empty() && self.excluded_services.contains(&service_id) {
            return false;
        }
        true
    }
}

impl WebOnairProgram {
    fn is_empty(&self) -> bool {
        self.current.is_none() && self.next.is_none()
    }

}

#[cfg(test)]
mod tests {
    use super::*;
    use maplit::hashset;
    use test_log::test;

    macro_rules! config {
        ($url:expr) => {
            RemoteOnairProgramTrackerConfig {
                url: $url.parse().unwrap(),
                ..Default::default()
            }
        };
    }

    #[test]
    fn test_config_matches() {
        let mut config = config!("http://dummy/");
        assert!(config.matches((1, 1).into()));
        assert!(config.matches((1, 2).into()));

        config.services = hashset![(1, 1).into()];
        assert!(config.matches((1, 1).into()));
        assert!(!config.matches((1, 2).into()));

        config.excluded_services = hashset![(1, 1).into()];
        assert!(!config.matches((1, 1).into()));
        assert!(!config.matches((1, 2).into()));
    }
}
