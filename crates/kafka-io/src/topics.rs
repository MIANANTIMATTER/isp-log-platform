//! Creates missing topics and reports drift. It never deletes a topic or changes a live one.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use futures_executor::block_on;
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, ResourceSpecifier, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::error::RDKafkaErrorCode;

use crate::KafkaIoError;
use crate::metadata::topic_ids;
use crate::settings::{KafkaSettings, TopicSpec};

const TIMEOUT: Duration = Duration::from_secs(20);

/// What state a topic is in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TopicStatus {
    /// Matches the configuration.
    Ok,
    /// Does not exist.
    Missing,
    /// Exists but differs. Never changed automatically.
    Drift(Vec<String>),
}

/// One topic's state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicState {
    /// Topic name.
    pub name: String,
    /// Result of the comparison.
    pub status: TopicStatus,
    /// The broker's id for this incarnation of the topic.
    pub topic_id: Option<String>,
    /// True if this run created it.
    pub created: bool,
}

/// The state of all topics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicPlan {
    /// One entry per topic.
    pub topics: Vec<TopicState>,
}

impl TopicPlan {
    /// True if every topic exists and matches.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        self.topics.iter().all(|t| t.status == TopicStatus::Ok)
    }

    /// A printable summary.
    #[must_use]
    pub fn text(&self) -> String {
        let mut out = String::new();
        for t in &self.topics {
            let status = match &t.status {
                TopicStatus::Ok if t.created => "created".to_owned(),
                TopicStatus::Ok => "ok".to_owned(),
                TopicStatus::Missing => "missing".to_owned(),
                TopicStatus::Drift(fields) => format!("drift: {}", fields.join(", ")),
            };
            out.push_str(&format!(
                "{} id={} {status}\n",
                t.name,
                t.topic_id.as_deref().unwrap_or("-")
            ));
        }
        out
    }
}

fn admin(settings: &KafkaSettings) -> Result<AdminClient<DefaultClientContext>, KafkaIoError> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", &settings.bootstrap)
        .set("client.id", "isp-kafka-admin")
        .create()?)
}

fn options() -> AdminOptions {
    AdminOptions::new()
        .operation_timeout(Some(TIMEOUT))
        .request_timeout(Some(TIMEOUT))
}

fn drift(
    client: &AdminClient<DefaultClientContext>,
    spec: &TopicSpec,
) -> Result<Option<Vec<String>>, KafkaIoError> {
    let metadata = client.inner().fetch_metadata(Some(&spec.name), TIMEOUT)?;
    let Some(topic) = metadata.topics().first() else {
        return Ok(None);
    };
    if topic.error().is_some() || topic.partitions().is_empty() {
        return Ok(None);
    }
    let mut fields = Vec::new();
    let partitions = i32::try_from(topic.partitions().len()).unwrap_or(i32::MAX);
    if partitions != spec.partitions {
        fields.push(format!(
            "partitions {partitions} (want {})",
            spec.partitions
        ));
    }
    if let Some(replicas) = topic
        .partitions()
        .iter()
        .map(|p| p.replicas().len())
        .find(|r| i32::try_from(*r).ok() != Some(spec.replication_factor))
    {
        fields.push(format!(
            "replication {replicas} (want {})",
            spec.replication_factor
        ));
    }
    let results =
        block_on(client.describe_configs(&[ResourceSpecifier::Topic(&spec.name)], &options()))?;
    let resource = results
        .into_iter()
        .next()
        .ok_or_else(|| KafkaIoError::Io(format!("no configuration returned for {}", spec.name)))?
        .map_err(|e| KafkaIoError::Io(format!("cannot read {} configuration: {e:?}", spec.name)))?;
    let actual: BTreeMap<&str, Option<&str>> = resource
        .entries
        .iter()
        .map(|e| (e.name.as_str(), e.value.as_deref()))
        .collect();
    for (key, want) in &spec.configs {
        let got = actual.get(key).copied().flatten();
        if got != Some(want.as_str()) {
            fields.push(format!("{key} {} (want {want})", got.unwrap_or("unset")));
        }
    }
    Ok(Some(fields))
}

fn create(
    client: &AdminClient<DefaultClientContext>,
    spec: &TopicSpec,
) -> Result<(), KafkaIoError> {
    let mut topic = NewTopic::new(
        &spec.name,
        spec.partitions,
        TopicReplication::Fixed(spec.replication_factor),
    );
    for (key, value) in &spec.configs {
        topic = topic.set(key, value);
    }
    let results = block_on(client.create_topics(&[topic], &options()))?;
    for result in results {
        match result {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((name, code)) => {
                return Err(KafkaIoError::Io(format!("cannot create {name}: {code:?}")));
            }
        }
    }
    Ok(())
}

/// Compares the broker with the configuration. With `apply`, creates what is missing.
///
/// # Errors
/// Fails if the broker cannot be reached or refuses a topic.
pub fn ensure_topics(settings: &KafkaSettings, apply: bool) -> Result<TopicPlan, KafkaIoError> {
    let client = admin(settings)?;
    let specs = settings.topic_specs();
    let names: Vec<String> = specs.iter().map(|s| s.name.clone()).collect();
    let mut states = Vec::with_capacity(specs.len());
    let mut created_any = false;
    for spec in &specs {
        let (status, created) = match drift(&client, spec)? {
            Some(fields) if fields.is_empty() => (TopicStatus::Ok, false),
            Some(fields) => (TopicStatus::Drift(fields), false),
            None if apply => {
                create(&client, spec)?;
                created_any = true;
                (TopicStatus::Ok, true)
            }
            None => (TopicStatus::Missing, false),
        };
        states.push(TopicState {
            name: spec.name.clone(),
            status,
            topic_id: None,
            created,
        });
    }

    // A new topic takes a moment to appear in metadata.
    let deadline = Instant::now() + TIMEOUT;
    let ids = loop {
        let ids = topic_ids(&settings.bootstrap, &names)?;
        let complete = states
            .iter()
            .all(|s| s.status == TopicStatus::Missing || ids.contains_key(&s.name));
        if complete || Instant::now() >= deadline {
            break ids;
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    for state in &mut states {
        state.topic_id = ids.get(&state.name).cloned();
        if state.status != TopicStatus::Missing && state.topic_id.is_none() {
            return Err(KafkaIoError::Io(format!("{} has no topic id", state.name)));
        }
    }
    if created_any {
        for (spec, state) in specs.iter().zip(&mut states) {
            if state.created
                && let Some(fields) = drift(&client, spec)?
                && !fields.is_empty()
            {
                state.status = TopicStatus::Drift(fields);
            }
        }
    }
    Ok(TopicPlan { topics: states })
}
