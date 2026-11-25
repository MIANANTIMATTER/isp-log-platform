//! Tracks one batch's Kafka acknowledgements, and the producer that reports them.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use kafka_io::KafkaSettings;
use kafka_io::settings::MAX_BATCH_BYTES;
use rdkafka::ClientConfig;
use rdkafka::client::{Client, ClientContext};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer};

use crate::ForwardError;

const QUEUE_FULL_WAIT: Duration = Duration::from_millis(5);
/// rsyslog waits for each batch, and replays a failed batch one line at a time, so waiting to fill
/// Kafka batches would make recovery slow. Batches of 1,024 lines already fill them.
const MAX_LINGER_MS: u32 = 2;

#[derive(Debug)]
struct Progress {
    pending: u64,
    failed: u64,
}

/// The outstanding records of one batch.
#[derive(Debug)]
pub struct BatchAck {
    progress: Mutex<Progress>,
    done: Condvar,
}

impl BatchAck {
    /// Expects `records` acknowledgements.
    #[must_use]
    pub fn new(records: u64) -> Self {
        Self {
            progress: Mutex::new(Progress {
                pending: records,
                failed: 0,
            }),
            done: Condvar::new(),
        }
    }

    /// Records one outcome.
    pub fn complete(&self, delivered: bool) {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        progress.pending = progress.pending.saturating_sub(1);
        if !delivered {
            progress.failed += 1;
        }
        if progress.pending == 0 {
            self.done.notify_all();
        }
    }

    /// Waits for every outcome and returns how many records failed.
    pub fn wait(&self) -> u64 {
        let mut progress = self.progress.lock().unwrap_or_else(PoisonError::into_inner);
        while progress.pending > 0 {
            progress = self
                .done
                .wait(progress)
                .unwrap_or_else(PoisonError::into_inner);
        }
        progress.failed
    }
}

/// Producer-wide counters.
#[derive(Debug, Default)]
pub struct ProducerCounters {
    /// Records the broker acknowledged.
    pub acknowledged: AtomicU64,
    /// Records that could not be delivered.
    pub failed: AtomicU64,
    /// Times a batch waited for producer queue space.
    pub backpressure_waits: AtomicU64,
}

struct Delivery(Arc<ProducerCounters>);

impl ClientContext for Delivery {}

impl ProducerContext for Delivery {
    type DeliveryOpaque = Arc<BatchAck>;

    fn delivery(&self, result: &DeliveryResult<'_>, ack: Arc<BatchAck>) {
        let delivered = result.is_ok();
        let counter = if delivered {
            &self.0.acknowledged
        } else {
            &self.0.failed
        };
        counter.fetch_add(1, Ordering::Relaxed);
        ack.complete(delivered);
    }
}

/// An idempotent `acks=all` producer. A record never times out: while the broker is away the batch
/// waits, rsyslog holds its queue, and nothing is reported as failed.
pub struct BatchProducer {
    producer: ThreadedProducer<Delivery>,
    /// Delivery counters.
    pub counters: Arc<ProducerCounters>,
}

impl BatchProducer {
    /// Creates the producer.
    ///
    /// # Errors
    /// Fails if the client rejects its configuration.
    pub fn new(settings: &KafkaSettings) -> Result<Self, ForwardError> {
        let counters = Arc::new(ProducerCounters::default());
        let producer = ClientConfig::new()
            .set("bootstrap.servers", &settings.bootstrap)
            .set("client.id", "isp-forward")
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set(
                "max.in.flight.requests.per.connection",
                settings.max_in_flight.to_string(),
            )
            .set("compression.type", &settings.compression)
            .set(
                "linger.ms",
                settings.linger_ms.min(MAX_LINGER_MS).to_string(),
            )
            .set("partitioner", &settings.partitioner)
            .set("batch.size", MAX_BATCH_BYTES.to_string())
            .set(
                "queue.buffering.max.messages",
                settings.queue_max_messages.to_string(),
            )
            .set(
                "queue.buffering.max.kbytes",
                settings.queue_max_kbytes.to_string(),
            )
            .set("message.timeout.ms", "0")
            .create_with_context(Delivery(counters.clone()))
            .map_err(|e| ForwardError::Config(format!("kafka producer: {e}")))?;
        Ok(Self { producer, counters })
    }

    /// Queues one record, waiting while the bounded queue is full.
    ///
    /// # Errors
    /// Fails if the client refuses the record. The caller must then settle the batch's outcome.
    pub fn send(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        ack: &Arc<BatchAck>,
    ) -> Result<(), ForwardError> {
        let mut record = BaseRecord::with_opaque_to(topic, ack.clone())
            .key(key)
            .payload(payload);
        loop {
            match self.producer.send(record) {
                Ok(()) => return Ok(()),
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                    self.counters
                        .backpressure_waits
                        .fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(QUEUE_FULL_WAIT);
                    record = returned;
                }
                Err((error, _)) => {
                    self.counters.failed.fetch_add(1, Ordering::Relaxed);
                    return Err(ForwardError::Io(format!("kafka send: {error}")));
                }
            }
        }
    }

    /// Asks Kafka for the topic's metadata, to show that batches can be delivered right now.
    ///
    /// # Errors
    /// Says why Kafka cannot take records.
    pub fn kafka_reachable(&self, topic: &str, timeout: Duration) -> Result<(), String> {
        if let Some(fatal) = self.fatal_error() {
            return Err(format!("fatal producer error: {fatal}"));
        }
        let client: &Client<Delivery> = self.producer.client();
        let metadata = client
            .fetch_metadata(Some(topic), timeout)
            .map_err(|e| format!("Kafka unreachable: {e}"))?;
        match metadata.topics().first() {
            Some(t) if t.error().is_none() && !t.partitions().is_empty() => Ok(()),
            _ => Err(format!("topic {topic} is not available")),
        }
    }

    /// The client's fatal error, if it has one. The process must then restart.
    #[must_use]
    pub fn fatal_error(&self) -> Option<String> {
        let client: &Client<Delivery> = self.producer.client();
        client
            .fatal_error()
            .map(|(code, reason)| format!("{code:?}: {reason}"))
    }
}
