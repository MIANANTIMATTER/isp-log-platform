//! The durable producer: `acks=all`, idempotent, with a bounded queue and counted deliveries.
//!
//! A record is only "accepted" when the broker acknowledges it. A full queue is back-pressure for
//! the caller, and a failed delivery is counted and reported. Nothing is silently dropped.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::client::ClientContext;
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseRecord, DeliveryResult, Producer, ProducerContext, ThreadedProducer};

use crate::KafkaIoError;
use crate::settings::{KafkaSettings, MAX_BATCH_BYTES};

/// How long one record may stay undelivered before it counts as failed.
const DELIVERY_TIMEOUT_MS: &str = "120000";
const POLL_STEP: Duration = Duration::from_millis(20);

#[derive(Default)]
struct Counters {
    enqueued: AtomicU64,
    acknowledged: AtomicU64,
    failed: AtomicU64,
    backpressure_waits: AtomicU64,
}

/// A snapshot of the producer's counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeliveryCounts {
    /// Records handed to the client.
    pub enqueued: u64,
    /// Records the broker acknowledged.
    pub acknowledged: u64,
    /// Records that could not be delivered.
    pub failed: u64,
    /// Times a caller had to wait for queue space.
    pub backpressure_waits: u64,
}

struct Delivery(Arc<Counters>);

impl ClientContext for Delivery {}

impl ProducerContext for Delivery {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _opaque: ()) {
        let counter = if result.is_ok() {
            &self.0.acknowledged
        } else {
            &self.0.failed
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

/// A bounded, idempotent Kafka producer.
pub struct DurableProducer {
    producer: ThreadedProducer<Delivery>,
    counters: Arc<Counters>,
    max_record_bytes: usize,
}

impl DurableProducer {
    /// Creates a producer from validated settings.
    ///
    /// # Errors
    /// Fails if the client rejects its configuration.
    pub fn new(settings: &KafkaSettings) -> Result<Self, KafkaIoError> {
        let counters = Arc::new(Counters::default());
        let producer = ClientConfig::new()
            .set("bootstrap.servers", &settings.bootstrap)
            .set("client.id", "isp-kafka-producer")
            .set("acks", "all")
            .set("enable.idempotence", "true")
            .set(
                "max.in.flight.requests.per.connection",
                settings.max_in_flight.to_string(),
            )
            .set("compression.type", &settings.compression)
            .set("linger.ms", settings.linger_ms.to_string())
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
            .set("message.timeout.ms", DELIVERY_TIMEOUT_MS)
            .create_with_context(Delivery(counters.clone()))?;
        Ok(Self {
            producer,
            counters,
            max_record_bytes: settings.max_record_bytes(),
        })
    }

    /// Queues one record, waiting up to `wait` for space.
    ///
    /// # Errors
    /// `Backpressure` if the queue stays full, and `Delivery` for a record over the size limit.
    pub fn send(
        &self,
        topic: &str,
        key: &str,
        payload: &[u8],
        wait: Duration,
    ) -> Result<(), KafkaIoError> {
        if payload.len() > self.max_record_bytes {
            self.counters.failed.fetch_add(1, Ordering::Relaxed);
            return Err(KafkaIoError::Delivery(format!(
                "record of {} bytes is above the {} byte limit",
                payload.len(),
                self.max_record_bytes
            )));
        }
        let deadline = Instant::now() + wait;
        let mut record = BaseRecord::to(topic).key(key).payload(payload);
        loop {
            match self.producer.send(record) {
                Ok(()) => {
                    self.counters.enqueued.fetch_add(1, Ordering::Relaxed);
                    return Ok(());
                }
                Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                    self.counters
                        .backpressure_waits
                        .fetch_add(1, Ordering::Relaxed);
                    if Instant::now() >= deadline {
                        return Err(KafkaIoError::Backpressure(
                            "the producer queue stayed full".to_owned(),
                        ));
                    }
                    std::thread::sleep(POLL_STEP);
                    record = returned;
                }
                Err((error, _)) => {
                    self.counters.failed.fetch_add(1, Ordering::Relaxed);
                    return Err(error.into());
                }
            }
        }
    }

    /// Waits until every queued record is acknowledged or has failed.
    ///
    /// # Errors
    /// `Delivery` if records are still outstanding or any record failed.
    pub fn flush(&self, timeout: Duration) -> Result<DeliveryCounts, KafkaIoError> {
        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            // The client flushes in steps, so a stuck broker cannot hold this past the deadline.
            let _ = self.producer.flush(remaining.min(Duration::from_secs(1)));
            let counts = self.counts();
            if counts.acknowledged + counts.failed >= counts.enqueued {
                if counts.failed > 0 {
                    return Err(KafkaIoError::Delivery(format!(
                        "{} records could not be delivered",
                        counts.failed
                    )));
                }
                return Ok(counts);
            }
            if remaining.is_zero() {
                return Err(KafkaIoError::Delivery(format!(
                    "{} records are still unconfirmed",
                    counts.enqueued - counts.acknowledged - counts.failed
                )));
            }
        }
    }

    /// The current counters.
    #[must_use]
    pub fn counts(&self) -> DeliveryCounts {
        DeliveryCounts {
            enqueued: self.counters.enqueued.load(Ordering::Relaxed),
            acknowledged: self.counters.acknowledged.load(Ordering::Relaxed),
            failed: self.counters.failed.load(Ordering::Relaxed),
            backpressure_waits: self.counters.backpressure_waits.load(Ordering::Relaxed),
        }
    }
}
