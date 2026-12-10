//! The consume, process, produce loop.
//!
//! Output records and consumer offsets commit in one Kafka transaction, so a crash either applies
//! both or neither. After any failure the session is rebuilt and resumes at the committed offsets.
//! `init_transactions` fences an older process with the same instance id and aborts what it left.
//!
//! **Pipelined (Step 1.10d).** One batch's transaction runs on a commit thread while the main thread
//! reads and parses the next batch. At most one transaction is open. A batch's ids join the accepted ids
//! only after its commit returned, and before the next batch is checked against them. A partition is never
//! revoked while its records are in an open transaction: the revocation waits until it is closed.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::{Scope, ScopedJoinHandle};
use std::time::{Duration, Instant};

use common::canonical::v1::IngestEnvelope;
use common::envelope::receipt_key;
use inventory::{DeviceMetrics, InventoryHandle, PlatformSettings, ReloadOutcome};
use kafka_io::consumer::read_ranges;
use kafka_io::metadata::topic_ids;
use kafka_io::metrics_http::{Endpoints, Status, sum_lag};
use kafka_io::{metrics_http, stream_id};
use parser_bng::BngParser;
use parser_core::ParserRegistry;
use parser_mikrotik::MikrotikParser;
use prost::Message as _;
use rdkafka::consumer::{
    BaseConsumer, Consumer, ConsumerContext, ConsumerGroupMetadata, Rebalance,
};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::producer::{BaseRecord, DefaultProducerContext, Producer, ThreadedProducer};
use rdkafka::statistics::Statistics;
use rdkafka::{ClientConfig, ClientContext, Message, Offset, TopicPartitionList};

use crate::WorkerError;
use crate::dedupe::SeenIds;
use crate::metrics::Metrics;
use crate::process::{Engine, Output, Processed, RawRecord, process};
use crate::settings::WorkerSettings;
use crate::watch;

const POLL: Duration = Duration::from_millis(50);
const KAFKA_TIMEOUT: Duration = Duration::from_secs(30);
const SEND_TIMEOUT: Duration = Duration::from_secs(120);
const COMMIT_TIMEOUT: Duration = Duration::from_secs(300);
const RETRY_STEP: Duration = Duration::from_millis(20);
/// Extra time a Kafka call gets beyond its own timeout before the watchdog ends the process.
const GRACE: Duration = Duration::from_secs(30);
/// How often the watchdog looks for an overdue call.
const WATCHDOG_EVERY: Duration = Duration::from_secs(5);
/// The consumer leaves the group if the loop does not poll for this long.
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(600);
/// Longest the main thread waits for the open transaction, at a revocation or before the next batch (Step 1.10d).
/// It is above the commit's own retry time, so a slow but working broker is waited for. If it is exceeded, the
/// watchdog ends the process, which is safe (decision 15 of ADR 0021).
const OPEN_TRANSACTION_LIMIT: Duration = Duration::from_secs(360);
// The wait, plus the watchdog's delay in noticing it, stays below the poll interval, so a wait never makes
// the group remove this worker while its transaction is open.
const _: () = assert!(
    OPEN_TRANSACTION_LIMIT.as_secs() + WATCHDOG_EVERY.as_secs() < MAX_POLL_INTERVAL.as_secs()
        && OPEN_TRANSACTION_LIMIT.as_secs() > COMMIT_TIMEOUT.as_secs() + KAFKA_TIMEOUT.as_secs()
);
/// Closing a session's Kafka clients (Step 1.12c fix). Dropping a consumer polls until it has left its group,
/// with no limit of its own; the watchdog ends the process if that takes longer than this.
const CLOSE_LIMIT: Duration = Duration::from_secs(KAFKA_TIMEOUT.as_secs() + GRACE.as_secs());
/// Reading back accepted ids at start can be long on a full topic.
const SEED_LIMIT: Duration = Duration::from_secs(600);
const SESSION_BACKOFF: Duration = Duration::from_secs(2);
const MAX_FETCH_BYTES: &str = "2097152";
const QUEUED_KBYTES: &str = "16384";
/// How often librdkafka reports statistics, which carry the consumer lag.
const STATS_INTERVAL_MS: &str = "5000";
/// `/ready` fails when the loop has made no progress for this long.
const READY_LIMIT: Duration = Duration::from_secs(60);
/// `/health` fails after this long. It is above the longest Kafka retry, so a slow broker is not a wedged process.
const HEALTH_LIMIT: Duration = Duration::from_secs(600);

/// Whether a transaction is open on the commit thread.
#[derive(Default)]
struct OpenTransaction {
    open: Mutex<bool>,
    closed: Condvar,
}

impl OpenTransaction {
    fn set_open(&self) {
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = true;
    }

    fn close(&self) {
        *self.open.lock().unwrap_or_else(PoisonError::into_inner) = false;
        self.closed.notify_all();
    }

    /// Returns once no transaction is open. The commit thread's own calls are on the watch, so this ends.
    fn wait_closed(&self) {
        let open = self.open.lock().unwrap_or_else(PoisonError::into_inner);
        drop(
            self.closed
                .wait_while(open, |open| *open)
                .unwrap_or_else(PoisonError::into_inner),
        );
    }
}

/// Closes the transaction mark when the commit thread ends, however it ends.
struct Closing<'a>(&'a OpenTransaction);

impl Drop for Closing<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Drops a session's Kafka client under the watchdog. A consumer's close and a producer's final flush have no
/// limit of their own, and a hang there would otherwise leave the worker silent (Step 1.12c).
fn close_bounded<T>(call: &'static str, client: T) {
    let _call = watch::enter(call, CLOSE_LIMIT);
    drop(client);
}

struct WorkerContext {
    rebalanced: Arc<AtomicBool>,
    lag: Arc<AtomicI64>,
    open: Arc<OpenTransaction>,
}

impl ClientContext for WorkerContext {
    fn stats(&self, statistics: Statistics) {
        let lags = statistics
            .topics
            .values()
            .flat_map(|topic| topic.partitions.values().map(|p| p.consumer_lag));
        self.lag.store(sum_lag(lags), Ordering::Relaxed);
    }
}

impl ConsumerContext for WorkerContext {
    /// Partitions are revoked only after the open transaction, which may hold their offsets, has committed or
    /// failed. Otherwise another worker could start them from the offsets before it.
    fn pre_rebalance(&self, _consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if matches!(rebalance, Rebalance::Revoke(_)) {
            // Its own name, so a stall shows whether it was this wait or the join (ADR 0021, open question).
            let _call = watch::enter("revocation_wait", OPEN_TRANSACTION_LIMIT);
            self.open.wait_closed();
        }
    }

    fn post_rebalance(&self, _consumer: &BaseConsumer<Self>, _rebalance: &Rebalance<'_>) {
        self.rebalanced.store(true, Ordering::SeqCst);
    }
}

type Worker = BaseConsumer<WorkerContext>;
type TxProducer = ThreadedProducer<DefaultProducerContext>;

/// Builds the parser registry.
///
/// # Errors
/// Fails if a parser is registered twice.
pub fn registry() -> Result<ParserRegistry, WorkerError> {
    let mut registry = ParserRegistry::new();
    for parser in [
        Box::new(MikrotikParser) as Box<dyn parser_core::Parser>,
        Box::new(BngParser),
    ] {
        registry
            .register(parser)
            .map_err(|e| WorkerError::Config(e.to_string()))?;
    }
    Ok(registry)
}

fn create_producer(settings: &WorkerSettings) -> Result<TxProducer, WorkerError> {
    let k = &settings.kafka;
    let producer: TxProducer = ClientConfig::new()
        .set("bootstrap.servers", &k.bootstrap)
        .set("client.id", format!("isp-worker-{}", settings.instance_id))
        .set(
            "transactional.id",
            format!("isp-worker-{}", settings.instance_id),
        )
        .set("acks", "all")
        .set("enable.idempotence", "true")
        .set("compression.type", &k.compression)
        .set("linger.ms", k.linger_ms.to_string())
        .set(
            "batch.size",
            kafka_io::settings::MAX_BATCH_BYTES.to_string(),
        )
        .set(
            "queue.buffering.max.messages",
            k.queue_max_messages.to_string(),
        )
        .set("queue.buffering.max.kbytes", k.queue_max_kbytes.to_string())
        .set(
            "transaction.timeout.ms",
            settings.transaction_timeout_ms.to_string(),
        )
        .set(
            "message.timeout.ms",
            settings.transaction_timeout_ms.to_string(),
        )
        .create()?;
    let _call = watch::enter("init_transactions", KAFKA_TIMEOUT + GRACE);
    producer.init_transactions(KAFKA_TIMEOUT)?;
    Ok(producer)
}

fn create_consumer(
    settings: &WorkerSettings,
    context: WorkerContext,
) -> Result<Worker, WorkerError> {
    let consumer: Worker = ClientConfig::new()
        .set("bootstrap.servers", &settings.kafka.bootstrap)
        .set("group.id", &settings.group_id)
        .set("client.id", format!("isp-worker-{}", settings.instance_id))
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_committed")
        .set("partition.assignment.strategy", "range")
        .set("fetch.message.max.bytes", MAX_FETCH_BYTES)
        .set("queued.max.messages.kbytes", QUEUED_KBYTES)
        .set(
            "max.poll.interval.ms",
            MAX_POLL_INTERVAL.as_millis().to_string(),
        )
        .set("statistics.interval.ms", STATS_INTERVAL_MS)
        .create_with_context(context)?;
    consumer.subscribe(&[settings.kafka.raw_topic.as_str()])?;
    Ok(consumer)
}

/// Names the `seed` call that failed: rust-rdkafka reports a timeout of either as `Meta data fetch error`.
fn seed_error(call: &str, error: &KafkaError) -> WorkerError {
    WorkerError::Io(format!("seed: {call}: kafka: {error}"))
}

/// The log line of a failed session, with its UTC time, so that a stall shows when each failure happened.
fn session_failure_line(at: jiff::Timestamp, error: &WorkerError) -> String {
    format!("isp-ingest-worker: {at:.3} replaying from committed offsets after: {error}")
}

/// Restores accepted ids from the records before the committed offsets.
fn seed(
    consumer: &Worker,
    settings: &WorkerSettings,
    seen: &mut SeenIds,
    metrics: &Metrics,
) -> Result<(), WorkerError> {
    if settings.seed_records_per_partition <= 0 {
        return Ok(());
    }
    let topic = settings.kafka.raw_topic.as_str();
    let mut all = TopicPartitionList::new();
    for partition in 0..settings.kafka.partitions {
        all.add_partition(topic, partition);
    }
    let _call = watch::enter("seed", SEED_LIMIT);
    let committed = match consumer.committed_offsets(all, KAFKA_TIMEOUT) {
        Ok(committed) => {
            metrics.offsets_failing_since_ms.store(0, Ordering::Relaxed);
            committed
        }
        Err(e) => {
            // The first failure in a row starts the clock; later ones keep it.
            let _ = metrics.offsets_failing_since_ms.compare_exchange(
                0,
                crate::metrics::unix_ms(),
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
            return Err(seed_error("committed_offsets", &e));
        }
    };
    let mut ranges = Vec::new();
    for element in committed.elements() {
        if let Offset::Offset(end) = element.offset() {
            let (low, _) = consumer
                .fetch_watermarks(topic, element.partition(), KAFKA_TIMEOUT)
                .map_err(|e| seed_error("fetch_watermarks", &e))?;
            let start = low.max(end.saturating_sub(settings.seed_records_per_partition));
            ranges.push((element.partition(), start, end));
        }
    }
    let mut restored = 0u64;
    read_ranges(&settings.kafka, topic, &ranges, |_, _, payload| {
        if let Ok(envelope) = IngestEnvelope::decode(payload)
            && let Some(id) = receipt_key(&envelope.ingest_id, envelope.replay_generation)
        {
            seen.insert(id);
            restored += 1;
        }
        Ok(())
    })?;
    metrics.seeded_ids.fetch_add(restored, Ordering::Relaxed);
    Ok(())
}

/// Reads up to one batch. A rebalance discards what was read, because those partitions may now
/// belong to another worker. Their offsets were not committed, so nothing is lost.
///
/// With nothing to read it returns an empty batch as soon as `committed()` says the previous transaction has
/// returned, so that its counters and ids are applied without waiting for new input.
#[allow(clippy::too_many_arguments)]
fn gather(
    consumer: &Worker,
    settings: &WorkerSettings,
    flag: &AtomicBool,
    seen: &mut SeenIds,
    metrics: &Metrics,
    stop: &AtomicBool,
    status: &Status,
    committed: &dyn Fn() -> bool,
) -> Result<Vec<RawRecord>, WorkerError> {
    let mut batch: Vec<RawRecord> = Vec::new();
    let mut bytes = 0usize;
    let mut first: Option<Instant> = None;
    let linger = Duration::from_millis(settings.batch_linger_ms);
    while batch.len() < settings.max_batch_records
        && bytes < settings.max_batch_bytes
        && !stop.load(Ordering::Relaxed)
        && first.is_none_or(|t| t.elapsed() < linger)
    {
        let polled = {
            let _call = watch::enter("poll", POLL + GRACE);
            consumer.poll(POLL)
        };
        status.beat();
        if flag.swap(false, Ordering::SeqCst) {
            batch.clear();
            bytes = 0;
            first = None;
            seed(consumer, settings, seen, metrics)?;
            if consumer.assignment().is_ok_and(|a| a.count() > 0) {
                status.set_ready();
            } else {
                status.set_not_ready("no partitions assigned");
            }
        }
        let Some(result) = polled else {
            if batch.is_empty() && committed() {
                break;
            }
            continue;
        };
        let message = match result {
            Ok(message) => message,
            Err(KafkaError::PartitionEOF(_)) => continue,
            Err(error) => return Err(error.into()),
        };
        let payload = message.payload().unwrap_or_default().to_vec();
        bytes += payload.len();
        metrics.records_received.fetch_add(1, Ordering::Relaxed);
        metrics
            .bytes_received
            .fetch_add(payload.len() as u64, Ordering::Relaxed);
        batch.push(RawRecord {
            partition: message.partition(),
            offset: message.offset(),
            payload,
            broker_time_ms: message.timestamp().to_millis(),
        });
        first.get_or_insert_with(Instant::now);
    }
    Ok(batch)
}

fn process_batch(
    engine: &Engine<'_>,
    streams: &BTreeMap<i32, String>,
    batch: &[RawRecord],
    threads: usize,
) -> Result<Vec<Processed>, WorkerError> {
    let chunk = batch.len().div_ceil(threads.max(1)).max(1);
    std::thread::scope(|scope| {
        let handles: Vec<_> = batch
            .chunks(chunk)
            .map(|records| {
                scope.spawn(move || {
                    records
                        .iter()
                        .map(|r| {
                            let stream = streams.get(&r.partition).map_or("", String::as_str);
                            process(engine, stream, r)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut out = Vec::with_capacity(batch.len());
        for handle in handles {
            out.extend(
                handle
                    .join()
                    .map_err(|_| WorkerError::Io("a parser thread failed".to_owned()))?,
            );
        }
        Ok(out)
    })
}

fn send(
    producer: &TxProducer,
    topic: &str,
    partition: i32,
    payload: &[u8],
) -> Result<(), WorkerError> {
    let _call = watch::enter("produce", SEND_TIMEOUT + GRACE);
    let deadline = Instant::now() + SEND_TIMEOUT;
    let mut record = BaseRecord::<'_, [u8], [u8]>::to(topic)
        .partition(partition)
        .payload(payload);
    loop {
        match producer.send(record) {
            Ok(()) => return Ok(()),
            Err((KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull), returned)) => {
                if Instant::now() >= deadline {
                    return Err(WorkerError::Io("the producer queue stayed full".to_owned()));
                }
                std::thread::sleep(RETRY_STEP);
                record = returned;
            }
            Err((error, _)) => return Err(error.into()),
        }
    }
}

fn commit(producer: &TxProducer) -> Result<(), WorkerError> {
    let deadline = Instant::now() + COMMIT_TIMEOUT;
    loop {
        let _call = watch::enter("commit_transaction", KAFKA_TIMEOUT + GRACE);
        match producer.commit_transaction(KAFKA_TIMEOUT) {
            Ok(()) => return Ok(()),
            Err(KafkaError::Transaction(e)) if e.is_retriable() && Instant::now() < deadline => {
                eprintln!("isp-ingest-worker: commit will be retried: {e}");
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// Totals of one committed batch, applied to the counters only after the commit.
#[derive(Default)]
struct BatchCounts {
    events: u64,
    quarantined: u64,
    repeated: u64,
    without_id: u64,
    bytes_out: u64,
    reasons: BTreeMap<i32, u64>,
    /// Events per vendor number.
    vendor_events: BTreeMap<i32, u64>,
    /// Quarantined records per vendor number and reason.
    vendor_reasons: BTreeMap<(i32, i32), u64>,
    /// Time to begin the transaction and hand every record to the producer.
    send: Duration,
    /// Time for the whole transaction, sends included.
    transaction: Duration,
}

/// The next offset of each input partition in a batch.
fn next_offsets(batch: &[RawRecord]) -> BTreeMap<i32, i64> {
    let mut next: BTreeMap<i32, i64> = BTreeMap::new();
    for record in batch {
        let entry = next.entry(record.partition).or_default();
        *entry = (*entry).max(record.offset + 1);
    }
    next
}

fn write_transaction(
    producer: &TxProducer,
    group: &ConsumerGroupMetadata,
    settings: &WorkerSettings,
    next: &BTreeMap<i32, i64>,
    processed: &[Processed],
    keep: &[bool],
) -> Result<BatchCounts, WorkerError> {
    let k = &settings.kafka;
    let mut counts = BatchCounts::default();
    let started = Instant::now();
    {
        let _call = watch::enter("begin_transaction", KAFKA_TIMEOUT + GRACE);
        producer.begin_transaction()?;
    }
    for (item, kept) in processed.iter().zip(keep) {
        if item.ingest_id.is_none() {
            counts.without_id += 1;
        }
        if !kept {
            counts.repeated += 1;
            continue;
        }
        // Each input partition feeds one output partition, so positions stay in order (ADR 0021).
        let partition = item.partition.rem_euclid(k.partitions.max(1));
        match &item.output {
            Output::Event(payload) => {
                send(producer, &k.normalized_topic, partition, payload)?;
                counts.events += 1;
                counts.bytes_out += payload.len() as u64;
                *counts.vendor_events.entry(item.vendor).or_default() += 1;
            }
            Output::Quarantine(payload, reason) => {
                send(producer, &k.quarantine_topic, partition, payload)?;
                counts.quarantined += 1;
                counts.bytes_out += payload.len() as u64;
                *counts.reasons.entry(*reason).or_default() += 1;
                *counts
                    .vendor_reasons
                    .entry((item.vendor, *reason))
                    .or_default() += 1;
            }
        }
    }
    counts.send = started.elapsed();
    let mut offsets = TopicPartitionList::new();
    for (partition, offset) in next {
        offsets.add_partition_offset(&k.raw_topic, *partition, Offset::Offset(*offset))?;
    }
    {
        let _call = watch::enter("send_offsets_to_transaction", KAFKA_TIMEOUT + GRACE);
        producer.send_offsets_to_transaction(&offsets, group, KAFKA_TIMEOUT)?;
    }
    commit(producer)?;
    counts.transaction = started.elapsed();
    Ok(counts)
}

/// A batch whose transaction is running on the commit thread.
struct InFlight {
    records: u64,
    parse: Duration,
    processed: Vec<Processed>,
    keep: Vec<bool>,
}

type Pending<'scope> = ScopedJoinHandle<'scope, (InFlight, Result<BatchCounts, WorkerError>)>;

/// Waits for the open transaction, then applies what it committed: the accepted ids and every counter.
fn finish(
    shared: &Shared<'_>,
    seen: &mut SeenIds,
    pending: Pending<'_>,
) -> Result<(), WorkerError> {
    let metrics = shared.metrics;
    let waited = Instant::now();
    let (batch, committed) = {
        let _call = watch::enter("wait_for_open_transaction", OPEN_TRANSACTION_LIMIT);
        pending
            .join()
            .map_err(|_| WorkerError::Io("the commit thread failed".to_owned()))?
    };
    let counts = committed?;
    let micros = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
    metrics
        .wait_micros
        .fetch_add(micros(waited.elapsed()), Ordering::Relaxed);

    // Only a committed record counts as accepted, and only then does it reach the device counters.
    for (item, kept) in batch.processed.iter().zip(&batch.keep) {
        if *kept {
            if let Some(id) = item.ingest_id {
                seen.insert(id);
            }
            shared.devices.record(&item.observation);
        }
    }
    metrics
        .bytes_produced
        .fetch_add(counts.bytes_out, Ordering::Relaxed);
    metrics
        .parse_micros
        .fetch_add(micros(batch.parse), Ordering::Relaxed);
    metrics
        .send_micros
        .fetch_add(micros(counts.send), Ordering::Relaxed);
    metrics
        .commit_micros
        .fetch_add(micros(counts.transaction), Ordering::Relaxed);
    metrics.records.fetch_add(batch.records, Ordering::Relaxed);
    metrics.events.fetch_add(counts.events, Ordering::Relaxed);
    metrics
        .quarantined
        .fetch_add(counts.quarantined, Ordering::Relaxed);
    metrics
        .repeated_ids
        .fetch_add(counts.repeated, Ordering::Relaxed);
    metrics
        .without_id
        .fetch_add(counts.without_id, Ordering::Relaxed);
    for (reason, count) in counts.reasons {
        metrics.add_reason(reason, count);
    }
    for (vendor, count) in counts.vendor_events {
        metrics.add_vendor_events(vendor, count);
    }
    for ((vendor, reason), count) in counts.vendor_reasons {
        metrics.add_vendor_reason(vendor, reason, count);
    }
    metrics.batches.fetch_add(1, Ordering::Relaxed);
    metrics
        .forgotten_ids
        .store(seen.forgotten(), Ordering::Relaxed);
    Ok(())
}

struct Shared<'a> {
    settings: &'a WorkerSettings,
    inventory: &'a InventoryHandle,
    registry: &'a ParserRegistry,
    admission: parser_core::admission::AdmissionLimits,
    streams: &'a BTreeMap<i32, String>,
    metrics: &'a Metrics,
    devices: &'a DeviceMetrics,
    status: &'a Status,
    lag: &'a Arc<AtomicI64>,
    stop: &'a AtomicBool,
}

fn session(shared: &Shared<'_>) -> Result<(), WorkerError> {
    let settings = shared.settings;
    let producer = create_producer(settings)?;
    let flag = Arc::new(AtomicBool::new(false));
    let open = Arc::new(OpenTransaction::default());
    let context = WorkerContext {
        rebalanced: flag.clone(),
        lag: shared.lag.clone(),
        open: open.clone(),
    };
    let consumer = match create_consumer(settings, context) {
        Ok(consumer) => consumer,
        Err(error) => {
            close_bounded("close_producer", producer);
            return Err(error);
        }
    };
    let mut seen = SeenIds::new(settings.recent_ids);

    let outcome = std::thread::scope(|scope| {
        let mut pending: Option<Pending<'_>> = None;
        let outcome = pipeline(
            shared,
            scope,
            &producer,
            &consumer,
            &flag,
            &open,
            &mut seen,
            &mut pending,
        );
        // Whatever ended the loop, a transaction that committed is still counted.
        if let Some(last) = pending.take() {
            let finished = finish(shared, &mut seen, last);
            if outcome.is_ok() {
                finished?;
            }
        }
        outcome
    });
    if outcome.is_ok() {
        let _call = watch::enter("unsubscribe", KAFKA_TIMEOUT + GRACE);
        consumer.unsubscribe();
    }
    // However the session ended, its clients close under the watchdog.
    close_bounded("close_consumer", consumer);
    close_bounded("close_producer", producer);
    outcome
}

#[allow(clippy::too_many_arguments)]
fn pipeline<'scope>(
    shared: &'scope Shared<'_>,
    scope: &'scope Scope<'scope, '_>,
    producer: &'scope TxProducer,
    consumer: &Worker,
    flag: &AtomicBool,
    open: &'scope OpenTransaction,
    seen: &mut SeenIds,
    pending: &mut Option<Pending<'scope>>,
) -> Result<(), WorkerError> {
    let settings = shared.settings;
    while !shared.stop.load(Ordering::Relaxed) {
        let batch = gather(
            consumer,
            settings,
            flag,
            seen,
            shared.metrics,
            shared.stop,
            shared.status,
            &|| pending.as_ref().is_some_and(ScopedJoinHandle::is_finished),
        )?;
        if batch.is_empty() {
            if let Some(previous) = pending.take() {
                finish(shared, seen, previous)?;
            }
            continue;
        }
        let snapshot = shared.inventory.snapshot();
        let engine = Engine {
            directory: &snapshot,
            registry: shared.registry,
            limits: settings.limits,
            admission: shared.admission,
            archive_zone: &settings.archive_zone,
        };
        let started = Instant::now();
        let processed = process_batch(&engine, shared.streams, &batch, settings.threads)?;
        let parse = started.elapsed();
        let next = next_offsets(&batch);
        let records = batch.len() as u64;
        drop(batch);
        // The previous batch's ids must be accepted before this batch is checked against them.
        if let Some(previous) = pending.take() {
            finish(shared, seen, previous)?;
        }
        let ids: Vec<Option<u128>> = processed.iter().map(|p| p.ingest_id).collect();
        let keep = seen.select(&ids);
        let group = consumer
            .group_metadata()
            .ok_or_else(|| WorkerError::Io("the consumer has no group metadata".to_owned()))?;
        open.set_open();
        *pending = Some(
            std::thread::Builder::new()
                .name("commit".to_owned())
                .spawn_scoped(scope, move || {
                    let _closing = Closing(open);
                    let committed =
                        write_transaction(producer, &group, settings, &next, &processed, &keep);
                    let batch = InFlight {
                        records,
                        parse,
                        processed,
                        keep,
                    };
                    (batch, committed)
                })
                .map_err(|e| {
                    // No thread holds the transaction, so nothing must wait for it.
                    open.close();
                    WorkerError::Io(format!("cannot start the commit thread: {e}"))
                })?,
        );
    }
    Ok(())
}

/// Runs until `stop` is set. Broker failures are retried from the committed offsets.
///
/// # Errors
/// Fails on invalid configuration.
pub fn run(config: &Path, inventory: &Path, stop: &Arc<AtomicBool>) -> Result<(), WorkerError> {
    let settings = WorkerSettings::load(config)?;
    watch::spawn_watchdog(WATCHDOG_EVERY);
    let platform =
        PlatformSettings::load(config).map_err(|e| WorkerError::Config(e.to_string()))?;
    let admission = platform.admission;
    let handle = Arc::new(
        InventoryHandle::open(inventory, platform)
            .map_err(|e| WorkerError::Config(e.to_string()))?,
    );
    let registry = registry()?;
    let metrics = Arc::new(Metrics::default());
    let devices = Arc::new(DeviceMetrics::new(handle.snapshot()));
    let status = Arc::new(Status::default());
    let lag = Arc::new(AtomicI64::new(0));
    let (m, d, s, l) = (
        metrics.clone(),
        devices.clone(),
        status.clone(),
        lag.clone(),
    );
    let (health, ready) = (status.clone(), status.clone());
    metrics_http::serve(
        settings.metrics_listen,
        Endpoints {
            metrics: Box::new(move || {
                let mut text = m.render(l.load(Ordering::Relaxed), s.is_ready());
                text.push_str(&d.render(jiff::Timestamp::now()));
                text
            }),
            health: Box::new(move || health.health(HEALTH_LIMIT)),
            ready: Box::new(move || ready.readiness(READY_LIMIT)),
            json: Vec::new(),
        },
    )?;

    let reload = handle.clone();
    let reload_devices = devices.clone();
    let every = Duration::from_secs(settings.inventory_reload_seconds.max(1));
    std::thread::spawn(move || {
        loop {
            std::thread::sleep(every);
            match reload.reload() {
                Ok(ReloadOutcome::Unchanged) => {}
                Ok(_) => {
                    reload_devices.apply_snapshot(reload.snapshot());
                    eprintln!("isp-ingest-worker: inventory reloaded");
                }
                Err(error) => eprintln!("isp-ingest-worker: inventory reload refused: {error}"),
            }
        }
    });

    let mut streams: Option<BTreeMap<i32, String>> = None;
    while !stop.load(Ordering::Relaxed) {
        status.beat();
        if streams.is_none() {
            match topic_ids(
                &settings.kafka.bootstrap,
                std::slice::from_ref(&settings.kafka.raw_topic),
            ) {
                Ok(ids) => {
                    let id = ids.get(&settings.kafka.raw_topic).ok_or_else(|| {
                        WorkerError::Config(format!(
                            "topic {} does not exist",
                            settings.kafka.raw_topic
                        ))
                    })?;
                    streams = Some(
                        (0..settings.kafka.partitions)
                            .map(|p| (p, stream_id(&settings.kafka.raw_topic, id, p)))
                            .collect(),
                    );
                }
                Err(error) => {
                    status.set_not_ready("waiting for Kafka");
                    eprintln!("isp-ingest-worker: waiting for Kafka: {error}");
                    std::thread::sleep(SESSION_BACKOFF);
                    continue;
                }
            }
        }
        let Some(stream_names) = streams.as_ref() else {
            continue;
        };
        let shared = Shared {
            settings: &settings,
            inventory: &handle,
            registry: &registry,
            admission,
            streams: stream_names,
            metrics: &metrics,
            devices: &devices,
            status: &status,
            lag: &lag,
            stop,
        };
        match session(&shared) {
            Ok(()) => status.set_not_ready("stopping"),
            Err(WorkerError::Config(message)) => return Err(WorkerError::Config(message)),
            Err(error) => {
                status.set_not_ready("Kafka session failed; replaying from the committed offsets");
                metrics.session_failures.fetch_add(1, Ordering::Relaxed);
                eprintln!("{}", session_failure_line(jiff::Timestamp::now(), &error));
                std::thread::sleep(SESSION_BACKOFF);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn a_revocation_waits_until_the_open_transaction_is_closed() {
        let open = OpenTransaction::default();
        let closed_at = Mutex::new(None);
        open.set_open();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                std::thread::sleep(Duration::from_millis(200));
                *closed_at.lock().expect("lock") = Some(Instant::now());
                let _closing = Closing(&open);
            });
            open.wait_closed();
            let returned = Instant::now();
            let closed = closed_at
                .lock()
                .expect("lock")
                .expect("closed before the wait returned");
            assert!(returned >= closed);
        });
        // Nothing open: the wait returns at once.
        open.wait_closed();
    }

    #[test]
    fn a_commit_thread_that_panics_still_closes_its_transaction() {
        let open = OpenTransaction::default();
        open.set_open();
        let joined = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let _closing = Closing(&open);
                    panic!("simulated commit failure");
                })
                .join()
        });
        assert!(joined.is_err());
        open.wait_closed();
    }

    #[test]
    fn a_session_client_closes_under_the_watchdog() {
        // Step 1.12c: the drop of a Kafka client runs while a mark is on the watch, so a close that hangs ends
        // the process instead of leaving the worker silent.
        type Seen = Arc<Mutex<Vec<(String, &'static str, Duration)>>>;
        struct Client(Seen);
        impl Drop for Client {
            fn drop(&mut self) {
                *self.0.lock().expect("lock") = watch::WATCH.snapshot(Instant::now());
            }
        }
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        close_bounded("close_consumer", Client(seen.clone()));
        let marks = seen.lock().expect("lock").clone();
        assert!(
            marks.iter().any(|(_, call, _)| *call == "close_consumer"),
            "{marks:?}"
        );
        let me = std::thread::current()
            .name()
            .unwrap_or("unnamed")
            .to_owned();
        assert!(
            !watch::WATCH
                .snapshot(Instant::now())
                .iter()
                .any(|(thread, call, _)| *thread == me && *call == "close_consumer")
        );
    }

    #[test]
    fn a_failed_session_logs_its_time_and_the_failed_seed_call() {
        let timeout = KafkaError::MetadataFetch(RDKafkaErrorCode::OperationTimedOut);
        let at: jiff::Timestamp = "2026-12-02T13:00:00.5Z".parse().expect("timestamp");
        for call in ["committed_offsets", "fetch_watermarks"] {
            assert_eq!(
                session_failure_line(at, &seed_error(call, &timeout)),
                format!(
                    "isp-ingest-worker: 2026-12-02T13:00:00.500Z replaying from committed offsets after: \
                     seed: {call}: kafka: Meta data fetch error: OperationTimedOut (Local: Timed out)"
                )
            );
        }
    }

    #[test]
    fn offsets_point_past_the_last_record_of_each_partition() {
        let record = |partition, offset| RawRecord {
            partition,
            offset,
            payload: Vec::new(),
            broker_time_ms: None,
        };
        let next = next_offsets(&[record(0, 5), record(1, 9), record(0, 7), record(0, 6)]);
        assert_eq!(next, BTreeMap::from([(0, 8), (1, 10)]));
    }
}
