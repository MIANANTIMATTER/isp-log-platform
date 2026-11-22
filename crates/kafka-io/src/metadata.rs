//! Reads Kafka topic ids. The C client does not expose them safely, and they are what keeps
//! `event_id` unique after a topic is recreated (ADR 0008).

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::{
    MetadataRequest, MetadataResponse, RequestHeader, ResponseHeader, TopicName,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};

use crate::KafkaIoError;

const METADATA_API_KEY: i16 = 3;
const METADATA_VERSION: i16 = 12;
const CORRELATION_ID: i32 = 7;
const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const UNKNOWN_TOPIC: i16 = 3;

fn protocol(e: impl std::fmt::Display) -> KafkaIoError {
    KafkaIoError::Io(format!("kafka metadata: {e}"))
}

fn request(topics: &[String]) -> Result<Vec<u8>, KafkaIoError> {
    let header = RequestHeader::default()
        .with_request_api_key(METADATA_API_KEY)
        .with_request_api_version(METADATA_VERSION)
        .with_correlation_id(CORRELATION_ID)
        .with_client_id(Some(StrBytes::from_static_str("isp-kafka")));
    let body = MetadataRequest::default()
        .with_topics(Some(
            topics
                .iter()
                .map(|name| {
                    MetadataRequestTopic::default()
                        .with_name(Some(TopicName(StrBytes::from_string(name.clone()))))
                })
                .collect(),
        ))
        .with_allow_auto_topic_creation(false);
    let mut buffer = BytesMut::new();
    header
        .encode(
            &mut buffer,
            MetadataRequest::header_version(METADATA_VERSION),
        )
        .map_err(protocol)?;
    body.encode(&mut buffer, METADATA_VERSION)
        .map_err(protocol)?;
    let length = i32::try_from(buffer.len()).map_err(protocol)?;
    let mut frame = Vec::with_capacity(buffer.len() + 4);
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&buffer);
    Ok(frame)
}

fn exchange(server: &str, frame: &[u8]) -> Result<Vec<u8>, KafkaIoError> {
    let address = server
        .to_socket_addrs()
        .map_err(protocol)?
        .next()
        .ok_or_else(|| protocol("no broker address"))?;
    let mut stream = TcpStream::connect_timeout(&address, TIMEOUT).map_err(protocol)?;
    stream.set_read_timeout(Some(TIMEOUT)).map_err(protocol)?;
    stream.set_write_timeout(Some(TIMEOUT)).map_err(protocol)?;
    stream.write_all(frame).map_err(protocol)?;
    let mut size = [0u8; 4];
    stream.read_exact(&mut size).map_err(protocol)?;
    let size = usize::try_from(i32::from_be_bytes(size)).map_err(protocol)?;
    if size > MAX_RESPONSE_BYTES {
        return Err(protocol("response is too large"));
    }
    let mut response = vec![0u8; size];
    stream.read_exact(&mut response).map_err(protocol)?;
    Ok(response)
}

/// Topic ids by name. A topic that does not exist is left out.
///
/// # Errors
/// Fails if no broker answers or the response is invalid.
pub fn topic_ids(
    bootstrap: &str,
    topics: &[String],
) -> Result<BTreeMap<String, String>, KafkaIoError> {
    let frame = request(topics)?;
    let mut last = protocol("no broker configured");
    for server in bootstrap.split(',') {
        let response = match exchange(server, &frame) {
            Ok(response) => response,
            Err(e) => {
                last = e;
                continue;
            }
        };
        let mut bytes = Bytes::from(response);
        let header = ResponseHeader::decode(
            &mut bytes,
            MetadataResponse::header_version(METADATA_VERSION),
        )
        .map_err(protocol)?;
        if header.correlation_id != CORRELATION_ID {
            return Err(protocol("unexpected response id"));
        }
        let body = MetadataResponse::decode(&mut bytes, METADATA_VERSION).map_err(protocol)?;
        let mut ids = BTreeMap::new();
        for topic in body.topics {
            let Some(name) = topic.name else { continue };
            match topic.error_code {
                0 if !topic.topic_id.is_nil() => {
                    ids.insert(name.0.to_string(), topic.topic_id.to_string());
                }
                0 => return Err(protocol("the broker returned no topic id")),
                UNKNOWN_TOPIC => {}
                code => return Err(protocol(format!("topic error code {code}"))),
            }
        }
        return Ok(ids);
    }
    Err(last)
}
