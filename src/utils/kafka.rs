use crate::config::Config;

use anyhow::{anyhow, Result};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::producer::{Producer, FutureProducer};
use rdkafka::config::ClientConfig;
use std::time::Duration;

pub fn create_consumer(config: &Config) -> Result<StreamConsumer> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("group.id", "data-enricher")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()?;

    consumer.subscribe(&[&config.kafka_in_topic])?;

    Ok(consumer)
}

pub fn create_producer(config: &Config) -> Result<FutureProducer> {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &config.kafka_brokers)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()?;

    producer
        .client()
        .fetch_metadata(None, Duration::from_secs(5))
        .map_err(|err| anyhow!("Could not connect to Kafka brokers: {}", err))?;

    Ok(producer)
}