use anyhow::{anyhow, Result};
use std::env;
use std::time::Duration;

#[derive(Clone)]
pub struct Config {
    pub kafka_brokers: String,
    pub kafka_in_topic: String,
    pub kafka_out_topic: String,
    pub batch_size: usize,
    pub batch_timeout: Duration,
    pub api_url: String,
}

pub fn from_environment() -> Result<Config> {
    dotenvy::dotenv().ok();

    let kafka_brokers = env::var("KAFKA_BROKERS")
        .map_err(|_| anyhow!("KAFKA_BROKERS environment variable not set"))?;
    
    let kafka_in_topic = env::var("KAFKA_IN_TOPIC")
        .map_err(|_| anyhow!("KAFKA_IN_TOPIC environment variable not set"))?;

    let kafka_out_topic = env::var("KAFKA_OUT_TOPIC")
        .map_err(|_| anyhow!("KAFKA_OUT_TOPIC environment variable not set"))?;

    let batch_size = env::var("BATCH_SIZE")
        .map_err(|_| anyhow!("BATCH_SIZE environment variable not set"))?
        .parse::<usize>()
        .ok()
        .unwrap_or(1);

    let batch_timeout = Duration::from_millis(
        env::var("BATCH_TIMEOUT")
            .map_err(|_| anyhow!("BATCH_TIMEOUT environment variable not set"))?
            .parse::<u64>()
            .ok()
            .unwrap_or(5000)
    );

    let api_url = env::var("API_URL")
        .map_err(|_| anyhow!("API_URL environment variable not set"))?;

    Ok(Config {
        kafka_brokers,
        kafka_in_topic,
        kafka_out_topic,
        batch_size,
        batch_timeout,
        api_url,
    })
}