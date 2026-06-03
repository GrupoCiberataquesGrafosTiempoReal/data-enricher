use rdkafka::Message;
use rdkafka::message::BorrowedMessage;
use rdkafka::consumer::{Consumer, StreamConsumer, CommitMode};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::{json, Value};
use std::time::{Instant, Duration};
use anyhow::{anyhow, Result, Error};
use futures::future::join_all;
use crate::utils::inference::Client;
use crate::interface::summary::{create_summary, print_summary};

pub async fn process_batch(
    consumer: &StreamConsumer,
    producer: &FutureProducer,
    client: &Client,
    batch: &mut Vec<BorrowedMessage<'_>>,
    out_topic: &str,
) -> Result<()> {
    let start = Instant::now();

    let futures = batch.iter().map(|message| {
        let client = client.clone();
        let producer = producer.clone();
        let out_topic = out_topic.to_string();

        async move {
            let payload = message.payload()
                .map(|bytes| String::from_utf8_lossy(bytes).to_string())
                .unwrap_or_default();

            let raw: Value = serde_json::from_str(&payload).unwrap();

            let request = request(&raw);

            let response = client.send(request).await?;

            let event = event(&raw, &response);
            let event_payload = serde_json::to_string(&event)?;

            producer.send(
                FutureRecord::to(&out_topic)
                    .key("event")
                    .payload(&event_payload),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(err, _)| anyhow!("Kafka send error: {}", err))?;
        
            Ok::<(), Error>(())
        }
    });

    let results = join_all(futures).await;

    let mut ok_count = 0;
    let mut err_count = 0;

    for result in results {
        match result {
            Ok(_) => ok_count += 1,
            Err(err) => {
                err_count += 1;
                eprintln!("[Error] Processing error: {}", err);
            }
        }
    }

    if let Some(last_message) = batch.last() {
        consumer.commit_message(last_message, CommitMode::Sync)?;
    }

    let batch_summary = create_summary(
        batch.len(),
        ok_count,
        err_count,
        start.elapsed().as_millis(),
    );
    print_summary(batch_summary);

    batch.clear();

    Ok(())
}

fn request(raw: &Value) -> Value {
    json!({
        "conn_state": raw["conn_state"],
        "duration": raw["duration"],
        "src_ip_zeek": raw["src_ip_zeek"],
        "dest_ip_zeek": raw["dest_ip_zeek"],
        "missed_bytes": raw["missed_bytes"],
        "orig_bytes": raw["orig_bytes"],
        "orig_pkts": raw["orig_pkts"],
        "resp_bytes": raw["resp_bytes"],
        "resp_pkts": raw["resp_pkts"],
        "service": raw["service"],
        "ts": raw["ts"],
    })
}

fn event(raw: &Value, response: &Value) -> Value {
    json!({
        "conn_state": raw["conn_state"],
        "duration": raw["duration"],
        "src_ip_zeek": raw["src_ip_zeek"],
        "src_port_zeek": raw["src_port_zeek"],
        "dest_ip_zeek": raw["dest_ip_zeek"],
        "dest_port_zeek": raw["dest_port_zeek"],
        "local_orig": raw["local_orig"],
        "local_resp": raw["local_resp"],
        "missed_bytes": raw["missed_bytes"],
        "orig_bytes": raw["orig_bytes"],
        "orig_pkts": raw["orig_pkts"],
        "proto": raw["proto"],
        "resp_bytes": raw["resp_bytes"],
        "resp_pkts": raw["resp_pkts"],
        "service": raw["service"],
        "ts": raw["ts"],
        "uid": raw["uid"],
        "label_tactic": response["label_tactic"],
        "label_technique": response["label_technique"],
        "label_binary": response["label_binary"],
    })
}