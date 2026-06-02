use serde_json::Value;

#[derive(Clone)]
pub struct Client {
    client: reqwest::Client,
    api_url: String,
}

impl Client {
    pub fn new(api_url: &str) -> Self {
        Self {
            client: reqwest::Client::new(),
            api_url: api_url.to_string(),
        }
    }

    pub async fn send(&self, request: Value) -> Result<Value, reqwest::Error> {
        /*self.client
            .post(&self.api_url)
            .json(&request)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await*/
        // Mock response
        tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
        Ok(serde_json::json!({
            "label_tactic": Value::Null,
            "label_technique": Value::Null,
            "label_binary": Value::Null
        }))
    }
}