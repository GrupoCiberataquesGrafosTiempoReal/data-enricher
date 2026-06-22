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
        self.client
            .post(&self.api_url)
            .json(&request)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
    }
}