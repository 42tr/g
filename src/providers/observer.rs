use serde_json::Value;
use uuid::Uuid;

/// Optional host-owned storage for actual HTTP requests, including repairs and retries.
/// Authentication headers are never passed to the observer.
pub trait RequestObserver: std::fmt::Debug + Send + Sync {
    fn start(&self, id: Uuid, model: &str, endpoint: &str, input: &Value) -> Option<Box<dyn RequestRecord>>;
}

pub trait RequestRecord: Send + Sync {
    fn headers(&mut self, status: u16, upstream_request_id: Option<&str>);
    fn output(&mut self, payload: &str);
    fn finish(&mut self, error: Option<&str>);
}
