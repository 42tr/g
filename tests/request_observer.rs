use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

use axum::{Json, Router, body::Body, http::StatusCode, response::Response, routing::post};
use glow_agent::providers::observer::{RequestObserver, RequestRecord};
use glow_agent::{Message, Model, ModelRequest, OpenAIModel, ToolSpec};
use serde_json::{Value, json};
use uuid::Uuid;

#[derive(Debug, Default)]
struct Capture {
    input: Value,
    status: Option<u16>,
    request_id: Option<String>,
    output: Vec<String>,
    finished: bool,
    error: Option<String>,
}

#[derive(Debug, Default)]
struct Observer(Mutex<Vec<Arc<Mutex<Capture>>>>);

impl RequestObserver for Observer {
    fn start(
        &self,
        _: Uuid,
        model: &str,
        endpoint: &str,
        input: &Value,
    ) -> Option<Box<dyn RequestRecord>> {
        assert_eq!(model, "fixture");
        assert!(endpoint.ends_with("/responses"));
        assert!(!input.to_string().contains("fixture-secret"));
        let capture = Arc::new(Mutex::new(Capture {
            input: input.clone(),
            ..Default::default()
        }));
        self.0.lock().unwrap().push(capture.clone());
        Some(Box::new(Record(capture)))
    }
}

struct Record(Arc<Mutex<Capture>>);

impl RequestRecord for Record {
    fn headers(&mut self, status: u16, request_id: Option<&str>) {
        let mut capture = self.0.lock().unwrap();
        capture.status = Some(status);
        capture.request_id = request_id.map(str::to_owned);
    }
    fn output(&mut self, payload: &str) {
        self.0.lock().unwrap().output.push(payload.into());
    }
    fn finish(&mut self, error: Option<&str>) {
        let mut capture = self.0.lock().unwrap();
        assert!(!capture.finished);
        capture.finished = true;
        capture.error = error.map(str::to_owned);
    }
}

async fn provider(
    replies: Vec<(StatusCode, String)>,
    observer: Arc<Observer>,
) -> (OpenAIModel, tokio::task::JoinHandle<()>) {
    let replies = Arc::new(Mutex::new(VecDeque::from(replies)));
    let app = Router::new().route(
        "/responses",
        post(move |Json(_): Json<Value>| {
            let (status, body) = replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected request");
            async move {
                Response::builder()
                    .status(status)
                    .header("x-request-id", "upstream-fixture")
                    .body(Body::from(body))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let model = OpenAIModel::new("fixture-secret", "fixture")
        .with_http_client(reqwest::Client::builder().no_proxy().build().unwrap())
        .with_context_budget(Some(20000))
        .with_base_url(url)
        .with_request_observer(observer);
    (model, server)
}

#[tokio::test]
async fn observer_records_each_repair_request_and_original_http_failure() {
    let invalid = json!({"status":"completed","output":[{"type":"function_call","call_id":"c","name":"lookup","arguments":"{"}]});
    let valid = json!({"status":"completed","output":[{"type":"function_call","call_id":"c","name":"lookup","arguments":"{}"}]});
    let failure = r#"{"error":{"message":"upstream failed"},"diagnostic":"original body"}"#;
    let observer = Arc::new(Observer::default());
    let (model, server) = provider(
        vec![
            (StatusCode::OK, invalid.to_string()),
            (StatusCode::OK, valid.to_string()),
            (StatusCode::BAD_GATEWAY, failure.into()),
        ],
        observer.clone(),
    )
    .await;
    let request = ModelRequest::new(
        vec![Message::user("question")],
        vec![ToolSpec {
            name: "lookup".into(),
            description: "Look up a record".into(),
            input_schema: json!({"type":"object","properties":{},"additionalProperties":false}),
            behavior: Default::default(),
        }],
    );
    model.generate(request.clone()).await.unwrap();
    assert!(model.generate(request).await.is_err());
    server.abort();
    let captures = observer.0.lock().unwrap();
    assert_eq!(captures.len(), 3);
    for (index, capture) in captures.iter().enumerate() {
        let capture = capture.lock().unwrap();
        assert!(capture.finished);
        assert_eq!(capture.request_id.as_deref(), Some("upstream-fixture"));
        assert_eq!(capture.status, Some(if index == 2 { 502 } else { 200 }));
        assert_eq!(capture.error.is_some(), index != 1);
    }
    assert_ne!(
        captures[0].lock().unwrap().input,
        captures[1].lock().unwrap().input
    );
    assert_eq!(captures[0].lock().unwrap().output, [invalid.to_string()]);
    assert_eq!(captures[1].lock().unwrap().output, [valid.to_string()]);
    assert_eq!(captures[2].lock().unwrap().output, [failure]);
}

#[tokio::test]
async fn observer_records_raw_stream_events_and_retry_attempts() {
    let observer = Arc::new(Observer::default());
    let failed = json!({"type":"error","message":"The engine is currently overloaded"});
    let completed = json!({"type":"response.completed","response":{"status":"completed","output":[
        {"type":"message","content":[{"type":"output_text","text":"done"}]}]}});
    let delta = json!({"type":"response.output_text.delta","delta":"done"});
    let (model, server) = provider(
        vec![
            (StatusCode::OK, format!("data: {failed}\n\n")),
            (
                StatusCode::OK,
                format!("data: {delta}\n\ndata: {completed}\n\n"),
            ),
        ],
        observer.clone(),
    )
    .await;
    let output = glow_agent::Agent::new(Arc::new(model))
        .run("question")
        .await
        .unwrap();
    server.abort();
    assert_eq!(output.final_text, "done");
    let captures = observer.0.lock().unwrap();
    assert_eq!(captures.len(), 2);
    let first = captures[0].lock().unwrap();
    let second = captures[1].lock().unwrap();
    assert_eq!(first.input, second.input);
    assert_eq!(first.output, [failed.to_string()]);
    assert_eq!(second.output, [delta.to_string(), completed.to_string()]);
    assert!(first.finished && first.error.is_some());
    assert!(second.finished && second.error.is_none());
}
