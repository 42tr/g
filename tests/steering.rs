use async_trait::async_trait;
use glow_agent::*;
use serde_json::{Value, json};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

/// 记录每一次模型请求，按脚本返回响应。
struct Script {
    responses: Mutex<VecDeque<Message>>,
    requests: Mutex<Vec<ModelRequest>>,
}

#[async_trait]
impl Model for Script {
    async fn generate(&self, request: ModelRequest) -> Result<ModelResponse, ModelError> {
        self.requests.lock().unwrap().push(request);
        Ok(ModelResponse::new(
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected model turn"),
        ))
    }
}

fn script(responses: Vec<Message>) -> Arc<Script> {
    Arc::new(Script {
        responses: Mutex::new(responses.into()),
        requests: Mutex::new(Vec::new()),
    })
}

/// 每次 drain 释放一批脚本输入，之后保持为空。
struct Scripted(Mutex<VecDeque<Vec<Message>>>);

impl Scripted {
    fn new(batches: Vec<Vec<Message>>) -> Arc<Self> {
        Arc::new(Self(Mutex::new(batches.into())))
    }
}

#[async_trait]
impl SteerSource for Scripted {
    async fn take_pending(&self) -> Vec<Message> {
        self.0.lock().unwrap().pop_front().unwrap_or_default()
    }
}

struct Lookup;
#[async_trait]
impl Tool for Lookup {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "lookup".into(),
            description: String::new(),
            input_schema: json!({"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}),
            behavior: ToolBehavior::default(),
        }
    }
    async fn call(&self, _: ToolContext, _: Value) -> Result<Value, ToolError> {
        Ok(json!({"found": true}))
    }
}

fn tool_call(id: &str, name: &str, arguments: Value) -> Message {
    Message::new(
        Role::Assistant,
        vec![Content::ToolCall {
            id: id.into(),
            name: name.into(),
            arguments,
        }],
    )
}

fn roles_and_text(messages: &[Message]) -> Vec<(Role, String)> {
    messages
        .iter()
        .map(|message| (message.role, message.text_content()))
        .collect()
}

#[tokio::test]
async fn steering_is_not_drained_before_the_callers_own_prompt() {
    let model = script(vec![Message::assistant("one"), Message::assistant("two")]);
    // 第一次 drain 是回合 1 的收尾 drain；若回合 1 顶部也 drain，这批输入就会
    // 出现在第一个模型请求里。
    let agent = Agent::new(model.clone())
        .with_limits(RunLimits {
            max_tool_calls: 8,
            timeout: Duration::from_secs(10),
        })
        .with_steer_source(Scripted::new(vec![vec![Message::user("late")]]));

    let output = Runtime::new()
        .run(&agent, RunRequest::new(vec![Message::user("start")]))
        .await
        .unwrap();

    let requests = model.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        roles_and_text(&requests[0].messages),
        vec![(Role::User, "start".into())],
        "回合 1 必须先采样调用方自己的提示"
    );
    assert_eq!(output.turns, 2);
    assert_eq!(output.final_text, "two");
}

#[tokio::test]
async fn pending_steering_continues_a_run_that_already_has_a_terminal_answer() {
    let model = script(vec![
        Message::assistant("first"),
        Message::assistant("second"),
    ]);
    let agent = Agent::new(model.clone())
        .with_limits(RunLimits {
            max_tool_calls: 8,
            timeout: Duration::from_secs(10),
        })
        .with_steer_source(Scripted::new(vec![vec![Message::user("keep going")]]));

    let output = Runtime::new()
        .run(&agent, RunRequest::new(vec![Message::user("start")]))
        .await
        .unwrap();

    // 回合 1 没有工具调用，没有注入的话本轮就此结束。
    assert_eq!(output.turns, 2);
    assert_eq!(output.final_text, "second");
    assert_eq!(
        roles_and_text(&model.requests.lock().unwrap()[1].messages),
        vec![
            (Role::User, "start".into()),
            (Role::Assistant, "first".into()),
            (Role::User, "keep going".into()),
        ]
    );
}

#[tokio::test]
async fn injected_steering_never_separates_a_tool_call_from_its_result() {
    let model = script(vec![
        tool_call("c1", "lookup", json!({"id": 1})),
        Message::assistant("done"),
    ]);
    // 第一批由回合 2 的循环顶部 drain 取走，而那只会发生在上一轮已经追加了
    // 工具结果之后。
    let agent = Agent::new(model.clone())
        .with_limits(RunLimits {
            max_tool_calls: 8,
            timeout: Duration::from_secs(10),
        })
        .tool(Lookup)
        .with_steer_source(Scripted::new(vec![vec![Message::user("also check 2")]]));

    let output = Runtime::new()
        .run(&agent, RunRequest::new(vec![Message::user("start")]))
        .await
        .unwrap();

    assert_eq!(output.final_text, "done");
    let requests = model.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    let second = &requests[1].messages;
    let reply = second
        .iter()
        .position(|message| message.role == Role::Assistant && message.text_content() == "done")
        .map(|index| index + 1)
        .unwrap_or(second.len());
    // 带 tool_calls 的 assistant 消息紧跟其工具结果，注入的 user 消息只出现在
    // 这一对之后，否则 Responses/Chat API 会直接拒绝该请求。
    assert_eq!(second[reply - 2].role, Role::Tool, "工具结果必须紧跟其调用");
    assert_eq!(second[reply - 3].role, Role::Assistant);
    assert_eq!(
        roles_and_text(second).last().cloned(),
        Some((Role::User, "also check 2".into()))
    );
}

#[tokio::test]
async fn a_run_without_a_steer_source_stays_closed() {
    let model = script(vec![Message::assistant("only")]);
    let agent = Agent::new(model.clone()).with_limits(RunLimits {
        max_tool_calls: 8,
        timeout: Duration::from_secs(10),
    });

    let output = Runtime::new()
        .run(&agent, RunRequest::new(vec![Message::user("start")]))
        .await
        .unwrap();

    assert_eq!(output.turns, 1);
    assert_eq!(output.final_text, "only");
    assert_eq!(model.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn steering_is_drained_in_submission_order() {
    let model = script(vec![Message::assistant("one"), Message::assistant("two")]);
    let agent = Agent::new(model.clone())
        .with_limits(RunLimits {
            max_tool_calls: 8,
            timeout: Duration::from_secs(10),
        })
        .with_steer_source(Scripted::new(vec![vec![
            Message::user("first"),
            Message::user("second"),
        ]]));

    Runtime::new()
        .run(&agent, RunRequest::new(vec![Message::user("start")]))
        .await
        .unwrap();

    assert_eq!(
        roles_and_text(&model.requests.lock().unwrap()[1].messages),
        vec![
            (Role::User, "start".into()),
            (Role::Assistant, "one".into()),
            (Role::User, "first".into()),
            (Role::User, "second".into()),
        ]
    );
}
