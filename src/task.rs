//! Host-owned tasks can outlive a model turn or a run. The host is responsible
//! for persistence, independent cancellation, resource limits and recovery.
use crate::{Message, Model, Tool, ToolBehavior, ToolError, ToolSpec, Usage};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use uuid::Uuid;

pub const TASK_INSTRUCTION: &str = "\nTask execution: call the registered tools directly with typed arguments. Call independent tools in the same response. The runtime returns each result automatically, or a task_id if execution is still pending. Use task_output with that exact ID and a positive wait_secs when you need a pending result. Use task_output without waiting for a status check. Read saved results only when relevant. Never claim a pending task succeeded or resubmit it to obtain its result. Before finishing, receive required results and detach or cancel remaining attached tasks. command runs noninteractive CLI programs. Parent task IDs denote actual subtasks, not mere dependencies.\n";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TaskCall {
    pub tool: String,
    #[serde(default = "empty_object")]
    pub arguments: Value,
    pub title: Option<String>,
    pub parent_task_id: Option<String>,
    pub execution_timeout_secs: Option<u64>,
}
fn empty_object() -> Value {
    json!({})
}

/// Authorization has already been checked by the runtime. The backend must
/// use its own cancellation token, never the parent run's token, for execution.
pub struct TaskSubmission {
    pub run_id: Uuid,
    pub call_id: String,
    pub index: usize,
    pub request: TaskCall,
    pub tool: Arc<dyn Tool>,
}

#[async_trait]
pub trait TaskBackend: Send + Sync {
    /// Select tools from the supplied candidates. On the initial pass, None keeps
    /// all tools. A supplemental pass supplies only unloaded candidates and a need.
    async fn select_tools(
        &self,
        _model: &dyn Model,
        _messages: &[Message],
        _tools: &[ToolSpec],
        _need: Option<&str>,
    ) -> Option<(Vec<String>, Usage)> {
        None
    }

    /// Bind a child agent's explicitly configured backend to a handoff. Hosts
    /// can use the stable call ID to isolate task ownership and recovery. A
    /// backend is never inherited by children that did not configure one.
    fn for_handoff(&self, _agent: &str, _call_id: &str) -> Option<Arc<dyn TaskBackend>> {
        None
    }
    async fn submit(&self, tasks: Vec<TaskSubmission>) -> Result<Vec<String>, ToolError>;
    async fn control(&self, operation: &str, arguments: Value) -> Result<Value, ToolError>;
    /// Called after the corresponding model tool response has reached the event sink.
    async fn acknowledge(&self, _result: &Value) -> Result<(), ToolError> {
        Ok(())
    }
    /// True only when required results were delivered and no attached task is active.
    async fn ready_to_finish(&self) -> Result<bool, ToolError>;
    /// Bounded task identifiers/statuses for actionable completion feedback.
    async fn finish_blockers(&self) -> Result<Value, ToolError> {
        Ok(Value::Null)
    }
}

pub fn is_task_control(name: &str) -> bool {
    matches!(
        name,
        "task_output" | "detach_tools" | "cancel_tools"
            | REQUEST_TOOLS | "run_tools" | "wait_tools" | "get_tasks" | "read_task_result"
    )
}

pub(crate) const REQUEST_TOOLS: &str = "request_tools";

pub(crate) fn request_tools_spec() -> ToolSpec {
    ToolSpec {
        name: REQUEST_TOOLS.into(),
        description: "Request an additional tool once when a needed capability is missing, including after a new user instruction. Describe the missing capability. Any selected tools are callable starting in the next response. This call only loads tool definitions.".into(),
        input_schema: json!({"type":"object","properties":{
            "need":{"type":"string","minLength":1,"maxLength":500,"pattern":"\\S"}
        },"required":["need"],"additionalProperties":false}),
        behavior: ToolBehavior { read_only: true, idempotent: true, parallel_safe: false },
    }
}

pub(crate) fn task_specs() -> Vec<ToolSpec> {
    let ids = json!({"type":"array","items":{"type":"string"},"maxItems":64});
    [
        ("task_output", "Continue an existing task by its exact task_id. Returns current status, recent output and a result preview. Set wait_secs when the next step needs a pending result. If the result has a read_result hint, use its json_pointer to read the saved field, with next_offset to continue an array. This does not rerun or cancel the task.", json!({"type":"object","properties":{
            "task_id":{"type":"string","minLength":1},
            "wait_secs":{"type":"integer","minimum":0,"maximum":30,"default":0},
            "json_pointer":{"type":"string","description":"Field in the saved result, or an empty string for its root"},
            "offset":{"type":"integer","minimum":0,"default":0},
            "limit":{"type":"integer","minimum":1,"maximum":128,"default":32}
        },"required":["task_id"],"additionalProperties":false})),
        ("detach_tools", "Allow selected tasks to continue after this reply finishes or is stopped.", json!({"type":"object","properties":{"task_ids":ids},"required":["task_ids"],"additionalProperties":false})),
        ("cancel_tools", "Cancel selected tasks and their descendants. Cancellation does not undo side effects.", json!({"type":"object","properties":{"task_ids":ids,"reason":{"type":"string"}},"required":["task_ids"],"additionalProperties":false})),
    ].into_iter().map(|(name, description, input_schema)| ToolSpec {
        name:name.into(), description:description.into(), input_schema,
        behavior:if name == "task_output" { ToolBehavior { read_only: true, idempotent: true, parallel_safe: false } } else { ToolBehavior::default() },
    }).collect()
}

/// Kept for old conversations that still contain a run_tools call. New model
/// requests do not advertise this wrapper; direct calls use the registered
/// tool schema instead.
pub(crate) fn legacy_run_tools_spec() -> ToolSpec {
    ToolSpec {
        name: "run_tools".into(),
        description: "Legacy task wrapper; use direct tool calls instead.".into(),
        input_schema: json!({
            "type":"object", "properties": {
                "calls":{"type":"array","minItems":1,"maxItems":32,"items":{"type":"object","properties":{
                    "tool":{"type":"string"},"arguments":{"type":"object"},"title":{"type":"string","minLength":1,"maxLength":200,"pattern":"\\S"},
                    "parent_task_id":{"type":"string"},"execution_timeout_secs":{"type":"integer","minimum":1}
                },"required":["tool","arguments","title"],"additionalProperties":false}},
                "yield_when":{"type":"string","enum":["none","any","all"]},"wait_timeout_secs":{"type":"integer","minimum":0,"maximum":604800}
            },"required":["calls"],"additionalProperties":false
        }),
        behavior: ToolBehavior::default(),
    }
}
