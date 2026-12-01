//! Mid-run user input injection ("steering").
//!
//! A [`SteerSource`] lets the host hand additional user messages to a run that
//! is already in flight. The runtime drains it at two points only:
//!
//! 1. At the top of every loop iteration after the first, where history always
//!    ends with tool results, so injecting a user message cannot separate an
//!    assistant `tool_calls` message from its responses.
//! 2. When the model produced no tool calls and the run is about to finish. A
//!    non-empty drain there continues the run instead, mirroring the
//!    `needs_follow_up = model_needs_follow_up || has_pending_input` rule.
//!
//! Draining anywhere else risks emitting `assistant(tool_calls)` followed
//! directly by `user`, which provider APIs reject.

use async_trait::async_trait;

use crate::Message;

#[async_trait]
pub trait SteerSource: Send + Sync {
    /// Take every pending input in submission order, leaving the source empty.
    ///
    /// Returning an empty vector means "nothing to inject"; the runtime then
    /// proceeds as if the source did not exist. Implementations must not block
    /// waiting for input, because the runtime calls this on the sampling path.
    async fn take_pending(&self) -> Vec<Message>;
}
