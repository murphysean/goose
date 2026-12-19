use std::future::Future;

use futures::Stream;
use rmcp::model::{CallToolResult, CreateTaskResult, ErrorData, ServerNotification};
use serde_json::Value;
use tokio::sync::mpsc;

use oi_kit_provider_types::conversation::message::Message;

pub type ToolResult<T> = Result<T, ErrorData>;

#[derive(Debug, Clone)]
pub enum ToolCallOutcome {
    Complete(CallToolResult),
    Task(CreateTaskResult),
}

impl ToolCallOutcome {
    pub fn into_call_tool_result(self) -> CallToolResult {
        match self {
            ToolCallOutcome::Complete(result) => result,
            ToolCallOutcome::Task(created) => CallToolResult::structured(
                serde_json::to_value(&created.task).unwrap_or(Value::Null),
            ),
        }
    }
}

#[derive(Clone)]
pub struct ToolCallNotificationEmitter {
    sender: mpsc::Sender<ServerNotification>,
}

impl ToolCallNotificationEmitter {
    pub fn new(sender: mpsc::Sender<ServerNotification>) -> Self {
        Self { sender }
    }

    pub fn emit_best_effort(&self, notification: ServerNotification) {
        // Do not let a slow notification consumer delay tool execution.
        let _ = self.sender.try_send(notification);
    }
}

/// The result of a tool call with streams of the notifications and
/// action-required messages it produces while it runs.
pub struct ToolCallResult {
    pub result: Box<dyn Future<Output = ToolResult<ToolCallOutcome>> + Send + Unpin>,
    pub notification_stream: Option<Box<dyn Stream<Item = ServerNotification> + Send + Unpin>>,
    pub action_required_stream: Option<Box<dyn Stream<Item = Message> + Send + Unpin>>,
}

impl From<ToolResult<CallToolResult>> for ToolCallResult {
    fn from(result: ToolResult<CallToolResult>) -> Self {
        Self {
            result: Box::new(futures::future::ready(
                result.map(ToolCallOutcome::Complete),
            )),
            notification_stream: None,
            action_required_stream: None,
        }
    }
}
