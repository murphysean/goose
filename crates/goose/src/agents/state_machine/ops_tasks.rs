use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;

use super::{applied, not_applicable, Emitter, GooseEffect, Operation, OperationResult};
use crate::agents::task_manager::{TaskEvent, TaskManager};
use crate::conversation::message::Message;
use crate::conversation::Conversation;
use crate::session::Session;

pub struct TaskNotificationOperation {
    task_manager: Arc<TaskManager>,
}

impl TaskNotificationOperation {
    pub fn new(task_manager: Arc<TaskManager>) -> Self {
        Self { task_manager }
    }
}

fn task_event_message(event: TaskEvent) -> Message {
    let mut payload = serde_json::to_value(&event.task).unwrap_or(Value::Null);
    if let Value::Object(map) = &mut payload {
        map.insert(
            "extension".to_string(),
            Value::String(event.extension.clone()),
        );
    }
    let text = format!(
        "Background task update from extension `{}`:\n\n```json\n{}\n```",
        event.extension,
        serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string())
    );
    Message::user().with_text(text).with_visibility(false, true)
}

#[async_trait]
impl Operation<Session, GooseEffect> for TaskNotificationOperation {
    fn name(&self) -> &'static str {
        "tasks"
    }

    async fn run(
        &self,
        session: &Session,
        _conversation: &Conversation,
        emit: &Emitter,
    ) -> Result<OperationResult<GooseEffect>> {
        let events = self.task_manager.take_events(&session.id);
        if events.is_empty() {
            return not_applicable();
        }
        let mut effects = Vec::with_capacity(events.len());
        for event in events {
            let message = emit.message(task_event_message(event));
            effects.push(GooseEffect::from(message));
        }
        applied(effects)
    }
}
