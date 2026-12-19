use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use rmcp::model::{CallToolResult, CreateTaskResult, DetailedTask, Task, TaskStatus};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TaskKey {
    session_id: String,
    extension: String,
    task_id: String,
}

#[derive(Debug, Clone)]
pub struct TrackedTask {
    pub session_id: String,
    pub extension: String,
    pub tool_request_id: Option<String>,
    pub task: Task,
}

#[derive(Debug, Clone)]
pub struct TaskEvent {
    pub extension: String,
    pub task: DetailedTask,
}

#[derive(Default)]
pub struct TaskManager {
    tasks: Mutex<HashMap<TaskKey, TrackedTask>>,
    events: Mutex<HashMap<String, VecDeque<TaskEvent>>>,
}

impl TaskManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &self,
        session_id: &str,
        extension: &str,
        tool_request_id: Option<&str>,
        task: Task,
    ) -> TrackedTask {
        let key = TaskKey {
            session_id: session_id.to_string(),
            extension: extension.to_string(),
            task_id: task.task_id.clone(),
        };
        let tracked = TrackedTask {
            session_id: session_id.to_string(),
            extension: extension.to_string(),
            tool_request_id: tool_request_id.map(str::to_string),
            task,
        };
        self.tasks
            .lock()
            .expect("task manager poisoned")
            .insert(key, tracked.clone());
        tracked
    }

    pub fn update(&self, session_id: &str, extension: &str, task: Task) -> Option<TrackedTask> {
        let key = TaskKey {
            session_id: session_id.to_string(),
            extension: extension.to_string(),
            task_id: task.task_id.clone(),
        };
        let mut tasks = self.tasks.lock().expect("task manager poisoned");
        let tracked = tasks.get_mut(&key)?;
        tracked.task = task;
        Some(tracked.clone())
    }

    pub fn get(&self, session_id: &str, extension: &str, task_id: &str) -> Option<TrackedTask> {
        let key = TaskKey {
            session_id: session_id.to_string(),
            extension: extension.to_string(),
            task_id: task_id.to_string(),
        };
        self.tasks
            .lock()
            .expect("task manager poisoned")
            .get(&key)
            .cloned()
    }

    pub fn list(&self, session_id: &str) -> Vec<TrackedTask> {
        let mut tasks: Vec<_> = self
            .tasks
            .lock()
            .expect("task manager poisoned")
            .values()
            .filter(|tracked| tracked.session_id == session_id)
            .cloned()
            .collect();
        tasks.sort_by(|a, b| {
            a.task
                .created_at
                .cmp(&b.task.created_at)
                .then_with(|| a.extension.cmp(&b.extension))
                .then_with(|| a.task.task_id.cmp(&b.task.task_id))
        });
        tasks
    }

    pub fn remove(&self, session_id: &str, extension: &str, task_id: &str) -> Option<TrackedTask> {
        let key = TaskKey {
            session_id: session_id.to_string(),
            extension: extension.to_string(),
            task_id: task_id.to_string(),
        };
        self.tasks
            .lock()
            .expect("task manager poisoned")
            .remove(&key)
    }

    pub fn record_notification(&self, extension: &str, task: DetailedTask) -> Vec<String> {
        let task_id = task.task.task_id.clone();
        let needs_attention = task.status() != TaskStatus::Working;
        let mut affected = Vec::new();
        {
            let mut tasks = self.tasks.lock().expect("task manager poisoned");
            for (key, tracked) in tasks.iter_mut() {
                if key.extension == extension && key.task_id == task_id {
                    tracked.task = task.task.clone();
                    affected.push(key.session_id.clone());
                }
            }
        }
        if !needs_attention || affected.is_empty() {
            return Vec::new();
        }

        let event = TaskEvent {
            extension: extension.to_string(),
            task,
        };
        let mut events = self.events.lock().expect("task manager poisoned");
        for session_id in &affected {
            events
                .entry(session_id.clone())
                .or_default()
                .push_back(event.clone());
        }
        affected
    }

    pub fn take_events(&self, session_id: &str) -> Vec<TaskEvent> {
        self.events
            .lock()
            .expect("task manager poisoned")
            .remove(session_id)
            .map(|events| events.into_iter().collect())
            .unwrap_or_default()
    }

    pub fn has_events(&self, session_id: &str) -> bool {
        self.events
            .lock()
            .expect("task manager poisoned")
            .get(session_id)
            .is_some_and(|events| !events.is_empty())
    }

    pub fn forget_session(&self, session_id: &str) {
        self.tasks
            .lock()
            .expect("task manager poisoned")
            .retain(|key, _| key.session_id != session_id);
        self.events
            .lock()
            .expect("task manager poisoned")
            .remove(session_id);
    }
}

pub fn task_call_tool_result(extension: &str, created: &CreateTaskResult) -> CallToolResult {
    let mut value = serde_json::to_value(&created.task).unwrap_or(Value::Null);
    if let Value::Object(map) = &mut value {
        map.insert(
            "extension".to_string(),
            Value::String(extension.to_string()),
        );
    }
    CallToolResult::structured(value)
}
