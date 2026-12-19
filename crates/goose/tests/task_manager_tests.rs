use goose::agents::TaskManager;
use rmcp::model::{DetailedTask, Task, TaskPayload, TaskStatus};

fn task(task_id: &str, status: TaskStatus) -> Task {
    Task::new(
        task_id,
        status,
        "2026-12-17T00:00:00Z",
        "2026-12-17T00:00:00Z",
    )
}

#[test]
fn register_and_get_task() {
    let manager = TaskManager::new();
    let registered = manager.register(
        "session-1",
        "extension-a",
        Some("call-1"),
        task("task-1", TaskStatus::Working),
    );

    let fetched = manager
        .get("session-1", "extension-a", "task-1")
        .expect("task should be tracked");
    assert_eq!(fetched.task, registered.task);
    assert_eq!(fetched.tool_request_id.as_deref(), Some("call-1"));
    assert_eq!(fetched.extension, "extension-a");
}

#[test]
fn task_ids_are_scoped_by_session_and_extension() {
    let manager = TaskManager::new();
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );
    manager.register(
        "session-1",
        "extension-b",
        None,
        task("task-1", TaskStatus::Working),
    );
    manager.register(
        "session-2",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );

    assert_eq!(manager.list("session-1").len(), 2);
    assert_eq!(manager.list("session-2").len(), 1);
    assert_eq!(
        manager
            .get("session-1", "extension-a", "task-1")
            .unwrap()
            .extension,
        "extension-a"
    );
    assert_eq!(
        manager
            .get("session-1", "extension-b", "task-1")
            .unwrap()
            .extension,
        "extension-b"
    );
}

#[test]
fn update_task_status() {
    let manager = TaskManager::new();
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );

    let updated = manager
        .update(
            "session-1",
            "extension-a",
            task("task-1", TaskStatus::InputRequired).with_status_message("needs input"),
        )
        .expect("task should be tracked");
    assert_eq!(updated.task.status, TaskStatus::InputRequired);
    assert_eq!(updated.task.status_message.as_deref(), Some("needs input"));
    assert!(manager
        .update(
            "session-1",
            "extension-a",
            task("missing", TaskStatus::Completed)
        )
        .is_none());
}

#[test]
fn remove_and_forget_session() {
    let manager = TaskManager::new();
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-2", TaskStatus::Working),
    );
    manager.register(
        "session-2",
        "extension-a",
        None,
        task("task-3", TaskStatus::Working),
    );

    let removed = manager
        .remove("session-1", "extension-a", "task-1")
        .expect("task should exist");
    assert_eq!(removed.task.task_id, "task-1");
    assert_eq!(manager.list("session-1").len(), 1);

    manager.forget_session("session-1");
    assert!(manager.list("session-1").is_empty());
    assert_eq!(manager.list("session-2").len(), 1);
}

#[test]
fn working_notification_updates_state_without_queueing_event() {
    let manager = TaskManager::new();
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );

    let notified = DetailedTask::new(
        task("task-1", TaskStatus::Working).with_status_message("still working"),
        TaskPayload::Working,
    );
    let affected = manager.record_notification("extension-a", notified);

    assert!(affected.is_empty());
    assert!(!manager.has_events("session-1"));
    assert_eq!(
        manager
            .get("session-1", "extension-a", "task-1")
            .unwrap()
            .task
            .status_message
            .as_deref(),
        Some("still working")
    );
}

#[test]
fn terminal_notification_updates_all_matching_sessions_and_queues_events() {
    let manager = TaskManager::new();
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );
    manager.register(
        "session-2",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );
    manager.register(
        "session-1",
        "extension-b",
        None,
        task("task-1", TaskStatus::Working),
    );
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-2", TaskStatus::Working),
    );

    let notified = DetailedTask::new(
        task("task-1", TaskStatus::Completed),
        TaskPayload::Completed {
            result: Default::default(),
        },
    );
    let mut affected = manager.record_notification("extension-a", notified);
    affected.sort();

    assert_eq!(
        affected,
        vec!["session-1".to_string(), "session-2".to_string()]
    );
    assert_eq!(
        manager
            .get("session-1", "extension-a", "task-1")
            .unwrap()
            .task
            .status,
        TaskStatus::Completed
    );
    assert_eq!(
        manager
            .get("session-1", "extension-b", "task-1")
            .unwrap()
            .task
            .status,
        TaskStatus::Working
    );
    assert_eq!(
        manager
            .get("session-1", "extension-a", "task-2")
            .unwrap()
            .task
            .status,
        TaskStatus::Working
    );
    assert!(manager.has_events("session-1"));
    assert!(manager.has_events("session-2"));

    let events = manager.take_events("session-1");
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].extension, "extension-a");
    assert_eq!(events[0].task.task.task_id, "task-1");
    assert!(!manager.has_events("session-1"));
    assert!(manager.take_events("session-1").is_empty());
}

#[test]
fn input_required_notification_queues_event_and_unknown_task_is_ignored() {
    let manager = TaskManager::new();
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );

    let unknown = DetailedTask::new(
        task("missing", TaskStatus::Cancelled),
        TaskPayload::Cancelled,
    );
    assert!(manager
        .record_notification("extension-a", unknown)
        .is_empty());
    assert!(!manager.has_events("session-1"));

    let notified = DetailedTask::new(
        task("task-1", TaskStatus::InputRequired),
        TaskPayload::InputRequired {
            input_requests: Default::default(),
        },
    );
    let affected = manager.record_notification("extension-a", notified);
    assert_eq!(affected, vec!["session-1".to_string()]);
    assert!(manager.has_events("session-1"));
    assert_eq!(
        manager.take_events("session-1")[0].task.task.status,
        TaskStatus::InputRequired
    );
}

#[test]
fn forget_session_clears_queued_events() {
    let manager = TaskManager::new();
    manager.register(
        "session-1",
        "extension-a",
        None,
        task("task-1", TaskStatus::Working),
    );
    let notified = DetailedTask::new(
        task("task-1", TaskStatus::Failed),
        TaskPayload::Failed {
            error: Default::default(),
        },
    );
    manager.record_notification("extension-a", notified);
    assert!(manager.has_events("session-1"));

    manager.forget_session("session-1");
    assert!(!manager.has_events("session-1"));
    assert!(manager.take_events("session-1").is_empty());
}
