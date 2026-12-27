// Inserted immediately before the Matching call in disposable Actions builds.
eprintln!(
    "M5_DISPATCH {} {} {} {} {} {}",
    if matches!(&task.kind, TaskKind::Activity { .. }) { "transfer" } else { "retry" },
    request.execution.as_ref().unwrap().run_id,
    request.scheduled_event_id,
    request.clock.as_ref().unwrap().clock,
    request.stamp,
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
);
