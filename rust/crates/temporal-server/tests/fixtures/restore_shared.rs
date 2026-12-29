// Appended to queue_registration only on the shared restore runner.
fn verify_restore_placement(queues: &[(&str, Registry)]) {
    use crate::restore_namespace::{COMPLETE, REFRESH, WORKFLOW};
    assert_eq!(
        queues.iter().filter(|(name, _)| *name == DEFAULT).count(),
        1
    );
    for (name, registry) in queues {
        let default = *name == DEFAULT;
        assert_eq!(registry.workflow_names().any(|n| n == WORKFLOW), default);
        assert!(!registry.activity_names().any(|n| n == WORKFLOW));
        for activity in [REFRESH, COMPLETE] {
            assert_eq!(registry.activity_names().any(|n| n == activity), default);
            assert!(!registry.workflow_names().any(|n| n == activity));
        }
    }
}
