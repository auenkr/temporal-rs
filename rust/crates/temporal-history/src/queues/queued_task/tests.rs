use super::*;

#[test]
fn expected_waits_do_not_count_towards_alerts() {
    assert_eq!(alertable_cause(&TaskError::Retry), None);
    assert_eq!(alertable_cause(&TaskError::DependencyNotCompleted), None);
    let failure = TaskError::Terminal("broken task".into());
    assert_eq!(alertable_cause(&failure), Some(failure.go_type_name()));
}
