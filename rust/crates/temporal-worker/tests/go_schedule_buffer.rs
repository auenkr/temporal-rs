use temporal_proto::temporal::{
    api::{
        common::v1::WorkflowExecution,
        enums::v1::ScheduleOverlapPolicy as Policy,
        schedule::v1::{ScheduleActionResult, ScheduleInfo},
    },
    server::api::schedule::v1::BufferedStart,
};
use temporal_worker::scheduler::{determine_version_transition, process_buffer, record_action};

fn ids<'a>(starts: impl IntoIterator<Item = &'a BufferedStart>) -> String {
    let mut ids = String::from("-");
    for start in starts {
        ids.push_str(&start.request_id);
    }
    ids
}

#[test]
#[ignore = "worker-compat.yml generates buffer decisions with Go"]
fn compare_go_schedule_buffer() {
    let cases = std::fs::read_to_string(std::env::var("WORKER_BUFFER").unwrap()).unwrap();
    assert_eq!(cases.lines().count(), 39_214);
    for line in cases.lines() {
        let mut fields = line.splitn(4, ' ');
        let current = fields.next().unwrap().parse::<i32>().unwrap();
        let input = fields.next().unwrap().strip_prefix('-').unwrap();
        let running = fields.next().unwrap().parse().unwrap();
        let buffer = input
            .bytes()
            .enumerate()
            .map(|(i, p)| BufferedStart {
                request_id: (i + 1).to_string(),
                overlap_policy: i32::from(p - b'0'),
                ..Default::default()
            })
            .collect();
        let action = process_buffer(buffer, running, Policy::try_from(current).unwrap());
        let count = |policy| {
            action
                .overlap_skipped_by_policy
                .get(&policy)
                .copied()
                .unwrap_or_default()
        };
        let actual = format!(
            "{} {} {} {} {} {} {} {}",
            ids(&action.overlapping_starts),
            ids(&action.non_overlapping_start),
            ids(&action.new_buffer),
            action.need_cancel,
            action.need_terminate,
            action.overlap_skipped(),
            count(Policy::Skip),
            count(Policy::BufferOne),
        );
        assert_eq!(actual, fields.next().unwrap(), "{line}");
    }
    compare_decisions();
}

fn compare_decisions() {
    let path = std::env::var("WORKER_BUFFER").unwrap() + ".decisions";
    let cases = std::fs::read_to_string(path).unwrap();
    let mut lines = cases.lines();
    for line in lines.by_ref().take(17_340) {
        let [base, recorded, ceiling, version_override, version, raw]: [i64; 6] = line
            .split_whitespace()
            .map(|n| n.parse().unwrap())
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        assert_eq!(
            determine_version_transition(base, recorded, ceiling, version_override),
            (version, raw),
            "{line}"
        );
    }
    assert_eq!(lines.clone().count(), 24);
    for line in lines {
        let mut fields = line.splitn(3, ' ');
        let version = fields.next().unwrap().parse().unwrap();
        let limit = fields.next().unwrap().parse().unwrap();
        let mut info = ScheduleInfo::default();
        for i in 1..=5 {
            let result = ScheduleActionResult {
                start_workflow_result: (i != 3).then(|| WorkflowExecution {
                    workflow_id: i.to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            };
            record_action(&mut info, result, i % 2 == 0, version, limit);
        }
        let mut recent = String::from("-");
        for result in info.recent_actions {
            recent.push('.');
            if let Some(execution) = result.start_workflow_result {
                recent.push_str(&execution.workflow_id);
            }
        }
        let mut running = String::from("-");
        for execution in info.running_workflows {
            running.push_str(&execution.workflow_id);
        }
        let actual = format!("{} {recent} {running}", info.action_count);
        assert_eq!(actual, fields.next().unwrap(), "{line}");
    }
}
