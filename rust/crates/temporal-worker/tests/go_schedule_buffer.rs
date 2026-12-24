use temporal_proto::temporal::{
    api::enums::v1::ScheduleOverlapPolicy as Policy, server::api::schedule::v1::BufferedStart,
};
use temporal_worker::scheduler::process_buffer;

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
}
