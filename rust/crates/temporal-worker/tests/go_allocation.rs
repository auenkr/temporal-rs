use temporal_membership::HostInfo;
use temporal_worker::per_namespace::Allocation;

#[test]
#[ignore = "worker-compat.yml generates namespace allocations with Go"]
fn compare_go_allocation() {
    let cases = std::fs::read_to_string(std::env::var("WORKER_ALLOCATION").unwrap()).unwrap();
    assert_eq!(cases.lines().count(), 5850);
    for line in cases.lines() {
        let [size, count, host, total, local]: [i64; 5] = line
            .split_whitespace()
            .map(|n| n.parse().unwrap())
            .collect::<Vec<_>>()
            .try_into()
            .unwrap();
        let hosts: Vec<_> = (1..=size.min(count))
            .map(|index| HostInfo::new(index.to_string(), Default::default()))
            .collect();
        let actual = Allocation::from_hosts(count, &host.to_string(), &hosts).unwrap();
        assert_eq!(actual, Allocation { total, local }, "{line}");
    }
}
