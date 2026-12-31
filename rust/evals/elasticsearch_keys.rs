#[path = "../crates/temporal-persistence-visibility/src/elasticsearch/keys.rs"]
mod elasticsearch;

fn main() {
    let mut count = 0;
    for line in std::io::stdin().lines() {
        let line = line.unwrap();
        let mut fields = line.split('\t');
        let kind = fields.next().unwrap();
        let first = fields.next().unwrap();
        let second = fields.next().unwrap();
        let expected = fields.next().unwrap();
        let actual = if kind == "doc" {
            elasticsearch::document_id(first, second)
        } else {
            assert_eq!(kind, "task");
            elasticsearch::visibility_task_key(first.parse().unwrap(), second.parse().unwrap())
        };
        assert_eq!(actual, expected, "case {count}");
        count += 1;
    }
    assert_eq!(count, 517 * 4 * 3 + 16);
}
