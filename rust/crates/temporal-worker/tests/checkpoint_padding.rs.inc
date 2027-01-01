// Included only in a disposable Actions build. JSON whitespace changes byte
// length without changing a single selected execution, cursor or counter.
{
    let mut details = details;
    let checkpoint_json = details.payloads[0].data.to_vec();
    let target: usize = env!("CHECKPOINT_BYTES").parse().unwrap();
    let mut padding = 0;
    for _ in 0..4 {
        let measured = details.encode_to_vec().len();
        if measured == target {
            break;
        }
        padding = padding + target - measured;
        let mut data = checkpoint_json.clone();
        data.resize(checkpoint_json.len() + padding, b' ');
        details.payloads[0].data = data.into();
    }
    assert_eq!(details.encode_to_vec().len(), target);
    let json = details.payloads[0].data.len();
    eprintln!("synthetic checkpoint JSON={json} serialized={target}");
    details
}
