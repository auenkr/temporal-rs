#[tokio::test(start_paused = true)]
async fn synthetic_fifo_restart_gap() {
    let check = |setup: &Setup, phase: &str, lease: i64, watermark: i64, rows: usize| {
        let stored = setup.stored();
        assert_eq!(stored.range_id, lease);
        assert_eq!(stored.info.ack_level, watermark);
        assert_eq!(stored.info.subqueues[0].ack_level, watermark);
        assert_eq!(stored.tasks.len(), rows);
        println!("FIFO phase={phase} lease={lease} watermark={watermark} rows={rows}");
    };
    let first = Setup::new(false);
    first.set(&keys::MATCHING_TASK_DELETE_INTERVAL, Duration::HOUR);
    first.start().await;
    first.spool(2).await;
    first.wait_for_tasks(2).await;
    let original = first.host.tasks();
    assert_eq!(original[0].fair_level().id, 1);
    assert_eq!(original[1].fair_level().id, 2);
    finish(&original[1], Ok(()));
    first.stop().await;
    check(&first, "stopped-after-2", 1, 0, 2);

    let next = first.next_owner();
    next.start().await;
    next.wait_for_tasks(2).await;
    let reader = next.started_fifo_reader();
    eventually(|| reader.levels().0 == 100_000).await;
    let replay = next.host.tasks();
    assert_eq!(replay[0].fair_level().id, 1);
    assert_eq!(replay[1].fair_level().id, 2);
    assert_eq!(reader.levels().1, 0);
    check(&next, "reloaded-1-2", 2, 0, 2);
    finish(&replay[0], Ok(()));
    next.db().sync_state().await.unwrap();
    check(&next, "after-1", 2, 1, 2);
    finish(&replay[1], Ok(()));
    eventually(|| next.stored().tasks.is_empty()).await;
    next.stop().await;
    check(&next, "stopped-after-replay-2", 2, 100_000, 0);
}
