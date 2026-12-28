#[tokio::test(start_paused = true)]
async fn synthetic_fifo_second_first() {
    let setup = Setup::new(false);
    let (reader, start) = setup.fifo_reader_at_end().await;
    assert_eq!(start, 0);
    reader.on_created(setup.create_tasks_at([1, 2]).await).await;
    assert_eq!(setup.stored().tasks.len(), 2);
    sleep(StdDuration::from_secs(16)).await;
    for (id, expected) in [
        (2, (0, 0, 1, false, 2)),
        (2, (0, 0, 1, false, 2)),
        (1, (2, 2, 0, true, 0)),
        (2, (0, 2, 0, false, 0)),
    ] {
        let (passed, watermark, loaded, delete) = reader.synthetic_ack(id);
        if delete {
            eventually(|| reader.deletion_done()).await;
        }
        let rows = setup.stored().tasks.len();
        assert_eq!((passed, watermark, loaded, delete, rows), expected);
        println!(
            "FIFO id={id} passed={passed} watermark={watermark} loaded={loaded} delete={delete} rows={rows}"
        );
    }
}
