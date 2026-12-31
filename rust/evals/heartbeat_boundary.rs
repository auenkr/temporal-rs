// Appended to the disposable Worker RPC module by the focused Actions job.
#[cfg(test)]
mod heartbeat_boundary {
    use super::*;
    use std::cell::{Cell, RefCell};
    use temporal_rpc::client::Target;

    #[tokio::test(start_paused = true)]
    async fn final_checkpoint() {
        let candidate = std::env::var("POLICY").unwrap() == "reserve";
        let target = Target::Host("127.0.0.1:7233".into());
        let frontend = Frontend::new(Connection::new(target, Default::default()).unwrap());
        let client = Client::new(frontend, &WorkerConfig::new("test", "queue", "worker"));
        for (case, available_ms) in [
            ("healthy", 0),
            ("early", 6000),
            ("after_fifth", 6078),
            ("at_reserve", 9000),
            ("too_late", 9001),
            ("offline", 20000),
            ("slow_reply", 7000),
            ("terminal", 20000),
        ] {
            let start = Instant::now();
            let sends = RefCell::new(Vec::new());
            let saved = Cell::new(2);
            let result = client
                .heartbeat(Duration::from_secs(48), 6, |_, request| {
                    let now = start.elapsed().as_millis();
                    sends.borrow_mut().push(now);
                    let saved = &saved;
                    async move {
                        if case == "terminal" {
                            return Err(Status::not_found("ended"));
                        }
                        if now < available_ms {
                            return Err(Status::unavailable("offline"));
                        }
                        if case == "slow_reply" {
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                        saved.set(request.into_inner());
                        Ok(Response::new(()))
                    }
                })
                .await;
            let times = sends.into_inner();
            let extra = candidate && available_ms > 6077 && case != "terminal";
            let count = match case {
                "healthy" | "terminal" => 1,
                _ if extra => 6,
                _ => 5,
            };
            let retained =
                available_ms <= 6077 || (extra && available_ms <= 9000 && case != "slow_reply");
            let expected = [0, 467, 1113, 2638, 6077, 9000];
            assert_eq!(times, expected[..count], "{case}");
            assert_eq!(saved.get(), if retained { 6 } else { 2 }, "{case}");
            assert_eq!(result.is_ok(), retained, "{case}");
            if let Err(error) = result {
                let code = if case == "terminal" {
                    Code::NotFound
                } else {
                    Code::DeadlineExceeded
                };
                assert_eq!(Code::from(error.status().code), code);
            }
            let elapsed = start.elapsed().as_millis();
            assert_eq!(
                elapsed,
                if retained || case == "terminal" {
                    times[count - 1]
                } else {
                    10000
                }
            );
            println!(
                "boundary candidate={candidate} case={case} sends={count} saved={} elapsed_ms={elapsed} times={times:?}",
                saved.get()
            );
        }
    }
}
