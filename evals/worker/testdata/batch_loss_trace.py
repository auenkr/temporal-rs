from pathlib import Path


worker = Path('rust/crates/temporal-workflow/src/worker')
activity = worker / 'activity.rs'
rpc = worker / 'rpc.rs'


def replace(path, needle, replacement):
    source = path.read_text()
    if source.count(needle) != 1:
        raise RuntimeError(f'Expected one {needle!r} in {path}')
    path.write_text(source.replace(needle, replacement))


replace(activity, 'if let Some(details) = unsent', '''
        eprintln!("batch-loss ms={} pid={} activity={} attempt={} unsent={} failed={} ended_by_server={}",
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis(),
            std::process::id(), task.activity_id, task.attempt, unsent.is_some(), result.is_err(), ended_by_server);
        if let Some(details) = unsent''')

site = 'repeat_within(timeout, |left| self.send(request.clone(), left, &send)).await'
replace(rpc, site, '''
        let kind = std::any::type_name::<Q>().rsplit("::").next().unwrap_or("");
        if !matches!(kind, "RecordActivityTaskHeartbeatRequest" | "RespondActivityTaskFailedRequest") {
            return repeat_within(timeout, |left| self.send(request.clone(), left, &send)).await;
        }
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let trace = |phase: &str, left: Duration, error: Option<&ServiceError>| {
            eprintln!("batch-loss ms={} pid={} rpc={} id={} phase={} left_ms={} error={:?}",
                std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis(),
                std::process::id(), kind, id, phase, left.as_millis(),
                error.map(|e| (e.status().code, e.message())));
        };
        let deadline = Instant::now() + timeout;
        let result = repeat_within(timeout, |left| {
            trace("send", left, None);
            let call = self.send(request.clone(), left, &send);
            async move {
                let answer = call.await;
                trace("answer", deadline.saturating_duration_since(Instant::now()), answer.as_ref().err());
                answer
            }
        }).await;
        trace("final", deadline.saturating_duration_since(Instant::now()), result.as_ref().err());
        result''')
