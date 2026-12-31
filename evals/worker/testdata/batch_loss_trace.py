import os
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
trace = '''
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
        result'''
replace(rpc, site, trace)

# Activity heartbeats now use their own cap and initial delay. Keep both
# parameters and the original retry loop, including its single jitter draw.
heartbeat = '''retry_with_policy(budget.min(CALL_TIMEOUT), 400, cap, |left| {
            self.send(request.clone(), left, &send)
        })
        .await'''
replace(rpc, heartbeat, '''let timeout = budget.min(CALL_TIMEOUT);
        eprintln!("batch-loss ms={} pid={} heartbeat_budget_ms={} initial_ms=400 cap_ms={}",
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis(),
            std::process::id(), timeout.as_millis(), cap.as_millis());
        ''' + trace.replace('repeat_within(timeout,', 'retry_with_policy(timeout, 400, cap,'))
site = 'if Instant::now() + delay >= deadline {'
replace(rpc, site, '''if initial_ms == 400 {
            eprintln!("batch-loss ms={} pid={} attempt={} delay_ms={} remaining_ms={}",
                std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis(),
                std::process::id(), attempt, delay.as_millis(), deadline.saturating_duration_since(Instant::now()).as_millis());
        }
        if Instant::now() + delay >= deadline {''')

# A failed RPC may reuse the last dial error. Observe the separate connection
# loop without adding a dial, changing a sleep, or drawing jitter twice.
link = Path('rust/crates/temporal-rpc/src/client/link.rs')
replace(link, 'match link.dialer.dial(&link.address).await {', '''
        let dial_result = link.dialer.dial(&link.address).await;
        eprintln!("batch-loss ms={} pid={} endpoint={} failures={} connected={}",
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis(),
            std::process::id(), link.address, failures, dial_result.is_ok());
        match dial_result {''')

# Only the optional Actions experiment changes the disposable retry loop.
if os.environ.get('STAGGER_LOSS') == 'true':
    replace(rpc, 'let mut attempt = 0;', '''let mut reserved = false;
    let mut attempt = 0;''')
    replace(rpc, site, site + '''
            if !reserved && initial_ms == 400 && cap == Duration::from_millis(4800)
                && timeout == CALL_TIMEOUT && Code::from(error.status().code) == Code::Unavailable
                && deadline.saturating_duration_since(Instant::now()) >= Duration::from_millis(1200)
            {
                let margin = std::env::var("BATCH_RESERVE_MS").unwrap().parse::<u64>().unwrap();
                assert!(matches!(margin, 500 | 700 | 900 | 1050));
                reserved = true;
                tokio::time::sleep_until(deadline - Duration::from_millis(margin)).await;
                if Instant::now() < deadline {
                    eprintln!("batch-loss ms={} pid={} reserve_ms={} left_ms={}",
                        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis(),
                        std::process::id(), margin, deadline.saturating_duration_since(Instant::now()).as_millis());
                    continue;
                }
            }''')
