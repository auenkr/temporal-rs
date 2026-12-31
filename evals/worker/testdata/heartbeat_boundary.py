"""Apply once per policy to a disposable Actions checkout. Never patch a release build."""
import os
from pathlib import Path
import sys

if os.environ.get('GITHUB_ACTIONS') != 'true' or sys.argv[1:] not in (['existing'], ['reserve']):
    raise SystemExit('requires the isolated Actions boundary job')

rpc = Path('crates/temporal-workflow/src/worker/rpc.rs')
fixture = Path('crates/temporal-workflow/tests/activity_heartbeat.rs')


def edit(path, old, new):
    source = path.read_text()
    if source.count(old) != 1:
        raise ValueError(f'unexpected source in {path}: {old}')
    path.write_text(source.replace(old, new))


if sys.argv[1] == 'existing':
    # Replay observed send gaps (including scheduling overhead) and the last
    # sampled delay from PID 4738. Only the 60s heartbeat case is scripted.
    draw = 'let delay = backoff::jitter(delay.min(cap.into()), 0.2).to_std();'
    edit(rpc, draw, draw + '''
        let boundary = initial_ms == 400 && cap == Duration::from_millis(4800) && timeout == CALL_TIMEOUT;
        let delay = if boundary {
            Duration::from_millis([467, 646, 1525, 3439, 4557, 4557][attempt as usize - 1])
        } else { delay };''')
    with rpc.open('a') as out:
        out.write('\n' + Path('evals/heartbeat_boundary.rs').read_text())
    edit(fixture, 'Case::Refusal | Case::RetryFailure => 5,', '''Case::Refusal => 5,
            Case::RetryFailure => 60,''')
    edit(fixture, '.count() < 5 {', '.count() < if std::env::var("SERVICE").unwrap() == "offline" { 99 } else { 5 } {')
    edit(fixture, '''    let retries = "unavailable 2, ".repeat(5);
    assert_eq!(events, format!("stored 1, {retries}stored 2, ended failed"));''', '''    let policy = std::env::var("POLICY").unwrap();
    let service = std::env::var("SERVICE").unwrap();
    let extra = policy == "reserve";
    let retained = extra && service == "recover";
    let sends = if extra { 6 } else { 5 };
    let retries = "unavailable 2, ".repeat(sends - usize::from(retained));
    let stored = if retained { "stored 2, " } else { "" };
    assert_eq!(events, format!("stored 1, {retries}{stored}ended failed"));
    println!("loopback policy={policy} service={service} sends={sends} retained={retained}");''')
else:
    edit(rpc, 'let mut attempt = 0;', 'let mut reserved = false;\n    let mut attempt = 0;')
    cutoff = 'if Instant::now() + delay >= deadline {'
    edit(rpc, cutoff, cutoff + '''
            if boundary && !reserved && Code::from(error.status().code) == Code::Unavailable
                && deadline.saturating_duration_since(Instant::now()) >= Duration::from_millis(1200)
            {
                reserved = true;
                tokio::time::sleep_until(deadline - Duration::from_secs(1)).await;
                if Instant::now() < deadline {
                    continue;
                }
            }''')
