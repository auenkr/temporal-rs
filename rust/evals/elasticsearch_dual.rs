// Included in dual::tests in the isolated Actions checkout.
#[tokio::test]
async fn joined_write_errors() {
    for primary_first in [true, false] {
        for primary_permanent in [false, true] {
            for secondary_permanent in [false, true] {
                let m = managers("dual", false, false);
                let failure = |store: &str, permanent: bool| {
                    if permanent {
                        PersistenceError::InvalidArgument(format!("{store} invalid"))
                    } else {
                        PersistenceError::Unavailable(format!("{store} unavailable"))
                    }
                };
                let sql = failure("sql", primary_permanent);
                let es = failure("es", secondary_permanent);
                m.primary.fail_with(sql.clone());
                m.secondary.fail_with(es.clone());
                let ready = tokio::sync::Notify::new();
                let request = DeleteWorkflowExecutionRequest::default();
                let err = m
                    .dual
                    .write(Write::Deletion(&request), |store| {
                        let first = (store.read_store_name("ns") == "primary") == primary_first;
                        let ready = &ready;
                        let request = &request;
                        Box::pin(async move {
                            if !first {
                                ready.notified().await;
                            }
                            let result = store.delete_workflow_execution(request).await;
                            if first {
                                ready.notify_one();
                            }
                            result
                        })
                    })
                    .await
                    .unwrap_err();
                assert_eq!(
                    err,
                    PersistenceError::Joined {
                        primary: Box::new(sql),
                        secondary: Box::new(es),
                    }
                );
                assert_eq!((m.primary.calls(), m.secondary.calls()), (1, 1));
                println!("dual-case {primary_first} {:?}", err.to_string());
            }
        }
    }
}

/// One manager sees every change of the setting. Values that the converter rejects mean `off`.
#[tokio::test]
async fn live_writing_mode() {
    use temporal_dynamicconfig::{Collection, MemoryClient, keys};
    let client = MemoryClient::new();
    let mode = keys::SECONDARY_VISIBILITY_WRITING_MODE.get(&Collection::new(client.clone()));
    let m = managers("off", false, false);
    let dual = DualManager::new(
        m.dual.primary().clone(),
        m.dual.secondary().clone(),
        Property::fixed(false),
        mode,
        Property::fixed(false),
    );
    let request = DeleteWorkflowExecutionRequest::default();
    println!();
    for mode in ["unset", "dual", "on", "bogus", "dual", "off", "on"] {
        let _setting = (mode != "unset")
            .then(|| client.override_value("system.secondaryVisibilityWritingMode", mode));
        let before = (m.primary.calls(), m.secondary.calls());
        dual.delete_workflow_execution(&request).await.unwrap();
        println!(
            "mode-case {mode} primary={} secondary={}",
            m.primary.calls() - before.0,
            m.secondary.calls() - before.1
        );
    }
}

/// Holds the read of the secondary store until it is cancelled or `hold` is over.
#[derive(Clone)]
struct Probe {
    hold: std::time::Duration,
    ended: tokio::sync::mpsc::UnboundedSender<&'static str>,
}

struct Shadow(Probe, &'static str);

impl Drop for Shadow {
    fn drop(&mut self) {
        let _ = self.0.ended.send(self.1);
    }
}

fn probe<'a>(manager: &'a dyn VisibilityManager, probe: &'a Probe) -> Call<'a, ()> {
    Box::pin(async move {
        if manager.read_store_name("ns") == "secondary" {
            let mut shadow = Shadow(probe.clone(), "canceled");
            tokio::time::sleep(probe.hold).await;
            shadow.1 = "completed";
        }
        Ok(())
    })
}

#[tokio::test]
async fn shadow_deadlines() {
    use std::time::Duration;
    use tokio::time::{Instant, timeout};
    println!();
    for (name, limit, hold, close) in [
        ("expires", Some(600), 5000, false),
        ("outlives-request", Some(5000), 600, false),
        ("unbounded", None, 1200, false),
        ("closed", None, 5000, true),
        ("closed-before-deadline", Some(5000), 5000, true),
    ] {
        let m = managers("off", false, true);
        let (ended, mut events) = tokio::sync::mpsc::unbounded_channel();
        let request = Probe {
            hold: Duration::from_millis(hold),
            ended,
        };
        let start = Instant::now();
        let deadline = limit.map(|limit| start + Duration::from_millis(limit));
        // The request ends here, long before its deadline.
        scope::with_deadline(deadline, || m.dual.read("ns", &request, probe))
            .await
            .unwrap();
        let main = start.elapsed() < Duration::from_millis(300);
        let early = timeout(Duration::from_millis(300), events.recv())
            .await
            .is_ok();
        if close {
            m.dual.close().await;
        }
        let end = timeout(Duration::from_secs(4), events.recv())
            .await
            .unwrap()
            .unwrap();
        // In units of 600 ms, to leave room for a slow runner.
        let units = start.elapsed().as_millis() / 600;
        println!("shadow-case {name} main={main} early={early} end={end} units={units}");
    }
}
