//! Actions-only planned replacement. No fallback when the controller is absent.
use super::{Batch, ParentClosePolicy, ServiceError, Uuid};
use std::time::Duration;

fn canonical(value: &str) -> bool {
    Uuid::parse_str(value).is_ok_and(|id| !id.is_nil() && id.to_string() == value)
}

fn valid(name: &str, gate: &str) -> bool {
    name.strip_prefix("evals-parent-").is_some_and(canonical)
        && gate
            .strip_prefix("http://127.0.0.1:")
            .and_then(|s| s.split_once('/'))
            .is_some_and(|(port, path)| {
                port.parse::<u16>()
                    .is_ok_and(|p| p != 0 && p.to_string() == port)
                    && canonical(path)
            })
}

fn route() -> Option<(String, String)> {
    let name = std::env::var("PARENT_NAMESPACE").ok()?;
    let gate = std::env::var("PARENT_GATE").ok()?;
    valid(&name, &gate).then_some((name, gate))
}

pub fn valid_eval_route() -> bool {
    route().is_some()
}

fn scoped(batch: &Batch, name: &str) -> bool {
    let Some([a, b]) = batch.executions.as_deref() else {
        return false;
    };
    batch
        .parent_execution
        .as_ref()
        .is_some_and(|p| !p.workflow_id.is_empty() && canonical(&p.run_id))
        && a.namespace_id == b.namespace_id
        && canonical(&a.namespace_id)
        && a.workflow_id != b.workflow_id
        && a.policy != b.policy
        && [a, b].into_iter().all(|c| {
            c.namespace == name
                && !c.workflow_id.is_empty()
                && canonical(&c.run_id)
                && matches!(
                    ParentClosePolicy::try_from(c.policy),
                    Ok(ParentClosePolicy::Terminate | ParentClosePolicy::RequestCancel)
                )
        })
}

pub(super) enum Decision {
    Send(String, String),
    Committed,
}

pub(super) async fn authorize(batch: &Batch, count: i64) -> Result<Decision, ServiceError> {
    let held = || ServiceError::unavailable("isolated parent dispatch withheld");
    let (name, gate) = route().ok_or_else(held)?;
    if count != 1 || !scoped(batch, &name) {
        return Err(held());
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(1))
        .build()
        .map_err(|_| held())?;
    let body = serde_json::to_vec(batch).map_err(|_| held())?;
    // Bound each check so the transfer queue can retry and service shutdown can drain.
    for _ in 0..20 {
        let reply = client
            .post(&gate)
            .header("content-type", "application/json")
            .body(body.clone())
            .send()
            .await
            .map_err(|_| held())?;
        match reply.status().as_u16() {
            204 => {
                let id = reply
                    .headers()
                    .get("X-Parent-Request-Id")
                    .and_then(|v| v.to_str().ok())
                    .filter(|id| canonical(id))
                    .ok_or_else(held)?;
                match reply
                    .headers()
                    .get("X-Parent-Attempt")
                    .and_then(|v| v.to_str().ok())
                {
                    Some("1") => {
                        eprintln!("synthetic issued parent permit lost before send");
                        return Err(held());
                    }
                    Some("2") => return Ok(Decision::Send(name, id.to_owned())),
                    _ => return Err(held()),
                }
            }
            208 => return Ok(Decision::Committed),
            403 | 409 => tokio::time::sleep(Duration::from_millis(100)).await,
            _ => return Err(held()),
        }
    }
    Err(held())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parent_close::{Detail, Parent};

    #[test]
    fn parent_route_rejects_unscoped_or_mixed_batches() {
        let id = Uuid::new_v4().to_string();
        let name = format!("evals-parent-{id}");
        let endpoint = format!("http://127.0.0.1:9999/{id}");
        assert!(valid(&name, &endpoint));
        assert!(!valid("temporal-system", &endpoint));
        assert!(!valid(&name, &endpoint.replace("127.0.0.1", "192.0.2.1")));
        assert!(!valid(&name, &format!("{endpoint}?extra")));
        let entries = [
            ParentClosePolicy::Terminate,
            ParentClosePolicy::RequestCancel,
        ]
        .into_iter()
        .map(|policy| Detail {
            namespace: name.clone(),
            namespace_id: id.clone(),
            workflow_id: Uuid::new_v4().to_string(),
            run_id: Uuid::new_v4().to_string(),
            policy: policy as i32,
        })
        .collect();
        let mut batch = Batch {
            parent_execution: Some(Parent {
                workflow_id: "parent".into(),
                run_id: id,
            }),
            executions: Some(entries),
        };
        assert!(scoped(&batch, &name));
        batch.executions.as_mut().unwrap()[1].namespace_id = Uuid::new_v4().to_string();
        assert!(!scoped(&batch, &name));
    }
}
