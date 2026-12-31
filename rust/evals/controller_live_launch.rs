// Appended to validation.rs only in the focused runner checkout.
pub(crate) fn register_live_launch(registry: &mut Registry) {
    registry.workflow("EvalLaunchDriver", |ctx, _| async move {
        let mut results = Vec::<String>::new();
        for id in ["a", "b"] {
            let mut opts = creation::activity_options(2);
            opts.activity_id = id.into();
            opts.task_queue = cleanup::QUEUE.into();
            opts.start_to_close = Duration::from_secs(15);
            let policy = opts.retry_policy.as_mut().unwrap();
            policy.initial_interval = Some(temporal_common::timestamp::to_proto_duration(
                Duration::from_secs(12),
            ));
            policy.maximum_interval = None;
            policy.backoff_coefficient = 2.0;
            let raw = ctx.execute_activity(opts, "EvalLaunch", []).get().await?;
            results.push(value::from_json(value::first(raw.as_ref())).map_err(invalid)?);
        }
        Ok(Some(value::single(value::json(&results))))
    });
    registry.activity("EvalLaunch", |ctx, _| async move {
        let info = &ctx.info;
        let exec = &info.workflow_execution;
        if exec.workflow_id != "eval-launch"
            || info.task_queue != cleanup::QUEUE
            || info.workflow_type != "EvalLaunchDriver"
        {
            return Err(invalid("unexpected launch scope"));
        }
        let raw = serde_json::to_vec(&[
            &info.namespace,
            &exec.workflow_id,
            &exec.run_id,
            &info.activity_id,
        ])
        .unwrap();
        let key = raw.iter().map(|b| format!("{b:02x}")).collect::<String>();
        use std::io::{BufRead, Write};
        let endpoint = std::env::var("LAUNCH_ENDPOINT")
            .map_err(invalid)?
            .parse::<std::net::SocketAddr>()
            .map_err(invalid)?;
        if !endpoint.ip().is_loopback() {
            return Err(invalid("expected loopback fake provider"));
        }
        let mut conn =
            std::net::TcpStream::connect_timeout(&endpoint, std::time::Duration::from_secs(3))
                .map_err(invalid)?;
        conn.set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .map_err(invalid)?;
        writeln!(conn, "rust {key}").map_err(invalid)?;
        let mut reply = String::new();
        std::io::BufReader::new(&conn)
            .read_line(&mut reply)
            .map_err(invalid)?;
        match (info.attempt, reply.as_str()) {
            (1, "committed\n") => {
                writeln!(conn, "received").map_err(invalid)?;
                std::future::pending().await
            }
            (1, "created\n") => Err(Error::application(
                format!("rust:{key}"),
                "LostCompletion",
                false,
            )),
            (2, "duplicate\n") => Ok(Some(value::single(value::json(&format!("rust:{key}"))))),
            _ => Err(invalid("unexpected launch effect or attempt")),
        }
    });
}

#[tokio::test]
#[ignore = "needs closed histories from live controller takeover"]
async fn replay_launch_drivers() {
    use prost::Message;
    use temporal_proto::temporal::api::{common::v1::WorkflowExecution, history::v1::History};
    let root = std::path::PathBuf::from(std::env::var_os("RESULTS").unwrap()).join("rust-go");
    let ns = std::fs::read_to_string(root.join("namespace")).unwrap();
    for name in ["launch", "launch-rust", "launch-crash"] {
        let run_id = std::fs::read_to_string(root.join(format!("{name}.run"))).unwrap();
        let history = History::decode(
            std::fs::read(root.join(format!("{name}.pb")))
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        let mut registry = Registry::new();
        register_live_launch(&mut registry);
        let execution = WorkflowExecution {
            workflow_id: "eval-launch".into(),
            run_id,
        };
        temporal_workflow::replay(Arc::new(registry), &ns, execution, history)
            .await
            .unwrap();
        println!("launch replayed {name}");
    }
}
