use std::sync::Arc;

use temporal_dynamicconfig::{
    Collection, ConstrainedValue, Constraints, StaticClient, Value, Values,
};
use temporal_proto::temporal::api::common::v1::{Callback, Link, Payload, callback, link};

pub fn config<const N: usize>(settings: [(&str, Vec<(Constraints, Value)>); N]) -> Arc<Collection> {
    let values = settings.map(|(key, values)| {
        let values: Vec<_> = values
            .into_iter()
            .map(|(constraints, value)| ConstrainedValue::new(constraints, value))
            .collect();
        (key.to_owned(), Arc::new(Values::from(values)))
    });
    Collection::new(Arc::new(StaticClient::new(values.into())))
}

pub fn batch_job(id: &str) -> Link {
    Link {
        variant: Some(link::Variant::BatchJob(link::BatchJob {
            job_id: id.into(),
        })),
    }
}

pub fn nexus(url: &str, header: &[(&str, &str)]) -> Callback {
    let header = header.iter().map(|(k, v)| ((*k).into(), (*v).into()));
    Callback {
        variant: Some(callback::Variant::Nexus(callback::Nexus {
            url: url.into(),
            header: header.collect(),
        })),
        ..Default::default()
    }
}

pub fn nexus_callback() -> Callback {
    nexus(
        "https://nexus.ex.xxxxx.cluster.tmprl.cloud:7243/Namespaces/ex.xxxxx/nexus/callback",
        &[
            ("Nexus-Operation-State", "succeeded"),
            ("Content-Type", "application/json"),
        ],
    )
}

pub fn nexus_handler() -> callback::NexusHandler {
    callback::NexusHandler {
        task_queue_name: "wc-queue".into(),
        service: "CompletionService".into(),
        operation: "DeliverAsWebhook".into(),
        source_context: Some(Payload {
            data: b"data".as_slice().into(),
            ..Default::default()
        }),
    }
}

pub fn nexus_handler_callback() -> Callback {
    Callback {
        variant: Some(callback::Variant::NexusHandler(nexus_handler())),
        ..Default::default()
    }
}
