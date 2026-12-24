//! Links that callers attach to executions (`common/links`).
//!
//! [`Validator::validate`] checks a request on its own. [`Validator::validate_additions`] checks what an
//! execution would hold in total, and runs where that is known.
//!
//! Links in callbacks count towards the limit of the request, but not towards that of the execution:
//! they are part of the size of the callback. Links from Nexus handlers and workers never fail a
//! response, because the operation has already happened. [`Validator::sanitize`] drops invalid ones.

use std::sync::Arc;

use prost::Message;
use temporal_common::error::ServiceError;
use temporal_dynamicconfig::{Collection, Namespace, Property, keys};
use temporal_proto::temporal::api::{
    common::v1::{
        Callback, Link,
        link::{Variant, workflow_event::Reference},
    },
    enums::v1::ExecutionType,
};

use crate::len;

/// The links of an execution.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Usage {
    pub count: i64,
    /// In bytes.
    pub total_size: i64,
}

impl Usage {
    pub fn of(links: &[Link]) -> Self {
        Self {
            count: len(links.len()),
            total_size: links.iter().map(|link| len(link.encoded_len())).sum(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Validator {
    pub max_links_per_request: Property<i64, Namespace>,
    pub link_max_size: Property<i64, Namespace>,
    pub max_links_per_execution: Property<i64, Namespace>,
    pub total_links_max_size: Property<i64, Namespace>,
}

impl Validator {
    pub fn new(config: &Arc<Collection>) -> Self {
        Self {
            max_links_per_request: keys::FRONTEND_MAX_LINKS_PER_REQUEST.get(config),
            link_max_size: keys::FRONTEND_LINK_MAX_SIZE.get(config),
            max_links_per_execution: keys::MAX_LINKS_PER_COMPONENT.get(config),
            total_links_max_size: keys::TOTAL_LINKS_MAX_SIZE_PER_COMPONENT.get(config),
        }
    }

    /// Checks the links of a request, including those in its callbacks.
    pub fn validate(
        &self,
        namespace: &str,
        links: &[Link],
        callbacks: &[Callback],
    ) -> Result<(), ServiceError> {
        let all = || links.iter().chain(callbacks.iter().flat_map(|c| &c.links));
        let count = len(all().count());
        let max = self.max_links_per_request.value(namespace);
        if count > max {
            return Err(ServiceError::invalid_argument(format!(
                "cannot attach more than {max} links per request, got {count}"
            )));
        }
        let max_size = self.link_max_size.value(namespace);
        all()
            .try_for_each(|link| check(link, max_size))
            .map_err(ServiceError::invalid_argument)
    }

    /// Checks the totals an execution reaches with new links that were attached to it directly. Both
    /// starting an execution and attaching to one must do this.
    pub fn validate_additions(
        &self,
        namespace: &str,
        new: &[Link],
        existing: Usage,
    ) -> Result<(), ServiceError> {
        // An execution above a limit that was lowered since must still accept requests without links.
        if new.is_empty() {
            return Ok(());
        }
        let added = Usage::of(new);
        let max = self.max_links_per_execution.value(namespace);
        if existing.count + added.count > max {
            return Err(ServiceError::failed_precondition(format!(
                "cannot attach more than {max} links to an execution ({} links already attached)",
                existing.count
            )));
        }
        let max = self.total_links_max_size.value(namespace);
        if existing.total_size + added.total_size > max {
            return Err(ServiceError::failed_precondition(format!(
                "cannot attach more than {max} bytes of links to an execution \
                 ({} bytes already attached, {} more requested)",
                existing.total_size, added.total_size
            )));
        }
        Ok(())
    }

    /// Removes the links that [`Self::validate`] would reject, and those above the limit of a request.
    /// Returns a description of what was removed, if anything, for the log.
    pub fn sanitize(&self, namespace: &str, links: &mut Vec<Link>) -> Option<String> {
        let max = self.max_links_per_request.value(namespace);
        let max_size = self.link_max_size.value(namespace);
        let total = links.len();
        let mut errors = Vec::new();
        let mut kept = Vec::new();
        for (i, link) in std::mem::take(links).into_iter().enumerate() {
            if len(kept.len()) >= max {
                let dropped = total - i;
                errors.push(format!("dropped {dropped} links beyond the limit of {max}"));
                break;
            }
            match check(&link, max_size) {
                Ok(()) => kept.push(link),
                Err(e) => errors.push(e),
            }
        }
        *links = kept;
        (!errors.is_empty()).then(|| errors.join("\n"))
    }
}

fn check(link: &Link, max_size: i64) -> Result<(), String> {
    let size = len(link.encoded_len());
    if size > max_size {
        return Err(format!(
            "link exceeds allowed size of {max_size}, got {size}"
        ));
    }
    check_fields(link).map_err(str::to_owned)
}

/// The message of the first condition that holds.
fn first<const N: usize>(problems: [(bool, &'static str); N]) -> Result<(), &'static str> {
    match problems.into_iter().find(|(found, _)| *found) {
        Some((_, message)) => Err(message),
        None => Ok(()),
    }
}

fn check_fields(link: &Link) -> Result<(), &'static str> {
    match &link.variant {
        Some(Variant::WorkflowEvent(event)) => {
            first([
                (
                    event.namespace.is_empty(),
                    "workflow event link must not have an empty namespace field",
                ),
                (
                    event.workflow_id.is_empty(),
                    "workflow event link must not have an empty workflow ID field",
                ),
                (
                    event.run_id.is_empty(),
                    "workflow event link must not have an empty run ID field",
                ),
            ])?;
            match &event.reference {
                Some(Reference::EventRef(event)) => first([(
                    event.event_type == 0 && event.event_id != 0,
                    "workflow event link ref cannot have an unspecified event type and a non-zero event ID",
                )]),
                Some(Reference::RequestIdRef(request)) => first([
                    (
                        request.request_id.is_empty(),
                        "workflow event request ID ref must not have an empty request ID",
                    ),
                    (
                        request.event_type == 0,
                        "workflow event request ID ref must not have an unspecified event type",
                    ),
                ]),
                None => Ok(()),
            }
        }
        Some(Variant::BatchJob(job)) => first([(
            job.job_id.is_empty(),
            "batch job link must not have an empty job ID",
        )]),
        Some(Variant::Callback(callback)) => {
            first([(
                callback.namespace.is_empty(),
                "callback link must have a namespace",
            )])?;
            let Some(execution) = &callback.execution else {
                return Err("callback link must have an execution");
            };
            first([
                (
                    execution.r#type == 0,
                    "callback link execution must have a type",
                ),
                (
                    ExecutionType::try_from(execution.r#type).is_err(),
                    "callback link execution type is unknown",
                ),
                (
                    execution.business_id.is_empty(),
                    "callback link execution must have a business ID",
                ),
                (
                    execution.run_id.is_empty(),
                    "callback link execution must have a run ID",
                ),
                (
                    callback.request_id.is_empty(),
                    "callback link must have a request ID",
                ),
            ])
        }
        Some(Variant::NexusOperation(operation)) => first([
            (
                operation.namespace.is_empty(),
                "nexus operation link must not have an empty namespace field",
            ),
            (
                operation.operation_id.is_empty(),
                "nexus operation link must not have an empty operation ID field",
            ),
            (
                operation.run_id.is_empty(),
                "nexus operation link must not have an empty run ID field",
            ),
        ]),
        Some(Variant::Activity(activity)) => first([
            (
                activity.namespace.is_empty(),
                "activity link must not have an empty namespace field",
            ),
            (
                activity.activity_id.is_empty(),
                "activity link must not have an empty activity ID field",
            ),
            (
                activity.run_id.is_empty(),
                "activity link must not have an empty run ID field",
            ),
        ]),
        Some(Variant::Workflow(workflow)) => first([
            (
                workflow.namespace.is_empty(),
                "workflow link must not have an empty namespace field",
            ),
            (
                workflow.workflow_id.is_empty(),
                "workflow link must not have an empty workflow ID field",
            ),
            (
                workflow.run_id.is_empty(),
                "workflow link must not have an empty run ID field",
            ),
        ]),
        None => Err("unsupported link variant"),
    }
}

#[cfg(test)]
mod tests {
    use temporal_common::error::ErrorKind;
    use temporal_dynamicconfig::{Constraints, Value};
    use temporal_proto::temporal::api::{
        common::v1::{Execution, link},
        enums::v1::EventType,
    };

    use super::*;
    use crate::testing::{batch_job, config};

    fn validator(max_per_request: i64, max_size: i64, max_per_execution: i64) -> Validator {
        Validator {
            max_links_per_request: Property::fixed(max_per_request),
            link_max_size: Property::fixed(max_size),
            max_links_per_execution: Property::fixed(max_per_execution),
            total_links_max_size: Property::fixed(1 << 20),
        }
    }

    fn event(reference: Reference) -> Link {
        Variant::WorkflowEvent(link::WorkflowEvent {
            namespace: "ns".into(),
            workflow_id: "wf".into(),
            run_id: "run".into(),
            reference: Some(reference),
        })
        .into_link()
    }

    trait IntoLink {
        fn into_link(self) -> Link;
    }

    impl IntoLink for Variant {
        fn into_link(self) -> Link {
            Link {
                variant: Some(self),
            }
        }
    }

    fn valid() -> Vec<Link> {
        let (namespace, run_id) = ("ns".to_owned(), "run".to_owned());
        vec![
            event(Reference::EventRef(link::workflow_event::EventReference {
                event_id: 1,
                event_type: EventType::WorkflowExecutionStarted.into(),
            })),
            event(Reference::RequestIdRef(
                link::workflow_event::RequestIdReference {
                    request_id: "request-id".into(),
                    event_type: EventType::WorkflowExecutionSignaled.into(),
                },
            )),
            batch_job("job"),
            Variant::Callback(link::Callback {
                namespace: namespace.clone(),
                execution: Some(Execution {
                    r#type: ExecutionType::NexusOperation.into(),
                    business_id: "op".into(),
                    run_id: run_id.clone(),
                }),
                component_path: vec!["Update".into(), "wf-update-id".into()],
                request_id: "req".into(),
            })
            .into_link(),
            Variant::NexusOperation(link::NexusOperation {
                namespace: namespace.clone(),
                operation_id: "op".into(),
                run_id: run_id.clone(),
            })
            .into_link(),
            Variant::Activity(link::Activity {
                namespace: namespace.clone(),
                activity_id: "act".into(),
                run_id: run_id.clone(),
            })
            .into_link(),
            Variant::Workflow(link::Workflow {
                namespace,
                workflow_id: "wid".into(),
                run_id,
                ..Default::default()
            })
            .into_link(),
        ]
    }

    #[test]
    fn accepts_valid_links() {
        let links = valid();
        validator(7, 1024, 0).validate("ns", &links, &[]).unwrap();
        let error = validator(6, 1024, 0).validate("ns", &links, &[]);
        let error = error.unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::InvalidArgument);
        let expected = "cannot attach more than 6 links per request, got 7";
        assert_eq!(error.message(), expected);
        let error = validator(7, 1, 0).validate("ns", &links[2..3], &[]);
        let expected = "link exceeds allowed size of 1, got 7";
        assert_eq!(error.unwrap_err().message(), expected);
    }

    #[test]
    fn requires_the_fields_of_each_variant() {
        type Change = fn(&mut Variant);
        macro_rules! change {
            ($variant:ident, $link:ident => $change:expr) => {
                |variant: &mut Variant| {
                    if let Variant::$variant($link) = variant {
                        $change;
                    }
                }
            };
        }
        let cases: [(usize, Change, &str); 24] = [
            (
                0,
                change!(WorkflowEvent, l => l.namespace.clear()),
                "workflow event link must not have an empty namespace field",
            ),
            (
                0,
                change!(WorkflowEvent, l => l.workflow_id.clear()),
                "workflow event link must not have an empty workflow ID field",
            ),
            (
                0,
                change!(WorkflowEvent, l => l.run_id.clear()),
                "workflow event link must not have an empty run ID field",
            ),
            (
                0,
                change!(WorkflowEvent, l => if let Some(Reference::EventRef(e)) = &mut l.reference {
                    e.event_type = 0;
                    e.event_id = 42;
                }),
                "workflow event link ref cannot have an unspecified event type and a non-zero event ID",
            ),
            (
                1,
                change!(WorkflowEvent, l => if let Some(Reference::RequestIdRef(r)) = &mut l.reference {
                    r.request_id.clear();
                }),
                "workflow event request ID ref must not have an empty request ID",
            ),
            (
                1,
                change!(WorkflowEvent, l => if let Some(Reference::RequestIdRef(r)) = &mut l.reference {
                    r.event_type = 0;
                }),
                "workflow event request ID ref must not have an unspecified event type",
            ),
            (
                2,
                change!(BatchJob, l => l.job_id.clear()),
                "batch job link must not have an empty job ID",
            ),
            (
                3,
                change!(Callback, l => l.namespace.clear()),
                "callback link must have a namespace",
            ),
            (
                3,
                change!(Callback, l => l.execution = None),
                "callback link must have an execution",
            ),
            (
                3,
                change!(Callback, l => l.execution.as_mut().unwrap().r#type = 0),
                "callback link execution must have a type",
            ),
            (
                3,
                change!(Callback, l => l.execution.as_mut().unwrap().r#type = 99),
                "callback link execution type is unknown",
            ),
            (
                3,
                change!(Callback, l => l.execution.as_mut().unwrap().business_id.clear()),
                "callback link execution must have a business ID",
            ),
            (
                3,
                change!(Callback, l => l.execution.as_mut().unwrap().run_id.clear()),
                "callback link execution must have a run ID",
            ),
            (
                3,
                change!(Callback, l => l.request_id.clear()),
                "callback link must have a request ID",
            ),
            (
                4,
                change!(NexusOperation, l => l.namespace.clear()),
                "nexus operation link must not have an empty namespace field",
            ),
            (
                4,
                change!(NexusOperation, l => l.operation_id.clear()),
                "nexus operation link must not have an empty operation ID field",
            ),
            (
                4,
                change!(NexusOperation, l => l.run_id.clear()),
                "nexus operation link must not have an empty run ID field",
            ),
            (
                5,
                change!(Activity, l => l.namespace.clear()),
                "activity link must not have an empty namespace field",
            ),
            (
                5,
                change!(Activity, l => l.activity_id.clear()),
                "activity link must not have an empty activity ID field",
            ),
            (
                5,
                change!(Activity, l => l.run_id.clear()),
                "activity link must not have an empty run ID field",
            ),
            (
                6,
                change!(Workflow, l => l.namespace.clear()),
                "workflow link must not have an empty namespace field",
            ),
            (
                6,
                change!(Workflow, l => l.workflow_id.clear()),
                "workflow link must not have an empty workflow ID field",
            ),
            (
                6,
                change!(Workflow, l => l.run_id.clear()),
                "workflow link must not have an empty run ID field",
            ),
            // An earlier problem comes first.
            (
                6,
                change!(Workflow, l => { l.run_id.clear(); l.namespace.clear() }),
                "workflow link must not have an empty namespace field",
            ),
        ];
        let validator = validator(3, 1024, 0);
        for (i, change, message) in cases {
            let mut link = valid().swap_remove(i);
            change(link.variant.as_mut().unwrap());
            let error = validator.validate("ns", &[link], &[]).unwrap_err();
            assert_eq!(error.message(), message);
        }
        let error = validator.validate("ns", &[Link::default()], &[]);
        assert_eq!(error.unwrap_err().message(), "unsupported link variant");
    }

    #[test]
    fn checks_the_links_of_callbacks() {
        let links = [batch_job("request-job")];
        let callbacks = |id| {
            [Callback {
                links: vec![batch_job(id)],
                ..Default::default()
            }]
        };
        let check = |max, max_size, links: &[Link], id| {
            let result = validator(max, max_size, 0).validate("ns", links, &callbacks(id));
            result.map_err(|e| e.message().to_owned())
        };
        assert_eq!(check(2, 1024, &links, "callback-job"), Ok(()));
        for (result, message) in [
            (
                check(1, 1024, &links, "callback-job"),
                "cannot attach more than 1 links per request, got 2",
            ),
            (
                check(2, 1024, &[], ""),
                "batch job link must not have an empty job ID",
            ),
            (
                check(2, 1, &[], "callback-job"),
                "link exceeds allowed size of 1, got 16",
            ),
        ] {
            assert_eq!(result, Err(message.into()));
        }
    }

    #[test]
    fn limits_the_links_of_an_execution() {
        let links = [batch_job("b"), batch_job("c"), batch_job("d")];
        let one = Usage::of(&[batch_job("a")]);
        let mut validator = validator(10, 1024, 3);
        validator
            .validate_additions("ns", &links[..2], one)
            .unwrap();
        let error = validator.validate_additions("ns", &links, one).unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::FailedPrecondition);
        let expected = "cannot attach more than 3 links to an execution (1 links already attached)";
        assert_eq!(error.message(), expected);

        validator.total_links_max_size = Property::fixed(2 * one.total_size);
        validator
            .validate_additions("ns", &links[..1], one)
            .unwrap();
        validator.total_links_max_size = Property::fixed(2 * one.total_size - 1);
        let error = validator.validate_additions("ns", &links[..1], one);
        let error = error.unwrap_err();
        assert_eq!(*error.kind(), ErrorKind::FailedPrecondition);
        assert_eq!(
            error.message(),
            "cannot attach more than 9 bytes of links to an execution \
             (5 bytes already attached, 5 more requested)"
        );
    }

    #[test]
    fn adding_nothing_always_passes() {
        let existing = Usage {
            count: 5,
            total_size: 0,
        };
        validator(10, 1024, 1)
            .validate_additions("ns", &[], existing)
            .unwrap();
    }

    #[test]
    fn sums_sizes() {
        let (a, b) = (batch_job("a"), batch_job("bb"));
        let total_size = len(a.encoded_len() + b.encoded_len());
        let expected = Usage {
            count: 2,
            total_size,
        };
        assert_eq!(Usage::of(&[a, b]), expected);
    }

    #[test]
    fn limits_depend_on_the_namespace() {
        let strict = || Constraints {
            namespace: "strict".into(),
            ..Default::default()
        };
        let validator = Validator::new(&config([
            (
                "frontend.maxlinksperrequest",
                vec![
                    (strict(), Value::from(1)),
                    (Default::default(), Value::from(5)),
                ],
            ),
            (
                "chasm.maxlinkspercomponent",
                vec![
                    (strict(), Value::from(1)),
                    (Default::default(), Value::from(5)),
                ],
            ),
        ]));
        let links = [batch_job("a"), batch_job("b")];
        let two = Usage::of(&links);
        validator.validate("loose", &links, &[]).unwrap();
        validator.validate("strict", &links, &[]).unwrap_err();
        validator.validate_additions("loose", &links, two).unwrap();
        validator
            .validate_additions("strict", &links, two)
            .unwrap_err();
    }

    #[test]
    fn drops_invalid_links() {
        let [a, b, c, d, bad] = ["a", "b", "c", "d", ""].map(batch_job);
        let long = batch_job("a-much-longer-job-id");
        let empty = Link::default();
        for (max, max_size, links, kept, dropped) in [
            (2, 1024, vec![], vec![], None),
            (2, 1024, vec![&a, &b], vec![&a, &b], None),
            (
                10,
                1024,
                vec![&a, &bad, &c, &empty],
                vec![&a, &c],
                Some("batch job link must not have an empty job ID\nunsupported link variant"),
            ),
            (
                10,
                5,
                vec![&long, &a],
                vec![&a],
                Some("link exceeds allowed size of 5, got 24"),
            ),
            (
                2,
                1024,
                vec![&a, &b, &c, &d],
                vec![&a, &b],
                Some("dropped 2 links beyond the limit of 2"),
            ),
            (
                2,
                1024,
                vec![&empty, &a, &b],
                vec![&a, &b],
                Some("unsupported link variant"),
            ),
        ] {
            let mut links: Vec<Link> = links.into_iter().cloned().collect();
            let kept: Vec<Link> = kept.into_iter().cloned().collect();
            let actual = validator(max, max_size, 0).sanitize("ns", &mut links);
            assert_eq!(actual.as_deref(), dropped);
            assert_eq!(links, kept);
        }
    }
}
