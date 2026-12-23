//! `Failure` messages that the server makes, and limits on the size of those it stores.

use temporal_proto::temporal::api::{
    common::v1::Payloads,
    enums::v1::TimeoutType,
    failure::v1::{
        ApplicationFailureInfo, Failure, ResetWorkflowFailureInfo, ServerFailureInfo,
        TimeoutFailureInfo, failure::FailureInfo,
    },
};

const MAX_DEPTH: usize = 20;

fn new(message: impl Into<String>, info: FailureInfo) -> Failure {
    Failure {
        message: message.into(),
        failure_info: Some(info),
        ..Default::default()
    }
}

pub fn server(message: impl Into<String>, non_retryable: bool) -> Failure {
    let info = ServerFailureInfo { non_retryable };
    new(message, FailureInfo::ServerFailureInfo(info))
}

pub fn reset_workflow(message: impl Into<String>, last_heartbeat: Option<Payloads>) -> Failure {
    let info = ResetWorkflowFailureInfo {
        last_heartbeat_details: last_heartbeat,
    };
    new(message, FailureInfo::ResetWorkflowFailureInfo(info))
}

pub fn timeout(message: impl Into<String>, timeout_type: TimeoutType) -> Failure {
    let info = TimeoutFailureInfo {
        timeout_type: timeout_type.into(),
        ..Default::default()
    };
    Failure {
        source: "Server".into(),
        ..new(message, FailureInfo::TimeoutFailureInfo(info))
    }
}

/// Copies the most important fields, shortened so that the result has at most about `max_size`
/// encoded bytes. The info is only kept for application and server failures.
pub fn truncate(failure: &Failure, max_size: usize) -> Failure {
    truncate_with_depth(failure, max_size, MAX_DEPTH)
}

/// Like [`truncate`], with at most `max_depth` causes.
pub fn truncate_with_depth(failure: &Failure, max_size: usize, max_depth: usize) -> Failure {
    let mut left = max_size;
    // Earlier fields get bytes first.
    let shorten = |s: &str, left: &mut usize| {
        let s = &s[..s.floor_char_boundary(*left)];
        if !s.is_empty() {
            *left = left.saturating_sub(s.len() + 4);
        }
        s.to_owned()
    };

    let failure_info = match &failure.failure_info {
        Some(FailureInfo::ApplicationFailureInfo(info)) => {
            let kept = ApplicationFailureInfo {
                non_retryable: info.non_retryable,
                r#type: shorten(&info.r#type, &mut left),
                ..Default::default()
            };
            left = left.saturating_sub(8);
            Some(FailureInfo::ApplicationFailureInfo(kept))
        }
        Some(FailureInfo::ServerFailureInfo(info)) => {
            left = left.saturating_sub(4);
            Some(FailureInfo::ServerFailureInfo(*info))
        }
        _ => None,
    };
    let source = shorten(&failure.source, &mut left);
    let message = shorten(&failure.message, &mut left);
    let stack_trace = shorten(&failure.stack_trace, &mut left);
    let cause = failure
        .cause
        .as_deref()
        .filter(|_| left > 4 && max_depth > 0);
    Failure {
        failure_info,
        source,
        message,
        stack_trace,
        cause: cause.map(|cause| Box::new(truncate_with_depth(cause, left - 4, max_depth - 1))),
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    fn exceeds(failure: &Failure, max_size: usize) -> bool {
        failure.encoded_len() > max_size
    }

    #[test]
    fn truncates_less_important_fields_first() {
        let mut failure = Failure {
            source: "GoSDK".into(),
            ..server("very long message", true)
        };
        let short = truncate(&failure, 18);
        assert!(!exceeds(&short, 18));
        assert_eq!((&*short.source, &*short.message), ("GoSDK", "very "));
        assert_eq!(short.failure_info, failure.failure_info);

        failure.stack_trace = "some stack trace".into();
        let max_size = failure.message.len() + failure.source.len() + 19;
        let short = truncate(&failure, max_size);
        assert!(!exceeds(&short, max_size));
        assert_eq!(short.message, failure.message);
        assert_eq!(short.stack_trace, "some st");
        assert_eq!(truncate(&failure, 1000), failure);
    }

    #[test]
    fn keeps_characters_whole() {
        let failure = Failure {
            source: "test".into(),
            ..server("\u{2299} very \u{229a} long \u{25cd} message", true)
        };
        assert_eq!(truncate(&failure, 24).message, "\u{2299} very \u{229a}");
        assert_eq!(truncate(&failure, 23).message, "\u{2299} very ");
    }

    #[test]
    fn limits_causes() {
        let failure = (1..=5).rev().fold(None, |cause, level| {
            Some(Box::new(Failure {
                message: format!("level {level}"),
                cause,
                ..Default::default()
            }))
        });
        let failure = *failure.unwrap();
        let messages = |failure: &Failure| {
            std::iter::successors(Some(failure), |failure| failure.cause.as_deref())
                .map(|failure| failure.message.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(messages(&truncate_with_depth(&failure, 1000, 3)).len(), 4);
        let short = truncate_with_depth(&failure, 33, 100);
        assert!(!exceeds(&short, 33));
        assert_eq!(messages(&short), ["level 1", "level 2", "lev"]);
        let short = truncate_with_depth(&failure, 30, 100);
        assert!(!exceeds(&short, 30));
        assert_eq!(messages(&short), ["level 1", "level 2"]);
    }
}
