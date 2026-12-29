use super::*;
use crate::link::to_links;

#[derive(Deserialize)]
struct RecordedResponse {
    status: u16,
    status_text: String,
    headers: Vec<(String, String)>,
    body: String,
    body_error: String,
}

#[derive(Deserialize)]
struct RecordedRequest {
    url: String,
    headers: Vec<(String, String)>,
    body: String,
}

#[derive(Deserialize)]
struct RecordedOutcome {
    kind: String,
    token: String,
    result: String,
    links: Option<Vec<String>>,
    failure: String,
    timeout: i32,
    destination_down: String,
    error: bool,
}

/// One call by Go. Times are in milliseconds and binary data in hexadecimal.
#[derive(Deserialize)]
struct Recorded {
    name: String,
    cancel: bool,
    no_endpoint: bool,
    base_url: String,
    service: String,
    operation: String,
    header: Option<BTreeMap<String, String>>,
    input: String,
    link: String,
    request_timeout: i64,
    schedule_to_close: i64,
    schedule_to_start: i64,
    start_to_close: i64,
    old_format: bool,
    transport_error: String,
    response: RecordedResponse,
    request: Option<RecordedRequest>,
    outcome: RecordedOutcome,
}

fn unhex(text: &str) -> Bytes {
    let byte = |i| u8::from_str_radix(&text[i..i + 2], 16).unwrap();
    (0..text.len()).step_by(2).map(byte).collect()
}

fn decode<T: Message + Default>(text: &str) -> T {
    T::decode(unhex(text)).unwrap()
}

fn headers(entries: &[(String, String)]) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (name, value) in entries {
        let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
        headers.append(name, HeaderValue::from_str(value).unwrap());
    }
    headers
}

impl Recorded {
    fn build(&self) -> Result<HttpRequest, CallError> {
        if self.no_endpoint {
            return Err(CallError::endpoint_not_registered());
        }
        let left = |ms| (ms > 0).then(|| Duration::from_millis(ms));
        let request_timeout = Duration::from_millis(self.request_timeout);
        let minimum = Duration::from_millis(1500);
        let schedule_to_close = left(self.schedule_to_close);
        let start_to_close = left(self.start_to_close);
        let mut header = self.header.clone().unwrap_or_default();
        let service = Service::new(&self.base_url, &self.service).unwrap();
        if !self.old_format {
            add_failure_support(&mut header);
        }
        if self.cancel {
            let timeout =
                cancel_timeout(request_timeout, minimum, start_to_close, schedule_to_close)?;
            return service.cancel(&self.operation, "op-token", &header, timeout);
        }
        let schedule_to_start = left(self.schedule_to_start);
        let timeout = start_timeout(
            request_timeout,
            minimum,
            schedule_to_start,
            schedule_to_close,
        )?;
        add_operation_timeout(&mut header, start_to_close, schedule_to_close);
        // How the token is made has its own test.
        let recorded = self.request.as_ref().unwrap().headers.iter();
        let mut tokens =
            recorded.filter(|(name, _)| name == "nexus-callback-temporal-callback-token");
        let input = (!self.input.is_empty()).then(|| decode(&self.input));
        service.start(&StartRequest {
            operation: &self.operation,
            input: input.as_ref(),
            request_id: "request-id",
            callback_url: "http://localhost/ns name/callback?a=b",
            callback_token: &tokens.next().unwrap().1,
            link: Some(&decode(&self.link)),
            header: &header,
            timeout,
        })
    }

    fn check_request(&self, request: &HttpRequest) {
        let expected = self.request.as_ref().unwrap();
        assert_eq!(request.url.to_string(), expected.url);
        let mut expected_headers = expected.headers.clone();
        // The transport of Go does this when it writes the header.
        for (_, value) in &mut expected_headers {
            *value = value.trim().to_owned();
        }
        let sorted = |headers: &HeaderMap| {
            let entries = headers.iter();
            let mut entries: Vec<_> = entries
                .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()))
                .collect();
            entries.sort();
            entries
        };
        assert_eq!(
            sorted(&request.headers),
            sorted(&headers(&expected_headers))
        );
        assert_eq!(request.body, unhex(&expected.body));
    }

    fn send(&self) -> Result<Option<StartResponse>, CallError> {
        let request = self.build()?;
        self.check_request(&request);
        match self.transport_error.as_str() {
            "" => {}
            "timeout" => return Err(CallError::timed_out(&request.url)),
            error => return Err(CallError::of_request(&request.url, error)),
        }
        let body = if self.response.body_error.is_empty() {
            Ok(unhex(&self.response.body))
        } else {
            Err(CallError::Other(self.response.body_error.clone()))
        };
        let response = HttpResponse {
            url: &request.url,
            status: self.response.status,
            status_text: &self.response.status_text,
            headers: &headers(&self.response.headers),
            body,
        };
        if self.cancel {
            read_cancel(response).map(|()| None)
        } else {
            read_start(response, 10, 100).map(Some)
        }
    }

    fn check(&self) {
        let expected = &self.outcome;
        let failed = |kind: &str, failure: Failure| {
            assert_eq!(kind, expected.kind);
            assert_eq!(failure, decode(&expected.failure));
        };
        let check_links = |links: &[NexusLink]| {
            let expected = expected.links.iter().flatten();
            let expected: Vec<_> = expected.map(|link| decode(link)).collect();
            assert_eq!(to_links(links), expected);
        };
        let result = self.send();
        if self.request.is_none() {
            assert!(result.is_err(), "Go sent no request");
        }
        let error = match result {
            Ok(None) => {
                assert_eq!(expected.kind, "accepted");
                return;
            }
            Ok(Some(StartResponse::Started {
                operation_token,
                links,
            })) => {
                assert_eq!(expected.kind, "started");
                assert_eq!(operation_token, expected.token);
                check_links(&links);
                return;
            }
            Ok(Some(StartResponse::Succeeded { result, links })) => {
                assert_eq!(expected.kind, "succeeded");
                assert_eq!(result, decode(&expected.result));
                check_links(&links);
                return;
            }
            Err(error) => error,
        };
        if expected.error {
            let is_error = if self.cancel {
                error.cancel_failure().is_err()
            } else {
                error.start_failure().is_err()
            };
            assert!(is_error, "{error}");
            return;
        }
        let down = if error.is_destination_down() {
            error.to_string()
        } else {
            String::new()
        };
        assert_eq!(down, expected.destination_down);
        assert_eq!(
            error.caller_rps_limit(),
            (self.name == "rate limit").then_some("slow down")
        );
        if self.cancel {
            let (failure, is_retryable) = error.cancel_failure().unwrap();
            failed(if is_retryable { "retry" } else { "rejected" }, failure);
            return;
        }
        match error.start_failure().unwrap() {
            StartFailure::Unsuccessful {
                is_canceled: true,
                mut cause,
            } => {
                // History does this.
                if !matches!(
                    cause.failure_info,
                    Some(FailureInfo::CanceledFailureInfo(_))
                ) {
                    cause.failure_info = Some(FailureInfo::CanceledFailureInfo(Default::default()));
                }
                failed("canceled", cause);
            }
            StartFailure::Unsuccessful { cause, .. } | StartFailure::Rejected(cause) => {
                failed("failed", cause);
            }
            StartFailure::Retry(cause) => failed("retry", cause),
            StartFailure::TimedOut(timeout) => {
                assert_eq!(expected.kind, "timed out");
                assert_eq!(timeout as i32, expected.timeout);
            }
        }
    }
}

/// Repeats the calls of evals/nexus/calls_test.go.txt.
#[test]
#[ignore = "needs a recording of the Go executors"]
fn calls_handlers_like_go() {
    let recording = std::fs::read_to_string(std::env::var("NEXUS_CALLS").unwrap()).unwrap();
    let calls = recording.lines();
    let calls: Vec<Recorded> = calls.map(|l| serde_json::from_str(l).unwrap()).collect();
    assert!(calls.len() > 150, "{} calls", calls.len());
    let mut failed = Vec::new();
    for call in &calls {
        let check = std::panic::AssertUnwindSafe(|| call.check());
        if std::panic::catch_unwind(check).is_err() {
            failed.push(format!("{} (cancel: {})", call.name, call.cancel));
        }
    }
    assert!(failed.is_empty(), "different from Go: {failed:#?}");
}

#[test]
fn rejects_what_http_cannot_send() {
    let service = Service::new("http://user:secret@h", "s").unwrap();
    let send = |name: &str, value: &str| {
        let header = BTreeMap::from([(name.to_owned(), value.to_owned())]);
        let request = service.cancel("o", "token", &header, Duration::from_secs(1));
        request
            .map(|request| request.headers)
            .map_err(|error| error.to_string())
    };
    let prefix = r#"Post "http://user:***@h/s/o/cancel": net/http: invalid header field"#;
    assert_eq!(
        send("a b", "c").unwrap_err(),
        format!(r#"{prefix} name "a b""#)
    );
    assert_eq!(
        send("x-other", "a\nb").unwrap_err(),
        format!(r#"{prefix} value for "X-Other""#)
    );
    assert!(
        !send("Content-Length", "7")
            .unwrap()
            .contains_key("content-length")
    );
}

#[test]
fn needs_an_http_url() {
    let error = |url| Service::new(url, "s").err().unwrap();
    assert_eq!(error(""), "empty BaseURL");
    assert_eq!(error("ftp://h"), "invalid URL scheme: ftp");
}

#[test]
fn completion_retry_override_requires_a_recognized_status() {
    let mut headers = HeaderMap::new();
    headers.insert("nexus-request-retryable", HeaderValue::from_static("false"));
    let retry = |status, text| completion_failure(status, text, &headers, Bytes::new()).1;
    assert!(!retry(503, "503 Service Unavailable"));
    assert!(retry(418, "418 I'm a teapot"));
}

#[test]
#[ignore = "needs the Go completion client recording"]
fn completion_failures_like_go() {
    #[derive(Deserialize)]
    struct Completion {
        name: String,
        response: RecordedResponse,
        retryable: bool,
    }

    let path = std::env::var("NEXUS_CALLS").unwrap() + ".completions";
    let recording = std::fs::read_to_string(path).unwrap();
    assert!(recording.lines().count() >= 13);
    for line in recording.lines() {
        let call: Completion = serde_json::from_str(line).unwrap();
        let response = call.response;
        let (_, retryable) = completion_failure(
            response.status,
            &response.status_text,
            &headers(&response.headers),
            unhex(&response.body),
        );
        assert_eq!(retryable, call.retryable, "{}", call.name);
    }
}
