//! Settings whose conversion Go writes by hand.

use regex::Regex;
use temporal_common::go::template::Template;
use temporal_common::go::{Duration, Time, Value, regexp, strconv};
use temporal_proto::temporal::server::api::enums::v1::TaskType;

use crate::convert::{self, FromValue};
use crate::keys::{HttpClientTraceConfig, SimplePartitionScalerSettings};
use crate::structure::{self, Dump, Structure};

pub fn simple_partition_scaler(value: &Value) -> Result<SimplePartitionScalerSettings, String> {
    let settings: SimplePartitionScalerSettings = convert::structure(value, Default::default())?;
    let s = &settings;
    if s.fixed < 0 || s.min < 0 || s.max < 0 {
        return Err("negative value for {Fixed,Min,Max}".into());
    }
    if s.fixed_as_multiple_of_legacy < 0.0
        || s.min_as_multiple_of_legacy < 0.0
        || s.max_as_multiple_of_legacy < 0.0
    {
        return Err("negative value for {Fixed,Min,Max}AsMultipleOfLegacy".into());
    }
    for threshold in s.ups.iter().chain(&s.downs) {
        if threshold.window < Duration::from_millis(100) {
            return Err("threshold window too small".into());
        }
        if threshold.target_rate < 1 {
            return Err("target rate too small".into());
        }
    }
    Ok(settings)
}

pub fn default_http_client_trace() -> HttpClientTraceConfig {
    HttpClientTraceConfig {
        min_attempt: 2,
        max_attempt: 2,
        ..Default::default()
    }
}

/// Tracing of Nexus HTTP requests. An invalid value counts as the default with all hooks.
pub fn http_client_trace(value: &Value) -> Result<HttpClientTraceConfig, String> {
    const HOOKS: [&str; 10] = [
        "GetConn",
        "GotConn",
        "ConnectStart",
        "ConnectDone",
        "DNSStart",
        "DNSDone",
        "TLSHandshakeStart",
        "TLSHandshakeDone",
        "WroteRequest",
        "GotFirstResponseByte",
    ];
    let default = default_http_client_trace;
    let mut config = convert::structure(value, default()).unwrap_or_else(|_| default());
    if config.hooks.is_empty() {
        config.hooks = HOOKS.map(str::to_owned).into();
    }
    Ok(config)
}

#[allow(clippy::expect_used, reason = "the expression is constant")]
pub(crate) fn default_nexus_request_headers_blacklist() -> Regex {
    // As in Go, the anchors bind only to the first and last alternative.
    convert::wildcards(&[
        "accept-encoding",
        "x-forwarded-for",
        "xdc-redirection",
        "xdc-redirection-api",
        "temporal-nexus-failure-support",
        "temporal-internal-nexus-cloud-caller-namespace-id",
        "temporal-internal-nexus-cloud-caller-type",
        "temporal-internal-nexus-cloud-caller-principal",
    ])
    .expect("valid expression")
}

/// What the replication rate limiter applies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicationRateLimiterScope {
    All,
    OpenForceReplication,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoryReplicationRateLimiterSettings {
    pub enabled: bool,
    /// Unset only in the default, which is disabled.
    pub scope: Option<ReplicationRateLimiterScope>,
}

crate::structures! {
    pub struct RawReplicationRateLimiter {
        pub enabled: bool = "Enabled",
        pub scope: String = "Scope",
    }

    pub struct AllowedAddress {
        pub pattern: String = "Pattern",
        pub allow_insecure: bool = "AllowInsecure",
    }
}

/// A boolean, or a map with `Enabled` and `Scope`.
pub fn history_replication_rate_limiter(
    value: &Value,
) -> Result<HistoryReplicationRateLimiterSettings, String> {
    use ReplicationRateLimiterScope::{All, OpenForceReplication};
    if let Ok(enabled) = bool::from_value(value) {
        return Ok(HistoryReplicationRateLimiterSettings {
            enabled,
            scope: Some(All),
        });
    }
    let raw: RawReplicationRateLimiter = convert::structure(value, Default::default())?;
    let scope = match raw.scope.as_str() {
        "all" => All,
        "openForceReplication" => OpenForceReplication,
        other => {
            let other = strconv::quote(other);
            return Err(format!(
                "unknown history replication rate limiter scope: {other}"
            ));
        }
    };
    Ok(HistoryReplicationRateLimiterSettings {
        enabled: raw.enabled,
        scope: Some(scope),
    })
}

impl Dump for HistoryReplicationRateLimiterSettings {
    fn dump(&self) -> Value {
        let scope = match self.scope {
            None => "",
            Some(ReplicationRateLimiterScope::All) => "all",
            Some(ReplicationRateLimiterScope::OpenForceReplication) => "openForceReplication",
        };
        map([("Enabled", self.enabled.into()), ("Scope", scope.into())])
    }
}

fn map<const N: usize>(entries: [(&str, Value); N]) -> Value {
    Value::Map(entries.map(|(k, v)| (k.to_owned(), v)).into())
}

/// Addresses that callbacks may use.
#[derive(Clone, Debug, Default)]
pub struct AddressMatchRules(pub Vec<AddressMatchRule>);

#[derive(Clone, Debug)]
pub struct AddressMatchRule {
    /// Matches the host and port.
    pub regex: Regex,
    pub allow_insecure: bool,
}

/// Entries without a pattern are skipped.
pub fn allowed_addresses(value: &Value) -> Result<AddressMatchRules, String> {
    let entries: Vec<AllowedAddress> = convert::structure(value, Vec::new())?;
    let rules = entries
        .iter()
        .filter(|e| !e.pattern.is_empty())
        .filter_map(|e| {
            let regex = Regex::new(&format!("^{}$", convert::wildcard(&e.pattern))).ok()?;
            Some(AddressMatchRule {
                regex,
                allow_insecure: e.allow_insecure,
            })
        });
    Ok(AddressMatchRules(rules.collect()))
}

impl Dump for AddressMatchRules {
    fn dump(&self) -> Value {
        let rules = self.0.iter().map(|r| {
            map([
                ("Regexp", r.regex.dump()),
                ("AllowInsecure", r.allow_insecure.into()),
            ])
        });
        map([("Rules", Value::List(rules.collect()))])
    }
}

/// Variant of a completion callback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CallbackKind {
    Nexus,
    NexusHandler,
}

impl CallbackKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Nexus => "nexus",
            Self::NexusHandler => "nexusHandler",
        }
    }
}

impl Dump for CallbackKind {
    fn dump(&self) -> Value {
        self.name().into()
    }
}

pub fn callback_kinds(value: &Value) -> Result<Vec<CallbackKind>, String> {
    let names: Vec<String> = convert::structure(value, Vec::new())?;
    let mut kinds = Vec::new();
    let mut unknown = Vec::new();
    for name in names {
        match [CallbackKind::Nexus, CallbackKind::NexusHandler]
            .into_iter()
            .find(|k| k.name() == name)
        {
            Some(kind) if kinds.contains(&kind) => {}
            Some(kind) => kinds.push(kind),
            None => unknown.push(name),
        }
    }
    if unknown.is_empty() {
        Ok(kinds)
    } else {
        Err(format!(
            "[{}] does not match a known callback kind [nexus, nexusHandler]",
            unknown.join(" ")
        ))
    }
}

/// Template of callback URLs with the fields `NamespaceName` and `NamespaceID`. The string
/// `unset` means none.
pub fn callback_url_template(value: &Value) -> Result<Option<Template>, String> {
    let Value::String(text) = value else {
        return Err(format!(
            "invalid config type: {} for nexusoperation.callback.endpoint.template, expected string",
            value.go_type()
        ));
    };
    if text == "unset" {
        return Ok(None);
    }
    Template::parse("NexusCallbackURL", text)
        .map(Some)
        .map_err(|e| e.to_string())
}

impl Dump for Template {
    fn dump(&self) -> Value {
        self.text().into()
    }
}

/// Failpoints are test instrumentation of the Go server. Rules must not be ignored silently, so
/// only an unset value is valid.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FailpointRules;

pub fn failpoint_rules(value: &Value) -> Result<FailpointRules, String> {
    match value {
        Value::Null => Ok(FailpointRules),
        _ => Err("failpoints are not supported by the Rust server".into()),
    }
}

impl Dump for FailpointRules {
    fn dump(&self) -> Value {
        Value::Null
    }
}

/// Sends tasks whose processing error matches to the dead letter queue.
#[derive(Clone, Debug)]
pub struct TaskDlqErrorRule {
    pub error_pattern: String,
    /// Any if empty.
    pub namespaces: Vec<String>,
    /// Any if empty.
    pub task_types: Vec<TaskType>,
    /// Zero means no minimum.
    pub min_attempts: i64,
    pub min_delay: Duration,
    pub expiry_time: Option<Time>,
    /// The compiled pattern, or why it is invalid.
    pub regex: Result<Regex, String>,
}

/// Fails only if the value cannot be decoded, which includes unknown fields. Rules can still be
/// invalid; see [`validate_task_dlq_error_rules`].
pub fn task_dlq_error_rules(value: &Value) -> Result<Vec<TaskDlqErrorRule>, String> {
    match value {
        Value::Null => Ok(Vec::new()),
        Value::List(rules) => {
            let mut errors = Vec::new();
            let rules = rules
                .iter()
                .enumerate()
                .map(|(i, rule)| dlq_error_rule(rule, &format!("[{i}]"), &mut errors))
                .collect();
            if errors.is_empty() {
                Ok(rules)
            } else {
                Err(errors.join("\n"))
            }
        }
        _ => Err("'': source data must be an array or slice".into()),
    }
}

fn dlq_error_rule(value: &Value, path: &str, errors: &mut Vec<String>) -> TaskDlqErrorRule {
    const FIELDS: [&str; 6] = [
        "ErrorPattern",
        "Namespaces",
        "TaskTypes",
        "MinAttempts",
        "MinDelay",
        "ExpiryTime",
    ];
    let mut error_pattern = String::new();
    let mut namespaces: Vec<String> = Vec::new();
    let mut task_types = Vec::new();
    let mut min_attempts = 0;
    let mut min_delay = Duration::ZERO;
    let mut expiry_time = None;
    if structure::expect_map(value, path, errors) {
        let mut used = Vec::new();
        let mut field = |name: &str| {
            let (key, value) = structure::lookup(value, name)?;
            used.push(key);
            (!matches!(value, Value::Null)).then_some(value)
        };
        let fields = FIELDS.map(&mut field);
        if let Value::Map(map) = value {
            let unused: Vec<&str> = map
                .keys()
                .map(String::as_str)
                .filter(|k| !used.contains(k))
                .collect();
            if !unused.is_empty() {
                errors.push(format!("'{path}' has invalid keys: {}", unused.join(", ")));
            }
        }
        let [pattern, names, types, attempts, delay, expiry] = fields;
        if let Some(value) = pattern {
            error_pattern.decode(value, &format!("{path}.ErrorPattern"), errors);
        }
        if let Some(value) = names {
            namespaces.decode(value, &format!("{path}.Namespaces"), errors);
        }
        let mut convert = |name: &str, result: Result<(), String>| {
            if let Err(error) = result {
                errors.push(format!("error decoding '{path}.{name}': {error}"));
            }
        };
        if let Some(value) = types {
            convert("TaskTypes", task_type_list(value).map(|t| task_types = t));
        }
        if let Some(value) = attempts {
            convert("MinAttempts", whole_number(value).map(|n| min_attempts = n));
        }
        if let Some(value) = delay {
            convert("MinDelay", checked_duration(value).map(|d| min_delay = d));
        }
        if let Some(value) = expiry {
            // A numeric zero is no expiry, and so is Go's zero time.
            let result = match f64::from_value(value) {
                Ok(0.0) => Ok(None),
                _ => {
                    structure::time(value).map(|t| Some(t).filter(|t| *t != structure::zero_time()))
                }
            };
            convert("ExpiryTime", result.map(|t| expiry_time = t));
        }
    }
    let regex = if error_pattern.trim().is_empty() {
        Err("ErrorPattern is required".into())
    } else {
        regexp::compile(&error_pattern).map_err(|e| format!("invalid ErrorPattern: {e}"))
    };
    TaskDlqErrorRule {
        error_pattern,
        namespaces,
        task_types,
        min_attempts,
        min_delay,
        expiry_time,
        regex,
    }
}

fn task_type_list(value: &Value) -> Result<Vec<TaskType>, String> {
    let Value::List(names) = value else {
        return Err("source data must be an array or slice".into());
    };
    let parse = |(i, name): (usize, &Value)| {
        let name = name
            .as_str()
            .ok_or_else(|| format!("entry {i} must be a TaskType name"))?;
        TaskType::from_str_name(&name.to_uppercase())
            .ok_or_else(|| format!("name {} not found in enum TaskType", strconv::quote(name)))
    };
    names.iter().enumerate().map(parse).collect()
}

/// Does not truncate or wrap.
fn whole_number(value: &Value) -> Result<i64, String> {
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    let number = match value {
        Value::Int(i) => Some(*i),
        Value::Uint(u) => i64::try_from(*u).ok(),
        Value::Float(f) if f.fract() == 0.0 && (-LIMIT..LIMIT).contains(f) => Some(*f as i64),
        Value::Float(_) => None,
        _ => {
            return Err(format!(
                "expected type 'int', got unconvertible type '{}'",
                value.go_type()
            ));
        }
    };
    number.ok_or_else(|| format!("expected a whole number in the range of int, got {value}"))
}

/// Does not wrap.
fn checked_duration(value: &Value) -> Result<Duration, String> {
    let seconds = match value {
        Value::Float(f) => f.to_string(),
        Value::Int(i) => i.to_string(),
        Value::Uint(u) => u.to_string(),
        _ => return Duration::from_value(value),
    };
    Duration::parse(&format!("{seconds}s")).map_err(|e| e.to_string())
}

/// Reports the first rule that cannot be used.
pub fn validate_task_dlq_error_rules(rules: &[TaskDlqErrorRule]) -> Result<(), String> {
    for (i, rule) in rules.iter().enumerate() {
        let result = match &rule.regex {
            Err(error) => Err(error.as_str()),
            Ok(_) if rule.min_attempts < 0 => Err("MinAttempts must not be negative"),
            Ok(_) if rule.min_delay < Duration::ZERO => Err("MinDelay must not be negative"),
            Ok(_) => Ok(()),
        };
        result.map_err(|e| format!("rule {i}: {e}"))?;
    }
    Ok(())
}

impl Dump for TaskDlqErrorRule {
    fn dump(&self) -> Value {
        let types = self
            .task_types
            .iter()
            .map(|t| Value::from(*t as i32))
            .collect();
        map([
            ("ErrorPattern", self.error_pattern.dump()),
            ("Namespaces", self.namespaces.dump()),
            ("TaskTypes", Value::List(types)),
            ("MinAttempts", self.min_attempts.into()),
            ("MinDelay", self.min_delay.into()),
            (
                "ExpiryTime",
                self.expiry_time.unwrap_or_else(structure::zero_time).into(),
            ),
        ])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn yaml(text: &str) -> Value {
        temporal_common::go::yaml::from_str(text).unwrap()
    }

    #[test]
    fn dlq_rules() {
        let rules = task_dlq_error_rules(&yaml(
            "[{errorPattern: '.*', TaskTypes: [task_type_transfer_workflow_task], MinAttempts: 3.0, \
             MinDelay: 1.5, ExpiryTime: 0}]",
        ))
        .unwrap();
        assert_eq!(rules[0].task_types, [TaskType::TransferWorkflowTask]);
        assert_eq!(
            (rules[0].min_attempts, rules[0].min_delay.0),
            (3, 1_500_000_000)
        );
        assert_eq!(rules[0].expiry_time, None);
        assert_eq!(validate_task_dlq_error_rules(&rules), Ok(()));

        for bad in [
            "[{Pattern: x}]",
            "[{TaskTypes: [1]}]",
            "[{MinAttempts: 1.5}]",
            "[{MinDelay: 1e12}]",
            "{}",
        ] {
            assert!(task_dlq_error_rules(&yaml(bad)).is_err(), "{bad}");
        }
        let empty = task_dlq_error_rules(&yaml("[{}]")).unwrap();
        assert_eq!(
            validate_task_dlq_error_rules(&empty),
            Err("rule 0: ErrorPattern is required".into())
        );
    }

    #[test]
    fn replication_rate_limiter() {
        let convert = |text| history_replication_rate_limiter(&yaml(text));
        assert_eq!(
            convert("true").unwrap().scope,
            Some(ReplicationRateLimiterScope::All)
        );
        assert!(
            convert("{Enabled: true, Scope: openForceReplication}")
                .unwrap()
                .enabled
        );
        assert_eq!(
            convert("{Enabled: true}"),
            Err("unknown history replication rate limiter scope: \"\"".into())
        );
    }

    #[test]
    fn kinds_and_addresses() {
        assert_eq!(
            callback_kinds(&yaml("[nexus, nexus]")),
            Ok(vec![CallbackKind::Nexus])
        );
        assert_eq!(
            callback_kinds(&yaml("[a, nexus, b]")),
            Err("[a b] does not match a known callback kind [nexus, nexusHandler]".into())
        );
        let rules =
            allowed_addresses(&yaml("[{Pattern: 'a.*.com'}, {AllowInsecure: true}]")).unwrap();
        assert_eq!(rules.0.len(), 1);
        assert!(rules.0[0].regex.is_match("a.b.com"));
        assert!(!rules.0[0].regex.is_match("aXb.com"));
    }
}
