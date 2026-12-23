//! Parsing of dynamic configuration files.

use std::collections::BTreeMap;
use std::sync::Arc;

use temporal_common::enums::GoEnum;
use temporal_common::go::strconv::quote;
use temporal_common::go::{Value, yaml};
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::enums::v1::TaskType;

use crate::constraints::field;
use crate::setting::GenericSetting;
use crate::values::{ConstrainedValue, Raw, ValueMap, Values};
use crate::{Constraints, registry};

temporal_common::yaml_struct! {
    struct YamlValue {
        pub constraints: BTreeMap<String, Value> = "constraints",
        pub value: Value = "value",
    }
}

/// The result of parsing. Values must not be used if there are errors.
#[derive(Debug, Default)]
pub struct Loaded {
    pub values: ValueMap,
    /// To be reported.
    pub warnings: Vec<String>,
    pub errors: Vec<String>,
}

/// Parses the contents of a file.
pub fn load(contents: &str) -> Loaded {
    let mut loaded = Loaded::default();
    match yaml::from_str::<BTreeMap<String, Vec<YamlValue>>>(contents) {
        Ok(file) => {
            for (key, values) in file {
                loaded.add(key.to_lowercase(), values);
            }
        }
        Err(error) => loaded.errors.push(format!("decode error: {error}")),
    }
    loaded
}

/// Parses the list of values of one key.
pub fn load_value(key: &str, contents: &str) -> Loaded {
    let mut loaded = Loaded::default();
    match yaml::from_str::<Vec<YamlValue>>(contents) {
        Ok(values) => loaded.add(key.to_lowercase(), values),
        Err(error) => loaded.errors.push(format!("decode error: {error}")),
    }
    loaded
}

/// Finds a key that is not a string where Go looks for one. Maps whose own keys are strings are
/// not searched.
fn check_keys(value: &Value) -> Result<(), String> {
    match value {
        Value::AnyMap(entries) => match entries.iter().find(|(k, _)| k.as_str().is_none()) {
            Some((key, _)) => Err(format!("type of key {key} is not string")),
            None => Ok(()),
        },
        Value::List(list) => list.iter().try_for_each(check_keys),
        _ => Ok(()),
    }
}

impl Loaded {
    fn add(&mut self, key: String, values: Vec<YamlValue>) {
        let setting = registry::find(&key);
        if setting.is_none() {
            self.warnings.push(format!("unregistered key {}", quote(&key)));
        }
        let mut list = Vec::with_capacity(values.len());
        for YamlValue { constraints, value } in values {
            if let Err(error) = check_keys(&value) {
                self.errors.push(error);
                continue;
            }
            if let Some(Err(error)) = setting.map(|s| s.validate(&value)) {
                let key = quote(&key);
                self.warnings.push(format!("validation failed: key {key} value {value}: {error}"));
            }
            let constraints = self.constraints(&key, &constraints, setting);
            list.push(ConstrainedValue::from_raw(constraints, Raw::Value(value)));
        }
        self.values.insert(key, Arc::new(Values::from(list)));
    }

    fn constraints(
        &mut self,
        key: &str,
        entries: &BTreeMap<String, Value>,
        setting: Option<&dyn GenericSetting>,
    ) -> Constraints {
        let supported = setting.map(|s| s.combinations());
        let allowed = supported.map_or(u8::MAX, |s| s.iter().fold(0, |all, fields| all | fields));
        let errors_before = self.errors.len();
        let mut result = Constraints::default();
        let mut used = 0;
        for (name, value) in entries {
            let text = |what: &str| {
                value.as_str().map(str::to_owned).ok_or_else(|| format!("{what} constraint must be string"))
            };
            let parsed = match name.to_lowercase().as_str() {
                "namespace" => {
                    text("namespace").map(|s| result.namespace = s)
                }
                "namespaceid" => {
                    text("namespaceID").map(|s| result.namespace_id = s)
                }
                "taskqueuename" => {
                    text("taskQueueName").map(|s| result.task_queue_name = s)
                }
                "destination" => {
                    text("destination").map(|s| result.destination = s)
                }
                "chasmtasktype" => {
                    text("chasmtasktype").map(|s| result.chasm_task_type = s)
                }
                "tasktype" => {
                    task_queue_type(value).map(|t| result.task_queue_type = t)
                }
                "historytasktype" => {
                    history_task_type(value).map(|t| result.task_type = t)
                }
                "shardid" => {
                    match value {
                        Value::Int(id) => {
                            result.shard_id = *id as i32;
                            Ok(())
                        }
                        _ => Err("shardID constraint must be integer".into()),
                    }
                }
                _ => {
                    self.errors.push(format!("unknown constraint type {}", quote(name)));
                    continue;
                }
            };
            if let Err(error) = parsed {
                self.errors.push(error);
            }
            used |= field_of(name);
            if field_of(name) & allowed == 0 {
                let (name, key) = (quote(name), quote(key));
                self.warnings.push(format!("constraint {name} isn't valid for dynamic config key {key}"));
            }
        }
        if let Some(supported) = supported
            && self.errors.len() == errors_before
            && used & !allowed == 0
            && !supported.contains(&used)
        {
            let names: Vec<&str> = entries.keys().map(String::as_str).collect();
            self.warnings.push(format!(
                "unsupported constraint combination {{{}}} for dynamic config key {}",
                names.join(", "),
                quote(key)
            ));
        }
        result
    }
}

fn field_of(name: &str) -> u8 {
    match name.to_lowercase().as_str() {
        "namespace" => field::NAMESPACE,
        "namespaceid" => field::NAMESPACE_ID,
        "taskqueuename" => field::TASK_QUEUE_NAME,
        "destination" => field::DESTINATION,
        "chasmtasktype" => field::CHASM_TASK_TYPE,
        "tasktype" => field::TASK_QUEUE_TYPE,
        "historytasktype" => field::TASK_TYPE,
        "shardid" => field::SHARD_ID,
        _ => 0,
    }
}

fn task_queue_type(value: &Value) -> Result<i32, String> {
    let number = match value {
        Value::String(name) => TaskQueueType::parse_go_name(name)
            .map_err(|e| format!("invalid value for taskType: {e}"))? as i64,
        Value::Int(number) => *number,
        _ => 0,
    };
    if number > 0 {
        Ok(number as i32)
    } else {
        Err("taskType constraint must be Workflow/Activity".into())
    }
}

fn history_task_type(value: &Value) -> Result<i32, String> {
    match value {
        Value::String(name) => match TaskType::parse_go_name(name) {
            Ok(TaskType::Unspecified) => Err(format!("historytasktype {name} constraint is not supported")),
            Ok(kind) => Ok(kind as i32),
            Err(error) => Err(format!("invalid value for historytasktype constraint: {error}")),
        },
        Value::Int(number) => Ok(*number as i32),
        _ => Err(format!("historytasktype {} constraint is not supported", value.go_type())),
    }
}
