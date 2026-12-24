use temporal_common::enums::GoEnum;
use temporal_proto::temporal::api::enums::v1::TaskQueueType;
use temporal_proto::temporal::server::api::enums::v1::TaskType;

/// When a value applies. Unset fields are empty or zero. A value is used only if all fields equal
/// those of a lookup, including the unset ones.
///
/// Enums are open numbers because configuration files may contain numbers this version does not
/// know.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Constraints {
    pub namespace: String,
    pub namespace_id: String,
    pub task_queue_name: String,
    pub destination: String,
    pub chasm_task_type: String,
    pub task_queue_type: i32,
    pub shard_id: i32,
    pub task_type: i32,
}

/// Borrowed [`Constraints`], so that lookups do not allocate.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConstraintsRef<'a> {
    pub namespace: &'a str,
    pub namespace_id: &'a str,
    pub task_queue_name: &'a str,
    pub destination: &'a str,
    pub chasm_task_type: &'a str,
    pub task_queue_type: i32,
    pub shard_id: i32,
    pub task_type: i32,
}

impl Constraints {
    pub fn as_ref(&self) -> ConstraintsRef<'_> {
        ConstraintsRef {
            namespace: &self.namespace,
            namespace_id: &self.namespace_id,
            task_queue_name: &self.task_queue_name,
            destination: &self.destination,
            chasm_task_type: &self.chasm_task_type,
            task_queue_type: self.task_queue_type,
            shard_id: self.shard_id,
            task_type: self.task_type,
        }
    }

    /// Text for the log of changed values.
    pub(crate) fn describe(&self) -> String {
        let mut out = String::new();
        let mut field = |name: &str, value: &str| {
            if !value.is_empty() {
                out.push_str(&format!("{{{name}:{value}}}"));
            }
        };
        field("Namespace", &self.namespace);
        field("NamespaceID", &self.namespace_id);
        field("TaskQueueName", &self.task_queue_name);
        if self.task_queue_type != 0 {
            field(
                "TaskQueueType",
                &TaskQueueType::go_name_of(self.task_queue_type),
            );
        }
        if self.shard_id != 0 {
            field("ShardID", &self.shard_id.to_string());
        }
        if self.task_type != 0 {
            field("HistoryTaskType", &TaskType::go_name_of(self.task_type));
        }
        field("Destination", &self.destination);
        out
    }
}

impl ConstraintsRef<'_> {
    /// Unsets everything but these [`field`] bits.
    pub(crate) fn only(self, fields: u8) -> Self {
        let text = |field, value| if fields & field != 0 { value } else { "" };
        let number = |field, value| if fields & field != 0 { value } else { 0 };
        Self {
            namespace: text(field::NAMESPACE, self.namespace),
            namespace_id: text(field::NAMESPACE_ID, self.namespace_id),
            task_queue_name: text(field::TASK_QUEUE_NAME, self.task_queue_name),
            destination: text(field::DESTINATION, self.destination),
            chasm_task_type: text(field::CHASM_TASK_TYPE, self.chasm_task_type),
            task_queue_type: number(field::TASK_QUEUE_TYPE, self.task_queue_type),
            shard_id: number(field::SHARD_ID, self.shard_id),
            task_type: number(field::TASK_TYPE, self.task_type),
        }
    }

    pub fn into_owned(self) -> Constraints {
        Constraints {
            namespace: self.namespace.to_owned(),
            namespace_id: self.namespace_id.to_owned(),
            task_queue_name: self.task_queue_name.to_owned(),
            destination: self.destination.to_owned(),
            chasm_task_type: self.chasm_task_type.to_owned(),
            task_queue_type: self.task_queue_type,
            shard_id: self.shard_id,
            task_type: self.task_type,
        }
    }
}

/// One constraint field, as a bit so that combinations are sets.
pub(crate) mod field {
    pub const NAMESPACE: u8 = 1;
    pub const NAMESPACE_ID: u8 = 1 << 1;
    pub const TASK_QUEUE_NAME: u8 = 1 << 2;
    pub const TASK_QUEUE_TYPE: u8 = 1 << 3;
    pub const TASK_TYPE: u8 = 1 << 4;
    pub const SHARD_ID: u8 = 1 << 5;
    pub const DESTINATION: u8 = 1 << 6;
    pub const CHASM_TASK_TYPE: u8 = 1 << 7;
}

/// What a lookup is filtered by, and the constraints it tries in order.
pub trait Precedence: Send + Sync + 'static {
    type Args<'a>: Copy;
    type List<'a>: AsRef<[ConstraintsRef<'a>]>;

    const NAME: &'static str;
    /// Sets of [`field`] bits, from most to least specific.
    const COMBINATIONS: &'static [u8];

    fn constraints(args: Self::Args<'_>) -> Self::List<'_>;
}

macro_rules! precedences {
    ($($(#[$doc:meta])* $name:ident<$lt:lifetime>($pattern:pat => $args:ty) [$($fields:expr),*] {
        $([$($field:ident: $value:expr),*])*
    })*) => {
        $($(#[$doc])*
        #[derive(Clone, Copy, Debug)]
        pub struct $name;

        impl Precedence for $name {
            type Args<$lt> = $args;
            type List<$lt> = [ConstraintsRef<$lt>; Self::COMBINATIONS.len()];

            const NAME: &'static str = stringify!($name);
            const COMBINATIONS: &'static [u8] = &[$($fields),*];

            fn constraints<$lt>(args: Self::Args<$lt>) -> Self::List<$lt> {
                let $pattern: $args = args;
                [$(ConstraintsRef { $($field: $value,)* ..ConstraintsRef::default() }),*]
            }
        })*
    };
}

precedences! {
    Global<'a>(() => ()) [0] { [] }

    Namespace<'a>(namespace => &'a str) [field::NAMESPACE, 0] {
        [namespace: namespace]
        []
    }

    NamespaceId<'a>(id => &'a str) [field::NAMESPACE_ID, 0] {
        [namespace_id: id]
        []
    }

    /// Filtered by namespace, task queue name and task queue type.
    TaskQueue<'a>((namespace, name, kind) => (&'a str, &'a str, TaskQueueType)) [
        field::NAMESPACE | field::TASK_QUEUE_NAME | field::TASK_QUEUE_TYPE,
        field::NAMESPACE | field::TASK_QUEUE_NAME,
        field::TASK_QUEUE_NAME,
        field::NAMESPACE,
        0
    ] {
        [namespace: namespace, task_queue_name: name, task_queue_type: kind as i32]
        [namespace: namespace, task_queue_name: name]
        [task_queue_name: name]
        [namespace: namespace]
        []
    }

    ShardId<'a>(id => i32) [field::SHARD_ID, 0] {
        [shard_id: id]
        []
    }

    /// Filtered by the type of a history task.
    HistoryTaskType<'a>(kind => TaskType) [field::TASK_TYPE, 0] {
        [task_type: kind as i32]
        []
    }

    /// Filtered by namespace and destination.
    Destination<'a>((namespace, destination) => (&'a str, &'a str)) [
        field::NAMESPACE | field::DESTINATION,
        field::DESTINATION,
        field::NAMESPACE,
        0
    ] {
        [namespace: namespace, destination: destination]
        [destination: destination]
        [namespace: namespace]
        []
    }

    ChasmTaskType<'a>(kind => &'a str) [field::CHASM_TASK_TYPE, 0] {
        [chasm_task_type: kind]
        []
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The comparison with Go uses `GenericSetting::lookup`, which relies on this.
    #[test]
    fn combinations_describe_the_constraints() {
        fn check<'a, P: Precedence>(args: P::Args<'a>, all: ConstraintsRef<'a>) {
            let expected: Vec<_> = P::COMBINATIONS.iter().map(|f| all.only(*f)).collect();
            assert_eq!(P::constraints(args).as_ref(), expected, "{}", P::NAME);
        }
        let all = ConstraintsRef {
            namespace: "namespace",
            namespace_id: "id",
            task_queue_name: "queue",
            destination: "destination",
            chasm_task_type: "chasm",
            task_queue_type: TaskQueueType::Activity as i32,
            shard_id: 5,
            task_type: TaskType::TransferWorkflowTask as i32,
        };
        check::<Global>((), all);
        check::<Namespace>("namespace", all);
        check::<NamespaceId>("id", all);
        check::<TaskQueue>(("namespace", "queue", TaskQueueType::Activity), all);
        check::<ShardId>(5, all);
        check::<HistoryTaskType>(TaskType::TransferWorkflowTask, all);
        check::<Destination>(("namespace", "destination"), all);
        check::<ChasmTaskType>("chasm", all);
    }
}
