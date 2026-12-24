use temporal_common::headers::caller_type;

/// How urgent a task is. Lower numbers come first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(i32)]
pub enum Priority {
    High = 1,
    Low = 2,
    Preemptable = 17,
}

impl Priority {
    /// The most urgent first.
    pub const ALL: [Self; 3] = [Self::High, Self::Low, Self::Preemptable];

    pub fn name(self) -> &'static str {
        match self {
            Self::High => "high",
            Self::Low => "low",
            Self::Preemptable => "preemptable",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|p| p.name() == name)
    }

    pub fn caller_type(self) -> &'static str {
        match self {
            Self::High => caller_type::BACKGROUND_HIGH,
            Self::Low => caller_type::BACKGROUND_LOW,
            Self::Preemptable => caller_type::PREEMPTABLE,
        }
    }

    pub fn from_caller_type(caller_type: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|p| p.caller_type() == caller_type)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert!(Priority::ALL.is_sorted());
        for p in Priority::ALL {
            assert_eq!(Priority::from_name(p.name()), Some(p));
            assert_eq!(Priority::from_caller_type(p.caller_type()), Some(p));
        }
        assert_eq!(Priority::from_name("medium"), None);
        assert_eq!(Priority::from_caller_type(caller_type::API), None);
    }
}
