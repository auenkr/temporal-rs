use temporal_common::{enums::GoEnum, error::ServiceError};
use temporal_persistence::PersistenceError;
use temporal_proto::temporal::api::enums::v1::IndexedValueType;

pub(super) const MALFORMED_QUERY: &str = "malformed SQL query";
pub(super) const NOT_SUPPORTED: &str = "operation is not supported";
pub(super) const INVALID_EXPRESSION: &str = "invalid expression";
pub(super) const INVALID_SEARCH_ATTRIBUTE: &str = "invalid search attribute";

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Clone, Debug, PartialEq, thiserror::Error)]
pub enum Error {
    /// The query is wrong. Go's `ConverterError`.
    #[error("{0}")]
    Converter(String),
    /// From a search attribute interceptor.
    #[error("{0}")]
    Service(ServiceError),
}

impl Error {
    pub(crate) fn not_supported(what: impl std::fmt::Display) -> Self {
        Self::Converter(format!("{NOT_SUPPORTED}: {what}"))
    }

    pub(crate) fn invalid(what: impl std::fmt::Display) -> Self {
        Self::Converter(format!("{INVALID_EXPRESSION}: {what}"))
    }

    pub(crate) fn operator_not_supported(
        name: &str,
        value_type: IndexedValueType,
        operator: &str,
    ) -> Self {
        Self::not_supported(format_args!(
            "operator '{}' not supported for {} type search attribute '{name}'",
            operator.to_uppercase(),
            value_type.go_name(),
        ))
    }
}

impl From<Error> for ServiceError {
    fn from(e: Error) -> Self {
        match e {
            Error::Converter(m) => Self::invalid_argument(format!("invalid query: {m}")),
            Error::Service(e) => e,
        }
    }
}

impl From<Error> for PersistenceError {
    fn from(e: Error) -> Self {
        match e {
            Error::Converter(m) => Self::InvalidArgument(format!("invalid query: {m}")),
            Error::Service(e) => crate::from_service_error(e),
        }
    }
}
