//! Behaviour of the Go standard library and of a few Go modules that is visible to users of the
//! server: duration syntax, number syntax, `yaml.v3` decoding, and `text/template` with sprig.

mod duration;
pub mod json;
pub mod math;
pub mod regexp;
pub mod semver;
pub mod strconv;
pub mod template;
mod value;
pub mod yaml;

pub use duration::{Duration, ParseDurationError};
pub use strconv::f64_to_i64;
pub use value::{Time, Value};
