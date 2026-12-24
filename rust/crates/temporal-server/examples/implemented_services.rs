//! Report the production CLI's service registry to the interoperability harness.
use temporal_server::services::IMPLEMENTED;

fn main() {
    for service in IMPLEMENTED {
        println!("{}", service.as_str());
    }
}
