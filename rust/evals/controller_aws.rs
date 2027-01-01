//! Isolated model of provider requests. No runtime registration or AWS transport.
enum Request {
    DescribeServices(&'static str, &'static str),
    GetFunction(&'static str),
    UpdateService(&'static str, &'static str, u32),
    Invoke(&'static str, &'static str),
}
const ARN: &str = "arn:aws:lambda:us-east-1:000000000000:function:fixture";

#[derive(Default)]
struct Cloud {
    requests: usize,
    desired: u32,
    events: usize,
}

impl Cloud {
    fn send(&mut self, request: &Request, scenario: &str) -> &'static str {
        self.requests += 1;
        match request {
            Request::DescribeServices("fixture", "example") => {
                if scenario == "inactive" {
                    return "inactive";
                }
            }
            Request::GetFunction(ARN) => {
                if scenario == "missing" {
                    return "missing";
                }
            }
            Request::UpdateService("fixture", "example", size) => {
                if scenario == "throttle" {
                    return "throttled";
                }
                self.desired = *size;
            }
            Request::Invoke(ARN, "Event") => {
                if scenario == "denied" {
                    return "denied";
                }
                self.events += 1;
            }
            _ => panic!("unexpected request"),
        }
        if scenario == "lost" && self.requests == 1 {
            "unavailable"
        } else {
            "ok"
        }
    }

    fn call(&mut self, operation: &str, scenario: &str) -> &'static str {
        let request = match operation {
            "active" | "inactive" => Request::DescribeServices("fixture", "example"),
            "exists" | "missing" => Request::GetFunction(ARN),
            "resize" => Request::UpdateService("fixture", "example", 7),
            "invoke" => Request::Invoke(ARN, "Event"),
            _ => return "unsupported",
        };
        let first = self.send(&request, scenario);
        match first {
            "unavailable" | "throttled" => self.send(&request, scenario),
            _ => first,
        }
    }
}

fn main() {
    for (operation, scenarios) in [
        ("active", &["active"][..]),
        ("inactive", &["inactive"]),
        ("exists", &["exists"]),
        ("missing", &["missing"]),
        ("resize", &["repeat", "lost", "throttle"]),
        ("invoke", &["repeat", "lost", "denied"]),
        ("unsupported-ecs", &["unsupported-ecs"]),
        ("unsupported-lambda", &["unsupported-lambda"]),
    ] {
        for &scenario in scenarios {
            let mut cloud = Cloud::default();
            let mut result = cloud.call(operation, scenario);
            if scenario == "repeat" && result == "ok" {
                result = cloud.call(operation, scenario);
            }
            println!(
                "case={operation}/{scenario} result={result} requests={} desired={} events={}",
                cloud.requests, cloud.desired, cloud.events
            );
        }
    }
}
