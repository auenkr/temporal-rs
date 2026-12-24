//! Rings of Go and Rust processes. The Go ones run Temporal's own monitor on the pinned ringpop-go; see
//! `interop/`. Needs both programs, so it runs in a workflow of its own:
//! `RINGNODE_GO=.. RINGNODE_RUST=.. cargo test --test interop -- --ignored`

use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    fmt::Write as _,
    fs,
    path::PathBuf,
    process::{Command as StdCommand, Stdio},
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures::future::join_all;
use prost::Message as _;
use serde_json::{Value, json};
use temporal_proto::temporal::server::api::persistence::v1::ClusterMetadata;
use temporal_tchannel::{Channel, ChannelOptions, TlsOptions};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{Instant, sleep, timeout},
};
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
};

#[path = "../../temporal-tchannel/tests/limit/mod.rs"]
mod limit;

const MEMBERSHIP_PORT: u16 = 6934;
const HISTORY: u16 = 7234;
const MATCHING: u16 = 7235;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Go,
    Rust,
}
use Kind::{Go, Rust};

/// What the nodes of a test have in common.
struct Cluster {
    name: &'static str,
    /// The first three bytes of every node's address.
    net: &'static str,
    dir: PathBuf,
    store: String,
    settings: Value,
    /// For questions to nodes.
    channel: Channel,
}

struct Node {
    kind: Kind,
    ip: String,
    service: &'static str,
    child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
}

impl Cluster {
    fn new(name: &'static str, net: &'static str) -> Self {
        let logs = env::var("INTEROP_DIR").map_or_else(|_| env::temp_dir(), PathBuf::from);
        let dir = logs.join(name);
        fs::create_dir_all(dir.join("store")).unwrap();
        Self {
            name,
            net,
            store: dir.join("store").to_str().unwrap().to_owned(),
            dir,
            settings: json!({}),
            channel: Channel::new("interop-test", ChannelOptions::default()),
        }
    }

    fn ip(&self, host: u8) -> String {
        format!("{}.{host}", self.net)
    }

    async fn start(&self, kind: Kind, service: &'static str, host: u8) -> Node {
        self.start_with(kind, service, host, json!({}), &[]).await
    }

    async fn start_with(
        &self,
        kind: Kind,
        service: &'static str,
        host: u8,
        settings: Value,
        wrapper: &[&str],
    ) -> Node {
        let ip = self.ip(host);
        let mut config = json!({
            "ip": ip,
            "port": MEMBERSHIP_PORT,
            "service": service,
            "services": {"history": HISTORY, "matching": MATCHING},
            "store": self.store,
        });
        for settings in [&self.settings, &settings] {
            let config = config.as_object_mut().unwrap();
            config.extend(settings.as_object().unwrap().clone());
        }
        let program = match kind {
            Go => env::var("RINGNODE_GO").expect("RINGNODE_GO"),
            Rust => env::var("RINGNODE_RUST").expect("RINGNODE_RUST"),
        };
        let mut command: Vec<_> = wrapper.iter().map(|&arg| arg.to_owned()).collect();
        command.extend([program, config.to_string()]);
        let log = self.dir.join(format!("{host}-{kind:?}.log"));
        let log = fs::File::options().create(true).append(true).open(log);
        let mut child = Command::new(&command[0])
            .args(&command[1..])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log.unwrap())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut node = Node {
            kind,
            ip,
            service,
            stdin: child.stdin.take().unwrap(),
            stdout: BufReader::new(child.stdout.take().unwrap()).lines(),
            child,
        };
        let ready = timeout(Duration::from_secs(90), node.stdout.next_line()).await;
        let ready = ready.unwrap_or_else(|_| panic!("{kind:?} {} did not start", node.ip));
        let ready = ready.unwrap().unwrap_or_default();
        assert_eq!(ready, r#"{"ready":true}"#, "{kind:?} {}", node.ip);
        node
    }

    /// Asks a node about its view through ringpop's own administration handler.
    async fn stats(&self, node: &Node) -> Value {
        let address = format!("{}:{MEMBERSHIP_PORT}", node.ip);
        let (request, limit) = (json!({}), Duration::from_secs(5));
        let stats = self
            .channel
            .call_json(&address, "ringpop", "/admin/stats", &request, limit);
        stats.await.unwrap()
    }

    /// Waits until all of `nodes` know each other and nobody else, and agree on everything.
    async fn agree(&self, nodes: &mut [Node]) {
        self.agree_within(60, nodes).await;
    }

    async fn agree_within(&self, seconds: u64, nodes: &mut [Node]) {
        let start = Instant::now();
        let mut last = String::new();
        while start.elapsed() < Duration::from_secs(seconds) {
            match self.disagreement(nodes).await {
                None => {
                    let kinds: Vec<_> = nodes.iter().map(|n| n.kind).collect();
                    println!("{}: {kinds:?} agree after {:?}", self.name, start.elapsed());
                    return;
                }
                Some(reason) => last = reason,
            }
            sleep(Duration::from_millis(200)).await;
        }
        panic!("{}: no agreement after {seconds} s: {last}", self.name);
    }

    async fn disagreement(&self, nodes: &mut [Node]) -> Option<String> {
        let mut problem = String::new();
        let mut views = BTreeMap::new();
        for node in &mut *nodes {
            let stats = self.stats(node).await;
            // In no particular order in Go.
            let servers = stats["ring"]["servers"].as_array().unwrap().iter();
            let servers: BTreeSet<_> = servers.map(Value::to_string).collect();
            let view = (
                stats["membership"].clone(),
                servers,
                stats["ring"]["checksum"].clone(),
                stats["ring"]["checksums"]["replica"].clone(),
            );
            let view = format!("{view:?}");
            views.entry(view).or_insert_with(Vec::new).push(node.id());
        }
        if views.len() != 1 {
            // Large memberships would flood the log.
            let views = views.into_iter().map(|(view, ids)| {
                let view: String = view.chars().take(2000).collect();
                (ids, view)
            });
            let _ = write!(
                problem,
                "different views: {:#?} ",
                views.collect::<Vec<_>>()
            );
        }
        for (service, port) in [("history", HISTORY), ("matching", MATCHING)] {
            let expected: BTreeSet<_> = nodes
                .iter()
                .filter(|node| node.service == service)
                .map(|node| format!("{}:{port}", node.ip))
                .collect();
            let mut owners = BTreeMap::new();
            for node in &mut *nodes {
                let members: BTreeSet<_> = node.members(service).await.into_keys().collect();
                if members != expected {
                    let id = node.id();
                    let _ = write!(problem, "{id} sees {members:?}, not {expected:?}. ");
                }
                let lookup = node.lookup(service, keys(), 3).await.to_string();
                owners
                    .entry(lookup)
                    .or_insert_with(Vec::new)
                    .push(node.id());
            }
            if owners.len() != 1 {
                let groups: Vec<_> = owners.into_values().collect();
                let _ = write!(problem, "different {service} owners: {groups:?}. ");
            }
        }
        (!problem.is_empty()).then_some(problem)
    }
}

fn keys() -> Vec<String> {
    (1..=500).map(|shard| shard.to_string()).collect()
}

impl Node {
    fn id(&self) -> String {
        format!("{:?} {}", self.kind, self.ip)
    }

    fn address(&self) -> String {
        let port = if self.service == "history" {
            HISTORY
        } else {
            MATCHING
        };
        format!("{}:{port}", self.ip)
    }

    async fn ask(&mut self, request: Value) -> Value {
        self.stdin
            .write_all(format!("{request}\n").as_bytes())
            .await
            .unwrap();
        let answer = timeout(Duration::from_secs(30), self.stdout.next_line()).await;
        let answer = answer.unwrap().unwrap();
        let answer = answer.unwrap_or_else(|| panic!("{} exited", self.id()));
        let mut answer: Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer.get("error"), None, "{} {request}", self.id());
        answer["result"].take()
    }

    /// The hosts of a service and whether they are draining.
    async fn members(&mut self, service: &str) -> BTreeMap<String, bool> {
        let members = self
            .ask(json!({"cmd": "members", "service": service}))
            .await;
        let members = members.as_array().unwrap().iter();
        members
            .map(|m| {
                let address = m["address"].as_str().unwrap().to_owned();
                (address, m["draining"].as_bool().unwrap())
            })
            .collect()
    }

    async fn lookup(&mut self, service: &str, keys: Vec<String>, n: usize) -> Value {
        self.ask(json!({"cmd": "lookup", "service": service, "keys": keys, "n": n}))
            .await
    }

    async fn events(&mut self) -> Vec<Value> {
        let events = self.ask(json!({"cmd": "events"})).await;
        events.as_array().unwrap().clone()
    }

    /// Waits for events that mention a host, and returns the first kind of change they report.
    async fn change_of(&mut self, address: &str) -> &'static str {
        for _ in 0..300 {
            for event in self.events().await {
                for change in ["added", "removed", "changed"] {
                    let hosts = event[change].as_array().unwrap();
                    if hosts.iter().any(|host| host == address) {
                        return change;
                    }
                }
            }
            sleep(Duration::from_millis(100)).await;
        }
        panic!("{} heard nothing of {address}", self.id());
    }

    async fn kill(mut self) {
        // SIGKILL, so that nobody is told.
        self.child.kill().await.unwrap();
    }

    fn signal(&self, signal: &str) {
        let pid = self.child.id().unwrap().to_string();
        let status = StdCommand::new("kill").args([signal, &pid]).status();
        assert!(status.unwrap().success());
    }

    /// Exits after telling the others.
    async fn leave(mut self) {
        self.ask(json!({"cmd": "evict"})).await;
        sleep(Duration::from_secs(1)).await;
        self.ask(json!({"cmd": "stop"})).await;
        self.kill().await;
    }
}

fn incarnation(stats: &Value, ip: &str) -> i64 {
    let address = format!("{ip}:{MEMBERSHIP_PORT}");
    let members = stats["membership"]["members"].as_array().unwrap();
    let member = members.iter().find(|m| m["address"] == *address);
    member.unwrap()["incarnationNumber"].as_i64().unwrap()
}

#[tokio::test]
#[ignore = "needs the Go node"]
async fn rust_joins_go() {
    let _limit = limit::seconds(600);
    let cluster = Cluster::new("rust_joins_go", "127.30.1");
    let mut nodes = vec![cluster.start(Go, "history", 1).await];
    nodes.push(cluster.start(Rust, "history", 2).await);
    cluster.agree(&mut nodes).await;
}

#[tokio::test]
#[ignore = "needs the Go node"]
async fn go_joins_rust() {
    let _limit = limit::seconds(600);
    let cluster = Cluster::new("go_joins_rust", "127.30.2");
    let mut nodes = vec![cluster.start(Rust, "history", 1).await];
    nodes.push(cluster.start(Go, "history", 2).await);
    cluster.agree(&mut nodes).await;
}

#[tokio::test]
#[ignore = "needs the Go node"]
async fn separate_app_name() {
    let _limit = limit::seconds(600);
    let mut cluster = Cluster::new("separate_app_name", "127.30.3");
    cluster.settings = json!({"cluster_id": "e2a4c1a8"});
    let mut nodes = vec![cluster.start(Go, "matching", 1).await];
    nodes.push(cluster.start(Rust, "matching", 2).await);
    cluster.agree(&mut nodes).await;
}

#[tokio::test]
#[ignore = "needs the Go node"]
async fn leaving_crashing_and_restarting() {
    let _limit = limit::seconds(600);
    let cluster = Cluster::new("leaving_crashing_and_restarting", "127.30.4");
    // All at once, so they find each other in any order.
    let mut nodes = join_all([
        cluster.start(Go, "history", 1),
        cluster.start(Rust, "history", 2),
        cluster.start(Go, "history", 3),
        cluster.start(Rust, "history", 4),
        cluster.start(Go, "matching", 5),
        cluster.start(Rust, "matching", 6),
        cluster.start(Go, "matching", 7),
        cluster.start(Rust, "matching", 8),
    ])
    .await;
    cluster.agree(&mut nodes).await;

    // Taken from the front: a Go and a Rust node each time.
    for crash in [false, true] {
        for _ in 0..2 {
            let node = nodes.remove(0);
            let (kind, ip, address) = (node.kind, node.ip.clone(), node.address());
            let service = node.service;
            for other in &mut nodes {
                other.events().await;
            }
            let before = incarnation(&cluster.stats(&node).await, &ip);
            let start = Instant::now();
            if crash {
                node.kill().await;
            } else {
                node.leave().await;
            }
            for other in &mut nodes {
                assert_eq!(other.change_of(&address).await, "removed");
            }
            println!(
                "{kind:?} gone for all after {:?}, crash: {crash}",
                start.elapsed()
            );
            if !crash {
                // Without waiting for the failure detector.
                assert!(start.elapsed() < Duration::from_secs(4));
            }
            cluster.agree(&mut nodes).await;

            let host = ip.rsplit('.').next().unwrap().parse().unwrap();
            nodes.push(cluster.start(kind, service, host).await);
            cluster.agree(&mut nodes).await;
            let stats = cluster.stats(&nodes[0]).await;
            assert!(incarnation(&stats, &ip) > before);
        }
    }
}

#[tokio::test]
#[ignore = "needs the Go node"]
async fn hanging_nodes_return() {
    let _limit = limit::seconds(600);
    let cluster = Cluster::new("hanging_nodes_return", "127.30.5");
    let mut nodes = Vec::new();
    for (host, kind) in [(1, Go), (2, Rust), (3, Go), (4, Rust)] {
        nodes.push(cluster.start(kind, "history", host).await);
    }
    cluster.agree(&mut nodes).await;
    for _ in 0..2 {
        let node = nodes.remove(0);
        for other in &mut nodes {
            other.events().await;
        }
        node.signal("-STOP");
        for other in &mut nodes {
            assert_eq!(other.change_of(&node.address()).await, "removed");
        }
        cluster.agree(&mut nodes).await;
        node.signal("-CONT");
        nodes.push(node);
        cluster.agree(&mut nodes).await;
    }
}

#[tokio::test]
#[ignore = "needs the Go node"]
async fn draining() {
    let _limit = limit::seconds(600);
    let cluster = Cluster::new("draining", "127.30.6");
    let mut nodes = Vec::new();
    for (host, kind) in [(1, Go), (2, Rust), (3, Go), (4, Rust)] {
        nodes.push(cluster.start(kind, "history", host).await);
    }
    cluster.agree(&mut nodes).await;
    for on in [true, false] {
        for draining in 0..2 {
            for node in &mut nodes {
                node.events().await;
            }
            let address = nodes[draining].address();
            nodes[draining].ask(json!({"cmd": "drain", "on": on})).await;
            for node in &mut nodes {
                assert_eq!(node.change_of(&address).await, "changed");
                assert_eq!(node.members("history").await[&address], on);
            }
            // It still owns its keys.
            cluster.agree(&mut nodes).await;
        }
    }
}

/// Checks that all nodes have the same owners and the same plans at one moment.
async fn same_schedule(nodes: &mut [Node]) -> Value {
    let mut difference = String::new();
    for _ in 0..10 {
        let (first, others) = nodes.split_first_mut().unwrap();
        let before = first.lookup("matching", keys(), 2).await;
        let mut answers = Vec::new();
        for node in others {
            answers.push((node.id(), node.lookup("matching", keys(), 2).await));
        }
        let after = first.lookup("matching", keys(), 2).await;
        difference.clear();
        for (id, answer) in answers {
            for key in 0..keys().len() {
                // A key that switches in the meantime proves nothing.
                if before[key] == after[key] && answer[key] != after[key] {
                    let _ = write!(difference, "{id}: {} not {}. ", answer[key], after[key]);
                }
            }
        }
        if difference.is_empty() {
            return after;
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("different schedules: {difference}");
}

/// Follows a gradual change until no key is due to switch, and returns how many of the samples showed
/// `address` as the owner of some of the keys that it owns before or after, but not of all.
async fn follow(nodes: &mut [Node], address: &str) -> usize {
    let mut counts = Vec::new();
    let mut due = false;
    let start = Instant::now();
    loop {
        let schedule = same_schedule(nodes).await;
        let rows = schedule.as_array().unwrap();
        let count = rows.iter().filter(|row| row["hosts"][0] == address).count();
        counts.push(count);
        let pending = rows.iter().any(|row| row["next_change"] != 0);
        if due && !pending {
            break;
        }
        due |= pending;
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "{due} {counts:?}"
        );
        sleep(Duration::from_millis(300)).await;
    }
    println!("{address} owned {counts:?}");
    let most = *counts.iter().max().unwrap();
    assert!(most > 0);
    counts.iter().filter(|&&n| n > 0 && n < most).count()
}

#[tokio::test]
#[ignore = "needs the Go node"]
async fn gradual_changes() {
    let _limit = limit::seconds(600);
    let cluster = Cluster::new("gradual_changes", "127.30.7");
    let mut nodes = Vec::new();
    for (host, kind) in [(1, Go), (2, Rust)] {
        nodes.push(cluster.start(kind, "matching", host).await);
    }
    cluster.agree(&mut nodes).await;
    for (host, kind) in [(3, Go), (4, Rust)] {
        let gradual = json!({"align_seconds": 5, "window_seconds": 8});
        let node = cluster.start_with(kind, "matching", host, gradual, &[]);
        nodes.push(node.await);
        let address = nodes.last().unwrap().address();
        assert!(follow(&mut nodes, &address).await > 5);
        cluster.agree(&mut nodes).await;
    }
    for _ in 0..2 {
        // The ones that joined first: Go, then Rust.
        let address = nodes[0].address();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let at = now.as_secs() + 5;
        let request = json!({"cmd": "evict_at", "at": at, "window_seconds": 8});
        let wait = nodes[0].ask(request).await.as_u64().unwrap();
        // 4 to 5 s, the window, 3 s with 20% of jitter, 3 s
        assert!((17_000..=20_000).contains(&wait), "{wait}");
        assert!(follow(&mut nodes, &address).await > 5);
        let node = nodes.remove(0);
        cluster.agree(&mut nodes).await;
        node.kill().await;
    }
}

fn certificates(dir: &std::path::Path) -> TlsOptions {
    let script = r#"
        openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=ca -keyout ca-key.pem -out ca.pem
        openssl req -newkey rsa:2048 -nodes -subj /CN=internode -keyout key.pem -out csr.pem
        printf 'subjectAltName=DNS:internode\nextendedKeyUsage=serverAuth,clientAuth\n' > extensions
        openssl x509 -req -in csr.pem -CA ca.pem -CAkey ca-key.pem -CAcreateserial -days 2 \
            -extfile extensions -out cert.pem
    "#;
    let mut shell = StdCommand::new("sh");
    let status = shell.args(["-ec", script]).current_dir(dir).status();
    assert!(status.unwrap().success());

    let provider = Arc::new(aws_lc_rs::default_provider());
    let certs = || {
        let certs = CertificateDer::pem_file_iter(dir.join("cert.pem")).unwrap();
        certs.collect::<Result<Vec<_>, _>>().unwrap()
    };
    let key = || PrivateKeyDer::from_pem_file(dir.join("key.pem")).unwrap();
    let mut roots = RootCertStore::empty();
    let ca = CertificateDer::from_pem_file(dir.join("ca.pem")).unwrap();
    roots.add(ca).unwrap();
    let server = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs(), key())
        .unwrap();
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(certs(), key())
        .unwrap();
    TlsOptions {
        server: Arc::new(server),
        client: Arc::new(client),
        server_name: Some("internode".into()),
    }
}

#[tokio::test]
#[ignore = "needs the Go node"]
async fn tls() {
    let _limit = limit::seconds(600);
    let mut cluster = Cluster::new("tls", "127.30.8");
    let options = ChannelOptions {
        tls: Some(certificates(&cluster.dir)),
        ..Default::default()
    };
    cluster.channel = Channel::new("interop-test", options);
    cluster.settings = json!({"tls": cluster.dir});
    let mut nodes = Vec::new();
    for (host, kind) in [(1, Go), (2, Rust), (3, Go), (4, Rust)] {
        nodes.push(cluster.start(kind, "history", host).await);
    }
    cluster.agree(&mut nodes).await;
    // Make sure that this is not about plain text after all.
    let plain = Channel::new("interop-test", ChannelOptions::default());
    for node in &nodes {
        let address = format!("{}:{MEMBERSHIP_PORT}", node.ip);
        let ping = plain.ping(&address, Duration::from_secs(2)).await;
        assert!(ping.is_err(), "{}", node.id());
    }
}

/// With this many members, joins and full syncs need several TChannel frames in either direction.
#[tokio::test]
#[ignore = "needs the Go node"]
async fn large_membership() {
    let _limit = limit::seconds(600);
    let cluster = Cluster::new("large_membership", "127.30.9");
    let mut nodes = Vec::new();
    for (host, kind) in [(1, Go), (2, Rust)] {
        nodes.push(cluster.start(kind, "history", host).await);
    }
    cluster.agree(&mut nodes).await;
    for (batch, node) in nodes.iter().enumerate() {
        let source = format!("127.30.9.{}:1", 100 + batch);
        let changes = (0..1500).map(|i| {
            json!({
                "source": source,
                "sourceIncarnationNumber": 1,
                "address": format!("10.{batch}.{}.{}:6934", i / 250, i % 250),
                "incarnationNumber": 1_700_000_000_000_i64 + i,
                "status": "leave",
                "labels": {"serviceName": "history", "note": format!("<number {i}> & more")},
            })
        });
        let ping = json!({
            "changes": changes.collect::<Vec<_>>(),
            "checksum": 1,
            "source": source,
            "sourceIncarnationNumber": 1,
            "app": "temporal",
        });
        assert!(ping.to_string().len() > 3 * 65535);
        let address = format!("{}:{MEMBERSHIP_PORT}", node.ip);
        let limit = Duration::from_secs(10);
        let answer: Value = cluster
            .channel
            .call_json(&address, "ringpop", "/protocol/ping", &ping, limit)
            .await
            .unwrap();
        assert!(answer["checksum"].is_u64(), "{answer}");
    }
    cluster.agree(&mut nodes).await;
    for (host, kind) in [(3, Go), (4, Rust)] {
        nodes.push(cluster.start(kind, "history", host).await);
    }
    cluster.agree(&mut nodes).await;
    for node in &nodes {
        let stats = cluster.stats(node).await;
        let members = stats["membership"]["members"].as_array().unwrap();
        assert_eq!(members.len(), 3004, "{}", node.id());
    }
}

/// Needs network namespaces, set up by `interop/namespaces.sh`.
#[tokio::test]
#[ignore = "needs the Go node and network namespaces"]
async fn network_partition() {
    let _limit = limit::seconds(600);
    let user = env::var("USER").unwrap();
    let route = |host: u8, action: &str, to: u8| {
        let namespace = format!("ring{host}");
        let to = format!("10.77.0.{to}/32");
        let status = StdCommand::new("sudo")
            .args(["ip", "-n", &namespace, "route", action, "blackhole", &to])
            .status();
        assert!(status.unwrap().success());
    };
    let cluster = Cluster::new("network_partition", "10.77.0");
    let mut nodes = Vec::new();
    for (host, kind) in [(1, Go), (2, Rust), (3, Go), (4, Rust)] {
        let namespace = format!("ring{host}");
        let wrapper = [
            "sudo", "ip", "netns", "exec", &namespace, "sudo", "-u", &user,
        ];
        let node = cluster.start_with(kind, "history", host, json!({}), &wrapper);
        nodes.push(node.await);
    }
    cluster.agree(&mut nodes).await;

    // First one kind on each side, then a mix.
    for sides in [[[1, 3], [2, 4]], [[1, 2], [3, 4]]] {
        let set = |action| {
            for a in sides[0] {
                for b in sides[1] {
                    route(a, action, b);
                    route(b, action, a);
                }
            }
        };
        set("add");
        let (mut left, mut right): (Vec<_>, Vec<_>) = nodes.into_iter().partition(|node| {
            let host: u8 = node.ip.rsplit('.').next().unwrap().parse().unwrap();
            sides[0].contains(&host)
        });
        cluster.agree(&mut left).await;
        cluster.agree(&mut right).await;
        set("del");
        nodes = left;
        nodes.append(&mut right);
        // An attempt to heal is expected every 10 seconds, and it takes two.
        cluster.agree_within(240, &mut nodes).await;
    }
    drop(nodes);

    // Go may have done all the healing so far.
    let cluster = Cluster::new("network_partition_rust", "10.77.0");
    let mut nodes = Vec::new();
    for host in [1, 2] {
        let namespace = format!("ring{host}");
        let wrapper = [
            "sudo", "ip", "netns", "exec", &namespace, "sudo", "-u", &user,
        ];
        let node = cluster.start_with(Rust, "history", host, json!({}), &wrapper);
        nodes.push(node.await);
    }
    cluster.agree(&mut nodes).await;
    route(1, "add", 2);
    route(2, "add", 1);
    for node in &mut nodes {
        cluster.agree(std::slice::from_mut(node)).await;
    }
    route(1, "del", 2);
    route(2, "del", 1);
    cluster.agree_within(240, &mut nodes).await;
}

const SHARDS: usize = 64;
const SERVER_HISTORY: &str = "127.0.0.1:7234";

/// Starts one service of the real Go server.
fn start_server(service: &str) -> Child {
    let logs = PathBuf::from(env::var("INTEROP_DIR").unwrap()).join("real_server");
    fs::create_dir_all(&logs).unwrap();
    let log = fs::File::options()
        .create(true)
        .append(true)
        .open(logs.join(format!("server-{service}.log")))
        .unwrap();
    Command::new(env::var("TEMPORAL_SERVER").unwrap())
        .args(["--allow-no-auth", "start", "--service", service])
        .env("NUM_HISTORY_SHARDS", SHARDS.to_string())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

/// Asks the real server's frontend. `None` if it has no answer yet.
async fn tdbg(args: &[&str]) -> Option<Value> {
    let output = Command::new(env::var("TDBG").unwrap())
        .args(["--address", "127.0.0.1:7233"])
        .args(args)
        .output()
        .await
        .unwrap();
    if !output.status.success() {
        return None;
    }
    let answer = serde_json::from_slice(&output.stdout);
    Some(answer.unwrap_or_else(|err| panic!("{err}: {output:?}")))
}

/// The shards that the server's history host has loaded.
async fn loaded_shards() -> Option<BTreeSet<u64>> {
    let host = ["--history-address", SERVER_HISTORY, "--print-full"];
    let answer = tdbg(&[&["history-host", "describe"], &host[..]].concat()).await?;
    let shards = answer["shardIds"].as_array().cloned().unwrap_or_default();
    Some(shards.iter().map(|id| id.as_u64().unwrap()).collect())
}

/// The history hosts that the server's frontend knows.
async fn history_ring() -> Option<BTreeSet<String>> {
    let rings = tdbg(&["membership", "list-gossip", "--role", "history"]).await?;
    let members = rings[0]["members"].as_array().cloned().unwrap_or_default();
    let ids = members.iter().map(|m| m["identity"].as_str().unwrap());
    Some(ids.map(str::to_owned).collect())
}

/// The server's own record of the cluster, which determines the app name.
fn cluster_metadata(database: &str) -> ClusterMetadata {
    let query =
        "SELECT encode(data, 'hex') FROM cluster_metadata_info WHERE data_encoding = 'Proto3'";
    let mut psql = StdCommand::new("psql");
    let output = psql.args([database, "-AtX", "-c", query]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let hex = output.stdout.trim_ascii();
    let bytes = hex.chunks(2).map(|digits| {
        let digits = str::from_utf8(digits).unwrap();
        u8::from_str_radix(digits, 16).unwrap()
    });
    ClusterMetadata::decode(bytes.collect::<Vec<_>>().as_slice()).unwrap()
}

/// A Rust node takes shards from the history service of a real Temporal server and gives them back. Its rows
/// are in the server's own `cluster_membership` table.
#[tokio::test]
#[ignore = "needs a Temporal server and its database"]
async fn real_server() {
    let _limit = limit::seconds(600);
    async fn wait(what: &str, check: impl AsyncFn() -> bool) {
        let start = Instant::now();
        while !check().await {
            assert!(start.elapsed() < Duration::from_secs(120), "never: {what}");
            sleep(Duration::from_millis(500)).await;
        }
        println!("real_server: {what} after {:?}", start.elapsed());
    }

    // One at a time, because they race to initialize the database.
    let _matching = start_server("matching");
    sleep(Duration::from_secs(10)).await;
    let mut history = start_server("history");
    let _frontend = start_server("frontend");
    let all: BTreeSet<u64> = (1..=SHARDS as u64).collect();
    let owns_all = async || loaded_shards().await.is_some_and(|shards| shards == all);
    wait("the Go host has all shards", &owns_all).await;

    let mut cluster = Cluster::new("real_server", "127.0.0");
    cluster.store = env::var("TEMPORAL_DATABASE").unwrap();
    let metadata = cluster_metadata(&cluster.store);
    println!("real_server: {metadata:?}");
    assert!(metadata.use_cluster_id_membership);
    cluster.settings = json!({"cluster_id": metadata.cluster_id});
    let mut rust = cluster.start(Rust, "history", 2).await;
    let both = BTreeSet::from([SERVER_HISTORY.to_owned(), rust.address()]);
    wait("the frontend sees both hosts", async || {
        history_ring().await.as_ref() == Some(&both)
    })
    .await;
    assert_eq!(
        rust.members("history")
            .await
            .into_keys()
            .collect::<BTreeSet<_>>(),
        both
    );
    let matching = rust.members("matching").await;
    assert_eq!(matching.into_keys().collect::<Vec<_>>(), ["127.0.0.1:7235"]);

    // Both sides agree on membership in detail, too. The frontend above is another member than the
    // history host asked here, which may get the gossip about the Rust node later.
    let server = "127.0.0.1:6934";
    let start = Instant::now();
    let ours = loop {
        let ours = cluster.stats(&rust).await;
        let request = json!({});
        let limit = Duration::from_secs(5);
        let stats = cluster
            .channel
            .call_json(server, "ringpop", "/admin/stats", &request, limit);
        let theirs: Value = stats.await.unwrap();
        if ours["membership"] == theirs["membership"] {
            break ours;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "no agreement with the history host: {ours} {theirs}"
        );
        sleep(Duration::from_millis(200)).await;
    };
    println!(
        "real_server: the history host agrees after {:?}",
        start.elapsed()
    );
    assert_eq!(ours["membership"]["members"].as_array().unwrap().len(), 4);

    let shards: Vec<_> = all.iter().map(u64::to_string).collect();
    let owners = rust.lookup("history", shards, 1).await;
    let expected: BTreeSet<_> = all
        .iter()
        .zip(owners.as_array().unwrap())
        .filter(|(_, owner)| owner["hosts"][0] == SERVER_HISTORY)
        .map(|(shard, _)| *shard)
        .collect();
    assert!(expected.len() > 10 && expected.len() < SHARDS - 10);
    println!("real_server: the Go host should keep {expected:?}");
    wait("the Go host has exactly its shards", async || {
        loaded_shards().await.as_ref() == Some(&expected)
    })
    .await;

    // The server crashes and comes back.
    rust.events().await;
    history.kill().await.unwrap();
    assert_eq!(rust.change_of(SERVER_HISTORY).await, "removed");
    history = start_server("history");
    assert_eq!(rust.change_of(SERVER_HISTORY).await, "added");
    wait("the restarted Go host has exactly its shards", async || {
        loaded_shards().await.as_ref() == Some(&expected)
    })
    .await;

    rust.leave().await;
    wait("the Go host has all shards again", &owns_all).await;
    drop(history);
}
