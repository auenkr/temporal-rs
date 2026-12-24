use async_trait::async_trait;
use tonic::{Code, Status};

use super::*;
use crate::client::{Connection, Options, Target, Token, TokenProvider};
use crate::testing::{Authority, Pair, Server, base64, check};

fn server_tls(pair: &Pair, clients: Option<&Authority>) -> ServerTls {
    ServerTls {
        cert_data: base64(&pair.cert),
        key_data: base64(&pair.key),
        client_ca_data: clients.iter().map(|a| base64(&a.pem)).collect(),
        require_client_auth: clients.is_some(),
        ..ServerTls::default()
    }
}

fn client_tls(authority: &Authority, name: &str) -> ClientTls {
    ClientTls {
        root_ca_data: vec![base64(&authority.pem)],
        server_name: name.into(),
        ..ClientTls::default()
    }
}

fn provider(settings: RootTls) -> Arc<TlsProvider> {
    TlsProvider::new(settings, &metrics::Handler::noop()).unwrap()
}

fn connect(server: &Server, tls: Option<ClientSide>) -> Connection {
    let options = Options {
        tls,
        ..Options::default()
    };
    Connection::new(Target::Host(server.address.to_string()), options).unwrap()
}

#[tokio::test]
async fn no_tls_by_default() {
    let provider = provider(RootTls::default());
    assert!(provider.internode_server().unwrap().is_none());
    assert!(provider.frontend_server().unwrap().is_none());
    assert!(provider.internode_client().unwrap().is_none());
    assert!(provider.frontend_client().unwrap().is_none());
    assert!(provider.remote_cluster_client("host").unwrap().is_none());
}

#[tokio::test]
async fn both_sides_authenticate() {
    let authority = Authority::new("internode");
    let settings = |authority: &Authority, trusted: &Authority| RootTls {
        internode: GroupTls {
            server: server_tls(&authority.issue("node.test"), Some(trusted)),
            client: client_tls(trusted, "node.test"),
            ..GroupTls::default()
        },
        ..RootTls::default()
    };
    let good = provider(settings(&authority, &authority));
    let server = Server::start(good.internode_server().unwrap()).await;
    let client = good.internode_client().unwrap();
    check(&connect(&server, client.clone())).await.unwrap();
    let peer = server.seen.lock().unwrap()[0].1.clone();
    assert_eq!(peer.certificates.unwrap().len(), 1);

    // The client does not present a certificate that the server trusts.
    let stranger = provider(settings(&Authority::new("other"), &authority));
    let stranger = stranger.internode_client().unwrap();
    assert!(check(&connect(&server, stranger)).await.is_err());
    // The client does not trust the server.
    let distrustful = provider(settings(&authority, &Authority::new("other")));
    let distrustful = distrustful.internode_client().unwrap();
    let error = check(&connect(&server, distrustful)).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert!(error.message().contains("handshake failed"), "{error}");
    // Another name.
    let mut other_name = client.unwrap();
    other_name.server_name = Some("other.test".into());
    assert!(check(&connect(&server, Some(other_name))).await.is_err());
    // No TLS at all.
    assert!(check(&connect(&server, None)).await.is_err());
    assert_eq!(server.count(), 1);
}

#[tokio::test]
async fn follows_changed_files() {
    let directory = tempfile::tempdir().unwrap();
    let path = |name: &str| directory.path().join(name).to_str().unwrap().to_owned();
    let write = |authority: &Authority| {
        let pair = authority.issue("node.test");
        std::fs::write(path("cert"), pair.cert).unwrap();
        std::fs::write(path("key"), pair.key).unwrap();
    };
    let (old, new) = (Authority::new("old"), Authority::new("new"));
    write(&old);
    let provider_for = |client: ClientTls| {
        provider(RootTls {
            internode: GroupTls {
                server: ServerTls {
                    cert_file: path("cert"),
                    key_file: path("key"),
                    ..ServerTls::default()
                },
                client,
                ..GroupTls::default()
            },
            refresh_interval: Duration::from_millis(20),
            ..RootTls::default()
        })
    };
    let first = provider_for(client_tls(&old, "node.test"));
    let server = Server::start(first.internode_server().unwrap()).await;
    check(&connect(&server, first.internode_client().unwrap()))
        .await
        .unwrap();
    let second = provider_for(client_tls(&new, "node.test"));
    let client = second.internode_client().unwrap();
    assert!(check(&connect(&server, client.clone())).await.is_err());
    write(&new);
    for _ in 0..200 {
        if check(&connect(&server, client.clone())).await.is_ok() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    panic!("the server still uses the old certificate");
}

#[tokio::test]
async fn hosts_have_their_own_certificates() {
    let (default, special) = (Authority::new("default"), Authority::new("special"));
    let provider = provider(RootTls {
        frontend: GroupTls {
            server: server_tls(&default.issue("default.test"), None),
            per_host_overrides: BTreeMap::from([(
                "Special.test".into(),
                server_tls(&special.issue("special.test"), Some(&special)),
            )]),
            ..GroupTls::default()
        },
        // Only to get clients for each host.
        remote_clusters: [(&default, "default.test"), (&special, "special.test")]
            .map(|(authority, name)| {
                let group = GroupTls {
                    server: server_tls(&authority.issue("client"), Some(authority)),
                    client: client_tls(authority, name),
                    ..GroupTls::default()
                };
                (name.to_owned(), group)
            })
            .into(),
        ..RootTls::default()
    });
    let server = Server::start(provider.frontend_server().unwrap()).await;
    for (name, certificates) in [("default.test", 0), ("special.test", 1)] {
        let client = provider.remote_cluster_client(name).unwrap();
        check(&connect(&server, client)).await.unwrap();
        let peer = server.seen.lock().unwrap().last().unwrap().1.clone();
        assert_eq!(peer.certificates.unwrap().len(), certificates, "{name}");
    }
}

struct Fixed(&'static str);

#[async_trait]
impl TokenProvider for Fixed {
    async fn token(&self, _: &str) -> Result<String, Status> {
        Ok(self.0.into())
    }
}

#[tokio::test]
async fn sends_tokens() {
    let authority = Authority::new("remote");
    let provider = provider(RootTls {
        internode: GroupTls {
            server: server_tls(&authority.issue("node.test"), None),
            client: client_tls(&authority, "node.test"),
            ..GroupTls::default()
        },
        ..RootTls::default()
    });
    let server = Server::start(provider.internode_server().unwrap()).await;
    let with_token = |token, required| {
        let options = Options {
            tls: provider.internode_client().unwrap(),
            token: Some(Token {
                provider: Some(Arc::new(Fixed(token))),
                header: http::header::AUTHORIZATION,
                required,
            }),
            ..Options::default()
        };
        Connection::new(Target::Host(server.address.to_string()), options).unwrap()
    };
    check(&with_token("secret", true)).await.unwrap();
    check(&with_token("", false)).await.unwrap();
    let error = check(&with_token("", true)).await.unwrap_err();
    assert_eq!(error.code(), Code::Unauthenticated);
    let seen = server.seen.lock().unwrap();
    assert_eq!(seen[0].0.get("authorization").unwrap(), "Bearer secret");
    assert!(seen[1].0.get("authorization").is_none());
    assert_eq!(seen.len(), 2);
}

#[tokio::test]
async fn finds_expiring_certificates() {
    let authority = Authority::new("ca");
    let provider = provider(RootTls {
        internode: GroupTls {
            server: server_tls(&authority.issue("node.test"), Some(&authority)),
            ..GroupTls::default()
        },
        ..RootTls::default()
    });
    // rcgen's certificates are valid until the year 4096.
    let found = provider.expirations(Duration::from_hours(24)).unwrap();
    assert!(found.expired.is_empty() && found.expiring.is_empty());
}

#[test]
fn remote_clusters_by_pattern() {
    let keys = ["*", "*.test", "a.*.test", "a.b.test"].map(String::from);
    let find = |host| match_remote_cluster(host, keys.iter()).unwrap().as_str();
    assert_eq!(find("a.b.test"), "a.b.test");
    assert_eq!(find("a.c.test"), "a.*.test");
    assert_eq!(find("c.test"), "*.test");
    assert_eq!(find("other"), "*");
    assert!(match_remote_cluster("other", keys[1..].iter()).is_none());
    assert!(glob(b"a?c*", b"abcd") && !glob(b"a?c", b"ac") && !glob(b"*", b"a/b"));
}

#[test]
fn rejects_contradictions() {
    let invalid = |server: ServerTls| {
        validate(&RootTls {
            frontend: GroupTls {
                server,
                ..GroupTls::default()
            },
            ..RootTls::default()
        })
        .unwrap_err()
    };
    let both = ServerTls {
        cert_file: "a".into(),
        cert_data: "b".into(),
        ..ServerTls::default()
    };
    assert_eq!(
        invalid(both),
        "cannot specify CertFile and CertData at the same time"
    );
    let empty = ServerTls {
        client_ca_files: vec![" ".into()],
        ..ServerTls::default()
    };
    assert_eq!(
        invalid(empty),
        "invalid ServerTLS.ClientCAFiles: CA cannot be empty string"
    );
}
