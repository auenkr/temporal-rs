
struct HealthPeers(Vec<String>);

impl Hosts for HealthPeers {
    fn available_history(&self) -> Result<Vec<String>, ServiceError> {
        Ok(self.0.clone())
    }
    fn membership(&self) -> Result<MembershipInfo, ServiceError> { unreachable!() }
    fn history(&self, _: i32) -> Result<String, ServiceError> { unreachable!() }
}

#[tonic::async_trait]
impl HistoryService for HealthPeers {
    async fn deep_health_check(&self, request: Request<history::DeepHealthCheckRequest>)
        -> Result<Response<history::DeepHealthCheckResponse>, Status>
    {
        use temporal_proto::temporal::server::api::{enums::v1::HealthState, health::v1::HealthCheck};
        let address = request.into_inner().host_address;
        if address.starts_with('0') {
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        }
        let kind = address.as_bytes()[2];
        if kind == b'e' {
            return Err(Status::unavailable("peer unavailable"));
        }
        let up = HealthState::Serving as i32;
        let down = HealthState::NotServing as i32;
        let state = if kind == b'd' { down } else { up };
        Ok(Response::new(history::DeepHealthCheckResponse {
            state,
            unenforced_state: if kind == b's' { down } else { state },
            checks: vec![HealthCheck {
                check_type: "probe".into(), message: address, state, enforced: kind != b's',
                ..Default::default()
            }],
            ..Default::default()
        }))
    }
}

#[tokio::test]
async fn paired_admin_health() {
    use prost::Message;
    let dir = std::path::PathBuf::from(std::env::var_os("HEALTH_DIR").unwrap());
    let mut reordered = 0;
    for (name, kinds) in [
        ("empty", ""), ("healthy", "hhhh"), ("below", "hdhh"), ("equal", "hddh"),
        ("above", "hddd"), ("soft-below", "hshh"), ("soft-equal", "hssh"),
        ("soft-above", "hsss"), ("mixed", "hdsh"), ("unreachable", "hehh"),
        ("unreachable-equal", "heeh"), ("unreachable-soft", "hesh"),
    ] {
        let bytes = std::fs::read(dir.join(format!("{name}.pb"))).unwrap();
        let mut go = DeepHealthCheckResponse::decode(bytes.as_slice()).unwrap();
        let hosts = Arc::new(HealthPeers(kinds.chars().enumerate()
            .map(|(i, kind)| format!("{i}-{kind}")).collect()));
        let peers = Arc::new(Peers::default());
        let parts = Parts {
            registry: testing::Store::new(vec![testing::namespace(NAMESPACE, CURRENT)]).registry(),
            current_cluster: CURRENT.into(), shard_count: 4, history: hosts.clone(),
            matching: peers.clone(), scheduler: peers.clone(), operator: peers.clone(),
            frontend: peers.clone(), stores: visibility::stores_with(Arc::default()),
            hosts: hosts.clone(), database: peers,
        };
        let handler: Arc<dyn AdminService> = Arc::new(AdminHandler::new(&testing::config(&[]), parts));
        let mut rust = handler.deep_health_check(Request::new(DeepHealthCheckRequest::default()))
            .await.unwrap().into_inner();
        let addresses = |r: &DeepHealthCheckResponse| r.services[0].hosts.iter()
            .map(|h| h.address.clone()).collect::<Vec<_>>();
        let left = addresses(&go);
        let right = addresses(&rust);
        assert_eq!(right, hosts.0);
        reordered += usize::from(left != right);
        println!("PAIR {name} state={} all={} go={left:?} rust={right:?}", rust.state, rust.unenforced_state);
        std::fs::write(dir.join(format!("{name}.rust.pb")), rust.encode_to_vec()).unwrap();
        for response in [&mut go, &mut rust] {
            response.services[0].hosts.sort_by(|a, b| a.address.cmp(&b.address));
        }
        assert_eq!(go, rust, "{name}");
    }
    println!("ORDER_DIFFERENCES {reordered}");
    assert!(reordered > 0);
}
