for ns in &changed {
    if ns.name().starts_with("restore-") && ns.failover_version() == 2 {
        eprintln!("M5_CACHE rust {} {} {}", ns.name(), self.refresh_interval.get().to_std().as_millis(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos());
    }
}
