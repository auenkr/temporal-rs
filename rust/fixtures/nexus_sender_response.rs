// Included only in the disposable sender build, immediately after send().
// Observe the response without consuming its body or changing retry decisions.
{
    use std::io::Write;
    if let Some(path) = std::env::var_os("RESPONSE_FILE") {
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .expect("sender response ledger");
        match &response {
            Ok(reply)
                if reply.url().scheme() == "https"
                    && reply.url().host_str() == Some("127.0.0.1")
                    && reply.url().port() == Some(7243) =>
            {
                writeln!(
                    file,
                    "{} retryHeaders={}",
                    reply.status().as_u16(),
                    reply.headers().get_all("nexus-request-retryable").iter().count()
                )
                .expect("record callback status");
            }
            _ => writeln!(file, "transport failure").expect("record transport failure"),
        }
    }
}
