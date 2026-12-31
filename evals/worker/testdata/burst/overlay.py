"""Instrument the two existing loopback Worker fixtures in an Actions checkout."""
from pathlib import Path
import os

if os.environ.get('GITHUB_ACTIONS') != 'true':
    raise SystemExit('Actions only')


def edit(path, old, new):
    text = path.read_text()
    if text.count(old) != 1:
        raise ValueError(old)
    path.write_text(text.replace(old, new))


go = Path('evals/worker/testdata/activityheartbeat/main.go')
edit(go, '"net"', '''"net"
    "os"
    "google.golang.org/grpc/stats"''')
edit(go, 'func main() {', '''type counter struct{}
type heartbeatKey struct{}
func (counter) TagRPC(ctx context.Context, i *stats.RPCTagInfo) context.Context {
    return context.WithValue(ctx, heartbeatKey{}, strings.HasSuffix(i.FullMethodName, "/RecordActivityTaskHeartbeat"))
}
func (counter) HandleRPC(ctx context.Context, s stats.RPCStats) {
    if _, ok := s.(*stats.Begin); ok && ctx.Value(heartbeatKey{}) == true { fmt.Println("send", time.Now().UnixMilli()) }
}
func (counter) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (counter) HandleConn(context.Context, stats.ConnStats) {}
func main() {''')
edit(go, 'for _, name := range names {', 'for _, name := range []string{"buffered-failure"} {')
edit(go, 'heartbeat := time.Second', 'heartbeat := 60*time.Second')
edit(go, 'HostPort: listener.Addr().String(), Namespace: "test"', '''HostPort: os.Getenv("RELAY"), Namespace: "test",
            ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{grpc.WithStatsHandler(counter{})}}''')
edit(go, 'server := grpc.NewServer()', '''fmt.Println("listen", listener.Addr().String())
        server := grpc.NewServer()''')
edit(go, 'f.add(fmt.Sprintf("stored %d", number))', '''fmt.Printf("stored%d %d\\n", number, time.Now().UnixMilli())
    f.add(fmt.Sprintf("stored %d", number))''')
edit(go, 'if strings.HasSuffix(f.name, "failure") {', '''fmt.Println("ready", time.Now().UnixMilli())
    var proceed string
    if _, err := fmt.Scanln(&proceed); err != nil || proceed != "fail" { panic("barrier") }
    fmt.Println("fail", time.Now().UnixMilli())
    if strings.HasSuffix(f.name, "failure") {''')
edit(go, '20 * time.Second', '50 * time.Second')

root = Path('rust/crates/temporal-workflow')
fixture = root / 'tests/activity_heartbeat.rs'
edit(fixture, 'let address = listener.local_addr().unwrap();', '''println!("listen {}", listener.local_addr().unwrap());
    let address = std::env::var("RELAY").unwrap();''')
edit(fixture, 'Case::Refusal | Case::RetryFailure => 5,', '''Case::BufferedFailure => 60,
            Case::Refusal | Case::RetryFailure => 5,''')
edit(fixture, 'Duration::from_secs(20)', 'Duration::from_secs(50)')
now = 'std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()'
edit(fixture, 'self.0.add(format!("stored {number}"));', '''println!("stored{number} {}", ''' + now + ''');
        self.0.add(format!("stored {number}"));''')
edit(fixture, 'if matches!(case, Case::Failure | Case::Completion) {', '''if case == Case::BufferedFailure {
                println!("ready {}", ''' + now + ''');
                tokio::task::spawn_blocking(|| {
                    let mut line = String::new();
                    std::io::stdin().read_line(&mut line).unwrap();
                    assert_eq!(line.trim(), "fail");
                }).await.unwrap();
                println!("fail {}", ''' + now + ''');
            }
            if matches!(case, Case::Failure | Case::Completion) {''')
with fixture.open('a') as out:
    out.write('''
#[tokio::test]
async fn burst_probe() {
    let events = run("burst", Case::BufferedFailure).await;
    assert!(events.starts_with("stored 1") && events.ends_with("ended failed"));
}
''')

rpc = root / 'src/worker/rpc.rs'
edit(rpc, 'let mut attempt = 0;', '''let mut reserved = false;
    let boundary = initial_ms == 400 && cap == Duration::from_millis(4800) && timeout == CALL_TIMEOUT;
    let policy = std::env::var("POLICY").unwrap_or_default();
    let candidate = boundary && matches!(policy.as_str(), "reserve" | "stagger" | "random");
    let mut attempt = 0;''')
edit(rpc, 'let error = match send(left).await {', '''if boundary { println!("send {}", ''' + now + '''); }
        let error = match send(left).await {''')
cutoff = 'if Instant::now() + delay >= deadline {'
edit(rpc, cutoff, cutoff + '''
            if candidate && !reserved && Code::from(error.status().code) == Code::Unavailable
                && deadline.saturating_duration_since(Instant::now()) >= Duration::from_millis(1200)
            {
                reserved = true;
                let margin = if matches!(policy.as_str(), "stagger" | "random") {
                    std::env::var("MARGIN_MS").unwrap().parse::<u64>().unwrap()
                } else { 1000 };
                tokio::time::sleep_until(deadline - Duration::from_millis(margin)).await;
                if Instant::now() < deadline {
                    println!("reserve {}", ''' + now + ''');
                    continue;
                }
            }''')
