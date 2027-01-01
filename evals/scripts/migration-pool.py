"""Actions-only build overlays for the History process's actual SQL pool."""
import json
import os
from pathlib import Path

if os.getenv('GITHUB_ACTIONS') != 'true' or os.getenv('MIGRATION_SQL_POOL') != 'true':
    raise RuntimeError('expected isolated SQL pool comparison')
root = Path(os.environ['RUNNER_TEMP'])
sql = Path('common/persistence/sql')
overlays = {}
locks = os.getenv("MIGRATION_SQL_LOCK") == "true"


def replace(path, before, after, suffix=''):
    text = path.read_text()
    if text.count(before) != 1:
        raise RuntimeError(f'unexpected pool instrumentation site {path}')
    text = text.replace(before, after) + suffix
    if locks:
        text = text.replace('"early", "late", "reuse", "audit"', '"audit"')
    if os.getenv("MIGRATION_SQL_HANDSHAKE") == "true":
        text = text.replace('"early", "late", "reuse"', '"resume", "expire", "cancel"')
    if os.getenv("MIGRATION_SQL_MIXED") == "true":
        waves = ", ".join(json.dumps(f"wave{i}") for i in range(6))
        text = text.replace('"early", "late", "reuse"', waves)
    if path.suffix == '.go':
        target = root / f'pool-{len(overlays)}.go'
        target.write_text(text)
        overlays[str(path.resolve())] = str(target)
    else:
        path.write_text(text)


site = 'return m.txExecute(ctx, "AppendHistoryNodes",'
replace(sql / 'history_store.go', site, 'ctx = context.WithValue(ctx, sqlplugin.PoolProbe{}, true)\n' + site)
for plugin in ('mysql', 'postgresql'):
    site = ('x' if plugin == 'mysql' else '') + 'tx, err := db.BeginTxx(ctx, nil)'
    hook = ""
    if locks:
        tx = "xtx" if plugin == "mysql" else "tx"
        hook = f"\nif err == nil {{ err = sqlplugin.LockBranch(ctx, {tx}) }}"
    replace(sql / "sqlplugin" / plugin / "db.go", site, "sqlplugin.ProbeBranch(ctx, db)\n" + site + hook)
replace(sql / 'sqlplugin/db_handle.go', 'import (', 'import (\n "os"\n "fmt"', r'''
type PoolProbe struct{}
func LockBranch(ctx context.Context, tx *sqlx.Tx) error {
    dir := os.Getenv("EVAL_HISTORY_POOL")
    if dir == "" || ctx.Value(PoolProbe{}) == nil { return nil }
    data, err := os.ReadFile(dir+"/lock-row")
    if os.IsNotExist(err) { return nil }
    if err == nil && len(data) == 1 && data[0] >= '1' && data[0] <= '6' {
        _, err = tx.ExecContext(ctx, "UPDATE eval_branch_lock SET touches=touches+1 WHERE id="+string(data))
    } else if err == nil { err = fmt.Errorf("unexpected lock fixture row") }
    if err != nil { _ = tx.Rollback() }
    return err
}
var poolOnce sync.Once
func ProbeBranch(ctx context.Context, db *sqlx.DB) {
    dir := os.Getenv("EVAL_HISTORY_POOL")
    if dir == "" || ctx.Value(PoolProbe{}) == nil { return }
    poolOnce.Do(func() {
        db.SetMaxOpenConns(4)
        go func() {
            for _, round := range []string{"early", "late", "reuse", "audit"} {
                base := dir + "/" + round
                wait := func(path string) {
                    for { if _, err := os.Stat(path); err == nil { return }; time.Sleep(5*time.Millisecond) }
                }
                wait(base+".hold")
                var held []*sql.Conn
                for len(held) < 4 {
                    conn, err := db.Conn(context.Background()); if err != nil { panic(err) }
                    held = append(held, conn)
                }
                stats := db.Stats()
                if stats.InUse != 4 || stats.MaxOpenConnections != 4 { panic("pool capacity") }
                os.WriteFile(base+".held", nil, 0600)
                if round != "audit" {
                    wait(base+".branch")
                    for db.Stats().WaitCount <= stats.WaitCount { time.Sleep(5*time.Millisecond) }
                    os.WriteFile(base+".waiting", nil, 0600)
                }
                if len(round) >= 4 && round[:4] == "wave" {
                    wait(base+".one")
                    if err := held[0].Close(); err != nil { panic(err) }
                    held = held[1:]
                }
                wait(base+".release")
                for _, conn := range held {
                    if round == "resume" || round == "expire" || round == "cancel" {
                        err := conn.Raw(func(any) error { return driver.ErrBadConn })
                        if err != driver.ErrBadConn { panic("expected retired SQL connection") }
                    } else if err := conn.Close(); err != nil { panic(err) }
                }
                os.WriteFile(base+".done", nil, 0600)
            }
        }()
    })
    for _, round := range []string{"early", "late", "reuse"} {
        base := dir + "/" + round
        if _, err := os.Stat(base+".held"); err == nil && db.Stats().InUse == 4 {
            if _, err := os.Stat(base+".release"); os.IsNotExist(err) {
                if err := os.WriteFile(base+".branch", nil, 0600); err != nil { panic(fmt.Sprint(err)) }
            }
        }
    }
}
''')
(root / 'sql-pool.json').write_text(json.dumps({'Replace': overlays}))
rust = Path('../rust/crates/temporal-persistence/src/sql')
site = 'fn max_connections(cfg: &Sql, default: u32) -> Result<u32> {'
replace(rust / 'config.rs', site, site + '\n if std::env::var_os("EVAL_HISTORY_POOL").is_some() { return Ok(4); }')
site = 'pub(super) async fn begin_new_branch(&self, op: &str) -> Result<Tx<\'_>> {'
replace(rust / 'db.rs', site, site + r'''
        if let Ok(dir) = std::env::var("EVAL_HISTORY_POOL") {
            static ONCE: std::sync::Once = std::sync::Once::new();
            ONCE.call_once(|| {
                let pool = self.pool();
                let root = dir.clone();
                tokio::spawn(async move {
                    async fn wait(path: String) {
                        while !std::path::Path::new(&path).exists() {
                            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                        }
                    }
                    macro_rules! drive {
                        ($pool:expr) => {{
                            let p = $pool;
                            assert_eq!(p.options().get_max_connections(), 4);
                            for round in ["early", "late", "reuse", "audit"] {
                                let base = format!("{root}/{round}");
                                wait(format!("{base}.hold")).await;
                                let mut held = Vec::new();
                                for _ in 0..4 { held.push(p.acquire().await.unwrap()); }
                                assert!(p.try_acquire().is_none());
                                std::fs::write(format!("{base}.held"), []).unwrap();
                                if round.starts_with("wave") {
                                    wait(format!("{base}.one")).await;
                                    drop(held.pop().unwrap());
                                }
                                wait(format!("{base}.release")).await;
                                if matches!(round, "resume" | "expire" | "cancel") {
                                    for conn in held { conn.close().await.unwrap(); }
                                } else { drop(held); }
                                std::fs::write(format!("{base}.done"), []).unwrap();
                            }
                        }};
                    }
                    match pool { Pool::MySql(p) => drive!(p), Pool::Postgres(p) => drive!(p), _ => unreachable!() }
                });
            });
        }
''')
for driver in ('Postgres', 'MySql'):
    site = f'Pool::{driver}(p) => {{\n                let conn = p.acquire_fail_on_refused().await.map_err(failure)?;'
    replace(rust / 'db.rs', site, f'Pool::{driver}(p) => {{\n' + r'''
                let mut acquire = std::pin::pin!(p.acquire_fail_on_refused());
                let conn = std::future::poll_fn(|cx| {
                    let result = std::future::Future::poll(acquire.as_mut(), cx);
                    if result.is_pending() && let Ok(dir) = std::env::var("EVAL_HISTORY_POOL") {
                        for round in ["early", "late", "reuse"] {
                            let base = format!("{dir}/{round}");
                            if std::path::Path::new(&format!("{base}.held")).exists() && !std::path::Path::new(&format!("{base}.release")).exists() {
                                std::fs::write(format!("{base}.waiting"), []).unwrap();
                            }
                        }
                    }
                    result
                }).await.map_err(failure)?;
''')
if locks:
    site = 'Ok(Tx { db: self, inner })\n    }\n\n    pub async fn begin(&self, op:'
    replace(rust / 'db.rs', site, r'''
        let mut tx = Tx { db: self, inner };
        if let Ok(dir) = std::env::var("EVAL_HISTORY_POOL") {
            let path = format!("{dir}/lock-row");
            if std::path::Path::new(&path).exists() {
                let id = std::fs::read_to_string(path).unwrap().parse::<u8>().unwrap();
                assert!((1..=6).contains(&id));
                let query = format!("UPDATE eval_branch_lock SET touches=touches+1 WHERE id={id}");
                tx.exec(&query, vec![]).await.map_err(|e| convert_sql_error(op, "fixture lock", e))?;
            }
        }
        Ok(tx)
    }

    pub async fn begin(&self, op:''')
if os.getenv('MIGRATION_SQL_NATIVE') == 'true':
    from migration_native import instrument
    instrument(root, overlays, rust)
