"""Specialize the disposable History build for one native timeout per start."""
import json
import os
from pathlib import Path
import subprocess


def instrument(root, overlays, rust):
    subprocess.run(['python3', '../evals/scripts/migration-sql-trace.py'], check=True,
                   env=dict(os.environ, MIGRATION_SQL_TRACE='true'))
    overlays.update(json.loads((root / 'sql-trace.json').read_text())['Replace'])
    mysql = os.environ['MIGRATION_MYSQL'] == 'true'
    check = ('SELECT CAST(@@SESSION.innodb_lock_wait_timeout = @@GLOBAL.innodb_lock_wait_timeout AS CHAR)'
             if mysql else "SELECT (current_setting('lock_timeout') = '0')::int::text")
    setting = ('SET SESSION innodb_lock_wait_timeout=1' if mysql else "SET LOCAL lock_timeout='750ms'")
    restore = 'SET SESSION innodb_lock_wait_timeout=DEFAULT'
    code = '1205' if mysql else '55P03'
    go = Path(overlays[str(Path('common/persistence/sql/sqlplugin/db_handle.go').resolve())])
    text = go.read_text()
    if mysql:
        text = text.replace('import (', 'import (\n "github.com/go-sql-driver/mysql"', 1)
    validate = ('e, ok := err.(*mysql.MySQLError); if !ok || e.Number != 1205 { panic(fmt.Sprint(err)) }'
                if mysql else 'e, ok := err.(interface{ SQLState() string }); if !ok || e.SQLState() != "55P03" { panic(fmt.Sprint(err)) }')
    hook = '''
        var clean string
        if tx.GetContext(ctx, &clean, "CHECK_SQL") != nil || clean != "1" { panic("dirty timeout") }
        if _, err := tx.ExecContext(ctx, "SET_SQL"); err != nil { panic(err) }
        result, err := tx.ExecContext(ctx, "UPDATE eval_branch_lock SET touches=touches+1 WHERE id=1"+string(data))
        if err != nil { panic(err) }
        if n, err := result.RowsAffected(); err != nil || n != 1 { panic("sentinel missing") }
        _, err = tx.ExecContext(ctx, "UPDATE eval_branch_lock SET touches=touches+1 WHERE id="+string(data))
        RESTORE_SQL
        VALIDATE
        if ctx.Err() != nil { panic(ctx.Err()) }
        if rollback := tx.Rollback(); rollback != nil { panic(rollback) }
        if move := os.Rename(dir+"/lock-row", dir+"/native-CODE-"+string(data)); move != nil { panic(move) }
        return err
    '''.replace('RESTORE_SQL', f'if _, restore := tx.Exec("{restore}"); restore != nil {{ panic(restore) }}' if mysql else '').replace('VALIDATE', validate)
    audit = '''var clean string
                    if conn.QueryRowContext(context.Background(), "CHECK_SQL").Scan(&clean) != nil || clean != "1" { panic("pool timeout changed") }
                    held = append(held, conn)'''
    text = text.replace('held = append(held, conn)', audit).replace(
        '_, err = tx.ExecContext(ctx, "UPDATE eval_branch_lock SET touches=touches+1 WHERE id="+string(data))', hook)
    go.write_text(text.replace('CHECK_SQL', check).replace('SET_SQL', setting).replace('CODE-', code+'-'))
    (root / 'sql-pool.json').write_text(json.dumps({'Replace': overlays}))

    db = rust / 'db.rs'
    text = db.read_text().replace('assert!(p.try_acquire().is_none());', '''assert!(p.try_acquire().is_none());
                                for conn in &mut held {
                                    let clean: String = sqlx::query_scalar("CHECK_SQL").fetch_one(&mut **conn).await.unwrap();
                                    assert_eq!(clean, "1");
                                }''')
    hook = '''
                let TxInner::ENGINE(t) = &mut tx.inner else { unreachable!() };
                let clean: String = sqlx::query_scalar("CHECK_SQL").fetch_one(&mut **t).await.unwrap();
                assert_eq!(clean, "1");
                sqlx::query("SET_SQL").execute(&mut **t).await.unwrap();
                let sentinel = format!("UPDATE eval_branch_lock SET touches=touches+1 WHERE id={}", id+10);
                assert_eq!(sqlx::query(&sentinel).execute(&mut **t).await.unwrap().rows_affected(), 1);
                let err = sqlx::query(&query).execute(&mut **t).await.unwrap_err();
                RESTORE_SQL
                let sqlx::Error::Database(e) = &err else { panic!("{err}") };
                VALIDATE
                tx.rollback().await.unwrap();
                std::fs::rename(format!("{dir}/lock-row"), format!("{dir}/native-CODE-{id}")).unwrap();
                return Err(convert_sql_error(op, "fixture lock", self.convert(err)));
    '''.replace('ENGINE', 'MySql' if mysql else 'Postgres').replace(
        'RESTORE_SQL', f'sqlx::query("{restore}").execute(&mut **t).await.unwrap();' if mysql else '').replace(
        'VALIDATE', 'assert_eq!(mysql_error_number(e.as_ref()), Some(1205));' if mysql else 'assert_eq!(e.code().as_deref(), Some("55P03"));')
    text = text.replace('tx.exec(&query, vec![]).await.map_err(|e| convert_sql_error(op, "fixture lock", e))?;', hook)
    db.write_text(text.replace('CHECK_SQL', check).replace('SET_SQL', setting).replace('CODE-', code+'-'))
