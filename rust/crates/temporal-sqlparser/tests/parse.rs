//! The cases of `parse_test.go` and `precedence_test.go` for the statements this crate parses.

use temporal_sqlparser::{Expr, ParseError, Select, SelectExpr, parse};

#[test]
fn valid() {
    let mut wrong = Vec::new();
    for (input, output) in VALID {
        let output = if output.is_empty() { input } else { output };
        match parse(input) {
            Ok(select) => {
                let shown = select.to_string();
                if shown != *output {
                    wrong.push(format!("{input}\n  gives {shown}\n  not   {output}"));
                } else if parse(output).as_ref() != Ok(&select) {
                    // Go's test does not check this.
                    wrong.push(format!("{output}: parses to another tree than {input}"));
                }
            }
            Err(e) => wrong.push(format!("{input}: {e}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn errors() {
    let nested = |n: usize| format!("select({}", "F(".repeat(n));
    let cases = [
        ("select $ from t", "syntax error at position 9 near '$'"),
        ("select : from t", "syntax error at position 9 near ':'"),
        ("select 0xH from t", "syntax error at position 10 near '0x'"),
        (
            "select x'78 from t",
            "syntax error at position 12 near '78'",
        ),
        (
            "select x'777' from t",
            "syntax error at position 14 near '777'",
        ),
        (
            "select * from t where :1 = 2",
            "syntax error at position 24 near ':'",
        ),
        (
            "select * from t where :. = 2",
            "syntax error at position 24 near ':'",
        ),
        (
            "select * from t where ::1 = 2",
            "syntax error at position 25 near '::'",
        ),
        (
            "select * from t where ::. = 2",
            "syntax error at position 25 near '::'",
        ),
        (&nested(231), "max nesting level reached at position 406"),
        (&nested(198), "syntax error at position 404"),
        (
            &format!("select {}1 from t", "~".repeat(300)),
            "max nesting level reached at position 208",
        ),
        (
            &format!("select 1 from t where {}1", "not ".repeat(300)),
            "max nesting level reached at position 822 near 'not'",
        ),
        (
            &format!("select 1 from t where {}a=1", "a=1 and ".repeat(1000)),
            "max ast depth reached",
        ),
        // Not from Go's tests: must not overflow the stack.
        (
            &format!("select 1 from t where {}a=1", "a=1 or ".repeat(200_000)),
            "max ast depth reached",
        ),
        ("select database", "syntax error at position 16"),
        (
            "select mod from t",
            "syntax error at position 16 near 'from'",
        ),
        (
            "select 1 from t where div 5",
            "syntax error at position 26 near 'div'",
        ),
        (
            "select 1 from t where binary",
            "syntax error at position 29",
        ),
        (
            "select /* reserved keyword as unqualified column */ * from t where key = 'test'",
            "syntax error at position 71 near 'key'",
        ),
        (
            "select /* vitess-reserved keyword as unqualified column */ * from t where escape = 'test'",
            "syntax error at position 81 near 'escape'",
        ),
        ("select 'aa", "syntax error at position 11 near 'aa'"),
        ("select 'aa\\", "syntax error at position 12 near 'aa'"),
        ("select /* aa", "syntax error at position 13 near '/* aa'"),
    ];
    for (input, output) in cases {
        let shown = &input[..input.len().min(100)];
        assert_eq!(
            parse(input),
            Err(ParseError::Syntax(output.into())),
            "{shown}"
        );
    }
}

#[test]
fn unsupported() {
    for input in [
        "select 1 from t union select 1 from t",
        "select 1 from t where a = ((select a from b) union (select a from c))",
        "select 1 from a join b",
        "select 1 from t1 straight_join t2",
        "select 1 from t1 straight_join t2 on a = b",
        "select 1 from a, b",
        "select 1 from (select 1 from a) as b",
        "select case when a = b then c end from t",
        "select next value from t",
        "update a set b = 3",
        "(select 1 from t)",
    ] {
        assert!(
            matches!(parse(input), Err(ParseError::Unsupported(_))),
            "{input}"
        );
    }
}

#[test]
fn depth_limit() {
    // Select, where, n times and, comparison, column, table name, identifier.
    let query = |n: usize| format!("select 1 from t where {}a=1", "a=1 and ".repeat(n));
    assert!(parse(&query(994)).is_ok());
    assert!(parse(&query(995)).is_err());
}

fn filter(sql: &str) -> Expr {
    parse(sql).unwrap().filter.unwrap()
}

fn first(select: Select) -> Expr {
    match select.exprs.into_iter().next() {
        Some(SelectExpr::Aliased { expr, .. }) => expr,
        other => panic!("{other:?}"),
    }
}

/// With parentheses that show the tree.
fn readable(expr: &Expr) -> String {
    match expr {
        Expr::Or(l, r) => format!("({} or {})", readable(l), readable(r)),
        Expr::And(l, r) => format!("({} and {})", readable(l), readable(r)),
        Expr::Binary {
            left,
            operator,
            right,
        } => format!("({} {operator} {})", readable(left), readable(right)),
        Expr::Is { expr, operator } => format!("({} {operator})", readable(expr)),
        Expr::Not(expr) => format!("(not {})", readable(expr)),
        expr => expr.to_string(),
    }
}

#[test]
fn precedence() {
    for (input, output) in [
        ("a=b and c=d or e=f", "((a = b and c = d) or e = f)"),
        ("a=b or c=d and e=f", "(a = b or (c = d and e = f))"),
        ("a+b is true", "((a + b) is true)"),
        ("a=1 and b=2 is true", "(a = 1 and (b = 2 is true))"),
        ("(a=1 and b=2) is true", "((a = 1 and b = 2) is true)"),
        // Not from Go's tests.
        (
            "not a=1 and not b is null",
            "((not a = 1) and (not (b is null)))",
        ),
        ("a or b or c", "((a or b) or c)"),
    ] {
        let sql = format!("select * from a where {input}");
        assert_eq!(readable(&filter(&sql)), output, "{input}");
    }
    for (input, output) in [
        ("1+2*3", "(1 + (2 * 3))"),
        ("1*2+3", "((1 * 2) + 3)"),
        // Not from Go's tests.
        ("1-2-3", "((1 - 2) - 3)"),
        ("a|b&c<<d^e", "(a | (b & (c << (d ^ e))))"),
    ] {
        let select = parse(&format!("select {input} from a")).unwrap();
        assert_eq!(readable(&first(select)), output, "{input}");
    }
}

/// Input and formatted output, which is empty if it is the same.
#[rustfmt::skip]
const VALID: &[(&str, &str)] = &[
    ("select 1", "select 1 from dual"),
    ("select 1 from t", ""),
    ("select .1 from t", ""),
    ("select 1.2e1 from t", ""),
    ("select 1.2e+1 from t", ""),
    ("select 1.2e-1 from t", ""),
    ("select 08.3 from t", ""),
    ("select -1 from t where b = -2", ""),
    ("select - -1 from t", "select 1 from t"),
    ("select 1 from t // aa\n", "select 1 from t"),
    ("select 1 from t -- aa\n", "select 1 from t"),
    ("select 1 from t # aa\n", "select 1 from t"),
    ("select 1 --aa\nfrom t", "select 1 from t"),
    ("select 1 #aa\nfrom t", "select 1 from t"),
    ("select /* simplest */ 1 from t", ""),
    ("select /* double star **/ 1 from t", ""),
    ("select /* double */ /* comment */ 1 from t", ""),
    ("select /* back-quote keyword */ `By` from t", ""),
    ("select /* back-quote num */ `2a` from t", ""),
    ("select /* back-quote . */ `a.b` from t", ""),
    ("select /* back-quote back-quote */ `a``b` from t", ""),
    ("select /* back-quote unnecessary */ 1 from `t`", "select /* back-quote unnecessary */ 1 from t"),
    ("select /* back-quote idnum */ 1 from `a1`", "select /* back-quote idnum */ 1 from a1"),
    ("select /* @ */ @@a from b", ""),
    ("select /* \\0 */ '\\0' from a", ""),
    ("select 1 /* drop this comment */ from t", "select 1 from t"),
    ("select /* distinct */ distinct 1 from t", ""),
    ("select /* straight_join */ straight_join 1 from t", ""),
    ("select /* for update */ 1 from t for update", ""),
    ("select /* lock in share mode */ 1 from t lock in share mode", ""),
    ("select /* select list */ 1, 2 from t", ""),
    ("select /* * */ * from t", ""),
    ("select /* a.* */ a.* from t", ""),
    ("select /* a.b.* */ a.b.* from t", ""),
    ("select /* column alias */ a b from t", "select /* column alias */ a as b from t"),
    ("select /* column alias with as */ a as b from t", ""),
    ("select /* keyword column alias */ a as `By` from t", ""),
    ("select /* column alias as string */ a as \"b\" from t", "select /* column alias as string */ a as b from t"),
    ("select /* column alias as string without as */ a \"b\" from t", "select /* column alias as string without as */ a as b from t"),
    ("select /* a.* */ a.* from t", ""),
    ("select /* `By`.* */ `By`.* from t", ""),
    ("select /* select with bool expr */ a = b from t", ""),
    ("select /* table alias */ 1 from t t1", "select /* table alias */ 1 from t as t1"),
    ("select /* table alias with as */ 1 from t as t1", ""),
    ("select /* string table alias */ 1 from t as 't1'", "select /* string table alias */ 1 from t as t1"),
    ("select /* string table alias without as */ 1 from t 't1'", "select /* string table alias without as */ 1 from t as t1"),
    ("select /* keyword table alias */ 1 from t as `By`", ""),
    ("select /* s.t */ 1 from s.t", ""),
    ("select /* keyword schema & table name */ 1 from `By`.`bY`", ""),
    ("select /* where */ 1 from t where a = b", ""),
    ("select /* and */ 1 from t where a = b and a = c", ""),
    ("select /* && */ 1 from t where a = b && a = c", "select /* && */ 1 from t where a = b and a = c"),
    ("select /* or */ 1 from t where a = b or a = c", ""),
    ("select /* || */ 1 from t where a = b || a = c", "select /* || */ 1 from t where a = b or a = c"),
    ("select /* not */ 1 from t where not a = b", ""),
    ("select /* ! */ 1 from t where a = !1", ""),
    ("select /* bool is */ 1 from t where a = b is null", ""),
    ("select /* bool is not */ 1 from t where a = b is not false", ""),
    ("select /* true */ 1 from t where true", ""),
    ("select /* false */ 1 from t where false", ""),
    ("select /* false on left */ 1 from t where false = 0", ""),
    ("select /* exists */ 1 from t where exists (select 1 from t)", ""),
    ("select /* (boolean) */ 1 from t where not (a = b)", ""),
    ("select /* in value list */ 1 from t where a in (b, c)", ""),
    ("select /* in select */ 1 from t where a in (select 1 from t)", ""),
    ("select /* not in */ 1 from t where a not in (b, c)", ""),
    ("select /* like */ 1 from t where a like b", ""),
    ("select /* like escape */ 1 from t where a like b escape '!'", ""),
    ("select /* not like */ 1 from t where a not like b", ""),
    ("select /* not like escape */ 1 from t where a not like b escape '$'", ""),
    ("select /* regexp */ 1 from t where a regexp b", ""),
    ("select /* not regexp */ 1 from t where a not regexp b", ""),
    ("select /* starts_with */ 1 from t where a starts_with b", ""),
    ("select /* not starts_with */ 1 from t where a not starts_with b", ""),
    ("select /* rlike */ 1 from t where a rlike b", "select /* rlike */ 1 from t where a regexp b"),
    ("select /* not rlike */ 1 from t where a not rlike b", "select /* not rlike */ 1 from t where a not regexp b"),
    ("select /* between */ 1 from t where a between b and c", ""),
    ("select /* not between */ 1 from t where a not between b and c", ""),
    ("select /* is null */ 1 from t where a is null", ""),
    ("select /* is not null */ 1 from t where a is not null", ""),
    ("select /* is true */ 1 from t where a is true", ""),
    ("select /* is not true */ 1 from t where a is not true", ""),
    ("select /* is false */ 1 from t where a is false", ""),
    ("select /* is not false */ 1 from t where a is not false", ""),
    ("select /* < */ 1 from t where a < b", ""),
    ("select /* <= */ 1 from t where a <= b", ""),
    ("select /* >= */ 1 from t where a >= b", ""),
    ("select /* > */ 1 from t where a > b", ""),
    ("select /* != */ 1 from t where a != b", ""),
    ("select /* <> */ 1 from t where a <> b", "select /* <> */ 1 from t where a != b"),
    ("select /* <=> */ 1 from t where a <=> b", ""),
    ("select /* != */ 1 from t where a != b", ""),
    ("select /* single value expre list */ 1 from t where a in (b)", ""),
    ("select /* select as a value expression */ 1 from t where a = (select a from t)", ""),
    ("select /* parenthesised value */ 1 from t where a = (b)", ""),
    ("select /* over-parenthesize */ ((1)) from t where ((a)) in (((1))) and ((a, b)) in ((((1, 1))), ((2, 2)))", ""),
    ("select /* dot-parenthesize */ (a.b) from t where (b.c) = 2", ""),
    ("select /* & */ 1 from t where a = b & c", ""),
    ("select /* & */ 1 from t where a = b & c", ""),
    ("select /* | */ 1 from t where a = b | c", ""),
    ("select /* ^ */ 1 from t where a = b ^ c", ""),
    ("select /* + */ 1 from t where a = b + c", ""),
    ("select /* - */ 1 from t where a = b - c", ""),
    ("select /* * */ 1 from t where a = b * c", ""),
    ("select /* / */ 1 from t where a = b / c", ""),
    ("select /* % */ 1 from t where a = b % c", ""),
    ("select /* div */ 1 from t where a = b div c", ""),
    ("select /* MOD */ 1 from t where a = b MOD c", "select /* MOD */ 1 from t where a = b % c"),
    ("select /* << */ 1 from t where a = b << c", ""),
    ("select /* >> */ 1 from t where a = b >> c", ""),
    ("select /* % no space */ 1 from t where a = b%c", "select /* % no space */ 1 from t where a = b % c"),
    ("select /* u+ */ 1 from t where a = +b", ""),
    ("select /* u- */ 1 from t where a = -b", ""),
    ("select /* u~ */ 1 from t where a = ~b", ""),
    ("select /* -> */ a.b -> 'ab' from t", ""),
    ("select /* -> */ a.b ->> 'ab' from t", ""),
    ("select /* empty function */ 1 from t where a = b()", ""),
    ("select /* function with 1 param */ 1 from t where a = b(c)", ""),
    ("select /* function with many params */ 1 from t where a = b(c, d)", ""),
    ("select /* function with distinct */ count(distinct a) from t", ""),
    ("select /* if as func */ 1 from t where a = if(b)", ""),
    ("select /* current_timestamp as func */ current_timestamp() from t", ""),
    ("select /* mod as func */ a from tab where mod(b, 2) = 0", ""),
    ("select /* database as func no param */ database() from t", ""),
    ("select /* database as func 1 param */ database(1) from t", ""),
    ("select /* a */ a from t", ""),
    ("select /* a.b */ a.b from t", ""),
    ("select /* a.b.c */ a.b.c from t", ""),
    ("select /* keyword a.b */ `By`.`bY` from t", ""),
    ("select /* string */ 'a' from t", ""),
    ("select /* double quoted string */ \"a\" from t", "select /* double quoted string */ 'a' from t"),
    ("select /* quote quote in string */ 'a''a' from t", "select /* quote quote in string */ 'a\\'a' from t"),
    ("select /* double quote quote in string */ \"a\"\"a\" from t", "select /* double quote quote in string */ 'a\\\"a' from t"),
    ("select /* quote in double quoted string */ \"a'a\" from t", "select /* quote in double quoted string */ 'a\\'a' from t"),
    ("select /* backslash quote in string */ 'a\\'a' from t", ""),
    ("select /* literal backslash in string */ 'a\\\\na' from t", ""),
    ("select /* all escapes */ '\\0\\'\\\"\\b\\n\\r\\t\\Z\\\\' from t", ""),
    ("select /* non-escape */ '\\x' from t", "select /* non-escape */ 'x' from t"),
    ("select /* unescaped backslash */ '\\n' from t", ""),
    ("select /* value argument */ :a from t", ""),
    ("select /* value argument with digit */ :a1 from t", ""),
    ("select /* value argument with dot */ :a.b from t", ""),
    ("select /* positional argument */ ? from t", "select /* positional argument */ :v1 from t"),
    ("select /* multiple positional arguments */ ?, ? from t", "select /* multiple positional arguments */ :v1, :v2 from t"),
    ("select /* list arg */ * from t where a in ::list", ""),
    ("select /* list arg not in */ * from t where a not in ::list", ""),
    ("select /* null */ null from t", ""),
    ("select /* octal */ 010 from t", ""),
    ("select /* hex */ x'f0A1' from t", "select /* hex */ X'f0A1' from t"),
    ("select /* hex caps */ X'F0a1' from t", ""),
    ("select /* bit literal */ b'0101' from t", "select /* bit literal */ B'0101' from t"),
    ("select /* bit literal caps */ B'010011011010' from t", ""),
    ("select /* 0x */ 0xf0 from t", ""),
    ("select /* float */ 0.1 from t", ""),
    ("select /* group by */ 1 from t group by a", ""),
    ("select /* having */ 1 from t having a = b", ""),
    ("select /* simple order by */ 1 from t order by a", "select /* simple order by */ 1 from t order by a asc"),
    ("select /* order by asc */ 1 from t order by a asc", ""),
    ("select /* order by desc */ 1 from t order by a desc", ""),
    ("select /* order by null */ 1 from t order by null", ""),
    ("select /* limit a */ 1 from t limit a", ""),
    ("select /* limit a,b */ 1 from t limit a, b", ""),
    ("select /* binary unary */ a- -b from t", "select /* binary unary */ a - -b from t"),
    ("select /* - - */ - -b from t", ""),
    ("select /* binary binary */ binary  binary b from t", ""),
    ("select /* binary ~ */ binary  ~b from t", ""),
    ("select /* ~ binary */ ~ binary b from t", ""),
    ("select /* interval */ adddate('2008-01-02', interval 31 day) from t", ""),
    ("select /* interval keyword */ adddate('2008-01-02', interval 1 year) from t", ""),
    ("select /* dual */ 1 from dual", ""),
    ("select /* Dual */ 1 from Dual", "select /* Dual */ 1 from dual"),
    ("select /* DUAL */ 1 from Dual", "select /* DUAL */ 1 from dual"),
    ("select /* column as bool in where */ a from t where b", ""),
    ("select /* OR of columns in where */ * from t where a or b", ""),
    ("select /* OR of mixed columns in where */ * from t where a = 5 or b and c is not null", ""),
    ("select /* OR in select columns */ (a or b) from t where c = 5", ""),
    ("select /* bool as select value */ a, true from t", ""),
    ("select /* bool in order by */ * from t order by a is null or b asc", ""),
    ("select /*!40101 * from*/ t", "select /*!40101 * from*/ t from dual"),
    ("select /*! * from*/ t", "select /*! * from*/ t from dual"),
    ("select /*!* from*/ t", "select /*!* from*/ t from dual"),
    ("select /*!401011 from*/ t", "select /*!401011 from*/ t from dual"),
    ("select /*!*/ * from t", ""),
    ("select /* dual */ 1 from dual", ""),
    ("select /* EQ true */ 1 from t where a = true", ""),
    ("select /* EQ false */ 1 from t where a = false", ""),
    ("select /* NE true */ 1 from t where a != true", ""),
    ("select /* NE false */ 1 from t where a != false", ""),
    ("select /* LT true */ 1 from t where a < true", ""),
    ("select /* LT false */ 1 from t where a < false", ""),
    ("select /* GT true */ 1 from t where a > true", ""),
    ("select /* GT false */ 1 from t where a > false", ""),
    ("select /* LE true */ 1 from t where a <= true", ""),
    ("select /* LE false */ 1 from t where a <= false", ""),
    ("select /* GE true */ 1 from t where a >= true", ""),
    ("select /* GE false */ 1 from t where a >= false", ""),
    ("select * from t order by a collate utf8_general_ci", "select * from t order by a collate utf8_general_ci asc"),
    ("select k collate latin1_german2_ci as k1 from t1 order by k1 asc", ""),
    ("select * from t group by a collate utf8_general_ci", ""),
    ("select MAX(k collate latin1_german2_ci) from t1", ""),
    ("select distinct k collate latin1_german2_ci from t1", ""),
    ("select * from t1 where 'Müller' collate latin1_german2_ci = k", ""),
    ("select * from t1 where k like 'Müller' collate latin1_german2_ci", ""),
    ("select k from t1 group by k having k = 'Müller' collate latin1_german2_ci", ""),
    ("select k collate 'latin1_german2_ci' as k1 from t1 order by k1 asc", "select k collate latin1_german2_ci as k1 from t1 order by k1 asc"),
    ("select /* drop trailing semicolon */ 1 from dual;", "select /* drop trailing semicolon */ 1 from dual"),
    ("select /* cache directive */ sql_no_cache 'foo' from t", ""),
    ("select binary 'a' = 'A' from t", ""),
    ("select 1 from t where foo = _binary 'bar'", ""),
    ("select 1 from t where foo = _binary'bar'", "select 1 from t where foo = _binary 'bar'"),
    ("select name, group_concat(score) from t group by name", ""),
    ("select name, group_concat(distinct id, score order by id desc separator ':') from t group by name", ""),
    ("select truncate(120.3333, 2) from dual", ""),
    ("select a from B", ""),
    ("select A as B from C", ""),
    ("select B.* from c", ""),
    ("select B.A from c", ""),
    ("select * from B as C", ""),
    ("select * from A.B", ""),
    ("select A() from b", ""),
    ("select A(B, C) from b", ""),
    ("select A(distinct B, C) from b", ""),
    ("select IF(B, C) from b", "select if(B, C) from b"),
    ("select /* lock in SHARE MODE */ 1 from t lock in SHARE MODE", "select /* lock in SHARE MODE */ 1 from t lock in share mode"),
    ("select current_timestamp", "select current_timestamp() from dual"),
    ("select a, current_date from t", "select a, current_date() from t"),
    ("select * from t where a > utc_timestmp()", ""),
    ("select utc_time, utc_date", "select utc_time(), utc_date() from dual"),
    ("select 1 from dual where localtime > utc_time", "select 1 from dual where localtime() > utc_time()"),
    ("select replace(a, 'foo', 'bar') from t", ""),
    ("select left(a, 5) from t", ""),
    ("select /* non-reserved keywords as unqualified cols */ date, view, offset from t", "select /* non-reserved keywords as unqualified cols */ `date`, `view`, `offset` from t"),
    ("select /* share and mode as cols */ share, mode from t where share = 'foo'", "select /* share and mode as cols */ `share`, `mode` from t where `share` = 'foo'"),
    ("select /* unused keywords as cols */ write, varying from t where trailing = 'foo'", "select /* unused keywords as cols */ `write`, `varying` from t where `trailing` = 'foo'"),
    ("select status from t", "select `status` from t"),
    ("select variables from t", "select `variables` from t"),
];

#[test]
fn finds_all_columns() {
    let query = "select a, count(b) from t where c = 1 and (d in (e, 2) or not f between g and h) \
                 and i is null and lower(j) like 'x' group by k having l > 1 order by m limit 3";
    let select = temporal_sqlparser::parse(query).unwrap();
    let names: Vec<_> = select.columns().iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names.concat(), "abcdefghijklm");
}
