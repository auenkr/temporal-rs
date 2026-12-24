//! Runs the cases that Go shares between its visibility stores
//! (`visibility/store/query/querytest`), read from the Go source.

use std::{
    collections::{HashMap, HashSet},
    path::Path,
    sync::Arc,
};

use temporal_common::metrics::Handler;
use temporal_persistence::sql::db::Dialect;
use temporal_persistence_visibility::{
    query::{Error, QueryConverter},
    sql::SqlQueryConverter,
};
use temporal_searchattribute::testing::{TestMapper, name_type_map};

const SOURCE: &str = "common/persistence/visibility/store/query/querytest/querytest.go";
const CASES: &str = "var queryConverterTestCases = []queryConverterTestCase{";

/// Update this number with the Go version, so that no case gets lost without notice.
const CASE_COUNT: usize = 212;

const FIELDS: [&str; 15] = [
    "name",
    "in",
    "sql",
    "mysql",
    "postgres",
    "sqlite",
    "es",
    "err",
    "sqlErr",
    "mysqlErr",
    "postgresErr",
    "sqliteErr",
    "esErr",
    "groupBy",
    "orderBy",
];

type Case = HashMap<String, Vec<String>>;

/// Reads the subset of Go in which the cases are written. Panics on anything else.
struct Source<'a>(&'a str);

impl Source<'_> {
    fn skip(&mut self) {
        loop {
            self.0 = self.0.trim_start();
            if !self.0.starts_with("//") {
                return;
            }
            self.0 = self.0.split_once('\n').expect("a line after the comment").1;
        }
    }

    fn accept(&mut self, token: &str) -> bool {
        self.skip();
        match self.0.strip_prefix(token) {
            Some(rest) => {
                self.0 = rest;
                true
            }
            None => false,
        }
    }

    fn expect(&mut self, token: &str) {
        let accepted = self.accept(token);
        assert!(accepted, "expected {token} at {:.80}", self.0);
    }

    fn name(&mut self) -> String {
        self.skip();
        let end = self.0.find(|c: char| !c.is_ascii_alphabetic());
        let (name, rest) = self.0.split_at(end.expect("text after a name"));
        assert!(FIELDS.contains(&name), "field {name}");
        self.0 = rest;
        name.to_owned()
    }

    /// Literals joined with `+`.
    fn string(&mut self) -> String {
        let mut text = self.literal();
        while self.accept("+") {
            text += &self.literal();
        }
        text
    }

    fn literal(&mut self) -> String {
        if self.accept("`") {
            let (text, rest) = self.0.split_once('`').expect("the end of a raw string");
            self.0 = rest;
            return text.to_owned();
        }
        self.expect("\"");
        let mut text = String::new();
        let mut chars = self.0.char_indices();
        while let Some((i, c)) = chars.next() {
            match c {
                '"' => {
                    self.0 = &self.0[i + 1..];
                    return text;
                }
                '\\' => text.push(match chars.next().expect("an escaped character").1 {
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    'b' => '\x08',
                    c @ ('"' | '\\') => c,
                    c => panic!("unknown escape sequence \\{c}"),
                }),
                c => text.push(c),
            }
        }
        panic!("string without an end")
    }

    fn strings(&mut self) -> Vec<String> {
        if !self.accept("[]string{") {
            return vec![self.string()];
        }
        let mut list = Vec::new();
        while !self.accept("}") {
            list.push(self.string());
            self.accept(",");
        }
        list
    }

    fn cases(&mut self) -> Vec<Case> {
        let mut cases = Vec::new();
        while !self.accept("}") {
            self.expect("{");
            let mut case = Case::new();
            while !self.accept("}") {
                let name = self.name();
                self.expect(":");
                case.insert(name, self.strings());
                self.expect(",");
            }
            self.expect(",");
            cases.push(case);
        }
        cases
    }
}

fn cases() -> Vec<Case> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../go")
        .join(SOURCE);
    let source = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("{} (is the submodule checked out?): {e}", path.display()));
    let start = source.find(CASES).expect("the test cases") + CASES.len();
    let cases = Source(&source[start..]).cases();
    let names: HashSet<_> = cases.iter().map(|c| &c["name"]).collect();
    assert_eq!((cases.len(), names.len()), (CASE_COUNT, CASE_COUNT));
    cases
}

fn text<'a>(case: &'a Case, field: &str) -> &'a str {
    case.get(field).map_or("", |v| v[0].as_str())
}

/// The converted query, or the error message.
fn expected<'a>(case: &'a Case, dialect: &str) -> Result<&'a str, &'a str> {
    for (field, is_error) in [
        ("err", true),
        (&*format!("{dialect}Err"), true),
        (dialect, false),
        ("sqlErr", true),
    ] {
        match text(case, field) {
            "" => {}
            value if is_error => return Err(value),
            value => return Ok(value),
        }
    }
    Ok(text(case, "sql"))
}

#[derive(Debug, PartialEq)]
struct Converted {
    filter: String,
    group_by: Vec<String>,
    order_by: String,
}

fn convert(dialect: Dialect, query: &str) -> Result<Converted, Error> {
    let store = SqlQueryConverter::new(dialect);
    let mapper = Arc::new(TestMapper::default());
    let params = QueryConverter::new(
        &store,
        "test-namespace",
        name_type_map(),
        Some(mapper),
        &Handler::noop(),
    )
    .with_query_time("2026-03-31T17:00:00Z".parse().unwrap())
    .convert(query)?;

    let order_by: Vec<String> = params
        .order_by
        .iter()
        .map(|(column, descending)| {
            let direction = if *descending { "desc" } else { "asc" };
            format!("{} {direction}", column.sql_name())
        })
        .collect();
    Ok(Converted {
        filter: params.filter.map(|f| f.to_string()).unwrap_or_default(),
        group_by: params.group_by.into_iter().map(|c| c.field_name).collect(),
        order_by: match order_by.is_empty() {
            true => String::new(),
            false => format!("order by {}", order_by.join(", ")),
        },
    })
}

#[test]
fn converts_queries_like_go() {
    let cases = cases();
    let mut failures = Vec::new();
    for (dialect, name) in [
        (Dialect::MySql, "mysql"),
        (Dialect::Postgres, "postgres"),
        (Dialect::Sqlite, "sqlite"),
    ] {
        for case in &cases {
            let query = text(case, "in");
            let want = expected(case, name)
                .map(|filter| Converted {
                    filter: filter.to_owned(),
                    group_by: case.get("groupBy").cloned().unwrap_or_default(),
                    order_by: text(case, "orderBy").to_owned(),
                })
                .map_err(|e| Error::Converter(e.to_owned()));
            let got = convert(dialect, query);
            if got != want {
                failures.push(format!(
                    "{name}, {}: {query}\n  want {want:?}\n  got  {got:?}",
                    text(case, "name")
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} failed\n{}",
        failures.len(),
        3 * cases.len(),
        failures.join("\n")
    );
}
