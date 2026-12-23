//! Go's `text/template` with the sprig functions that server configuration files use.
//!
//! Supported actions are `if`, `else if`, `else with`, `with`, `range`, variables, pipelines and
//! comments. Anything else, including the many sprig functions that are not listed in
//! [`functions::SPRIG`], is a parse error rather than a silent difference.

mod functions;
mod parse;

use std::fmt;
use std::sync::Arc;

use super::Value;
use parse::{Expr, Node, Pipeline};

#[derive(Debug, thiserror::Error)]
#[error("template: {name}:{line}: {message}")]
pub struct Error {
    name: String,
    line: usize,
    message: String,
}

/// Renders `text` with nil data, as the configuration loader does. `env` backs the `env` function
/// and returns an empty string for unset variables, like `os.Getenv`.
pub fn render(name: &str, text: &str, env: &dyn Fn(&str) -> String) -> Result<String, Error> {
    let error = |(line, message)| Error {
        name: name.to_owned(),
        line,
        message,
    };
    let nodes = parse::parse(text, true).map_err(error)?;
    let mut run = Run {
        env,
        data: None,
        variables: vec![("$".to_owned(), Value::Null)],
        out: String::new(),
    };
    run.nodes(&nodes, &Value::Null).map_err(error)?;
    Ok(run.out)
}

/// A parsed template without sprig functions.
#[derive(Clone, Debug)]
pub struct Template {
    name: &'static str,
    text: String,
    nodes: Arc<Vec<Node>>,
}

impl Template {
    pub fn parse(name: &'static str, text: &str) -> Result<Self, Error> {
        let nodes = parse::parse(text, false).map_err(|(line, message)| Error {
            name: name.to_owned(),
            line,
            message,
        })?;
        Ok(Self {
            name,
            text: text.to_owned(),
            nodes: Arc::new(nodes),
        })
    }

    pub fn text(&self) -> &str {
        &self.text
    }

    /// Renders with a struct that has these string fields.
    pub fn execute(&self, fields: &[(&str, &str)]) -> Result<String, Error> {
        let data = Value::Map(
            fields
                .iter()
                .map(|&(k, v)| (k.to_owned(), v.into()))
                .collect(),
        );
        let mut run = Run {
            env: &|_| String::new(),
            data: Some(&data),
            variables: vec![("$".to_owned(), data.clone())],
            out: String::new(),
        };
        match run.nodes(&self.nodes, &data) {
            Ok(()) => Ok(run.out),
            Err((line, message)) => Err(Error {
                name: self.name.to_owned(),
                line,
                message,
            }),
        }
    }
}

impl PartialEq for Template {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

type Result<T, E = (usize, String)> = std::result::Result<T, E>;

struct Run<'a> {
    env: &'a dyn Fn(&str) -> String,
    /// A struct, which unlike a map must have the fields that the template uses.
    data: Option<&'a Value>,
    variables: Vec<(String, Value)>,
    out: String,
}

impl Run<'_> {
    fn nodes(&mut self, nodes: &[Node], dot: &Value) -> Result<()> {
        for node in nodes {
            self.node(node, dot)?;
        }
        Ok(())
    }

    fn node(&mut self, node: &Node, dot: &Value) -> Result<()> {
        // Variables declared by a control structure end with it.
        let mark = self.variables.len();
        match node {
            Node::Text(text) => self.out.push_str(text),
            Node::Action(pipeline) => {
                let value = self.pipeline(pipeline, dot)?;
                if pipeline.variables.is_empty() {
                    self.out.push_str(&Printed(&value).to_string());
                }
            }
            Node::If {
                condition,
                then,
                otherwise,
            } => {
                let branch = if truth(&self.pipeline(condition, dot)?) {
                    then
                } else {
                    otherwise
                };
                self.nodes(branch, dot)?;
                self.variables.truncate(mark);
            }
            Node::With {
                value,
                then,
                otherwise,
            } => {
                let value = self.pipeline(value, dot)?;
                if truth(&value) {
                    self.nodes(then, &value)?;
                } else {
                    self.nodes(otherwise, dot)?;
                }
                self.variables.truncate(mark);
            }
            Node::Range {
                over,
                body,
                otherwise,
            } => {
                let items = self.range_items(over, dot)?;
                if items.is_empty() {
                    self.nodes(otherwise, dot)?;
                }
                for (key, value) in items {
                    match over.variables.as_slice() {
                        [] => {}
                        [element] => self.set(over, element, value.clone()),
                        [index, element, ..] => {
                            self.set(over, index, key);
                            self.set(over, element, value.clone());
                        }
                    }
                    self.nodes(body, &value)?;
                    self.variables.truncate(mark);
                }
            }
        }
        Ok(())
    }

    fn range_items(&mut self, over: &Pipeline, dot: &Value) -> Result<Vec<(Value, Value)>> {
        Ok(match self.commands(over, dot)? {
            Value::Null => Vec::new(),
            Value::List(items) => items
                .into_iter()
                .enumerate()
                .map(|(i, v)| (Value::Int(i as i64), v))
                .collect(),
            Value::Map(entries) => entries
                .into_iter()
                .map(|(k, v)| (Value::String(k), v))
                .collect(),
            Value::Int(n) => (0..n).map(|i| (Value::Int(i), Value::Int(i))).collect(),
            other => return Err((over.line, format!("range can't iterate over {other}"))),
        })
    }

    fn pipeline(&mut self, pipeline: &Pipeline, dot: &Value) -> Result<Value> {
        let value = self.commands(pipeline, dot)?;
        for name in &pipeline.variables {
            self.set(pipeline, name, value.clone());
        }
        Ok(value)
    }

    fn set(&mut self, pipeline: &Pipeline, name: &str, value: Value) {
        if pipeline.assign
            && let Some(variable) = self.variables.iter_mut().rev().find(|(n, _)| n == name)
        {
            variable.1 = value;
        } else {
            self.variables.push((name.to_owned(), value));
        }
    }

    fn commands(&mut self, pipeline: &Pipeline, dot: &Value) -> Result<Value> {
        let mut piped = None;
        for command in &pipeline.commands {
            piped = Some(self.command(command, piped, pipeline.line, dot)?);
        }
        Ok(piped.unwrap_or_default())
    }

    fn command(
        &mut self,
        command: &[Expr],
        piped: Option<Value>,
        line: usize,
        dot: &Value,
    ) -> Result<Value> {
        let (first, rest) = command
            .split_first()
            .ok_or((line, "empty command".to_owned()))?;
        let Expr::Function(name) = first else {
            if !rest.is_empty() || piped.is_some() {
                return Err((line, "can't give argument to non-function".to_owned()));
            }
            return self.expr(first, line, dot);
        };
        if name == "and" || name == "or" {
            return self.short_circuit(name == "or", rest, piped, line, dot);
        }
        let mut args = Vec::with_capacity(rest.len() + 1);
        for arg in rest {
            args.push(self.expr(arg, line, dot)?);
        }
        args.extend(piped);
        functions::call(name, args, self.env)
            .map_err(|message| (line, format!("error calling {name}: {message}")))
    }

    /// `and` and `or` return the deciding argument and do not evaluate those after it.
    fn short_circuit(
        &mut self,
        stop_at: bool,
        args: &[Expr],
        piped: Option<Value>,
        line: usize,
        dot: &Value,
    ) -> Result<Value> {
        let mut last = None;
        for arg in args {
            let value = self.expr(arg, line, dot)?;
            if truth(&value) == stop_at {
                return Ok(value);
            }
            last = Some(value);
        }
        piped.or(last).ok_or((
            line,
            "wrong number of args for and/or: want at least 1".to_owned(),
        ))
    }

    fn expr(&mut self, expr: &Expr, line: usize, dot: &Value) -> Result<Value> {
        match expr {
            Expr::Literal(value) => Ok(value.clone()),
            Expr::Dot => Ok(dot.clone()),
            Expr::Variable(name) => self
                .variables
                .iter()
                .rev()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.clone())
                .ok_or_else(|| (line, format!("undefined variable \"{name}\""))),
            Expr::Function(_) => self.command(std::slice::from_ref(expr), None, line, dot),
            Expr::Pipeline(pipeline) => self.pipeline(pipeline, dot),
            Expr::Field(base, name) => match self.expr(base, line, dot)? {
                // The only maps functions return are `map[string]string`.
                Value::Map(map)
                    if !map.contains_key(name) && self.data == Some(&Value::Map(map.clone())) =>
                {
                    Err((line, format!("can't evaluate field {name}")))
                }
                Value::Map(mut map) => Ok(map.remove(name).unwrap_or_else(|| "".into())),
                Value::Null => Err((line, format!("nil data; no entry for key \"{name}\""))),
                other => Err((
                    line,
                    format!("can't evaluate field {name} in type {}", other.go_type()),
                )),
            },
        }
    }
}

/// Go's `template.IsTrue`, which sprig's `empty` negates.
fn truth(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Int(i) => *i != 0,
        Value::Uint(u) => *u != 0,
        Value::Float(f) => *f != 0.0,
        Value::String(s) => !s.is_empty(),
        Value::Duration(d) => d.0 != 0,
        Value::Time(_) => true,
        Value::List(l) => !l.is_empty(),
        Value::Map(m) => !m.is_empty(),
        Value::AnyMap(m) => !m.is_empty(),
    }
}

struct Printed<'a>(&'a Value);

impl fmt::Display for Printed<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Value::Null => f.write_str("<no value>"),
            value => value.fmt(f),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(text: &str) -> Result<String, Error> {
        let env = |name: &str| match name {
            "SET" => "value".to_owned(),
            "LIST" => "a, b".to_owned(),
            _ => String::new(),
        };
        render("t", text, &env)
    }

    #[track_caller]
    fn check(text: &str, want: &str) {
        assert_eq!(run(text).unwrap(), want, "{text}");
    }

    #[test]
    fn text_and_trimming() {
        check("a {{- \"b\" -}} \n c", "abc");
        check("a {{/* no {{ */}} b", "a  b");
        check("a {{- /* no */ -}} b", "ab");
        check("{{ \"}}\" }}", "}}");
        check("{{ `a\\n` }}{{ \"a\\n\" }}", "a\\na\n");
        check("{{-3}}", "-3");
    }

    #[test]
    fn pipelines_and_variables() {
        check(
            r#"{{ default "x" (env "NO") }} {{ default "x" (env "SET") | upper }}"#,
            "x VALUE",
        );
        check(
            r#"{{ $a := "1" }}{{ if true }}{{ $a = "2" }}{{ $b := "3" }}{{ end }}{{ $a }}"#,
            "2",
        );
        check(
            r#"{{ print "a" ":" 1 2 }}{{ printf "%s-%d" "x" 3 }}"#,
            "a:1 2x-3",
        );
        check("{{ . }}", "<no value>");
    }

    #[test]
    fn control_flow() {
        let t = r#"{{ $x := env "SET" }}{{ if eq $x "a" "b" }}1{{ else if eq $x "c" "value" }}2{{ else }}3{{ end }}"#;
        check(t, "2");
        check(
            r#"{{ with env "NO" }}{{ . }}{{ else }}none{{ end }}"#,
            "none",
        );
        check(r#"{{ with env "SET" }}<{{ . }}>{{ end }}"#, "<value>");
        check(
            r#"{{ range splitList "," (env "LIST") }}[{{ trim . }}]{{ end }}"#,
            "[a][b]",
        );
        check(
            r#"{{ range $i, $v := splitList "," "x,y" }}{{ $i }}{{ $v }}{{ end }}"#,
            "0x1y",
        );
        check(
            r#"{{ range splitList "," "" }}[{{ . }}]{{ else }}no{{ end }}"#,
            "[]",
        );
        check(
            r#"{{ or "" "b" }}{{ and "a" "" "c" }}{{ not "" }}"#,
            "btrue",
        );
        check(r#"{{ or "x" (fail "not reached") }}"#, "x");
    }

    #[test]
    fn split_takes_the_separator_first() {
        check(
            r#"{{ range split (env "LIST") "," }}[{{ . }}]{{ end }}"#,
            "[,]",
        );
        check(r#"{{ (split "," (env "LIST"))._1 }}"#, " b");
    }

    #[test]
    fn templates_with_fields() {
        let render = |text| {
            Template::parse("t", text)?.execute(&[("NamespaceName", "ns"), ("NamespaceID", "id")])
        };
        assert_eq!(
            render("http://{{.NamespaceName}}/{{ $.NamespaceID }}").unwrap(),
            "http://ns/id"
        );
        assert!(render("{{.NamepaceName}}").is_err());
        assert!(render("{{ lower .NamespaceName }}").is_err());
    }

    #[test]
    fn errors() {
        for bad in [
            "{{ fail \"no\" }}",
            "{{ genCA }}",
            "{{ nope }}",
            "{{ $x }}",
            "{{ if true }}",
            "{{ end }}",
            "{{ \"a }}",
            "{{ 1",
            "{{ template \"x\" }}",
            "{{ }}",
            "{{ eq 1 \"a\" }}",
            "{{ lower 1 }}",
            "{{ .Foo }}",
            "{{ /* x */ }}",
        ] {
            assert!(run(bad).is_err(), "{bad}");
        }
        let error = run("\n\n{{ fail \"broken\" }}").unwrap_err().to_string();
        assert_eq!(error, "template: t:3: error calling fail: broken");
    }
}
