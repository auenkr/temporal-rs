//! Lexer and parser.

use super::{Result, functions};
use crate::go::{Value, strconv};

#[derive(Debug)]
pub enum Node {
    Text(String),
    Action(Pipeline),
    If {
        condition: Pipeline,
        then: Vec<Node>,
        otherwise: Vec<Node>,
    },
    With {
        value: Pipeline,
        then: Vec<Node>,
        otherwise: Vec<Node>,
    },
    Range {
        over: Pipeline,
        body: Vec<Node>,
        otherwise: Vec<Node>,
    },
}

#[derive(Debug)]
pub struct Pipeline {
    pub line: usize,
    /// Variables this pipeline declares, or assigns when `assign` is set.
    pub variables: Vec<String>,
    pub assign: bool,
    pub commands: Vec<Command>,
}

pub type Command = Vec<Expr>;

#[derive(Debug)]
pub enum Expr {
    Literal(Value),
    Dot,
    /// Includes the leading `$`.
    Variable(String),
    Function(String),
    Field(Box<Expr>, String),
    Pipeline(Pipeline),
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    Literal(Value),
    Word(String),
    Variable(String),
    Field(String),
    Dot,
    Open,
    Close,
    Pipe,
    Declare,
    Assign,
    Comma,
}

struct Lexed {
    token: Token,
    /// `(x).y` selects a field, `(x) .y` is two operands.
    spaced: bool,
}

enum Item {
    Text(String),
    Action(Vec<Lexed>, usize),
}

const SPACE: [char; 4] = [' ', '\t', '\r', '\n'];

fn lex(text: &str) -> Result<Vec<Item>> {
    let mut items = Vec::new();
    let mut rest = text;
    let line = |rest: &str| 1 + text[..text.len() - rest.len()].matches('\n').count();
    let mut trim = false;
    loop {
        let (before, after) = match rest.split_once("{{") {
            Some((before, after)) => (before, Some(after)),
            None => (rest, None),
        };
        let mut before = if trim {
            before.trim_start_matches(SPACE)
        } else {
            before
        };
        let Some(mut after) = after else {
            items.push(Item::Text(before.to_owned()));
            return Ok(items);
        };
        if let Some(trimmed) = after.strip_prefix('-')
            && trimmed.starts_with(SPACE)
        {
            before = before.trim_end_matches(SPACE);
            after = &trimmed[1..];
        }
        items.push(Item::Text(before.to_owned()));
        let start = line(after);
        if let Some(comment) = after.strip_prefix("/*") {
            let (_, end) = comment
                .split_once("*/")
                .ok_or((start, "unclosed comment".to_owned()))?;
            (rest, trim) = action_end(end)
                .ok_or((start, "comment ends before closing delimiter".to_owned()))?;
            continue;
        }
        let mut tokens = Vec::new();
        loop {
            if let Some((next, next_trim)) = action_end(after) {
                (rest, trim) = (next, next_trim);
                break;
            }
            let unspaced = after.trim_start_matches(SPACE);
            if unspaced.is_empty() {
                return Err((start, "unclosed action".to_owned()));
            }
            let spaced = unspaced.len() != after.len();
            after = unspaced;
            if action_end(after).is_some() {
                continue;
            }
            let (token, next) = token(after).map_err(|message| (line(after), message))?;
            tokens.push(Lexed { token, spaced });
            after = next;
        }
        items.push(Item::Action(tokens, start));
    }
}

/// Matches `}}` or ` -}}` and returns what follows and whether to trim it.
fn action_end(s: &str) -> Option<(&str, bool)> {
    if let Some(rest) = s.strip_prefix("}}") {
        return Some((rest, false));
    }
    let rest = s.strip_prefix(SPACE)?.strip_prefix("-}}")?;
    Some((rest, true))
}

fn token(s: &str) -> Result<(Token, &str), String> {
    let first = s.chars().next().unwrap_or_default();
    let word_end = |s: &str| {
        s.find(|c: char| !(c == '_' || c.is_alphanumeric()))
            .unwrap_or(s.len())
    };
    let simple = |token| Ok((token, &s[first.len_utf8()..]));
    match first {
        '(' => simple(Token::Open),
        ')' => simple(Token::Close),
        '|' => simple(Token::Pipe),
        ',' => simple(Token::Comma),
        '=' => simple(Token::Assign),
        ':' if s.starts_with(":=") => Ok((Token::Declare, &s[2..])),
        '`' => {
            let (raw, rest) = s[1..]
                .split_once('`')
                .ok_or("unterminated raw quoted string")?;
            Ok((Token::Literal(raw.replace('\r', "").into()), rest))
        }
        '"' => {
            let body = &s[1..];
            let mut escaped = false;
            for (i, c) in body.char_indices() {
                match c {
                    _ if escaped => escaped = false,
                    '\\' => escaped = true,
                    '\n' => break,
                    '"' => {
                        let value = strconv::unescape(&body[..i]).ok_or("invalid string")?;
                        return Ok((Token::Literal(value.into()), &body[i + 1..]));
                    }
                    _ => {}
                }
            }
            Err("unterminated quoted string".into())
        }
        '$' => {
            let end = 1 + word_end(&s[1..]);
            Ok((Token::Variable(s[..end].to_owned()), &s[end..]))
        }
        '.' if !s[1..].starts_with(|c: char| c.is_ascii_digit()) => {
            let end = 1 + word_end(&s[1..]);
            let token = if end == 1 {
                Token::Dot
            } else {
                Token::Field(s[1..end].to_owned())
            };
            Ok((token, &s[end..]))
        }
        '0'..='9' | '.' | '-' | '+' => {
            let end = s
                .char_indices()
                .find(|&(i, c)| {
                    let exponent =
                        (c == '-' || c == '+') && (i == 0 || s[..i].ends_with(['e', 'E']));
                    !(c == '_' || c == '.' || c.is_ascii_alphanumeric() || exponent)
                })
                .map_or(s.len(), |(i, _)| i);
            let number = &s[..end];
            let value = strconv::parse_int(number, 0)
                .map(Value::Int)
                .or_else(|| strconv::parse_float(number).map(Value::Float))
                .ok_or_else(|| format!("bad number syntax: {}", strconv::quote(number)))?;
            Ok((Token::Literal(value), &s[end..]))
        }
        '_' | 'a'..='z' | 'A'..='Z' => {
            let end = word_end(s);
            Ok((Token::Word(s[..end].to_owned()), &s[end..]))
        }
        _ => Err(format!("unexpected {first:?} in command")),
    }
}

pub fn parse(text: &str, sprig: bool) -> Result<Vec<Node>> {
    let mut parser = Parser {
        sprig,
        items: lex(text)?.into_iter(),
        variables: vec!["$".to_owned()],
        line: 1,
    };
    let (nodes, end) = parser.nodes()?;
    match end {
        Terminator::Eof => Ok(nodes),
        Terminator::End => Err((parser.line, "unexpected {{end}}".to_owned())),
        Terminator::Else(_) => Err((parser.line, "unexpected {{else}}".to_owned())),
    }
}

/// What terminated a list of nodes.
enum Terminator {
    Eof,
    End,
    /// Tokens after `else`.
    Else(Vec<Lexed>),
}

struct Parser {
    items: std::vec::IntoIter<Item>,
    /// Variables in scope; using any other one is a parse error.
    variables: Vec<String>,
    line: usize,
    /// Whether sprig functions are defined.
    sprig: bool,
}

impl Parser {
    fn error<T>(&self, message: impl Into<String>) -> Result<T> {
        Err((self.line, message.into()))
    }

    fn nodes(&mut self) -> Result<(Vec<Node>, Terminator)> {
        let mut nodes = Vec::new();
        while let Some(item) = self.items.next() {
            let (tokens, line) = match item {
                Item::Text(text) => {
                    if !text.is_empty() {
                        nodes.push(Node::Text(text));
                    }
                    continue;
                }
                Item::Action(tokens, line) => (tokens, line),
            };
            self.line = line;
            let keyword = match tokens.first() {
                Some(Lexed {
                    token: Token::Word(word),
                    ..
                }) => word.clone(),
                _ => String::new(),
            };
            match keyword.as_str() {
                "end" if tokens.len() == 1 => return Ok((nodes, Terminator::End)),
                "end" => return self.error("unexpected token in end"),
                "else" => {
                    return Ok((
                        nodes,
                        Terminator::Else(tokens.into_iter().skip(1).collect()),
                    ));
                }
                "if" | "with" | "range" => {
                    nodes.push(self.control(&keyword, tokens.into_iter().skip(1).collect())?);
                }
                "break" | "continue" | "define" | "template" | "block" => {
                    return self.error(format!("{{{{{keyword}}}}} is not supported"));
                }
                _ => nodes.push(Node::Action(self.pipeline(&tokens, false)?)),
            }
        }
        Ok((nodes, Terminator::Eof))
    }

    fn control(&mut self, keyword: &str, tokens: Vec<Lexed>) -> Result<Node> {
        let mark = self.variables.len();
        let line = self.line;
        let pipeline = self.pipeline(&tokens, keyword == "range")?;
        let (then, end) = self.nodes()?;
        let mut otherwise = Vec::new();
        match end {
            Terminator::Eof => return Err((line, format!("unexpected EOF: {keyword} has no end"))),
            Terminator::End => {}
            Terminator::Else(tokens) if tokens.is_empty() => {
                let (nodes, end) = self.nodes()?;
                if !matches!(end, Terminator::End) {
                    return self.error("expected end; found another else or EOF");
                }
                otherwise = nodes;
            }
            // `{{else if}}` nests in the else branch and shares its `{{end}}`.
            Terminator::Else(mut tokens) => {
                let nested = match &tokens[0].token {
                    Token::Word(word) if word == keyword && keyword != "range" => word.clone(),
                    _ => return self.error("unexpected token in else"),
                };
                tokens.remove(0);
                otherwise.push(self.control(&nested, tokens)?);
            }
        }
        self.variables.truncate(mark);
        Ok(match keyword {
            "if" => Node::If {
                condition: pipeline,
                then,
                otherwise,
            },
            "with" => Node::With {
                value: pipeline,
                then,
                otherwise,
            },
            _ => Node::Range {
                over: pipeline,
                body: then,
                otherwise,
            },
        })
    }

    fn pipeline(&mut self, tokens: &[Lexed], range: bool) -> Result<Pipeline> {
        let mut position = 0;
        let pipeline = self.pipeline_at(tokens, &mut position, range)?;
        if position != tokens.len() {
            return self.error("unexpected right paren");
        }
        Ok(pipeline)
    }

    /// Parses until the end of the tokens or an unmatched `)`.
    fn pipeline_at(
        &mut self,
        tokens: &[Lexed],
        position: &mut usize,
        range: bool,
    ) -> Result<Pipeline> {
        let line = self.line;
        let token = |i: usize| tokens.get(i).map(|t| &t.token);
        let mut variables = Vec::new();
        let mut assign = false;
        let start = *position;
        match (token(start), token(start + 1)) {
            (Some(Token::Variable(name)), Some(operator @ (Token::Declare | Token::Assign))) => {
                variables.push(name.clone());
                assign = *operator == Token::Assign;
                *position += 2;
            }
            (Some(Token::Variable(index)), Some(Token::Comma)) if range => {
                match (token(start + 2), token(start + 3)) {
                    (
                        Some(Token::Variable(element)),
                        Some(operator @ (Token::Declare | Token::Assign)),
                    ) => {
                        variables.extend([index.clone(), element.clone()]);
                        assign = *operator == Token::Assign;
                        *position += 4;
                    }
                    _ => return self.error("range can only initialize variables"),
                }
            }
            _ => {}
        }
        if assign && let Some(name) = variables.iter().find(|v| !self.variables.contains(v)) {
            return self.error(format!("undefined variable \"{name}\""));
        }

        let mut commands = vec![Vec::new()];
        while let Some(token) = token(*position) {
            match token {
                Token::Close => break,
                Token::Pipe => {
                    *position += 1;
                    commands.push(Vec::new());
                }
                _ => {
                    let operand = self.operand(tokens, position)?;
                    if let Some(command) = commands.last_mut() {
                        command.push(operand);
                    }
                }
            }
        }
        if commands.iter().any(Vec::is_empty) {
            return self.error("missing value for command");
        }
        if !assign {
            self.variables.extend(variables.iter().cloned());
        }
        Ok(Pipeline {
            line,
            variables,
            assign,
            commands,
        })
    }

    fn operand(&mut self, tokens: &[Lexed], position: &mut usize) -> Result<Expr> {
        let token = &tokens[*position].token;
        *position += 1;
        let mut expr = match token {
            Token::Literal(value) => Expr::Literal(value.clone()),
            Token::Dot => Expr::Dot,
            Token::Field(name) => Expr::Field(Box::new(Expr::Dot), name.clone()),
            Token::Variable(name) => {
                if !self.variables.contains(name) {
                    return self.error(format!("undefined variable \"{name}\""));
                }
                Expr::Variable(name.clone())
            }
            Token::Word(word) => match word.as_str() {
                "true" => Expr::Literal(true.into()),
                "false" => Expr::Literal(false.into()),
                "nil" => Expr::Literal(Value::Null),
                name if functions::BUILTINS.contains(&name)
                    || self.sprig && functions::SPRIG.contains(&name) =>
                {
                    Expr::Function(word.clone())
                }
                name => {
                    return self.error(format!(
                        "function \"{name}\" is not defined or not supported by the Rust server"
                    ));
                }
            },
            Token::Open => {
                let pipeline = self.pipeline_at(tokens, position, false)?;
                if !matches!(
                    tokens.get(*position),
                    Some(Lexed {
                        token: Token::Close,
                        ..
                    })
                ) {
                    return self.error("unclosed left paren");
                }
                *position += 1;
                Expr::Pipeline(pipeline)
            }
            other => return self.error(format!("unexpected {other:?} in operand")),
        };
        while let Some(Lexed {
            token: Token::Field(name),
            spaced: false,
        }) = tokens.get(*position)
        {
            *position += 1;
            expr = Expr::Field(Box::new(expr), name.clone());
        }
        Ok(expr)
    }
}
