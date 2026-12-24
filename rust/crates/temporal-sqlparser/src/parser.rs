//! The SELECT rules of `sql.y`, by recursive descent with one token of lookahead.
//!
//! A token is read only when a rule needs it, as in the generated Go parser, because error messages
//! contain the tokenizer's position.

use thiserror::Error;

use crate::ast::*;
use crate::keywords::Category;
use crate::token::{Kind, Token, Tokenizer};

const MAX_NESTING: usize = 200;
const MAX_DEPTH: usize = 1000;

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum ParseError {
    /// The text of Go's error.
    #[error("{0}")]
    Syntax(String),
    /// Something that Go parses and this crate does not.
    #[error("{0} is not supported in queries")]
    Unsupported(String),
}

type Result<T> = std::result::Result<T, ParseError>;

/// `Expr::And` or `Expr::Or`.
type BinaryNode = fn(Box<Expr>, Box<Expr>) -> Expr;

/// A node with the number of levels it has in Go's tree, which Go limits.
struct Node<T> {
    value: T,
    height: usize,
}

type ExprNode = Node<Expr>;

fn leaf(value: Expr) -> ExprNode {
    Node { value, height: 1 }
}

/// Splits nodes into their values and the largest height.
fn split<T>(nodes: Vec<Node<T>>) -> (Vec<T>, usize) {
    let height = nodes.iter().map(|n| n.height).max().unwrap_or(0);
    (nodes.into_iter().map(|n| n.value).collect(), height)
}

/// Parses one SELECT statement, which may end with a semicolon.
pub fn parse(sql: &str) -> Result<Select> {
    let mut parser = Parser {
        tokenizer: Tokenizer::new(sql),
        lookahead: None,
        last_text: None,
        nesting: 0,
        too_deep: false,
    };
    if !parser.take_word("select") {
        return Err(parser.statement_error());
    }
    let select = parser.select()?;
    parser.take_symbol(";");
    if parser.peek() != Kind::Eof {
        return Err(parser.syntax_error());
    }
    if parser.too_deep || select.height > MAX_DEPTH {
        return Err(ParseError::Syntax("max ast depth reached".into()));
    }
    Ok(select.value)
}

struct Parser<'a> {
    tokenizer: Tokenizer<'a>,
    lookahead: Option<Token>,
    /// Text of the last token read.
    last_text: Option<String>,
    nesting: usize,
    too_deep: bool,
}

/// Tokens.
impl Parser<'_> {
    fn peek(&mut self) -> Kind {
        if let Some(token) = &self.lookahead {
            return token.kind;
        }
        let token = self.tokenizer.lex();
        let kind = token.kind;
        self.last_text.clone_from(&token.text);
        self.lookahead = Some(token);
        kind
    }

    fn bump(&mut self) -> String {
        self.peek();
        self.lookahead
            .take()
            .map(Token::into_text)
            .unwrap_or_default()
    }

    fn peek_word(&mut self) -> &'static str {
        match self.peek() {
            Kind::Keyword(word, _) => word,
            _ => "",
        }
    }

    fn peek_symbol(&mut self) -> &'static str {
        match self.peek() {
            Kind::Sym(symbol) => symbol,
            _ => "",
        }
    }

    fn take_if(&mut self, found: bool) -> bool {
        if found {
            self.lookahead = None;
        }
        found
    }

    fn take_word(&mut self, word: &str) -> bool {
        let found = self.peek_word() == word;
        self.take_if(found)
    }

    fn take_symbol(&mut self, symbol: &str) -> bool {
        let found = self.peek_symbol() == symbol;
        self.take_if(found)
    }

    fn expect_word(&mut self, word: &str) -> Result<()> {
        if self.take_word(word) {
            return Ok(());
        }
        Err(self.syntax_error())
    }

    fn expect_symbol(&mut self, symbol: &str) -> Result<()> {
        if self.take_symbol(symbol) {
            return Ok(());
        }
        Err(self.syntax_error())
    }

    fn expect_kind(&mut self, kind: Kind) -> Result<String> {
        if self.peek() == kind {
            return Ok(self.bump());
        }
        Err(self.syntax_error())
    }

    fn peek_identifier(&mut self) -> bool {
        matches!(self.peek(), Kind::Id | Kind::Keyword(_, Category::Free))
    }

    /// `sql_id` and `table_id`
    fn identifier(&mut self) -> Result<String> {
        if self.peek_identifier() {
            return Ok(self.bump());
        }
        Err(self.syntax_error())
    }

    /// `reserved_sql_id` and `reserved_table_id`
    fn any_identifier(&mut self) -> Result<String> {
        if matches!(self.peek(), Kind::Keyword(_, Category::Reserved)) {
            return Ok(self.bump());
        }
        self.identifier()
    }

    fn error(&self, message: &str) -> ParseError {
        let position = self.tokenizer.position;
        ParseError::Syntax(match &self.last_text {
            Some(text) => format!("{message} at position {position} near '{text}'"),
            None => format!("{message} at position {position}"),
        })
    }

    /// The error for the next token.
    fn syntax_error(&mut self) -> ParseError {
        if self.peek_word() == "union" {
            return ParseError::Unsupported("union".into());
        }
        self.error("syntax error")
    }

    fn statement_error(&mut self) -> ParseError {
        const STATEMENTS: &[&str] = &[
            "alter", "analyze", "begin", "commit", "create", "delete", "desc", "describe", "drop",
            "explain", "insert", "optimize", "rename", "repair", "replace", "rollback", "set",
            "show", "start", "stream", "truncate", "update", "use",
        ];
        let word = self.peek_word();
        if STATEMENTS.contains(&word) {
            return ParseError::Unsupported(format!("statement {word}"));
        }
        if self.peek_symbol() == "(" {
            return ParseError::Unsupported("a parenthesized statement".into());
        }
        self.syntax_error()
    }

    /// Called right after the token that opens a level, before reading the next one.
    fn nest(&mut self) -> Result<()> {
        self.nesting += 1;
        if self.nesting == MAX_NESTING {
            return Err(self.error("max nesting level reached"));
        }
        Ok(())
    }

    fn open(&mut self) -> Result<()> {
        self.expect_symbol("(")?;
        self.nest()
    }

    fn close(&mut self) -> Result<()> {
        self.expect_symbol(")")?;
        self.nesting -= 1;
        Ok(())
    }

    /// A node above children with the given height. A tree that is too deep is dropped, so that no
    /// recursion over it can overflow the stack; Go reports the depth only after parsing.
    fn above(&mut self, height: usize, value: Expr) -> ExprNode {
        if height >= MAX_DEPTH {
            self.too_deep = true;
            return leaf(Expr::Null);
        }
        Node {
            value,
            height: height + 1,
        }
    }
}

/// The statement.
impl Parser<'_> {
    /// Everything after `select`.
    fn select(&mut self) -> Result<Node<Select>> {
        self.tokenizer.allow_comments = true;
        let mut comments = Vec::new();
        while self.peek() == Kind::Comment {
            comments.push(self.bump());
        }
        self.tokenizer.allow_comments = false;

        let cache = match self.peek_word() {
            "sql_cache" => "sql_cache ",
            "sql_no_cache" => "sql_no_cache ",
            _ => "",
        };
        self.take_if(!cache.is_empty());
        if self.peek_word() == "next" {
            return Err(ParseError::Unsupported("select next".into()));
        }
        let distinct = self.take_word("distinct");
        let straight_join = self.take_word("straight_join");
        let (exprs, mut height) = split(self.select_exprs()?);
        // The table with its name and identifier.
        height = height.max(3);

        let (from, from_alias) = if self.take_word("from") {
            self.table()?
        } else {
            let name = "dual".into();
            let qualifier = String::new();
            (TableName { qualifier, name }, String::new())
        };
        let filter = self.optional_expr("where", &mut height)?;
        let mut group_by = Vec::new();
        if self.take_word("group") {
            self.expect_word("by")?;
            let (exprs, h) = split(self.exprs()?);
            height = height.max(h);
            group_by = exprs;
        }
        let having = self.optional_expr("having", &mut height)?;
        let (order_by, h) = self.order_by()?;
        height = height.max(h);
        let limit = self.limit(&mut height)?;
        let lock = self.lock()?;
        let value = Select {
            comments,
            cache,
            distinct,
            straight_join,
            exprs,
            from,
            from_alias,
            filter,
            group_by,
            having,
            order_by,
            limit,
            lock,
        };
        // The clauses are nodes too.
        let height = height + 2;
        Ok(Node { value, height })
    }

    fn table(&mut self) -> Result<(TableName, String)> {
        if self.peek_symbol() == "(" {
            return Err(ParseError::Unsupported("a parenthesis after from".into()));
        }
        let mut table = TableName {
            qualifier: String::new(),
            name: self.identifier()?,
        };
        if self.take_symbol(".") {
            table.qualifier = std::mem::replace(&mut table.name, self.any_identifier()?);
        }
        if self.peek_word() == "partition" {
            return Err(ParseError::Unsupported("partition".into()));
        }
        let alias = self.alias()?;
        const OTHERS: &[&str] = &[
            "cross",
            "force",
            "ignore",
            "inner",
            "join",
            "left",
            "natural",
            "right",
            "straight_join",
            "use",
        ];
        let word = self.peek_word();
        if OTHERS.contains(&word) {
            return Err(ParseError::Unsupported(format!("{word} after a table")));
        }
        if self.peek_symbol() == "," {
            return Err(ParseError::Unsupported("a list of tables".into()));
        }
        Ok((table, alias))
    }

    /// `as_ci_opt` and `as_opt_id`
    fn alias(&mut self) -> Result<String> {
        let required = self.take_word("as");
        if self.peek() == Kind::Str {
            return Ok(self.bump());
        }
        if required || self.peek_identifier() {
            return self.identifier();
        }
        Ok(String::new())
    }

    fn optional_expr(&mut self, word: &str, height: &mut usize) -> Result<Option<Expr>> {
        if !self.take_word(word) {
            return Ok(None);
        }
        let expr = self.expr()?;
        *height = expr.height.max(*height);
        Ok(Some(expr.value))
    }

    fn order_by(&mut self) -> Result<(Vec<Order>, usize)> {
        if !self.take_word("order") {
            return Ok((Vec::new(), 0));
        }
        self.expect_word("by")?;
        let mut orders = Vec::new();
        loop {
            let Node { value, height } = self.expr()?;
            let descending = self.take_word("desc");
            if !descending {
                self.take_word("asc");
            }
            orders.push(Node {
                value: Order {
                    expr: value,
                    descending,
                },
                height: height + 1,
            });
            if !self.take_symbol(",") {
                return Ok(split(orders));
            }
        }
    }

    fn limit(&mut self, height: &mut usize) -> Result<Option<Limit>> {
        let Some(first) = self.optional_expr("limit", height)? else {
            return Ok(None);
        };
        let comma = self.take_symbol(",");
        if !comma && !self.take_word("offset") {
            return Ok(Some(Limit {
                offset: None,
                row_count: first,
            }));
        }
        let second = self.expr()?;
        *height = second.height.max(*height);
        let (offset, row_count) = if comma {
            (first, second.value)
        } else {
            (second.value, first)
        };
        Ok(Some(Limit {
            offset: Some(offset),
            row_count,
        }))
    }

    fn lock(&mut self) -> Result<&'static str> {
        if self.take_word("for") {
            self.expect_word("update")?;
            return Ok(" for update");
        }
        if self.take_word("lock") {
            self.expect_word("in")?;
            self.expect_word("share")?;
            self.expect_word("mode")?;
            return Ok(" lock in share mode");
        }
        Ok("")
    }

    fn select_exprs(&mut self) -> Result<Vec<Node<SelectExpr>>> {
        let mut exprs = vec![self.select_expr()?];
        while self.take_symbol(",") {
            exprs.push(self.select_expr()?);
        }
        Ok(exprs)
    }

    fn select_expr(&mut self) -> Result<Node<SelectExpr>> {
        // The star has a table name with its identifier below it.
        let star = |table| Node {
            value: SelectExpr::Star(table),
            height: 3,
        };
        if self.take_symbol("*") {
            return Ok(star(TableName::default()));
        }
        let first = if self.peek_identifier() {
            match self.name(true)? {
                Name::Star(table) => return Ok(star(table)),
                Name::Expr(expr) => Some(expr),
            }
        } else {
            None
        };
        let Node { value, height } = self.expr_from(first, 0)?;
        Ok(Node {
            value: SelectExpr::Aliased {
                expr: value,
                alias: self.alias()?,
            },
            height: height + 1,
        })
    }
}

/// What starts with an identifier.
enum Name {
    Star(TableName),
    Expr(ExprNode),
}

const OR: u8 = 1;
const AND: u8 = 2;
const NOT: u8 = 3;

/// Precedence of an operator between values. All of them are left associative.
fn precedence(symbol: &str, word: &str) -> Option<(u8, &'static str)> {
    Some(match (symbol, word) {
        ("|", _) => (1, "|"),
        ("&", _) => (2, "&"),
        ("<<", _) => (3, "<<"),
        (">>", _) => (3, ">>"),
        ("+", _) => (4, "+"),
        ("-", _) => (4, "-"),
        ("*", _) => (5, "*"),
        ("/", _) => (5, "/"),
        ("%", _) | (_, "mod") => (5, "%"),
        (_, "div") => (5, "div"),
        ("^", _) => (6, "^"),
        (_, "collate") => (COLLATE, "collate"),
        _ => return None,
    })
}

const UNARY: u8 = 7;
const COLLATE: u8 = 8;

/// Conditions.
impl Parser<'_> {
    fn exprs(&mut self) -> Result<Vec<ExprNode>> {
        let mut exprs = vec![self.expr()?];
        while self.take_symbol(",") {
            exprs.push(self.expr()?);
        }
        Ok(exprs)
    }

    fn expr(&mut self) -> Result<ExprNode> {
        self.expr_from(None, 0)
    }

    /// An expression of operators that bind at least as tightly as `min`. `first` is its first
    /// value, if that was read already.
    fn expr_from(&mut self, first: Option<ExprNode>, min: u8) -> Result<ExprNode> {
        let mut left = if first.is_some() {
            self.condition(first)?
        } else {
            match self.peek_word() {
                "not" => {
                    self.bump();
                    self.nest()?;
                    let Node { value, height } = self.expr_from(None, NOT)?;
                    self.nesting -= 1;
                    self.above(height, Expr::Not(Box::new(value)))
                }
                "default" => {
                    self.bump();
                    let mut column = String::new();
                    if self.peek_symbol() == "(" {
                        self.open()?;
                        column = self.expect_kind(Kind::Id)?;
                        self.close()?;
                    }
                    leaf(Expr::Default(column))
                }
                "exists" => {
                    self.bump();
                    self.open()?;
                    self.expect_word("select")?;
                    let Node { value, height } = self.select()?;
                    self.close()?;
                    self.above(height + 1, Expr::Exists(Box::new(value)))
                }
                _ => self.condition(None)?,
            }
        };
        loop {
            let word = self.peek_word();
            let (level, build): (_, BinaryNode) = match word {
                "is" => {
                    self.bump();
                    let operator = self.is_suffix()?;
                    let expr = Box::new(left.value);
                    left = self.above(left.height, Expr::Is { expr, operator });
                    continue;
                }
                "and" => (AND, Expr::And),
                "or" => (OR, Expr::Or),
                _ => return Ok(left),
            };
            if level < min {
                return Ok(left);
            }
            self.bump();
            let right = self.expr_from(None, level + 1)?;
            let height = left.height.max(right.height);
            left = self.above(height, build(Box::new(left.value), Box::new(right.value)));
        }
    }

    fn is_suffix(&mut self) -> Result<&'static str> {
        let not = self.take_word("not");
        let operator = match (not, self.peek_word()) {
            (false, "null") => "is null",
            (true, "null") => "is not null",
            (false, "true") => "is true",
            (true, "true") => "is not true",
            (false, "false") => "is false",
            (true, "false") => "is not false",
            _ => return Err(self.syntax_error()),
        };
        self.bump();
        Ok(operator)
    }

    /// `condition`, or a value alone.
    fn condition(&mut self, first: Option<ExprNode>) -> Result<ExprNode> {
        let left = self.value_from(first, 0)?;
        if let symbol @ ("=" | "<" | ">" | "<=" | ">=" | "!=" | "<=>") = self.peek_symbol() {
            self.bump();
            let right = self.value()?;
            return Ok(self.comparison(left, symbol, right, None));
        }
        let not = self.take_word("not");
        let word = self.peek_word();
        let operator = match (word, not) {
            ("in", false) => "in",
            ("in", true) => "not in",
            ("like", false) => "like",
            ("like", true) => "not like",
            ("regexp", false) => "regexp",
            ("regexp", true) => "not regexp",
            ("starts_with", false) => "starts_with",
            ("starts_with", true) => "not starts_with",
            ("between", false) => "between",
            ("between", true) => "not between",
            (_, true) => return Err(self.syntax_error()),
            (_, false) => return Ok(left),
        };
        self.bump();
        if word == "in" {
            let right = self.in_list()?;
            return Ok(self.comparison(left, operator, right, None));
        }
        let right = self.value()?;
        if word == "between" {
            self.expect_word("and")?;
            let to = self.value()?;
            let height = left.height.max(right.height).max(to.height);
            let range = Expr::Range {
                left: Box::new(left.value),
                operator,
                from: Box::new(right.value),
                to: Box::new(to.value),
            };
            return Ok(self.above(height, range));
        }
        let escape = if word == "like" && self.take_word("escape") {
            Some(self.value()?)
        } else {
            None
        };
        Ok(self.comparison(left, operator, right, escape))
    }

    fn comparison(
        &mut self,
        left: ExprNode,
        operator: &'static str,
        right: ExprNode,
        escape: Option<ExprNode>,
    ) -> ExprNode {
        let escape_height = escape.as_ref().map_or(0, |e| e.height);
        let height = left.height.max(right.height).max(escape_height);
        let expr = Expr::Comparison {
            left: Box::new(left.value),
            operator,
            right: Box::new(right.value),
            escape: escape.map(|e| Box::new(e.value)),
        };
        self.above(height, expr)
    }

    /// `col_tuple`
    fn in_list(&mut self) -> Result<ExprNode> {
        if self.peek() == Kind::ListArg {
            return Ok(leaf(Expr::ListArg(self.bump())));
        }
        self.open()?;
        if self.peek_word() == "select" {
            return self.subquery();
        }
        let list = self.exprs()?;
        self.close()?;
        Ok(self.tuple(list))
    }

    fn tuple(&mut self, list: Vec<ExprNode>) -> ExprNode {
        let (list, height) = split(list);
        // Go has a list node below the tuple.
        self.above(height + 1, Expr::Tuple(list))
    }

    /// The rest of a subquery, from `select`.
    fn subquery(&mut self) -> Result<ExprNode> {
        self.expect_word("select")?;
        let Node { value, height } = self.select()?;
        self.close()?;
        Ok(self.above(height, Expr::Subquery(Box::new(value))))
    }
}

/// Values.
impl Parser<'_> {
    fn value(&mut self) -> Result<ExprNode> {
        self.value_from(None, 0)
    }

    fn value_from(&mut self, first: Option<ExprNode>, min: u8) -> Result<ExprNode> {
        let mut left = match first {
            Some(first) => first,
            None => self.operand()?,
        };
        loop {
            let (symbol, word) = (self.peek_symbol(), self.peek_word());
            let Some((level, operator)) = precedence(symbol, word) else {
                return Ok(left);
            };
            if level < min {
                return Ok(left);
            }
            self.bump();
            let expr = Box::new(left.value);
            if level == COLLATE {
                if !matches!(self.peek(), Kind::Id | Kind::Str) {
                    return Err(self.syntax_error());
                }
                let charset = self.bump();
                left = self.above(left.height, Expr::Collate { expr, charset });
                continue;
            }
            let right = self.value_from(None, level + 1)?;
            let height = left.height.max(right.height);
            let binary = Expr::Binary {
                left: expr,
                operator,
                right: Box::new(right.value),
            };
            left = self.above(height, binary);
        }
    }

    fn operand(&mut self) -> Result<ExprNode> {
        let literal = match self.peek() {
            Kind::Str => Literal::Str,
            Kind::Int => Literal::Int,
            Kind::Float => Literal::Float,
            Kind::Hex => Literal::Hex,
            Kind::HexNum => Literal::HexNum,
            Kind::Bit => Literal::Bit,
            Kind::ValueArg => Literal::Arg,
            Kind::Id | Kind::Keyword(_, Category::Free) => {
                return match self.name(false)? {
                    Name::Expr(expr) => Ok(expr),
                    Name::Star(_) => Err(self.syntax_error()),
                };
            }
            Kind::Keyword(word, _) => return self.keyword_operand(word),
            Kind::Sym("(") => return self.parenthesis(),
            Kind::Sym(operator @ ("+" | "-" | "~" | "!")) => return self.unary(operator),
            _ => return Err(self.syntax_error()),
        };
        Ok(leaf(Expr::Literal(literal(self.bump()))))
    }

    fn parenthesis(&mut self) -> Result<ExprNode> {
        self.open()?;
        if self.peek_word() == "select" {
            return self.subquery();
        }
        let mut list = self.exprs()?;
        self.close()?;
        if list.len() == 1
            && let Some(Node { value, height }) = list.pop()
        {
            return Ok(self.above(height, Expr::Paren(Box::new(value))));
        }
        Ok(self.tuple(list))
    }

    fn unary(&mut self, operator: &'static str) -> Result<ExprNode> {
        self.bump();
        self.nest()?;
        let Node { value, height } = self.value_from(None, UNARY)?;
        self.nesting -= 1;
        if let ("+" | "-", Expr::Literal(Literal::Int(text))) = (operator, &value) {
            let text = match (operator, text.strip_prefix('-')) {
                ("+", _) => text.clone(),
                (_, Some(text)) => text.into(),
                (_, None) => format!("-{text}"),
            };
            return Ok(leaf(Expr::Literal(Literal::Int(text))));
        }
        let expr = Box::new(value);
        Ok(self.above(height, Expr::Unary { operator, expr }))
    }

    fn keyword_operand(&mut self, word: &'static str) -> Result<ExprNode> {
        let value = match word {
            "null" => Expr::Null,
            "true" => Expr::Bool(true),
            "false" => Expr::Bool(false),
            "binary" => return self.unary("binary "),
            "_binary" => return self.unary("_binary "),
            "interval" => {
                self.bump();
                self.nest()?;
                let Node { value, height } = self.value()?;
                let unit = self.identifier()?;
                self.nesting -= 1;
                let expr = Box::new(value);
                return Ok(self.above(height, Expr::Interval { expr, unit }));
            }
            "left" | "right" | "if" | "database" | "mod" | "replace" => {
                self.bump();
                self.open()?;
                let empty = word == "database" && self.peek_symbol() == ")";
                let exprs = if empty {
                    Vec::new()
                } else {
                    self.select_exprs()?
                };
                self.close()?;
                return Ok(self.function(String::new(), word.into(), false, exprs));
            }
            "current_timestamp" | "utc_timestamp" | "utc_time" | "utc_date" | "localtime"
            | "localtimestamp" | "current_date" | "current_time" => {
                self.bump();
                if self.peek_symbol() == "(" {
                    self.open()?;
                    self.close()?;
                }
                return Ok(self.function(String::new(), word.into(), false, Vec::new()));
            }
            "group_concat" => return self.group_concat(),
            "case" | "cast" | "convert" | "match" | "substr" | "substring" | "values" => {
                return Err(ParseError::Unsupported(word.into()));
            }
            _ => return Err(self.syntax_error()),
        };
        self.bump();
        Ok(leaf(value))
    }

    fn group_concat(&mut self) -> Result<ExprNode> {
        self.bump();
        self.open()?;
        let distinct = self.take_word("distinct");
        let (exprs, height) = split(self.select_exprs()?);
        let (order_by, order_height) = self.order_by()?;
        let separator = if self.take_word("separator") {
            Some(self.expect_kind(Kind::Str)?)
        } else {
            None
        };
        self.close()?;
        let expr = Expr::GroupConcat {
            distinct,
            exprs,
            order_by,
            separator,
        };
        Ok(self.above(height.max(order_height) + 1, expr))
    }

    fn function(
        &mut self,
        qualifier: String,
        name: String,
        distinct: bool,
        exprs: Vec<Node<SelectExpr>>,
    ) -> ExprNode {
        let (exprs, height) = split(exprs);
        let func = FuncExpr {
            qualifier,
            name,
            distinct,
            exprs,
        };
        // Go has a list node below the function.
        self.above(height + 1, Expr::Func(func))
    }

    /// A column, a function call or, if `star` is set, `table.*`.
    fn name(&mut self, star: bool) -> Result<Name> {
        let first = self.identifier()?;
        if self.peek_symbol() == "(" {
            self.open()?;
            let distinct = self.take_word("distinct");
            return self.call(String::new(), first, distinct);
        }
        let mut column = ColName {
            name: first,
            ..ColName::default()
        };
        if self.take_symbol(".") {
            let table = std::mem::take(&mut column.name);
            column.qualifier.name = table;
            if star && self.take_symbol("*") {
                return Ok(Name::Star(column.qualifier));
            }
            column.name = self.any_identifier()?;
            if self.peek_symbol() == "(" {
                self.open()?;
                return self.call(column.qualifier.name, column.name, false);
            }
            if self.take_symbol(".") {
                column.qualifier.qualifier =
                    std::mem::replace(&mut column.qualifier.name, column.name);
                if star && self.take_symbol("*") {
                    return Ok(Name::Star(column.qualifier));
                }
                column.name = self.any_identifier()?;
            }
        }
        // The column has a table name with its identifier below it.
        let column = Node {
            value: Expr::Column(column),
            height: 3,
        };
        let operator @ ("->" | "->>") = self.peek_symbol() else {
            return Ok(Name::Expr(column));
        };
        self.bump();
        let literal = match self.peek() {
            Kind::Str
            | Kind::Int
            | Kind::Float
            | Kind::Hex
            | Kind::HexNum
            | Kind::Bit
            | Kind::ValueArg
            | Kind::Keyword("null", _) => self.operand()?,
            _ => return Err(self.syntax_error()),
        };
        let binary = Expr::Binary {
            left: Box::new(column.value),
            operator,
            right: Box::new(literal.value),
        };
        Ok(Name::Expr(self.above(column.height, binary)))
    }

    /// The rest of a function call, after the parenthesis and `distinct`.
    fn call(&mut self, qualifier: String, name: String, distinct: bool) -> Result<Name> {
        let empty = !distinct && self.peek_symbol() == ")";
        let exprs = if empty {
            Vec::new()
        } else {
            self.select_exprs()?
        };
        self.close()?;
        Ok(Name::Expr(self.function(qualifier, name, distinct, exprs)))
    }
}
