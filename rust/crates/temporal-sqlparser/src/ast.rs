//! The nodes of `ast.go`.

/// An expression. Operators are written as in Go's `Format`, for example `not in` and `!=`.
#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Paren(Box<Expr>),
    Comparison {
        left: Box<Expr>,
        operator: &'static str,
        right: Box<Expr>,
        escape: Option<Box<Expr>>,
    },
    /// `between` and `not between`.
    Range {
        left: Box<Expr>,
        operator: &'static str,
        from: Box<Expr>,
        to: Box<Expr>,
    },
    Is {
        expr: Box<Expr>,
        operator: &'static str,
    },
    Exists(Box<Select>),
    Literal(Literal),
    Null,
    Bool(bool),
    Column(ColName),
    Tuple(Vec<Expr>),
    Subquery(Box<Select>),
    /// With its two leading colons.
    ListArg(String),
    Binary {
        left: Box<Expr>,
        operator: &'static str,
        right: Box<Expr>,
    },
    Unary {
        operator: &'static str,
        expr: Box<Expr>,
    },
    Interval {
        expr: Box<Expr>,
        unit: String,
    },
    Collate {
        expr: Box<Expr>,
        charset: String,
    },
    Func(FuncExpr),
    GroupConcat {
        distinct: bool,
        exprs: Vec<SelectExpr>,
        order_by: Vec<Order>,
        separator: Option<String>,
    },
    Default(String),
}

/// `SQLVal`. Numbers keep their text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Literal {
    Str(String),
    Int(String),
    Float(String),
    HexNum(String),
    Hex(String),
    Bit(String),
    /// With its leading colon.
    Arg(String),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableName {
    pub qualifier: String,
    pub name: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColName {
    pub qualifier: TableName,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FuncExpr {
    pub qualifier: String,
    pub name: String,
    pub distinct: bool,
    pub exprs: Vec<SelectExpr>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SelectExpr {
    Star(TableName),
    Aliased { expr: Expr, alias: String },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Order {
    pub expr: Expr,
    pub descending: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Limit {
    pub offset: Option<Expr>,
    pub row_count: Expr,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Select {
    pub comments: Vec<String>,
    /// `sql_cache ` or `sql_no_cache `, otherwise empty.
    pub cache: &'static str,
    pub distinct: bool,
    pub straight_join: bool,
    pub exprs: Vec<SelectExpr>,
    pub from: TableName,
    pub from_alias: String,
    pub filter: Option<Expr>,
    pub group_by: Vec<Expr>,
    pub having: Option<Expr>,
    pub order_by: Vec<Order>,
    pub limit: Option<Limit>,
    /// ` for update` or ` lock in share mode`, otherwise empty.
    pub lock: &'static str,
}
