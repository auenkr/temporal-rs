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

impl Expr {
    fn add_columns<'a>(&'a self, columns: &mut Vec<&'a ColName>) {
        match self {
            Self::Column(column) => columns.push(column),
            Self::And(left, right)
            | Self::Or(left, right)
            | Self::Binary { left, right, .. } => {
                left.add_columns(columns);
                right.add_columns(columns);
            }
            Self::Comparison {
                left,
                right,
                escape,
                ..
            } => {
                left.add_columns(columns);
                right.add_columns(columns);
                if let Some(escape) = escape {
                    escape.add_columns(columns);
                }
            }
            Self::Range { left, from, to, .. } => {
                for expr in [left, from, to] {
                    expr.add_columns(columns);
                }
            }
            Self::Not(expr)
            | Self::Paren(expr)
            | Self::Is { expr, .. }
            | Self::Unary { expr, .. }
            | Self::Interval { expr, .. }
            | Self::Collate { expr, .. } => expr.add_columns(columns),
            Self::Exists(select) | Self::Subquery(select) => select.add_columns(columns),
            Self::Tuple(exprs) => {
                for expr in exprs {
                    expr.add_columns(columns);
                }
            }
            Self::Func(func) => add_selected(&func.exprs, columns),
            Self::GroupConcat {
                exprs, order_by, ..
            } => {
                add_selected(exprs, columns);
                for order in order_by {
                    order.expr.add_columns(columns);
                }
            }
            Self::Literal(_)
            | Self::Null
            | Self::Bool(_)
            | Self::ListArg(_)
            | Self::Default(_) => {}
        }
    }
}

fn add_selected<'a>(exprs: &'a [SelectExpr], columns: &mut Vec<&'a ColName>) {
    for expr in exprs {
        if let SelectExpr::Aliased { expr, .. } = expr {
            expr.add_columns(columns);
        }
    }
}

impl Select {
    /// All columns that the statement mentions, in the order in which Go's `Walk` visits them.
    pub fn columns(&self) -> Vec<&ColName> {
        let mut columns = Vec::new();
        self.add_columns(&mut columns);
        columns
    }

    fn add_columns<'a>(&'a self, columns: &mut Vec<&'a ColName>) {
        add_selected(&self.exprs, columns);
        let exprs = self.filter.iter().chain(&self.group_by).chain(&self.having);
        for expr in exprs.chain(self.order_by.iter().map(|order| &order.expr)) {
            expr.add_columns(columns);
        }
        if let Some(limit) = &self.limit {
            for expr in limit.offset.iter().chain([&limit.row_count]) {
                expr.add_columns(columns);
            }
        }
    }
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
