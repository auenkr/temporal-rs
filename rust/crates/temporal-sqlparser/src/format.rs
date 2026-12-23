//! Go's `Format` methods. The depth limit of the parser bounds the recursion.

use std::fmt::{Display, Formatter, Result, Write};

use crate::ast::*;
use crate::keywords;
use crate::token::{is_carat, is_digit, is_letter};

/// Writes an identifier, in backquotes if it needs them.
struct Id<'a>(&'a str);

impl Display for Id<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let system_variable = self.0.starts_with("@@");
        let plain = self.0.char_indices().all(|(i, c)| {
            // Go cuts the character to 16 bits too.
            let c = c as u32 as u16;
            is_letter(c) || (system_variable && is_carat(c)) || (i > 0 && is_digit(c))
        });
        if plain && keywords::lookup(&self.0.to_lowercase()).is_none() {
            return f.write_str(self.0);
        }
        write!(f, "`{}`", self.0.replace('`', "``"))
    }
}

struct List<'a, T>(&'a [T]);

impl<T: Display> Display for List<'_, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        for (i, item) in self.0.iter().enumerate() {
            let separator = if i == 0 { "" } else { ", " };
            write!(f, "{separator}{item}")?;
        }
        Ok(())
    }
}

/// A list after its keywords, or nothing if it is empty.
struct Clause<'a, T>(&'a str, &'a [T]);

impl<T: Display> Display for Clause<'_, T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        if self.1.is_empty() {
            return Ok(());
        }
        write!(f, " {} {}", self.0, List(self.1))
    }
}

fn distinct(distinct: bool) -> &'static str {
    if distinct { "distinct " } else { "" }
}

impl Display for Literal {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match self {
            Self::Str(v) => {
                f.write_char('\'')?;
                for c in v.chars() {
                    match c {
                        '\0' => f.write_str("\\0")?,
                        '\u{8}' => f.write_str("\\b")?,
                        '\n' => f.write_str("\\n")?,
                        '\r' => f.write_str("\\r")?,
                        '\t' => f.write_str("\\t")?,
                        '\u{1a}' => f.write_str("\\Z")?,
                        '\'' | '"' | '\\' => write!(f, "\\{c}")?,
                        c => f.write_char(c)?,
                    }
                }
                f.write_char('\'')
            }
            Self::Int(v) | Self::Float(v) | Self::HexNum(v) | Self::Arg(v) => f.write_str(v),
            Self::Hex(v) => write!(f, "X'{v}'"),
            Self::Bit(v) => write!(f, "B'{v}'"),
        }
    }
}

impl Display for TableName {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        if self.name.is_empty() {
            return Ok(());
        }
        if !self.qualifier.is_empty() {
            write!(f, "{}.", Id(&self.qualifier))?;
        }
        Id(&self.name).fmt(f)
    }
}

impl Display for ColName {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        if !self.qualifier.name.is_empty() {
            write!(f, "{}.", self.qualifier)?;
        }
        Id(&self.name).fmt(f)
    }
}

impl Display for FuncExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        if !self.qualifier.is_empty() {
            write!(f, "{}.", Id(&self.qualifier))?;
        }
        let distinct = distinct(self.distinct);
        write!(f, "{}({distinct}{})", self.name, List(&self.exprs))
    }
}

impl Display for SelectExpr {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match self {
            Self::Star(table) if table.name.is_empty() => f.write_char('*'),
            Self::Star(table) => write!(f, "{table}.*"),
            Self::Aliased { expr, alias } if alias.is_empty() => expr.fmt(f),
            Self::Aliased { expr, alias } => write!(f, "{expr} as {}", Id(alias)),
        }
    }
}

impl Display for Order {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match &self.expr {
            Expr::Null => return self.expr.fmt(f),
            Expr::Func(func) if func.name.eq_ignore_ascii_case("rand") => return func.fmt(f),
            _ => {}
        }
        let direction = if self.descending { "desc" } else { "asc" };
        write!(f, "{} {direction}", self.expr)
    }
}

impl Display for Expr {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        match self {
            Self::And(left, right) => write!(f, "{left} and {right}"),
            Self::Or(left, right) => write!(f, "{left} or {right}"),
            Self::Not(expr) => write!(f, "not {expr}"),
            Self::Paren(expr) => write!(f, "({expr})"),
            Self::Comparison {
                left,
                operator,
                right,
                escape,
            } => {
                write!(f, "{left} {operator} {right}")?;
                match escape {
                    Some(escape) => write!(f, " escape {escape}"),
                    None => Ok(()),
                }
            }
            Self::Range {
                left,
                operator,
                from,
                to,
            } => write!(f, "{left} {operator} {from} and {to}"),
            Self::Is { expr, operator } => write!(f, "{expr} {operator}"),
            Self::Exists(select) => write!(f, "exists ({select})"),
            Self::Literal(literal) => literal.fmt(f),
            Self::Null => f.write_str("null"),
            Self::Bool(v) => v.fmt(f),
            Self::Column(name) => name.fmt(f),
            Self::Tuple(exprs) => write!(f, "({})", List(exprs)),
            Self::Subquery(select) => write!(f, "({select})"),
            Self::ListArg(name) => f.write_str(name),
            Self::Binary {
                left,
                operator,
                right,
            } => write!(f, "{left} {operator} {right}"),
            Self::Unary { operator, expr } => {
                let nested = matches!(**expr, Self::Unary { .. });
                write!(f, "{operator}{}{expr}", if nested { " " } else { "" })
            }
            Self::Interval { expr, unit } => write!(f, "interval {expr} {unit}"),
            Self::Collate { expr, charset } => write!(f, "{expr} collate {charset}"),
            Self::Func(func) => func.fmt(f),
            Self::GroupConcat {
                distinct: d,
                exprs,
                order_by,
                separator,
            } => {
                let order_by = Clause("order by", order_by);
                write!(f, "group_concat({}{}{order_by}", distinct(*d), List(exprs))?;
                if let Some(separator) = separator {
                    write!(f, " separator '{separator}'")?;
                }
                f.write_char(')')
            }
            Self::Default(column) if column.is_empty() => f.write_str("default"),
            Self::Default(column) => write!(f, "default({column})"),
        }
    }
}

impl Display for Select {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.write_str("select ")?;
        for comment in &self.comments {
            write!(f, "{comment} ")?;
        }
        let hint = if self.straight_join {
            "straight_join "
        } else {
            ""
        };
        let exprs = List(&self.exprs);
        let distinct = distinct(self.distinct);
        write!(
            f,
            "{}{distinct}{hint}{exprs} from {}",
            self.cache, self.from
        )?;
        if !self.from_alias.is_empty() {
            write!(f, " as {}", Id(&self.from_alias))?;
        }
        if let Some(filter) = &self.filter {
            write!(f, " where {filter}")?;
        }
        Clause("group by", &self.group_by).fmt(f)?;
        if let Some(having) = &self.having {
            write!(f, " having {having}")?;
        }
        Clause("order by", &self.order_by).fmt(f)?;
        if let Some(limit) = &self.limit {
            f.write_str(" limit ")?;
            if let Some(offset) = &limit.offset {
                write!(f, "{offset}, ")?;
            }
            limit.row_count.fmt(f)?;
        }
        f.write_str(self.lock)
    }
}
