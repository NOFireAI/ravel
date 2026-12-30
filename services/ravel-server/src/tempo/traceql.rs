//! The closed TraceQL subset the search and tag value routes accept
//! (ADR-5697 decision 3 as amended), its parser, and its form as a SQL
//! predicate over the `spans` table.
//!
//! ```text
//! query     = "{" [ term { "&&" term } ] "}"
//! term      = condition | "(" equality { "||" equality } ")"
//! condition = equality | "duration" ( ">" | ">=" | "<" | "<=" ) duration
//! equality  = "status" "=" ( "error" | "ok" | "unset" )
//!           | text-field "=" string
//! text-field = "resource.service.name" | "name"
//!           | "span." key | "resource." key | "." key
//! ```
//!
//! The arms of one group name one field, as written: `span.a` and `.a` are two
//! fields here although both read the same stored attribute. Spaces, tabs and
//! line ends may stand between any two tokens. Everything else is a
//! [`Refusal`] that names the construct and its byte position.

use std::fmt;

/// The longest piece of the caller's text a refusal quotes, in characters.
const QUOTED_CHARS: usize = 64;

/// One spanset filter: the conditions a span must all meet.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Filter {
    pub conditions: Vec<Condition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Condition {
    /// The field holds one of the values. Never empty.
    Text {
        field: TextField,
        values: Vec<String>,
    },
    /// The span's status is one of these. Never empty.
    Status(Vec<Status>),
    /// The span's duration compared with a number of nanoseconds.
    Duration { op: DurationOp, ns: i64 },
}

/// A field compared with a string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextField {
    /// `resource.service.name`, the `service_name` column.
    ServiceName,
    /// The span's name.
    Name,
    /// A key of the span's merged attribute map. The scope is kept only as the
    /// spelling: it does not change what the condition matches.
    Attribute { scope: Scope, key: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope {
    Span,
    Resource,
    Unscoped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Error,
    Ok,
    Unset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurationOp {
    Greater,
    GreaterOrEqual,
    Less,
    LessOrEqual,
}

/// Text outside the subset: what stands there, and where.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unsupported at byte {at}: {construct}")]
pub struct Refusal {
    pub construct: String,
    /// Offset into the parsed text in bytes, from 0.
    pub at: usize,
}

impl Status {
    pub const ALL: [Status; 3] = [Status::Error, Status::Ok, Status::Unset];

    pub fn as_str(self) -> &'static str {
        match self {
            Status::Error => "error",
            Status::Ok => "ok",
            Status::Unset => "unset",
        }
    }

    /// The `status_code` column's value.
    pub fn code(self) -> u8 {
        match self {
            Status::Unset => 0,
            Status::Ok => 1,
            Status::Error => 2,
        }
    }

    pub fn from_code(code: u8) -> Option<Status> {
        Status::ALL.into_iter().find(|s| s.code() == code)
    }

    fn parse(word: &str) -> Option<Status> {
        Status::ALL.into_iter().find(|s| s.as_str() == word)
    }
}

impl DurationOp {
    fn as_str(self) -> &'static str {
        match self {
            DurationOp::Greater => ">",
            DurationOp::GreaterOrEqual => ">=",
            DurationOp::Less => "<",
            DurationOp::LessOrEqual => "<=",
        }
    }
}

impl fmt::Display for TextField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TextField::ServiceName => f.write_str("resource.service.name"),
            TextField::Name => f.write_str("name"),
            TextField::Attribute { scope, key } => {
                let prefix = match scope {
                    Scope::Span => "span.",
                    Scope::Resource => "resource.",
                    Scope::Unscoped => ".",
                };
                write!(f, "{prefix}{key}")
            }
        }
    }
}

/// The filter as TraceQL that [`parse`] reads back to the same filter.
impl fmt::Display for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("{")?;
        for (i, condition) in self.conditions.iter().enumerate() {
            if i > 0 {
                f.write_str(" && ")?;
            }
            match condition {
                Condition::Text { field, values } => {
                    write_group(f, values, |value| format!("{field}={}", quoted(value)))?;
                }
                Condition::Status(values) => {
                    write_group(f, values, |status| format!("status={}", status.as_str()))?;
                }
                Condition::Duration { op, ns } => write!(f, "duration{}{ns}ns", op.as_str())?,
            }
        }
        f.write_str("}")
    }
}

fn write_group<T>(
    f: &mut fmt::Formatter<'_>,
    values: &[T],
    arm: impl Fn(&T) -> String,
) -> fmt::Result {
    let arms: Vec<String> = values.iter().map(arm).collect();
    match arms.as_slice() {
        [one] => f.write_str(one),
        _ => write!(f, "({})", arms.join(" || ")),
    }
}

fn quoted(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

impl Filter {
    /// The filter as a SQL predicate over `spans`, `None` when it is empty.
    pub fn sql(&self) -> Option<String> {
        let conditions: Vec<String> = self.conditions.iter().map(Condition::sql).collect();
        (!conditions.is_empty()).then(|| conditions.join(" AND "))
    }
}

impl Condition {
    fn sql(&self) -> String {
        match self {
            Condition::Text { field, values } => one_of(
                &field.sql(),
                values.iter().map(|value| sql_string(value)).collect(),
            ),
            Condition::Status(values) => one_of(
                "\"status_code\"",
                values.iter().map(|s| s.code().to_string()).collect(),
            ),
            Condition::Duration { op, ns } => format!("\"duration_ns\" {} {ns}", op.as_str()),
        }
    }
}

/// `=` for one value, because only the equality form reaches the bloom probe.
fn one_of(column: &str, values: Vec<String>) -> String {
    match values.as_slice() {
        [one] => format!("{column} = {one}"),
        _ => format!("{column} IN ({})", values.join(", ")),
    }
}

impl TextField {
    /// The SQL expression that holds this field's value.
    pub fn sql(&self) -> String {
        match self {
            TextField::ServiceName => "\"service_name\"".to_string(),
            TextField::Name => "\"name\"".to_string(),
            TextField::Attribute { key, .. } => format!("\"attrs\"[{}]", sql_string(key)),
        }
    }
}

fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Parse a whole TraceQL query.
pub fn parse(text: &str) -> Result<Filter, Refusal> {
    Parser { text, at: 0 }.query()
}

/// Parse a Go-style duration such as `100ms` or `1m30s` into nanoseconds.
pub fn parse_duration(text: &str) -> Result<i64, Refusal> {
    let mut parser = Parser { text, at: 0 };
    let ns = parser.duration()?;
    if parser.at < text.len() {
        return Err(parser.expected("the end of the duration"));
    }
    Ok(ns)
}

/// Parse the legacy `tags` parameter: logfmt `key=value` pairs, all of which
/// must hold. `service.name`, `name` and `status` are the fields
/// `resource.service.name`, `name` and `status`; every other key is an
/// attribute.
pub fn parse_tags(text: &str) -> Result<Filter, Refusal> {
    let mut parser = Parser { text, at: 0 };
    let mut filter = Filter::default();
    loop {
        parser.skip_space();
        if parser.at == text.len() {
            return Ok(filter);
        }
        let key_at = parser.at;
        let key = parser.take_while(is_key_char);
        if key.is_empty() {
            return Err(parser.expected("a key=value pair"));
        }
        if !parser.take("=") {
            return Err(parser.expected("\"=\" after a key"));
        }
        let value_at = parser.at;
        let value = if parser.rest().starts_with('"') {
            parser.string()?
        } else {
            parser
                .take_while(|c| !is_space(c) && c != '"' && c != '=')
                .to_string()
        };
        if parser.rest().chars().next().is_some_and(|c| !is_space(c)) {
            return Err(parser.expected("a space between pairs"));
        }
        filter.conditions.push(match key {
            "service.name" => text_condition(TextField::ServiceName, value),
            "name" => text_condition(TextField::Name, value),
            "status" => match Status::parse(&value) {
                Some(status) => Condition::Status(vec![status]),
                None => return Err(refusal(STATUS_VALUE, value_at)),
            },
            key if key.starts_with('.') => {
                return Err(refusal(format!("the key {}", excerpt(key)), key_at));
            }
            key => text_condition(
                TextField::Attribute {
                    scope: Scope::Unscoped,
                    key: key.to_string(),
                },
                value,
            ),
        });
    }
}

const STATUS_VALUE: &str = "a status other than error, ok or unset";

fn text_condition(field: TextField, value: String) -> Condition {
    Condition::Text {
        field,
        values: vec![value],
    }
}

fn refusal(construct: impl Into<String>, at: usize) -> Refusal {
    Refusal {
        construct: construct.into(),
        at,
    }
}

/// A quoted piece of the caller's text, cut to [`QUOTED_CHARS`].
fn excerpt(text: &str) -> String {
    let mut cut: String = text.chars().take(QUOTED_CHARS).collect();
    if cut.len() < text.len() {
        cut.push_str("...");
    }
    format!("{cut:?}")
}

fn is_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\n' | '\r')
}

/// A character of an unquoted attribute key: anything but white space, quotes
/// and the characters TraceQL's operators are made of.
fn is_key_char(c: char) -> bool {
    !c.is_whitespace()
        && !c.is_control()
        && !matches!(
            c,
            '{' | '}' | '(' | ')' | '=' | '~' | '!' | '<' | '>' | '&' | '|' | '^' | ',' | '"' | '`'
        )
}

/// The left side of a condition.
enum Field {
    Text(TextField),
    Status,
    Duration,
}

struct Parser<'a> {
    text: &'a str,
    /// Always on a character boundary of `text`.
    at: usize,
}

impl<'a> Parser<'a> {
    fn rest(&self) -> &'a str {
        self.text.get(self.at..).unwrap_or_default()
    }

    fn skip_space(&mut self) {
        self.take_while(is_space);
    }

    fn take(&mut self, token: &str) -> bool {
        let found = self.rest().starts_with(token);
        if found {
            self.at += token.len();
        }
        found
    }

    fn take_while(&mut self, keep: impl Fn(char) -> bool) -> &'a str {
        let rest = self.rest();
        let len = rest.find(|c| !keep(c)).unwrap_or(rest.len());
        self.at += len;
        rest.get(..len).unwrap_or_default()
    }

    /// The refusal for text here that is not `what`.
    fn expected(&self, what: &str) -> Refusal {
        let rest = self.rest();
        let word = rest.split(is_space).next().unwrap_or_default();
        let found = match (rest.chars().next(), word) {
            (None, _) => "the end of the text".to_string(),
            (Some(c), "") => excerpt(&c.to_string()),
            (Some(_), word) => excerpt(word),
        };
        refusal(format!("{found} where {what} was expected"), self.at)
    }

    fn query(&mut self) -> Result<Filter, Refusal> {
        self.skip_space();
        if !self.take("{") {
            return Err(self.expected("\"{\""));
        }
        let mut filter = Filter::default();
        self.skip_space();
        if !self.take("}") {
            loop {
                filter.conditions.push(self.term()?);
                self.skip_space();
                if self.take("&&") {
                    self.skip_space();
                } else if self.take("}") {
                    break;
                } else if self.rest().starts_with("||") {
                    return Err(refusal("\"||\" outside a parenthesised group", self.at));
                } else {
                    return Err(self.expected("\"&&\" or \"}\""));
                }
            }
        }
        self.skip_space();
        if self.rest().is_empty() {
            Ok(filter)
        } else {
            Err(self.trailing())
        }
    }

    /// The refusal for text after the closing brace.
    fn trailing(&self) -> Refusal {
        let rest = self.rest();
        let construct = if let Some(stage) = rest.strip_prefix('|').filter(|s| !s.starts_with('|'))
        {
            let stage = stage.trim_start_matches(is_space);
            let name: &str = stage
                .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                .next()
                .unwrap_or_default();
            if matches!(name, "count" | "avg" | "min" | "max" | "sum") {
                format!("the aggregate {name:?} in a pipeline")
            } else {
                "a pipeline after the closing brace".to_string()
            }
        } else if let Some(op) = [
            "&&", "||", "!>>", "!<<", "!>", "!<", "!~", "&>>", "&<<", "&>", "&<", "&~", ">>", "<<",
            ">", "<", "~",
        ]
        .into_iter()
        .find(|op| rest.starts_with(op))
        {
            format!("the structural operator {op:?} after the closing brace")
        } else {
            "text after the closing brace".to_string()
        };
        refusal(construct, self.at)
    }

    fn term(&mut self) -> Result<Condition, Refusal> {
        if self.take("(") {
            self.group()
        } else {
            self.condition()
        }
    }

    /// The rest of a parenthesised group, after its `(`.
    fn group(&mut self) -> Result<Condition, Refusal> {
        let mut group: Option<Condition> = None;
        loop {
            self.skip_space();
            let arm_at = self.at;
            if self.rest().starts_with('(') {
                return Err(refusal("a group inside a group", arm_at));
            }
            let arm = self.condition()?;
            if matches!(arm, Condition::Duration { .. }) {
                return Err(refusal("a duration comparison inside a group", arm_at));
            }
            group = Some(match (group, arm) {
                (None, arm) => arm,
                (
                    Some(Condition::Text { field, mut values }),
                    Condition::Text {
                        field: arm_field,
                        values: arm_values,
                    },
                ) if field == arm_field => {
                    values.extend(arm_values);
                    Condition::Text { field, values }
                }
                (Some(Condition::Status(mut values)), Condition::Status(arm_values)) => {
                    values.extend(arm_values);
                    Condition::Status(values)
                }
                _ => return Err(refusal("\"||\" across different fields", arm_at)),
            });
            self.skip_space();
            if self.take("||") {
                continue;
            }
            if self.rest().starts_with("&&") {
                return Err(refusal("\"&&\" inside a group", self.at));
            }
            if self.take(")") {
                return group.ok_or_else(|| self.expected("a condition"));
            }
            return Err(self.expected("\"||\" or \")\""));
        }
    }

    fn condition(&mut self) -> Result<Condition, Refusal> {
        let field = self.field()?;
        self.skip_space();
        let op_at = self.at;
        let op = ["!=", "!~", "=~", "==", ">=", "<=", "=", ">", "<"]
            .into_iter()
            .find(|op| self.take(op))
            .ok_or_else(|| self.expected("an operator"))?;
        let duration_op = match op {
            ">" => Some(DurationOp::Greater),
            ">=" => Some(DurationOp::GreaterOrEqual),
            "<" => Some(DurationOp::Less),
            "<=" => Some(DurationOp::LessOrEqual),
            "=" => None,
            _ => return Err(refusal(format!("the operator {op:?}"), op_at)),
        };
        self.skip_space();
        match (field, duration_op) {
            (Field::Duration, Some(op)) => Ok(Condition::Duration {
                op,
                ns: self.duration()?,
            }),
            (Field::Duration, None) => Err(refusal("the operator \"=\" on duration", op_at)),
            (Field::Text(_) | Field::Status, Some(_)) => Err(refusal(
                format!("the operator {op:?} on a field other than duration"),
                op_at,
            )),
            (Field::Status, None) => {
                let at = self.at;
                Status::parse(self.take_while(is_key_char))
                    .map(|status| Condition::Status(vec![status]))
                    .ok_or_else(|| refusal(STATUS_VALUE, at))
            }
            (Field::Text(field), None) => Ok(text_condition(field, self.text_value()?)),
        }
    }

    fn field(&mut self) -> Result<Field, Refusal> {
        let at = self.at;
        if self.rest().starts_with('!') {
            return Err(refusal("the negation \"!\"", at));
        }
        let word = self.take_while(is_key_char);
        if word.is_empty() {
            return Err(self.expected("a condition"));
        }
        if self.rest().starts_with('"') {
            return Err(refusal("a quoted attribute name", self.at));
        }
        let attribute = |scope, key: &str| {
            (!key.is_empty()).then(|| {
                Field::Text(TextField::Attribute {
                    scope,
                    key: key.to_string(),
                })
            })
        };
        let field = match word {
            "resource.service.name" => Some(Field::Text(TextField::ServiceName)),
            "name" => Some(Field::Text(TextField::Name)),
            "status" => Some(Field::Status),
            "duration" => Some(Field::Duration),
            _ => {
                if let Some(key) = word.strip_prefix("span.") {
                    attribute(Scope::Span, key)
                } else if let Some(key) = word.strip_prefix("resource.") {
                    attribute(Scope::Resource, key)
                } else if let Some(key) = word.strip_prefix('.') {
                    attribute(Scope::Unscoped, key)
                } else {
                    None
                }
            }
        };
        field.ok_or_else(|| refusal(format!("the field {}", excerpt(word)), at))
    }

    /// The right side of an equality on a string field.
    fn text_value(&mut self) -> Result<String, Refusal> {
        let at = self.at;
        let rest = self.rest();
        if rest.starts_with('"') {
            return self.string();
        }
        if rest.starts_with('`') {
            return Err(refusal("a string in backquotes", at));
        }
        if rest.starts_with(|c: char| c.is_ascii_digit() || matches!(c, '-' | '+')) {
            return Err(refusal("a numeric value", at));
        }
        match self.take_while(is_key_char) {
            word @ ("true" | "false") => Err(refusal(format!("the boolean value {word}"), at)),
            "" => Err(self.expected("a string in double quotes")),
            word => Err(refusal(
                format!(
                    "{} where a string in double quotes was expected",
                    excerpt(word)
                ),
                at,
            )),
        }
    }

    /// A string in double quotes, with the escapes `\"`, `\\`, `\n`, `\r` and
    /// `\t`.
    fn string(&mut self) -> Result<String, Refusal> {
        let start = self.at;
        let mut out = String::new();
        let mut chars = self.rest().char_indices().skip(1);
        while let Some((i, c)) = chars.next() {
            match c {
                '"' => {
                    self.at = start + i + 1;
                    return Ok(out);
                }
                '\\' => match chars.next() {
                    Some((_, c @ ('"' | '\\'))) => out.push(c),
                    Some((_, 'n')) => out.push('\n'),
                    Some((_, 'r')) => out.push('\r'),
                    Some((_, 't')) => out.push('\t'),
                    Some((_, c)) => {
                        return Err(refusal(
                            format!("the string escape \"\\{}\"", c.escape_debug()),
                            start + i,
                        ));
                    }
                    None => break,
                },
                '\n' => break,
                c => out.push(c),
            }
        }
        Err(refusal("a string with no closing quote", start))
    }

    /// One or more numbers with a unit, summed. A number may have a decimal
    /// fraction, as Go's may, when it is a whole count of nanoseconds.
    fn duration(&mut self) -> Result<i64, Refusal> {
        let start = self.at;
        let mut total: i64 = 0;
        loop {
            let at = self.at;
            let whole = self.take_while(|c| c.is_ascii_digit());
            let fraction = if !whole.is_empty() && self.take(".") {
                self.take_while(|c| c.is_ascii_digit())
            } else {
                ""
            };
            if whole.is_empty() {
                return if at == start {
                    Err(self.expected("a duration such as 100ms"))
                } else {
                    Ok(total)
                };
            }
            // Longest spelling first, so that `ms` is not read as `m`.
            let unit = [
                ("ns", 1),
                ("us", 1_000),
                ("ms", 1_000_000),
                ("s", 1_000_000_000),
                ("m", 60_000_000_000),
                ("h", 3_600_000_000_000),
            ]
            .into_iter()
            .find_map(|(name, ns)| self.take(name).then_some(ns));
            let Some(unit) = unit else {
                return Err(self.expected("a duration unit (ns, us, ms, s, m, h)"));
            };
            total = whole_ns(whole, fraction, unit)
                .and_then(|ns| total.checked_add(ns))
                .ok_or_else(|| {
                    refusal(
                        "a duration that is not a whole number of nanoseconds below 2^63",
                        at,
                    )
                })?;
        }
    }
}

/// `whole.fraction` times `unit`, when that is a whole number that fits.
fn whole_ns(whole: &str, fraction: &str, unit: i64) -> Option<i64> {
    let unit = i128::from(unit);
    let whole = match whole.trim_start_matches('0') {
        "" => 0,
        digits => i128::from(digits.parse::<i64>().ok()?),
    };
    let part = match fraction.trim_end_matches('0') {
        "" => 0,
        digits => {
            let scale = 10i128.checked_pow(u32::try_from(digits.len()).ok()?)?;
            let scaled = digits.parse::<i128>().ok()?.checked_mul(unit)?;
            if scaled % scale != 0 {
                return None;
            }
            scaled / scale
        }
    };
    i64::try_from(whole.checked_mul(unit)?.checked_add(part)?).ok()
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn text(field: TextField, values: &[&str]) -> Condition {
        Condition::Text {
            field,
            values: values.iter().map(|v| v.to_string()).collect(),
        }
    }

    fn attribute(scope: Scope, key: &str) -> TextField {
        TextField::Attribute {
            scope,
            key: key.to_string(),
        }
    }

    #[test]
    fn every_condition_parses_with_and_without_spaces() {
        let expected = Filter {
            conditions: vec![
                text(TextField::ServiceName, &["checkout"]),
                text(TextField::Name, &["POST /checkout"]),
                Condition::Status(vec![Status::Unset]),
                Condition::Duration {
                    op: DurationOp::Greater,
                    ns: 100_000_000,
                },
                Condition::Duration {
                    op: DurationOp::LessOrEqual,
                    ns: 90_000_000_000,
                },
                text(attribute(Scope::Span, "http.method"), &["POST"]),
                text(attribute(Scope::Resource, "k8s/pod-name"), &["a", "b"]),
                text(attribute(Scope::Unscoped, "x"), &["\"\\\n"]),
                Condition::Status(vec![Status::Error, Status::Ok]),
            ],
        };
        for query in [
            r#"{resource.service.name="checkout" && name="POST /checkout" && status=unset && duration>100ms && duration<=1m30s && span.http.method="POST" && (resource.k8s/pod-name="a" || resource.k8s/pod-name="b") && .x="\"\\\n" && (status=error || status=ok)}"#,
            "\t{ resource.service.name = \"checkout\"&&name\n=\r\"POST /checkout\" && status = unset && duration > 100ms && duration <= 1m30s && span.http.method = \"POST\" && ( resource.k8s/pod-name = \"a\"||resource.k8s/pod-name = \"b\" ) && .x = \"\\\"\\\\\\n\" && ( status = error || status = ok ) } ",
        ] {
            assert_eq!(parse(query), Ok(expected.clone()), "{query}");
        }
        for empty in ["{}", " { } "] {
            assert_eq!(parse(empty), Ok(Filter::default()), "{empty}");
        }
    }

    #[test]
    fn durations_are_go_durations_in_whole_nanoseconds() {
        for (raw, ns) in [
            ("1ns", 1),
            ("1us", 1_000),
            ("1ms", 1_000_000),
            ("1s", 1_000_000_000),
            ("1m", 60_000_000_000),
            ("1h", 3_600_000_000_000),
            ("1m30s", 90_000_000_000),
            ("1h2m3s4ms5us6ns", 3_723_004_005_006),
            ("1.5s", 1_500_000_000),
            ("0.000001ms", 1),
            ("1.50h", 5_400_000_000_000),
            ("0.000000000005h", 18),
            ("0ns", 0),
            ("9223372036854775807ns", i64::MAX),
        ] {
            assert_eq!(parse_duration(raw), Ok(ns), "{raw}");
        }
        for (raw, at) in [
            ("", 0),
            ("100", 3),
            ("-1s", 0),
            (".5s", 0),
            ("1d", 1),
            ("1s ", 2),
            ("1s2", 3),
            ("1.5ns", 0),
            ("9223372036854775808ns", 0),
            ("1s9223372036854775807ns", 2),
            ("99999999999999999999h", 0),
        ] {
            assert_eq!(parse_duration(raw).map_err(|r| r.at), Err(at), "{raw}");
        }
    }

    #[test]
    fn legacy_tags_are_the_equivalent_filter() {
        assert_eq!(
            parse_tags(
                r#"service.name=checkout  name="POST /checkout" status=error http.method=POST k="#
            ),
            parse(
                r#"{resource.service.name="checkout" && name="POST /checkout" && status=error && .http.method="POST" && .k=""}"#
            )
        );
        assert_eq!(parse_tags(" "), Ok(Filter::default()));
        for (raw, at) in [
            ("a", 1),
            ("a b=c", 1),
            ("=v", 0),
            ("a=b=c", 3),
            ("a=b\"c", 3),
            ("a=\"b\"c=d", 5),
            ("a=\"b", 2),
            ("x=1 status=500", 11),
            (".a=b", 0),
        ] {
            assert_eq!(parse_tags(raw).map_err(|r| r.at), Err(at), "{raw}");
        }
    }

    #[test]
    fn the_predicate_reads_the_columns_and_quotes_the_values() {
        let filter = parse(
            r#"{resource.service.name="o'brien" && (name="a" || name="b") && status=error && duration>=1us && span.it's="x"}"#,
        )
        .expect("in the subset");
        assert_eq!(
            filter.sql().as_deref(),
            Some(
                "\"service_name\" = 'o''brien' AND \"name\" IN ('a', 'b') AND \
                 \"status_code\" = 2 AND \"duration_ns\" >= 1000 AND \"attrs\"['it''s'] = 'x'"
            )
        );
        assert_eq!(Filter::default().sql(), None);
    }

    fn arb_text() -> impl Strategy<Value = String> {
        prop_oneof![
            "[a-z \"\\\\\n\r\t'{}|&=]{0,8}",
            prop::collection::vec(any::<char>(), 0..6).prop_map(|c| c.into_iter().collect()),
        ]
    }

    fn arb_field() -> impl Strategy<Value = TextField> {
        let key = "[a-zA-Z0-9_./@:+*'-]{1,12}|[\u{e0}-\u{ff}]{1,4}";
        prop_oneof![
            Just(TextField::ServiceName),
            Just(TextField::Name),
            (
                prop::sample::select(vec![Scope::Span, Scope::Resource, Scope::Unscoped]),
                key
            )
                .prop_filter_map(
                    "resource.service.name is a column",
                    |(scope, key)| {
                        (scope != Scope::Resource || key != "service.name")
                            .then_some(TextField::Attribute { scope, key })
                    }
                ),
        ]
    }

    fn arb_filter() -> impl Strategy<Value = Filter> {
        let condition = prop_oneof![
            (arb_field(), prop::collection::vec(arb_text(), 1..4))
                .prop_map(|(field, values)| Condition::Text { field, values }),
            prop::collection::vec(prop::sample::select(Status::ALL.to_vec()), 1..4)
                .prop_map(Condition::Status),
            (
                prop::sample::select(vec![
                    DurationOp::Greater,
                    DurationOp::GreaterOrEqual,
                    DurationOp::Less,
                    DurationOp::LessOrEqual,
                ]),
                0i64..=i64::MAX,
            )
                .prop_map(|(op, ns)| Condition::Duration { op, ns }),
        ];
        prop::collection::vec(condition, 0..6).prop_map(|conditions| Filter { conditions })
    }

    /// Text thick with the tokens of the subset and of TraceQL outside it.
    fn arb_tokens() -> impl Strategy<Value = String> {
        let token = prop_oneof![
            4 => prop::sample::select(vec![
                "{", "}", "(", ")", "&&", "||", "=", "!=", "=~", "!~", ">", ">=", "<", "<=", "|",
                ">>", "name", "status", "duration", "resource.service.name", "span.a", ".a",
                "resource.", "error", "ok", "\"v\"", "\"", "\\", "`", "100ms", "1m30s", "1.5", "true",
                "count()", " ", "\n",
            ]).prop_map(str::to_string),
            1 => any::<char>().prop_map(String::from),
        ];
        prop::collection::vec(token, 0..14).prop_map(|t| t.concat())
    }

    proptest! {
        #[test]
        fn a_rendered_query_parses_back_to_itself(filter in arb_filter()) {
            prop_assert_eq!(parse(&filter.to_string()), Ok(filter));
        }

        /// Any text gives a filter that renders and parses back, or a refusal
        /// at a character boundary of the text.
        #[test]
        fn any_text_is_a_filter_or_a_refusal(
            text in prop_oneof![arb_tokens(), any::<String>()],
        ) {
            match parse(&text) {
                Ok(filter) => prop_assert_eq!(parse(&filter.to_string()), Ok(filter)),
                Err(err) => {
                    prop_assert!(text.is_char_boundary(err.at), "{:?}", err);
                    prop_assert!(!err.construct.is_empty());
                }
            }
            for outcome in [parse_tags(&text).err(), parse_duration(&text).err()] {
                if let Some(err) = outcome {
                    prop_assert!(text.is_char_boundary(err.at), "{:?}", err);
                }
            }
        }

        /// A valid query with a piece cut out or one character replaced is a
        /// filter or a refusal inside what is left.
        #[test]
        fn a_corrupted_query_is_a_filter_or_a_refusal(
            filter in arb_filter(),
            from in any::<prop::sample::Index>(),
            len in 1usize..6,
            put in prop::option::of(any::<char>()),
        ) {
            let mut chars: Vec<char> = filter.to_string().chars().collect();
            let from = from.index(chars.len());
            let to = (from + len).min(chars.len());
            chars.splice(from..to, put);
            let text: String = chars.into_iter().collect();
            match parse(&text) {
                Ok(filter) => prop_assert_eq!(parse(&filter.to_string()), Ok(filter)),
                Err(err) => prop_assert!(text.is_char_boundary(err.at), "{:?}", err),
            }
        }
    }
}
