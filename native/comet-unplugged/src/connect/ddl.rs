// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Spark's schema strings: DDL such as `a INT, b ARRAY<STRING>`, and the JSON form of `StructType`.

use datafusion::error::{DataFusionError, Result};
use serde_json::Value;

use super::proto::data_type::{self as dt, Kind};
use super::proto::DataType as SparkType;

fn parse_err<T>(msg: impl Into<String>) -> Result<T> {
    Err(DataFusionError::SQL(
        Box::new(datafusion::sql::sqlparser::parser::ParserError::ParserError(msg.into())),
        None,
    ))
}

fn kind(k: Kind) -> SparkType {
    SparkType { kind: Some(k) }
}

/// Parses a schema the way Spark's `DataType.fromDDL` does: as the fields of a struct, such as
/// `a INT, b STRING`, or failing that as one type, such as `INT` or `STRUCT<a: INT>`.
pub fn parse_ddl(s: &str) -> Result<SparkType> {
    let fields = Parser::new(s).and_then(|mut p| {
        let fields = p.fields(None)?;
        p.end()?;
        Ok(fields)
    });
    match fields {
        Ok(fields) => Ok(kind(Kind::Struct(dt::Struct {
            fields,
            type_variation_reference: 0,
        }))),
        Err(fields_err) => {
            let mut p = Parser::new(s)?;
            match p.data_type().and_then(|t| p.end().map(|_| t)) {
                Ok(t) => Ok(t),
                Err(_) => Err(fields_err),
            }
        }
    }
}

/// Parses a schema given as DDL or as the JSON of a Spark `DataType`.
pub fn parse_schema(s: &str) -> Result<SparkType> {
    if s.trim_start().starts_with('{') {
        let json: Value = serde_json::from_str(s)
            .map_err(|e| DataFusionError::Plan(format!("invalid JSON schema: {e}")))?;
        json_type(&json)
    } else {
        parse_ddl(s)
    }
}

fn json_type(v: &Value) -> Result<SparkType> {
    match v {
        Value::String(name) => {
            let mut p = Parser::new(name)?;
            let t = p.data_type()?;
            p.end()?;
            Ok(t)
        }
        Value::Object(o) => {
            let get = |k: &str| {
                o.get(k)
                    .ok_or_else(|| DataFusionError::Plan(format!("JSON schema without {k}")))
            };
            let flag = |k: &str| o.get(k).and_then(Value::as_bool).unwrap_or(true);
            match get("type")?.as_str() {
                Some("struct") => {
                    let fields = get("fields")?
                        .as_array()
                        .ok_or_else(|| DataFusionError::Plan("struct fields".into()))?
                        .iter()
                        .map(|f| {
                            Ok(dt::StructField {
                                name: f
                                    .get("name")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_string(),
                                data_type: Some(json_type(f.get("type").unwrap_or(&Value::Null))?),
                                nullable: f
                                    .get("nullable")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(true),
                                metadata: f
                                    .get("metadata")
                                    .filter(|m| m.as_object().is_some_and(|m| !m.is_empty()))
                                    .map(|m| m.to_string()),
                            })
                        })
                        .collect::<Result<_>>()?;
                    Ok(kind(Kind::Struct(dt::Struct {
                        fields,
                        type_variation_reference: 0,
                    })))
                }
                Some("array") => Ok(kind(Kind::Array(Box::new(dt::Array {
                    element_type: Some(Box::new(json_type(get("elementType")?)?)),
                    contains_null: flag("containsNull"),
                    type_variation_reference: 0,
                })))),
                Some("map") => Ok(kind(Kind::Map(Box::new(dt::Map {
                    key_type: Some(Box::new(json_type(get("keyType")?)?)),
                    value_type: Some(Box::new(json_type(get("valueType")?)?)),
                    value_contains_null: flag("valueContainsNull"),
                    type_variation_reference: 0,
                })))),
                Some("udt") => match o.get("sqlType") {
                    Some(sql_type) => json_type(sql_type),
                    None => parse_err("a user-defined type without a SQL type"),
                },
                other => parse_err(format!("unknown JSON type {other:?}")),
            }
        }
        other => parse_err(format!("unknown JSON type {other}")),
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Word(String),
    Quoted(String),
    Str(String),
    Number(i64),
    Symbol(char),
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    fn new(s: &str) -> Result<Self> {
        let mut tokens = vec![];
        let mut chars = s.chars().peekable();
        while let Some(&c) = chars.peek() {
            if c.is_whitespace() {
                chars.next();
            } else if c == '`' {
                chars.next();
                let mut word = String::new();
                loop {
                    match chars.next() {
                        Some('`') if chars.peek() == Some(&'`') => {
                            chars.next();
                            word.push('`');
                        }
                        Some('`') => break,
                        Some(c) => word.push(c),
                        None => return parse_err("unclosed `"),
                    }
                }
                tokens.push(Token::Quoted(word));
            } else if c == '\'' || c == '"' {
                chars.next();
                let mut text = String::new();
                loop {
                    match chars.next() {
                        Some('\\') => text.extend(chars.next()),
                        Some(q) if q == c => break,
                        Some(c) => text.push(c),
                        None => return parse_err("unclosed string"),
                    }
                }
                tokens.push(Token::Str(text));
            } else if c.is_ascii_digit() {
                let mut n = String::new();
                while let Some(&d) = chars.peek().filter(|d| d.is_ascii_digit()) {
                    n.push(d);
                    chars.next();
                }
                tokens.push(Token::Number(n.parse().map_err(|_| {
                    DataFusionError::Plan(format!("number {n} is too large"))
                })?));
            } else if c.is_alphanumeric() || c == '_' {
                let mut word = String::new();
                while let Some(&d) = chars.peek().filter(|d| d.is_alphanumeric() || **d == '_') {
                    word.push(d);
                    chars.next();
                }
                tokens.push(Token::Word(word));
            } else {
                chars.next();
                tokens.push(Token::Symbol(c));
            }
        }
        Ok(Self { tokens, pos: 0 })
    }

    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let t = self.tokens.get(self.pos).cloned();
        self.pos += 1;
        t
    }

    fn end(&self) -> Result<()> {
        match self.peek() {
            None => Ok(()),
            Some(t) => parse_err(format!("unexpected {t:?}")),
        }
    }

    fn symbol(&mut self, c: char) -> bool {
        if self.peek() == Some(&Token::Symbol(c)) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, c: char) -> Result<()> {
        if self.symbol(c) {
            Ok(())
        } else {
            parse_err(format!("expected {c:?}, found {:?}", self.peek()))
        }
    }

    fn keyword(&mut self, k: &str) -> bool {
        if matches!(self.peek(), Some(Token::Word(w)) if w.eq_ignore_ascii_case(k)) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn number(&mut self) -> Result<i32> {
        match self.next() {
            Some(Token::Number(n)) => Ok(n as i32),
            other => parse_err(format!("expected a number, found {other:?}")),
        }
    }

    /// `name [:] type [NOT NULL] [COMMENT '...']`, separated by commas, up to `close` or the end.
    fn fields(&mut self, close: Option<char>) -> Result<Vec<dt::StructField>> {
        let mut fields = vec![];
        loop {
            if close.is_some_and(|c| self.peek() == Some(&Token::Symbol(c))) {
                break;
            }
            let name = match self.next() {
                Some(Token::Word(w)) | Some(Token::Quoted(w)) => w,
                other => return parse_err(format!("expected a field name, found {other:?}")),
            };
            self.symbol(':');
            let data_type = self.data_type()?;
            let mut nullable = true;
            let mut metadata = None;
            loop {
                if self.keyword("NOT") {
                    if !self.keyword("NULL") {
                        return parse_err("expected NULL after NOT");
                    }
                    nullable = false;
                } else if self.keyword("COMMENT") {
                    match self.next() {
                        Some(Token::Str(c)) => {
                            metadata = Some(serde_json::json!({ "comment": c }).to_string())
                        }
                        other => return parse_err(format!("expected a comment, found {other:?}")),
                    }
                } else {
                    break;
                }
            }
            fields.push(dt::StructField {
                name,
                data_type: Some(data_type),
                nullable,
                metadata,
            });
            if !self.symbol(',') {
                break;
            }
        }
        Ok(fields)
    }

    fn data_type(&mut self) -> Result<SparkType> {
        let name = match self.next() {
            Some(Token::Word(w)) => w.to_ascii_lowercase(),
            other => return parse_err(format!("expected a data type, found {other:?}")),
        };
        let k = match name.as_str() {
            "boolean" | "bool" => Kind::Boolean(dt::Boolean::default()),
            "tinyint" | "byte" => Kind::Byte(dt::Byte::default()),
            "smallint" | "short" => Kind::Short(dt::Short::default()),
            "int" | "integer" => Kind::Integer(dt::Integer::default()),
            "bigint" | "long" => Kind::Long(dt::Long::default()),
            "float" | "real" => Kind::Float(dt::Float::default()),
            "double" => Kind::Double(dt::Double::default()),
            "string" => Kind::String(dt::String::default()),
            "binary" => Kind::Binary(dt::Binary::default()),
            "date" => Kind::Date(dt::Date::default()),
            "timestamp" | "timestamp_ltz" => Kind::Timestamp(dt::Timestamp::default()),
            "timestamp_ntz" => Kind::TimestampNtz(dt::TimestampNtz::default()),
            "void" | "null" => Kind::Null(dt::Null::default()),
            "char" | "character" | "varchar" => {
                let length = if self.symbol('(') {
                    let n = self.number()?;
                    self.expect(')')?;
                    n
                } else {
                    0
                };
                if name == "varchar" {
                    Kind::VarChar(dt::VarChar {
                        length,
                        type_variation_reference: 0,
                    })
                } else {
                    Kind::Char(dt::Char {
                        length,
                        type_variation_reference: 0,
                    })
                }
            }
            "decimal" | "dec" | "numeric" => {
                let (precision, scale) = if self.symbol('(') {
                    let p = self.number()?;
                    let s = if self.symbol(',') { self.number()? } else { 0 };
                    self.expect(')')?;
                    (p, s)
                } else {
                    (10, 0)
                };
                Kind::Decimal(dt::Decimal {
                    precision: Some(precision),
                    scale: Some(scale),
                    type_variation_reference: 0,
                })
            }
            "array" => {
                self.expect('<')?;
                let element = self.data_type()?;
                self.expect('>')?;
                Kind::Array(Box::new(dt::Array {
                    element_type: Some(Box::new(element)),
                    contains_null: true,
                    type_variation_reference: 0,
                }))
            }
            "map" => {
                self.expect('<')?;
                let key = self.data_type()?;
                self.expect(',')?;
                let value = self.data_type()?;
                self.expect('>')?;
                Kind::Map(Box::new(dt::Map {
                    key_type: Some(Box::new(key)),
                    value_type: Some(Box::new(value)),
                    value_contains_null: true,
                    type_variation_reference: 0,
                }))
            }
            "struct" => {
                self.expect('<')?;
                let fields = self.fields(Some('>'))?;
                self.expect('>')?;
                Kind::Struct(dt::Struct {
                    fields,
                    type_variation_reference: 0,
                })
            }
            other => return parse_err(format!("unsupported data type {other:?}")),
        };
        Ok(kind(k))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(t: &SparkType) -> Vec<(String, bool)> {
        match &t.kind {
            Some(Kind::Struct(s)) => s
                .fields
                .iter()
                .map(|f| (f.name.clone(), f.nullable))
                .collect(),
            other => panic!("not a struct: {other:?}"),
        }
    }

    #[test]
    fn parses_fields_and_single_types() {
        let t = parse_ddl("a INT, `b c` ARRAY<STRING> NOT NULL, d: map<string, decimal(10,2)>")
            .unwrap();
        assert_eq!(
            fields(&t),
            vec![
                ("a".to_string(), true),
                ("b c".to_string(), false),
                ("d".to_string(), true)
            ]
        );
        assert!(matches!(
            parse_ddl("INT").unwrap().kind,
            Some(Kind::Integer(_))
        ));
        assert_eq!(
            fields(&parse_ddl("struct<x: int, y: string>").unwrap()),
            vec![("x".to_string(), true), ("y".to_string(), true)]
        );
        assert!(parse_ddl("a INT,").is_err());
        assert!(parse_ddl("a FOO").is_err());
    }

    #[test]
    fn parses_json_schemas() {
        let t = parse_schema(
            r#"{"type":"struct","fields":[{"name":"k","type":"long","nullable":false,"metadata":{}},
               {"name":"v","type":{"type":"array","elementType":"decimal(5,1)","containsNull":true},
                "nullable":true,"metadata":{}}]}"#,
        )
        .unwrap();
        assert_eq!(
            fields(&t),
            vec![("k".to_string(), false), ("v".to_string(), true)]
        );
    }
}
