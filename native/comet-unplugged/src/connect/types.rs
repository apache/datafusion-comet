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

//! Spark's data types and the Arrow types results are sent to the client in.

use std::sync::Arc;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::{cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Fields, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use datafusion::error::{DataFusionError, Result};

use super::proto::data_type::{self as dt, Kind};
use super::proto::DataType as SparkType;

/// The Arrow type Spark sends a column of type `t` in, which is what the PySpark client
/// converts from. Spark's `ArrowUtils` decides it on the Spark side.
pub fn client_type(t: &DataType, time_zone: &str) -> DataType {
    match t {
        DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            DataType::Binary
        }
        DataType::UInt8 => DataType::Int16,
        DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::Float16 => DataType::Float32,
        DataType::Date64 => DataType::Date32,
        DataType::Decimal32(p, s) | DataType::Decimal64(p, s) => DataType::Decimal128(*p, *s),
        DataType::Timestamp(_, Some(_)) => {
            DataType::Timestamp(TimeUnit::Microsecond, Some(time_zone.into()))
        }
        DataType::Timestamp(_, None) => DataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Duration(_) => DataType::Duration(TimeUnit::Microsecond),
        DataType::Dictionary(_, value) => client_type(value, time_zone),
        DataType::RunEndEncoded(_, values) => client_type(values.data_type(), time_zone),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _) => DataType::List(client_field(f, "element", time_zone)),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|f| client_field(f, f.name(), time_zone))
                .collect(),
        ),
        DataType::Map(entries, sorted) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return t.clone();
            };
            let kv: Fields = vec![
                client_field(&kv[0], "key", time_zone),
                client_field(&kv[1], "value", time_zone),
            ]
            .into();
            DataType::Map(
                Arc::new(Field::new("entries", DataType::Struct(kv), false)),
                *sorted,
            )
        }
        other => other.clone(),
    }
}

fn client_field(f: &FieldRef, name: &str, time_zone: &str) -> FieldRef {
    Arc::new(Field::new(
        name,
        client_type(f.data_type(), time_zone),
        f.is_nullable(),
    ))
}

pub fn client_schema(schema: &Schema, time_zone: &str) -> SchemaRef {
    let mut seen: Vec<&str> = vec![];
    let mut fields = vec![];
    for f in schema.fields() {
        let name = spark_column_name(f.name(), &seen);
        fields.push(client_field(f, name, time_zone));
        seen.push(f.name());
    }
    Arc::new(Schema::new(fields))
}

/// `name` without the `:1`, `:2`, ... that DataFusion adds to a repeated column name in a
/// subquery, such as the second `c` of `SELECT * FROM t, LATERAL (SELECT c FROM u)`. Spark keeps
/// repeated names. `before` are the names of the columns before it.
fn spark_column_name<'a>(name: &'a str, before: &[&str]) -> &'a str {
    match name.rsplit_once(':') {
        Some((base, n))
            if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) && before.contains(&base) =>
        {
            base
        }
        _ => name,
    }
}

/// Casts `batch` to `schema`, which [`client_schema`] made from the batch's schema.
pub fn to_client_batch(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let options = CastOptions::default();
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(c, f)| {
            if c.data_type() == f.data_type() {
                Ok(Arc::clone(c))
            } else {
                Ok(cast_with_options(c, f.data_type(), &options)?)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

/// The Spark type of a column of Arrow type `t`, where `t` came from [`client_type`].
pub fn spark_type(t: &DataType) -> Result<SparkType> {
    let kind = match t {
        DataType::Null => Kind::Null(dt::Null::default()),
        DataType::Boolean => Kind::Boolean(dt::Boolean::default()),
        DataType::Int8 => Kind::Byte(dt::Byte::default()),
        DataType::Int16 => Kind::Short(dt::Short::default()),
        DataType::Int32 => Kind::Integer(dt::Integer::default()),
        DataType::Int64 => Kind::Long(dt::Long::default()),
        DataType::Float32 => Kind::Float(dt::Float::default()),
        DataType::Float64 => Kind::Double(dt::Double::default()),
        DataType::Decimal128(p, s) => Kind::Decimal(dt::Decimal {
            precision: Some(*p as i32),
            scale: Some(*s as i32),
            type_variation_reference: 0,
        }),
        DataType::Utf8 => Kind::String(dt::String::default()),
        DataType::Binary => Kind::Binary(dt::Binary::default()),
        DataType::Date32 => Kind::Date(dt::Date::default()),
        DataType::Timestamp(_, Some(_)) => Kind::Timestamp(dt::Timestamp::default()),
        DataType::Timestamp(_, None) => Kind::TimestampNtz(dt::TimestampNtz::default()),
        DataType::Duration(_) => Kind::DayTimeInterval(dt::DayTimeInterval {
            start_field: Some(0),
            end_field: Some(3),
            type_variation_reference: 0,
        }),
        DataType::Interval(IntervalUnit::YearMonth) => {
            Kind::YearMonthInterval(dt::YearMonthInterval {
                start_field: Some(0),
                end_field: Some(1),
                type_variation_reference: 0,
            })
        }
        DataType::Interval(_) => Kind::CalendarInterval(dt::CalendarInterval::default()),
        DataType::List(f) => Kind::Array(Box::new(dt::Array {
            element_type: Some(Box::new(spark_type(f.data_type())?)),
            contains_null: f.is_nullable(),
            type_variation_reference: 0,
        })),
        DataType::Struct(fields) => Kind::Struct(spark_struct(fields)?),
        DataType::Map(entries, _) => {
            let DataType::Struct(kv) = entries.data_type() else {
                return Err(unsupported(t));
            };
            Kind::Map(Box::new(dt::Map {
                key_type: Some(Box::new(spark_type(kv[0].data_type())?)),
                value_type: Some(Box::new(spark_type(kv[1].data_type())?)),
                value_contains_null: kv[1].is_nullable(),
                type_variation_reference: 0,
            }))
        }
        _ => return Err(unsupported(t)),
    };
    Ok(SparkType { kind: Some(kind) })
}

fn unsupported(t: &DataType) -> DataFusionError {
    DataFusionError::NotImplemented(format!("Arrow type {t} has no Spark type"))
}

fn spark_struct(fields: &Fields) -> Result<dt::Struct> {
    Ok(dt::Struct {
        fields: fields
            .iter()
            .map(|f| {
                Ok(dt::StructField {
                    name: f.name().clone(),
                    data_type: Some(spark_type(f.data_type())?),
                    nullable: f.is_nullable(),
                    metadata: None,
                })
            })
            .collect::<Result<_>>()?,
        type_variation_reference: 0,
    })
}

pub fn spark_schema(schema: &Schema) -> Result<SparkType> {
    Ok(SparkType {
        kind: Some(Kind::Struct(spark_struct(schema.fields())?)),
    })
}

/// The Arrow type DataFusion computes with for Spark type `t`.
pub fn arrow_type(t: &SparkType) -> Result<DataType> {
    let Some(kind) = &t.kind else {
        return Err(DataFusionError::Plan("data type without a kind".into()));
    };
    Ok(match kind {
        Kind::Null(_) => DataType::Null,
        Kind::Binary(_) => DataType::Binary,
        Kind::Boolean(_) => DataType::Boolean,
        Kind::Byte(_) => DataType::Int8,
        Kind::Short(_) => DataType::Int16,
        Kind::Integer(_) => DataType::Int32,
        Kind::Long(_) => DataType::Int64,
        Kind::Float(_) => DataType::Float32,
        Kind::Double(_) => DataType::Float64,
        Kind::Decimal(d) => {
            DataType::Decimal128(d.precision.unwrap_or(10) as u8, d.scale.unwrap_or(0) as i8)
        }
        Kind::String(_) | Kind::Char(_) | Kind::VarChar(_) => DataType::Utf8,
        Kind::Date(_) => DataType::Date32,
        Kind::Timestamp(_) => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        Kind::TimestampNtz(_) => DataType::Timestamp(TimeUnit::Microsecond, None),
        Kind::DayTimeInterval(_) => DataType::Duration(TimeUnit::Microsecond),
        Kind::YearMonthInterval(_) => DataType::Interval(IntervalUnit::YearMonth),
        Kind::CalendarInterval(_) => DataType::Interval(IntervalUnit::MonthDayNano),
        Kind::Array(a) => DataType::List(Arc::new(Field::new(
            "element",
            arrow_type(a.element_type.as_deref().unwrap_or(&SparkType::default()))?,
            a.contains_null,
        ))),
        Kind::Struct(s) => DataType::Struct(
            s.fields
                .iter()
                .map(|f| {
                    Ok(Field::new(
                        &f.name,
                        arrow_type(f.data_type.as_ref().unwrap_or(&SparkType::default()))?,
                        f.nullable,
                    ))
                })
                .collect::<Result<Fields>>()?,
        ),
        Kind::Map(m) => {
            let key = arrow_type(m.key_type.as_deref().unwrap_or(&SparkType::default()))?;
            let value = arrow_type(m.value_type.as_deref().unwrap_or(&SparkType::default()))?;
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Field::new("key", key, false),
                        Field::new("value", value, m.value_contains_null),
                    ])),
                    false,
                )),
                false,
            )
        }
        Kind::Unparsed(u) => parse_type_string(&u.data_type_string)?,
        other => {
            return Err(DataFusionError::NotImplemented(format!(
                "Spark type {other:?}"
            )))
        }
    })
}

/// Parses the simple Spark type names that `cast("...")` and `astype` send as strings.
pub fn parse_type_string(s: &str) -> Result<DataType> {
    let lower = s.trim().to_ascii_lowercase();
    Ok(match lower.as_str() {
        "boolean" | "bool" => DataType::Boolean,
        "byte" | "tinyint" => DataType::Int8,
        "short" | "smallint" => DataType::Int16,
        "int" | "integer" => DataType::Int32,
        "long" | "bigint" => DataType::Int64,
        "float" | "real" => DataType::Float32,
        "double" => DataType::Float64,
        "string" => DataType::Utf8,
        "binary" => DataType::Binary,
        "date" => DataType::Date32,
        "timestamp" | "timestamp_ltz" => {
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        }
        "timestamp_ntz" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "decimal" => DataType::Decimal128(10, 0),
        _ => {
            if let Some(args) = lower
                .strip_prefix("decimal(")
                .and_then(|r| r.strip_suffix(')'))
            {
                let mut parts = args.split(',').map(|p| p.trim().parse::<i64>());
                if let (Some(Ok(p)), Some(Ok(s)), None) = (parts.next(), parts.next(), parts.next())
                {
                    return Ok(DataType::Decimal128(p as u8, s as i8));
                }
            }
            // Nested types, such as `array<struct<a:int>>`.
            let parsed = super::ddl::parse_ddl(s)?;
            if matches!(parsed.kind, Some(Kind::Unparsed(_))) {
                return Err(DataFusionError::NotImplemented(format!(
                    "Spark type string {s:?}"
                )));
            }
            return arrow_type(&parsed);
        }
    })
}

/// Spark's `DataType.catalogString`, which `Catalog.listColumns` reports. `t` is a [`client_type`].
pub fn catalog_string(t: &DataType) -> String {
    match t {
        DataType::Null => "void".into(),
        DataType::Boolean => "boolean".into(),
        DataType::Int8 => "tinyint".into(),
        DataType::Int16 => "smallint".into(),
        DataType::Int32 => "int".into(),
        DataType::Int64 => "bigint".into(),
        DataType::Float32 => "float".into(),
        DataType::Float64 => "double".into(),
        DataType::Decimal128(p, s) => format!("decimal({p},{s})"),
        DataType::Utf8 => "string".into(),
        DataType::Binary => "binary".into(),
        DataType::Date32 => "date".into(),
        DataType::Timestamp(_, Some(_)) => "timestamp".into(),
        DataType::Timestamp(_, None) => "timestamp_ntz".into(),
        DataType::List(f) => format!("array<{}>", catalog_string(f.data_type())),
        DataType::Struct(fields) => format!(
            "struct<{}>",
            fields
                .iter()
                .map(|f| format!("{}:{}", f.name(), catalog_string(f.data_type())))
                .collect::<Vec<_>>()
                .join(",")
        ),
        DataType::Map(entries, _) => match entries.data_type() {
            DataType::Struct(kv) => format!(
                "map<{},{}>",
                catalog_string(kv[0].data_type()),
                catalog_string(kv[1].data_type())
            ),
            other => other.to_string(),
        },
        other => type_name(other),
    }
}

/// Spark's `DataType.typeName`, which `printSchema` prints.
fn type_name(t: &DataType) -> String {
    match t {
        DataType::Null => "void".into(),
        DataType::Boolean => "boolean".into(),
        DataType::Int8 => "byte".into(),
        DataType::Int16 => "short".into(),
        DataType::Int32 => "integer".into(),
        DataType::Int64 => "long".into(),
        DataType::Float32 => "float".into(),
        DataType::Float64 => "double".into(),
        DataType::Decimal128(p, s) => format!("decimal({p},{s})"),
        DataType::Utf8 => "string".into(),
        DataType::Binary => "binary".into(),
        DataType::Date32 => "date".into(),
        DataType::Timestamp(_, Some(_)) => "timestamp".into(),
        DataType::Timestamp(_, None) => "timestamp_ntz".into(),
        DataType::Duration(_) => "interval day to second".into(),
        DataType::Interval(IntervalUnit::YearMonth) => "interval year to month".into(),
        DataType::Interval(_) => "interval".into(),
        DataType::List(_) => "array".into(),
        DataType::Struct(_) => "struct".into(),
        DataType::Map(_, _) => "map".into(),
        other => other.to_string(),
    }
}

/// Spark's `StructType.treeString`, which `printSchema` prints. `schema` is a [`client_schema`].
pub fn tree_string(schema: &Schema, level: Option<i32>) -> String {
    let max_level = level.filter(|l| *l > 0).unwrap_or(i32::MAX);
    let mut out = String::from("root\n");
    for f in schema.fields() {
        build_tree(
            &mut out,
            f.name(),
            f.data_type(),
            &format!("nullable = {}", f.is_nullable()),
            " |",
            1,
            max_level,
        );
    }
    out
}

fn build_tree(
    out: &mut String,
    name: &str,
    t: &DataType,
    nullability: &str,
    prefix: &str,
    level: i32,
    max_level: i32,
) {
    if level > max_level {
        return;
    }
    let nullability = if nullability.is_empty() {
        String::new()
    } else {
        format!(" ({nullability})")
    };
    out.push_str(&format!(
        "{prefix}-- {name}: {}{nullability}\n",
        type_name(t)
    ));
    let child = format!("{prefix}    |");
    match t {
        DataType::List(f) => build_tree(
            out,
            "element",
            f.data_type(),
            &format!("containsNull = {}", f.is_nullable()),
            &child,
            level + 1,
            max_level,
        ),
        DataType::Struct(fields) => {
            for f in fields {
                build_tree(
                    out,
                    f.name(),
                    f.data_type(),
                    &format!("nullable = {}", f.is_nullable()),
                    &child,
                    level + 1,
                    max_level,
                );
            }
        }
        DataType::Map(entries, _) => {
            if let DataType::Struct(kv) = entries.data_type() {
                build_tree(
                    out,
                    "key",
                    kv[0].data_type(),
                    "",
                    &child,
                    level + 1,
                    max_level,
                );
                build_tree(
                    out,
                    "value",
                    kv[1].data_type(),
                    &format!("valueContainsNull = {}", kv[1].is_nullable()),
                    &child,
                    level + 1,
                    max_level,
                );
            }
        }
        _ => {}
    }
}
