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

use super::*;
use arrow::{
    array::{Int64Array, ListArray},
    buffer::{NullBuffer, OffsetBuffer},
    datatypes::{Field, Fields},
};
use parquet::variant::{
    shred_variant, VariantArrayBuilder, VariantBuilder, VariantBuilderExt, VariantType,
};

fn target_field(nullable: bool) -> FieldRef {
    Arc::new(
        Field::new(
            "v",
            DataType::Struct(Fields::from(vec![
                Field::new("value", DataType::Binary, false),
                Field::new("metadata", DataType::Binary, false),
            ])),
            nullable,
        )
        .with_extension_type(VariantType),
    )
}

#[test]
fn normalize_encoded_storage_and_unsigned_extremes() {
    use arrow::array::{
        DictionaryArray, Int8Array, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
    };
    use arrow::datatypes::Int8Type;
    let mut builder = VariantBuilder::new();
    builder.append_value(Variant::Null);
    let (metadata, _) = builder.finish();
    let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![metadata.as_slice()]));
    let encoded_metadata: ArrayRef =
        Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0]), metadata).unwrap());
    let cases: Vec<(ArrayRef, i128)> = vec![
        (
            Arc::new(UInt8Array::from(vec![u8::MAX])),
            i128::from(u8::MAX),
        ),
        (
            Arc::new(UInt16Array::from(vec![u16::MAX])),
            i128::from(u16::MAX),
        ),
        (
            Arc::new(UInt32Array::from(vec![u32::MAX])),
            i128::from(u32::MAX),
        ),
        (
            Arc::new(UInt64Array::from(vec![u64::MAX])),
            i128::from(u64::MAX),
        ),
    ];
    for (typed, expected) in cases {
        let typed: ArrayRef = Arc::new(
            DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0]), typed).unwrap(),
        );
        let input: ArrayRef = Arc::new(StructArray::new(
            vec![
                Field::new("typed_value", typed.data_type().clone(), false),
                Field::new("metadata", encoded_metadata.data_type().clone(), false),
            ]
            .into(),
            vec![typed, Arc::clone(&encoded_metadata)],
            None,
        ));
        let output = normalize_variant_array(&input, &target_field(false)).unwrap();
        let output = VariantArray::try_new(output.as_ref()).unwrap();
        let value = output.value(0);
        if let Variant::Decimal16(decimal) = value {
            assert_eq!(decimal.integer(), expected);
            assert_eq!(decimal.scale(), 0);
        } else {
            assert_eq!(i128::from(value.as_int64().unwrap()), expected);
        }
    }

    let mut builder = VariantArrayBuilder::new(1);
    builder.append_variant(Variant::from(42_i64));
    let base = builder.build();
    let encoded_value: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![0]),
            Arc::clone(base.value_column()),
        )
        .unwrap(),
    );
    let input: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("value", encoded_value.data_type().clone(), false),
            Field::new("metadata", encoded_metadata.data_type().clone(), false),
        ]
        .into(),
        vec![encoded_value, encoded_metadata],
        None,
    ));
    let output = normalize_variant_array(&input, &target_field(false)).unwrap();
    assert_eq!(
        VariantArray::try_new(output.as_ref())
            .unwrap()
            .value(0)
            .as_int64(),
        Some(42)
    );
}

#[test]
fn normalize_fixed_storage_and_checked_timestamps() {
    use arrow::array::{FixedSizeBinaryArray, TimestampMillisecondArray};
    let mut builder = VariantBuilder::new();
    builder.append_value(Variant::Null);
    let (metadata, _) = builder.finish();
    let normalize = |typed: ArrayRef| {
        let input: ArrayRef = Arc::new(StructArray::new(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("typed_value", typed.data_type().clone(), false),
            ]
            .into(),
            vec![
                Arc::new(BinaryArray::from(vec![metadata.as_slice()])),
                typed,
            ],
            None,
        ));
        normalize_variant_array(&input, &target_field(false))
    };
    for width in [3, 16] {
        let bytes = vec![5; width];
        let typed = FixedSizeBinaryArray::try_from_iter([bytes.as_slice()].into_iter()).unwrap();
        let output = normalize(Arc::new(typed)).unwrap();
        assert_eq!(
            VariantArray::try_new(output.as_ref()).unwrap().value(0),
            Variant::Binary(&bytes)
        );
    }
    assert!(normalize(Arc::new(TimestampMillisecondArray::from(vec![i64::MAX]))).is_err());
    assert!(normalize(Arc::new(TimestampMillisecondArray::from(vec![123]))).is_ok());
}

#[test]
fn normalize_fixed_size_list_and_reject_uuid() {
    use arrow::array::{FixedSizeBinaryArray, FixedSizeListArray, UInt16Array};
    let mut builder = VariantBuilder::new();
    builder.append_value(Variant::Null);
    let (metadata, _) = builder.finish();
    let wrap = |field: Field, typed: ArrayRef| -> ArrayRef {
        Arc::new(StructArray::new(
            vec![Field::new("metadata", DataType::Binary, false), field].into(),
            vec![
                Arc::new(BinaryArray::from(vec![metadata.as_slice()])),
                typed,
            ],
            None,
        ))
    };
    let elements: ArrayRef = Arc::new(StructArray::new(
        vec![Field::new("typed_value", DataType::UInt16, false)].into(),
        vec![Arc::new(UInt16Array::from(vec![1, u16::MAX]))],
        None,
    ));
    let list: ArrayRef = Arc::new(FixedSizeListArray::new(
        Arc::new(Field::new("item", elements.data_type().clone(), false)),
        2,
        elements,
        None,
    ));
    let input = wrap(
        Field::new("typed_value", list.data_type().clone(), false),
        list,
    );
    let output = normalize_variant_array(&input, &target_field(false)).unwrap();
    let output = VariantArray::try_new(output.as_ref()).unwrap();
    let Variant::List(list) = output.value(0) else {
        panic!("expected list")
    };
    assert_eq!(
        list.iter()
            .map(|value| value.as_int64().unwrap())
            .collect::<Vec<_>>(),
        vec![1, 65535]
    );

    let uuid: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter([[0_u8; 16]].into_iter()).unwrap());
    let field = Field::new("typed_value", uuid.data_type().clone(), false)
        .with_metadata([("ARROW:extension:name".to_string(), "arrow.uuid".to_string())]);
    let error = normalize_variant_array(&wrap(field, uuid), &target_field(false)).unwrap_err();
    assert!(error.to_string().contains("Parquet UUID"));
}

fn unicode_object_keys() -> Vec<String> {
    let mut keys = (0..30).map(|i| format!("k{i:02}")).collect::<Vec<_>>();
    keys.push("\u{e000}".to_string());
    keys.push("😀".to_string());
    keys
}

fn assert_spark_unicode_variant(variant: Variant<'_, '_>) {
    let Variant::Object(object) = variant else {
        panic!("expected object")
    };
    let fields = object.iter().collect::<Vec<_>>();
    assert_eq!(fields.len(), 32);
    assert_eq!(fields[30].0, "😀");
    assert_eq!(fields[31].0, "\u{e000}");
    assert_eq!(object.get("😀").unwrap().as_int64(), Some(531));
}

fn assert_spark_unicode_output(output: &StructArray) {
    let value = output.column(0).as_binary::<i32>();
    let metadata = output.column(1).as_binary::<i32>();
    assert_spark_unicode_variant(Variant::new(metadata.value(0), value.value(0)));
}

#[test]
fn shredded_scalar_bytes_match_spark_and_residual_bytes_remain_wide() {
    // Golden bytes from Spark VariantBuilder.appendLong, including each width boundary.
    for (number, width) in [(1_i64, 1), (-129, 2), (32768, 4), (2147483648, 8)] {
        let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![&[1, 1, 0, 1, b'z'][..]]));
        let mut wide = vec![0x18];
        wide.extend_from_slice(&number.to_le_bytes());
        for typed in [true, false] {
            let physical: ArrayRef = Arc::new(StructArray::new(
                vec![
                    Field::new("metadata", DataType::Binary, false),
                    Field::new("value", DataType::Binary, true),
                    Field::new("typed_value", DataType::Int64, true),
                ]
                .into(),
                vec![
                    Arc::clone(&metadata),
                    Arc::new(BinaryArray::from(vec![(!typed).then_some(wide.as_slice())])),
                    Arc::new(Int64Array::from(vec![typed.then_some(number)])),
                ],
                None,
            ));
            let output = normalize_variant_array(&physical, &target_field(false)).unwrap();
            let output = output.as_struct();
            assert_eq!(output.column(1).as_binary::<i32>().value(0), [1, 0, 0]);
            let mut expected = vec![match width {
                1 => 0x0c,
                2 => 0x10,
                4 => 0x14,
                _ => 0x18,
            }];
            expected.extend_from_slice(&number.to_le_bytes()[..width]);
            assert_eq!(
                output.column(0).as_binary::<i32>().value(0),
                if typed { &expected } else { &wide }
            );
        }
    }
}

#[test]
fn normalize_full_shredding_reorders_children_and_preserves_parent_nulls() {
    let mut builder = VariantArrayBuilder::new(3);
    builder.append_variant(Variant::from(1_i64));
    builder.append_null();
    builder.append_variant(Variant::from(3_i64));
    let base = builder.build();
    let metadata = Arc::clone(base.metadata_column());
    let typed_value: ArrayRef = Arc::new(Int64Array::from(vec![Some(10), None, Some(30)]));
    let physical: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("typed_value", DataType::Int64, true),
                Field::new("metadata", metadata.data_type().clone(), false),
            ]),
            vec![typed_value, metadata],
            base.inner().nulls().cloned(),
        )
        .unwrap(),
    );

    let output = normalize_variant_array(&physical, &target_field(true)).unwrap();
    let output = output.as_struct();
    assert_eq!(
        output
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["value", "metadata"]
    );
    assert!(output
        .columns()
        .iter()
        .all(|column| column.data_type() == &DataType::Binary));
    assert!(output.is_null(1));

    let variant = VariantArray::try_new(output).unwrap();
    assert_eq!(variant.value(0), Variant::Int8(10));
    assert_eq!(variant.value(2), Variant::Int8(30));
}

#[test]
fn normalize_fully_shredded_object_orders_for_spark() {
    let keys = unicode_object_keys();
    let mut builder = VariantBuilder::new().with_field_names(keys.iter().map(String::as_str));
    builder.append_value(Variant::Null);
    let (metadata, _) = builder.finish();
    let mut fields = Vec::with_capacity(keys.len());
    let mut columns = Vec::with_capacity(keys.len());
    for (index, key) in keys.iter().enumerate() {
        let state = StructArray::try_new(
            Fields::from(vec![Field::new("typed_value", DataType::Int64, false)]),
            vec![Arc::new(Int64Array::from(vec![if key == "😀" {
                531
            } else {
                index as i64
            }]))],
            None,
        )
        .unwrap();
        fields.push(Field::new(key, state.data_type().clone(), false));
        columns.push(Arc::new(state) as ArrayRef);
    }
    let typed_value: ArrayRef =
        Arc::new(StructArray::try_new(fields.into(), columns, None).unwrap());
    let physical: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("typed_value", typed_value.data_type().clone(), false),
            ]),
            vec![
                Arc::new(BinaryArray::from(vec![Some(metadata.as_slice())])),
                typed_value,
            ],
            None,
        )
        .unwrap(),
    );

    let output = normalize_variant_array(&physical, &target_field(false)).unwrap();
    assert_spark_unicode_output(output.as_struct());
}

#[test]
fn normalize_shredded_objects_extend_metadata_and_preserve_missing_fields() {
    let mut builder = VariantBuilder::new();
    builder.new_object().with_field("z", 9_i64).finish();
    let (metadata, residual) = builder.finish();
    let empty_metadata = [1, 0, 0];
    let field_a: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("value", DataType::Binary, true),
            Field::new("typed_value", DataType::Int64, true),
        ]
        .into(),
        vec![
            Arc::new(BinaryArray::from(vec![None, None, None, Some(&[0_u8][..])])),
            Arc::new(Int64Array::from(vec![None, None, Some(1), None])),
        ],
        None,
    ));
    let field_b: ArrayRef = Arc::new(StructArray::new(
        vec![Field::new("typed_value", DataType::Int64, true)].into(),
        vec![Arc::new(Int64Array::from(vec![None, None, None, Some(2)]))],
        None,
    ));
    let typed: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("a", field_a.data_type().clone(), false),
            Field::new("b", field_b.data_type().clone(), false),
        ]
        .into(),
        vec![field_a, field_b],
        None,
    ));
    let input: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("metadata", DataType::Binary, true),
            Field::new("value", DataType::Binary, true),
            Field::new("typed_value", typed.data_type().clone(), false),
        ]
        .into(),
        vec![
            Arc::new(BinaryArray::from(vec![
                None,
                Some(empty_metadata.as_slice()),
                Some(metadata.as_slice()),
                Some(empty_metadata.as_slice()),
            ])),
            Arc::new(BinaryArray::from(vec![
                None,
                None,
                Some(residual.as_slice()),
                None,
            ])),
            typed,
        ],
        Some(NullBuffer::from(vec![false, true, true, true])),
    ));
    let output = normalize_variant_array(&input, &target_field(true)).unwrap();
    let output = VariantArray::try_new(output.as_ref()).unwrap();
    assert!(output.is_null(0));
    for (row, expected) in [
        (1, vec![]),
        (
            2,
            vec![("a", Variant::Int8(1)), ("z", Variant::from(9_i64))],
        ),
        (3, vec![("a", Variant::Null), ("b", Variant::Int8(2))]),
    ] {
        let Variant::Object(object) = output.value(row) else {
            panic!("expected object")
        };
        assert_eq!(object.iter().collect::<Vec<_>>(), expected);
    }
}

#[test]
fn normalize_rejects_missing_required_shredding_states() {
    let wrap = |typed: ArrayRef| -> ArrayRef {
        Arc::new(StructArray::new(
            vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("typed_value", typed.data_type().clone(), true),
            ]
            .into(),
            vec![Arc::new(BinaryArray::from(vec![&[1_u8, 0, 0][..]])), typed],
            None,
        ))
    };
    let missing: ArrayRef = Arc::new(Int64Array::from(vec![None]));
    let mut inputs = vec![wrap(Arc::clone(&missing))];
    for nulls in [None, Some(NullBuffer::new_null(1))] {
        let state: ArrayRef = Arc::new(StructArray::new(
            vec![Field::new("typed_value", DataType::Int64, true)].into(),
            vec![Arc::clone(&missing)],
            nulls.clone(),
        ));
        inputs.push(wrap(Arc::new(ListArray::new(
            Arc::new(Field::new("item", state.data_type().clone(), true)),
            OffsetBuffer::from_lengths([1]),
            Arc::clone(&state),
            None,
        ))));
        if nulls.is_some() {
            inputs.push(wrap(Arc::new(StructArray::new(
                vec![Field::new("a", state.data_type().clone(), true)].into(),
                vec![state],
                None,
            ))));
        }
    }
    for input in inputs {
        let error = normalize_variant_array(&input, &target_field(false)).unwrap_err();
        assert!(error.to_string().contains("MALFORMED_VARIANT"), "{error}");
    }
}

#[test]
fn canonical_and_shredded_values_normalize_equally() {
    let mut builder = VariantArrayBuilder::new(8);
    // Cross an object-offset width boundary before writing the remaining rows.
    let payload = "x".repeat(65536);
    builder.append_null();
    builder.new_object().with_field("known", 1_i8).finish();
    builder.append_null();
    builder
        .new_object()
        .with_field("known", 2_i8)
        .with_field("extra", 3_i64)
        .with_field("payload", payload.as_str())
        .finish();
    builder
        .new_list()
        .with_value(4_i64)
        .with_value(Variant::Null)
        .finish();
    builder.append_variant(Variant::from(5_i64));
    builder.append_variant(Variant::Null);
    builder.append_null();
    let canonical = builder.build();
    let shredded = shred_variant(
        &canonical,
        &DataType::Struct(Fields::from(vec![Field::new(
            "known",
            DataType::Int64,
            true,
        )])),
    )
    .unwrap();

    let normalize = |array: &VariantArray| {
        let array: ArrayRef = Arc::new(array.inner().clone());
        let output = normalize_variant_array(&array, &target_field(true)).unwrap();
        VariantArray::try_new(output.as_ref()).unwrap()
    };
    let canonical = normalize(&canonical);
    let output = normalize(&shredded);
    for (offset, len) in [(1, 6), (2, 0), (2, 1)] {
        assert_eq!(
            normalize(&shredded.slice(offset, len)).inner(),
            output.slice(offset, len).inner(),
        );
    }

    for index in 0..canonical.len() {
        assert_eq!(canonical.is_null(index), output.is_null(index));
        if canonical.is_valid(index) {
            assert_eq!(canonical.value(index), output.value(index));
            assert_eq!(
                binary_value(canonical.value_column(), index).unwrap(),
                binary_value(output.value_column(), index).unwrap(),
            );
            let mut metadata = binary_value(canonical.metadata_column(), index)
                .unwrap()
                .to_vec();
            metadata[0] &= !0x10;
            assert_eq!(
                binary_value(output.metadata_column(), index).unwrap(),
                metadata
            );
        } else {
            assert!(output.value_column().is_null(index));
            assert!(output.metadata_column().is_null(index));
        }
    }
}

#[test]
fn normalize_unshredded_variant_preserves_bytes_and_is_idempotent() {
    let keys = unicode_object_keys();
    let mut builder = VariantBuilder::new().with_field_names(keys.iter().map(String::as_str));
    let mut object = builder.new_object();
    for (index, key) in keys.iter().enumerate() {
        object.insert(key, if key == "😀" { 531 } else { index as i64 });
    }
    object.finish();
    let (metadata, value) = builder.finish();

    let physical: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, false),
            ]),
            vec![
                Arc::new(BinaryArray::from(vec![Some(metadata.as_slice())])),
                Arc::new(BinaryArray::from(vec![Some(value.as_slice())])),
            ],
            None,
        )
        .unwrap(),
    );

    let first = normalize_variant_array(&physical, &target_field(false)).unwrap();
    let first_value = first.as_struct().column(0).as_binary::<i32>().value(0);
    assert_eq!(first_value, value);
    assert_eq!(
        first.as_struct().column(1).as_binary::<i32>().value(0),
        metadata
    );

    let second = normalize_variant_array(&first, &target_field(false)).unwrap();
    assert_eq!(
        second.as_struct().column(0).as_binary::<i32>().value(0),
        first_value
    );
    assert_eq!(
        second
            .as_struct()
            .column(0)
            .as_binary::<i32>()
            .values()
            .as_ptr(),
        first
            .as_struct()
            .column(0)
            .as_binary::<i32>()
            .values()
            .as_ptr()
    );
}

#[test]
fn unchanged_values_reuse_buffers_and_still_validate() {
    let mut builder = VariantBuilder::new();
    builder.append_value(Variant::from("unchanged payload"));
    let (metadata, bytes) = builder.finish();
    let values: ArrayRef = Arc::new(BinaryArray::from(vec![
        None,
        Some(bytes.as_slice()),
        Some(bytes.as_slice()),
    ]));
    // Exercise a sliced array: prefix offsets need not start at zero.
    let values = values.slice(1, 2);
    let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![metadata.as_slice(); 2]));
    let output = reorder_variant_values(&values, &metadata, None).unwrap();
    assert!(Arc::ptr_eq(&values, &output));
    let target = target_field(false);
    let DataType::Struct(fields) = target.data_type() else {
        unreachable!()
    };
    let input: ArrayRef = Arc::new(StructArray::new(
        fields.clone(),
        vec![Arc::clone(&values), Arc::clone(&metadata)],
        None,
    ));
    let normalized = normalize_variant_array(&input, &target).unwrap();
    for (input, output) in input
        .as_struct()
        .columns()
        .iter()
        .zip(normalized.as_struct().columns())
    {
        assert_eq!(
            input.as_binary::<i32>().values().as_ptr(),
            output.as_binary::<i32>().values().as_ptr()
        );
    }
    let (output, changed) = rewrite_residual_values(
        &values,
        metadata.as_binary::<i32>(),
        None,
        &[Some(0), None],
        0,
    )
    .unwrap();
    assert!(!changed);
    assert!(Arc::ptr_eq(&values, &output));

    let nulls = NullBuffer::from(vec![true, false]);
    let output = reorder_variant_values(&values, &metadata, Some(&nulls)).unwrap();
    assert_eq!(output.as_binary::<i32>().value(0), bytes);
    assert!(output.is_null(1));
    let again = reorder_variant_values(&output, &metadata, Some(&nulls)).unwrap();
    assert!(Arc::ptr_eq(&output, &again));

    let missing_metadata: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(metadata.as_binary::<i32>().value(0)),
        None,
    ]));
    assert!(reorder_variant_values(&values, &missing_metadata, None).is_err());
    assert!(rewrite_residual_values(
        &values,
        missing_metadata.as_binary::<i32>(),
        None,
        &[Some(0), Some(1)],
        0,
    )
    .is_err());
}

#[test]
fn lazy_rewrites_preserve_prefix_nulls_and_suffix() {
    let keys = unicode_object_keys();
    let mut builder = VariantBuilder::new().with_field_names(keys.iter().map(String::as_str));
    let mut object = builder.new_object();
    for (index, key) in keys.iter().enumerate() {
        object.insert(key, index as i64);
    }
    object.finish();
    let (metadata, canonical) = builder.finish();
    let values: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(canonical.as_slice()),
        None,
        Some(canonical.as_slice()),
        None,
    ]));
    let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![metadata.as_slice(); 4]));
    let parents = NullBuffer::from(vec![true, false, true, false]);
    let legacy = reorder_variant_values(&values, &metadata, Some(&parents)).unwrap();
    let mixed: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(canonical.as_slice()),
        None,
        Some(legacy.as_binary::<i32>().value(2)),
        None,
    ]));
    let (output, changed) = rewrite_residual_values(
        &mixed,
        metadata.as_binary::<i32>(),
        None,
        &[Some(0), None, Some(2), None],
        0,
    )
    .unwrap();
    assert!(changed);
    let output = output.as_binary::<i32>();
    assert_eq!(output.value(0), canonical);
    assert!(output.is_null(1));
    assert!(output.is_null(3));
    assert_eq!(
        Variant::new(metadata.as_binary::<i32>().value(2), output.value(2)),
        Variant::new(metadata.as_binary::<i32>().value(2), &canonical),
    );
}

// Run explicitly with --release --features jemalloc -- --ignored --nocapture.
// Fixture construction is outside the timed loop; every row repeats its dictionary.
#[test]
#[ignore]
fn benchmark_variant_buffer_reuse() {
    use std::{hint::black_box, time::Instant};
    let rows = 4096;
    let payload = "x".repeat(4096);
    let mut objects = VariantArrayBuilder::new(rows);
    let mut empty_keys = VariantArrayBuilder::new(rows);
    for _ in 0..rows {
        objects
            .new_object()
            .with_field("known", 1_i8)
            .with_field("payload", payload.as_str())
            .finish();
        empty_keys
            .new_object()
            .with_field("known", 1_i8)
            .with_field("", payload.as_str())
            .finish();
    }
    let objects = objects.build();
    let empty_keys = empty_keys.build();
    let partial_type = DataType::Struct(Fields::from(vec![Field::new(
        "known",
        DataType::Int64,
        true,
    )]));
    let shredded = shred_variant(&objects, &partial_type).unwrap();
    let empty_keys = shred_variant(&empty_keys, &partial_type).unwrap();
    let full = shred_variant(
        &objects,
        &DataType::Struct(Fields::from(vec![
            Field::new("known", DataType::Int64, true),
            Field::new("payload", DataType::Utf8, true),
        ])),
    )
    .unwrap();
    let empty_metadata: ArrayRef = Arc::new(BinaryArray::from_iter_values((0..rows).map(|row| {
        let mut metadata = binary_value(empty_keys.metadata_column(), row)
            .unwrap()
            .to_vec();
        metadata[0] &= !0x10;
        metadata
    })));
    let empty: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new(
                "value",
                empty_keys.value_column().data_type().clone(),
                false,
            ),
            Field::new(
                "typed_value",
                empty_keys.typed_value_column().unwrap().data_type().clone(),
                true,
            ),
        ]
        .into(),
        vec![
            empty_metadata,
            Arc::clone(empty_keys.value_column()),
            Arc::clone(empty_keys.typed_value_column().unwrap()),
        ],
        None,
    ));
    let target = target_field(false);
    let cases: [(&str, ArrayRef); 4] = [
        ("canonical", Arc::new(objects.into_inner())),
        ("partially_shredded", Arc::new(shredded.into_inner())),
        ("fully_shredded", Arc::new(full.into_inner())),
        ("empty_key", empty),
    ];
    for (name, input) in cases {
        for _ in 0..3 {
            black_box(normalize_variant_array(&input, &target).unwrap());
        }
        #[cfg(all(feature = "jemalloc", not(feature = "mimalloc")))]
        let allocated = tikv_jemalloc_ctl::thread::allocatedp::read().unwrap();
        #[cfg(all(feature = "jemalloc", not(feature = "mimalloc")))]
        let before = allocated.get();
        let start = Instant::now();
        for _ in 0..30 {
            black_box(normalize_variant_array(black_box(&input), &target).unwrap());
        }
        let elapsed = start.elapsed();
        #[cfg(all(feature = "jemalloc", not(feature = "mimalloc")))]
        eprintln!(
            "{name}: {} allocator bytes/row",
            (allocated.get() - before) / (30 * rows as u64)
        );
        eprintln!(
            "{name}: {:.3} ms/batch, {rows} rows, 4096-byte payload",
            elapsed.as_secs_f64() * 1000.0 / 30.0
        );
    }
}

#[test]
fn normalize_partially_shredded_legacy_residual() {
    let keys = unicode_object_keys();
    let mut builder = VariantBuilder::new().with_field_names(keys.iter().map(String::as_str));
    let mut object = builder.new_object();
    for (index, key) in keys.iter().enumerate().skip(1) {
        object.insert(key, if key == "😀" { 531 } else { index as i64 });
    }
    object.finish();
    let (metadata, value) = builder.finish();
    let metadata_array: ArrayRef = Arc::new(BinaryArray::from(vec![Some(metadata.as_slice())]));
    let value_array: ArrayRef = Arc::new(BinaryArray::from(vec![Some(value.as_slice())]));
    let legacy_value = reorder_variant_values(&value_array, &metadata_array, None).unwrap();

    let shredded: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![Field::new("typed_value", DataType::Int64, false)]),
            vec![Arc::new(Int64Array::from(vec![0]))],
            None,
        )
        .unwrap(),
    );
    let typed_value: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![Field::new("k00", shredded.data_type().clone(), false)]),
            vec![shredded],
            None,
        )
        .unwrap(),
    );
    let physical: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("value", DataType::Binary, true),
                Field::new("typed_value", typed_value.data_type().clone(), true),
            ]),
            vec![metadata_array, legacy_value, typed_value],
            None,
        )
        .unwrap(),
    );

    let output = normalize_variant_array(&physical, &target_field(false)).unwrap();
    assert_spark_unicode_output(output.as_struct());
}

#[test]
fn normalize_nested_list_residuals_use_their_root_metadata() {
    fn legacy_row(keys: &[&str]) -> (Vec<u8>, Vec<u8>) {
        let mut builder = VariantBuilder::new().with_field_names(keys.iter().copied());
        let mut object = builder.new_object();
        for (index, key) in keys.iter().enumerate() {
            object.insert(key, index as i64);
        }
        object.finish();
        let (metadata, value) = builder.finish();
        let mut spark_metadata = WritableMetadataBuilder::from_iter(keys.iter().copied());
        spark_metadata.finish();
        let mut spark_metadata = spark_metadata.into_inner();
        spark_metadata[0] &= !0x10;
        let value = variant_bytes(
            &VariantMetadata::new(&spark_metadata),
            Variant::new(&metadata, &value),
            VariantObjectKeyOrder::SparkUtf16,
        )
        .unwrap();
        (spark_metadata, value)
    }

    let (metadata0, value0) = legacy_row(&["a", "\u{e000}", "😀", ""]);
    let (metadata1, value1) = legacy_row(&["b", "zz", "\u{ffff}", "𐀀", ""]);
    let states: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![Field::new("value", DataType::Binary, true)]),
            vec![Arc::new(BinaryArray::from(vec![
                Some(value0.as_slice()),
                Some(value1.as_slice()),
            ]))],
            None,
        )
        .unwrap(),
    );
    let list: ArrayRef = Arc::new(
        ListArray::try_new(
            Arc::new(Field::new("element", states.data_type().clone(), false)),
            OffsetBuffer::new(vec![0, 1, 2].into()),
            states,
            None,
        )
        .unwrap(),
    );
    let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![
        Some(metadata0.as_slice()),
        Some(metadata1.as_slice()),
    ]));
    let physical: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("metadata", DataType::Binary, false),
                Field::new("typed_value", list.data_type().clone(), false),
            ]),
            vec![metadata, list],
            None,
        )
        .unwrap(),
    );

    let output = normalize_variant_array(&physical, &target_field(false)).unwrap();
    let output = VariantArray::try_new(output.as_ref()).unwrap();
    for (index, key) in ["😀", "𐀀"].into_iter().enumerate() {
        let Variant::List(list) = output.value(index) else {
            panic!("expected list")
        };
        let Variant::Object(object) = list.get(0).unwrap() else {
            panic!("expected object")
        };
        // Output slots follow Spark UTF-16 ordering, so Arrow's UTF-8 binary search cannot
        // be used to look up supplementary characters in the normalized object.
        let fields = object.iter().collect::<std::collections::HashMap<_, _>>();
        assert_eq!(fields[key].as_int64(), Some(index as i64 + 2));
        assert_eq!(fields[""].as_int64(), Some(index as i64 + 3));
    }
}

#[test]
fn normalize_spark_empty_key_metadata_rejects_other_malformed_encodings() {
    // Spark dictionary ["z", "", "a"], deliberately requiring field ID remapping.
    let metadata = [1, 3, 0, 1, 1, 2, b'z', b'a'];
    let mut builder = VariantBuilder::new();
    let mut object = builder.new_object();
    object.insert("z", 1_i64);
    object.insert("", 2_i64);
    object.insert("a", 3_i64);
    object.finish();
    let (canonical_metadata, canonical_value) = builder.finish();
    let value = variant_bytes(
        &VariantMetadata::new(&metadata),
        Variant::new(&canonical_metadata, &canonical_value),
        VariantObjectKeyOrder::ArrowUtf8,
    )
    .unwrap();
    let normalize = |metadata: &[u8]| {
        let physical: ArrayRef = Arc::new(StructArray::new(
            vec![
                Field::new("value", DataType::Binary, false),
                Field::new("metadata", DataType::Binary, false),
            ]
            .into(),
            vec![
                Arc::new(BinaryArray::from(vec![value.as_slice()])),
                Arc::new(BinaryArray::from(vec![metadata])),
            ],
            None,
        ));
        normalize_variant_array(&physical, &target_field(false))
    };
    let output = normalize(&metadata).unwrap();
    let output = VariantArray::try_new(output.as_ref()).unwrap();
    assert_eq!(
        output.value(0),
        Variant::new(&canonical_metadata, &canonical_value)
    );

    for malformed in [
        vec![1, 3, 0, 1, 1, 2, 0xff, b'a'], // Invalid UTF-8.
        vec![1, 3, 0, 2, 1, 2, b'z', b'a'], // Decreasing offsets.
        vec![1, 3, 0, 1, 1, 3, b'z', b'a'], // Out-of-bounds offset.
    ] {
        assert!(normalize(&malformed).is_err(), "accepted {malformed:?}");
    }
    // Arrow accepts an empty entry in an unsorted dictionary (apache/arrow-rs#10352), so these
    // don't reach the empty-key retry. Arrow does not reject the rest: an unsorted dictionary
    // may repeat an entry, and bytes after the last offset are never read. The row passes
    // through unchanged, as in Spark, which checks only the offsets of the keys it looks up.
    for accepted in [
        vec![1, 3, 0, 1, 1, 2, b'z', b'z'], // Duplicate dictionary keys.
        vec![1, 3, 0, 1, 1, 2, b'z', b'a', 0], // Trailing bytes.
    ] {
        let output = normalize(&accepted).unwrap();
        let output = output.as_struct();
        assert_eq!(
            output.column(0).as_binary::<i32>().value(0),
            value.as_slice()
        );
        assert_eq!(
            output.column(1).as_binary::<i32>().value(0),
            accepted.as_slice()
        );
    }
}

#[test]
fn normalize_null_parent_ignores_empty_children() {
    let physical: ArrayRef = Arc::new(
        StructArray::try_new(
            Fields::from(vec![
                Field::new("value", DataType::Binary, false),
                Field::new("metadata", DataType::Binary, false),
            ]),
            vec![
                Arc::new(BinaryArray::from(vec![Some(&b""[..])])),
                Arc::new(BinaryArray::from(vec![Some(&b""[..])])),
            ],
            Some(NullBuffer::from(vec![false])),
        )
        .unwrap(),
    );

    let output = normalize_variant_array(&physical, &target_field(true)).unwrap();
    assert!(output.is_null(0));
    assert!(output.as_struct().column(0).is_null(0));
}

/// Spark writes typed floats through `floatToIntBits`/`doubleToLongBits`, so every NaN comes out
/// canonical while `-0.0` keeps its sign.
#[test]
fn typed_scalar_canonicalizes_nan_and_keeps_negative_zero() {
    for bits in [0xfff8_0000_0000_0000, 0x7ff0_0000_0000_0001] {
        let Variant::Double(v) = spark_typed_scalar(Variant::Double(f64::from_bits(bits))) else {
            panic!("expected a double");
        };
        assert_eq!(v.to_bits(), f64::NAN.to_bits());
    }
    let Variant::Float(v) = spark_typed_scalar(Variant::Float(f32::from_bits(0xffc0_0000))) else {
        panic!("expected a float");
    };
    assert_eq!(v.to_bits(), f32::NAN.to_bits());
    let Variant::Double(v) = spark_typed_scalar(Variant::Double(-0.0)) else {
        panic!("expected a double");
    };
    assert_eq!(v.to_bits(), (-0.0f64).to_bits());
    let Variant::Float(v) = spark_typed_scalar(Variant::Float(-0.0)) else {
        panic!("expected a float");
    };
    assert_eq!(v.to_bits(), (-0.0f32).to_bits());
}

// Construct fixed wire bytes bottom-up, without recursive Variant builders/validation.
// One key "a", one-byte field ids/counts and four-byte offsets in every container.
fn nested_variant_bytes(depth: usize, objects: bool) -> Vec<u8> {
    let mut value = vec![0]; // Variant null
    for _ in 0..depth {
        let mut parent = if objects {
            vec![0x0e, 1, 0]
        } else {
            vec![0x0f, 1]
        };
        parent.extend_from_slice(&0_u32.to_le_bytes());
        parent.extend_from_slice(&(value.len() as u32).to_le_bytes());
        parent.extend_from_slice(&value);
        value = parent;
    }
    value
}

fn nested_variant_storage(residual_depth: usize, typed_depth: usize, objects: bool) -> ArrayRef {
    let value = nested_variant_bytes(residual_depth, objects);
    let state: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("value", DataType::Binary, true)),
        Arc::new(BinaryArray::from(vec![value.as_slice()])) as ArrayRef,
    )]));
    wrap_variant_storage(state, typed_depth, objects)
}

fn wrap_variant_storage(mut state: ArrayRef, typed_depth: usize, objects: bool) -> ArrayRef {
    for _ in 0..typed_depth {
        let typed: ArrayRef = if objects {
            Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("a", state.data_type().clone(), true)),
                state,
            )]))
        } else {
            Arc::new(ListArray::new(
                Arc::new(Field::new("element", state.data_type().clone(), true)),
                OffsetBuffer::new(vec![0, 1].into()),
                state,
                None,
            ))
        };
        state = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("typed_value", typed.data_type().clone(), true)),
            typed,
        )]));
    }
    // Metadata version 1, dictionary ["a"]. Independent of Comet's encoding routines.
    let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![&[1, 1, 0, 1, b'a'][..]]));
    let state = state.as_struct();
    let mut fields = state.fields().to_vec();
    let mut columns = state.columns().to_vec();
    fields.push(Arc::new(Field::new("metadata", DataType::Binary, false)));
    columns.push(metadata);
    Arc::new(StructArray::new(fields.into(), columns, None))
}

// Arrow fixture construction and destruction are outside the operation under test: their
// own recursive schema checks are not part of Comet's conversion of an already-read column.
fn with_variant_fixture_stack(test: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(64 * 1024 * 1024)
        .spawn(test)
        .unwrap()
        .join()
        .unwrap();
}

fn on_variant_worker(test: impl FnOnce() + Send) {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(1024 * 1024)
            .spawn_scoped(scope, test)
            .unwrap()
            .join()
            .unwrap();
    });
}

#[test]
fn normalize_variant_nesting_boundary() {
    with_variant_fixture_stack(|| {
        for objects in [false, true] {
            for typed_depth in [0, MAX_VARIANT_NESTING_DEPTH / 2, MAX_VARIANT_NESTING_DEPTH] {
                let residual_depth = MAX_VARIANT_NESTING_DEPTH - typed_depth;
                for extra in [0, 1] {
                    let input =
                        nested_variant_storage(residual_depth + extra, typed_depth, objects);
                    on_variant_worker(|| {
                        let output = normalize_variant_array(&input, &target_field(false));
                        if extra != 0 {
                            let error = output.unwrap_err();
                            assert!(error.to_string().contains("MALFORMED_VARIANT"), "{error}");
                        } else {
                            let output = output.unwrap();
                            let value = Variant::new(
                                output.as_struct().column(1).as_binary::<i32>().value(0),
                                output.as_struct().column(0).as_binary::<i32>().value(0),
                            );
                            check_variant_depth(value.clone(), 0).unwrap();
                            let mut leaf = value;
                            for _ in 0..MAX_VARIANT_NESTING_DEPTH {
                                leaf = if objects {
                                    let Variant::Object(object) = leaf else {
                                        panic!("expected object");
                                    };
                                    {
                                        let child = object.iter().next().unwrap().1;
                                        child
                                    }
                                } else {
                                    let Variant::List(list) = leaf else {
                                        panic!("expected list");
                                    };
                                    {
                                        let child = list.iter().next().unwrap();
                                        child
                                    }
                                };
                            }
                            assert!(matches!(leaf, Variant::Null));
                        }
                    });
                }
            }
        }
    });
}

#[test]
fn normalize_deep_scalar_storage_and_release_temporaries() {
    with_variant_fixture_stack(|| {
        for objects in [false, true] {
            // UInt64 requires widening to Decimal128 and rebuilding every ancestor. This also
            // exercises releasing the temporary normalized hierarchy on the worker stack.
            let leaf: ArrayRef = Arc::new(arrow::array::UInt64Array::from(vec![u64::MAX]));
            let state: ArrayRef = Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("typed_value", DataType::UInt64, true)),
                leaf,
            )]));
            let input = wrap_variant_storage(state, MAX_VARIANT_NESTING_DEPTH, objects);
            on_variant_worker(|| {
                let output = normalize_variant_array(&input, &target_field(false)).unwrap();
                let mut value = Variant::new(
                    output.as_struct().column(1).as_binary::<i32>().value(0),
                    output.as_struct().column(0).as_binary::<i32>().value(0),
                );
                for _ in 0..MAX_VARIANT_NESTING_DEPTH {
                    value = if objects {
                        let Variant::Object(object) = value else {
                            panic!("expected object");
                        };
                        {
                            let child = object.iter().next().unwrap().1;
                            child
                        }
                    } else {
                        let Variant::List(list) = value else {
                            panic!("expected list");
                        };
                        {
                            let child = list.iter().next().unwrap();
                            child
                        }
                    };
                }
                let Variant::Decimal16(value) = value else {
                    panic!("expected widened scalar");
                };
                assert_eq!(value.integer(), i128::from(u64::MAX));
            });
        }
    });
}

#[test]
fn reencode_variant_nesting_boundary() {
    for objects in [false, true] {
        let bytes = nested_variant_bytes(MAX_VARIANT_NESTING_DEPTH, objects);
        on_variant_worker(|| {
            let metadata = VariantMetadata::new(&[1, 1, 0, 1, b'a']);
            for order in [
                VariantObjectKeyOrder::ArrowUtf8,
                VariantObjectKeyOrder::SparkUtf16,
            ] {
                let value = variant_bytes(
                    &metadata,
                    Variant::new_with_metadata(metadata.clone(), &bytes),
                    order,
                )
                .unwrap();
                check_variant_depth(Variant::new_with_metadata(metadata.clone(), &value), 0)
                    .unwrap();
            }
        });
    }
}

#[test]
fn rebuild_residual_variant_nesting_boundary() {
    for objects in [false, true] {
        for extra in [0, 1] {
            let input = nested_variant_storage(MAX_VARIANT_NESTING_DEPTH + extra, 0, objects);
            let state = input.as_struct();
            let mut fields = state.fields().to_vec();
            let mut columns = state.columns().to_vec();
            fields.push(Arc::new(Field::new("typed_value", DataType::Int64, true)));
            columns.push(Arc::new(Int64Array::from(vec![None])));
            let input: ArrayRef = Arc::new(StructArray::new(fields.into(), columns, None));
            on_variant_worker(|| {
                let output = normalize_variant_array(&input, &target_field(false));
                if extra == 0 {
                    let output = output.unwrap();
                    check_variant_depth(
                        Variant::new(
                            output.as_struct().column(1).as_binary::<i32>().value(0),
                            output.as_struct().column(0).as_binary::<i32>().value(0),
                        ),
                        0,
                    )
                    .unwrap();
                } else {
                    assert!(output
                        .unwrap_err()
                        .to_string()
                        .contains("MALFORMED_VARIANT"));
                }
            });
        }
    }
}

#[test]
fn normalize_rejects_very_deep_residual_without_recursive_validation() {
    // Run on a normal worker-sized stack. The input is encoded iteratively, so rejection
    // cannot accidentally depend on the test builder's own recursion limit.
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            for objects in [false, true] {
                let input = nested_variant_storage(4096, 0, objects);
                let error = normalize_variant_array(&input, &target_field(false)).unwrap_err();
                assert!(error.to_string().contains("MALFORMED_VARIANT"), "{error}");
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn variant_reencoding_rejects_excessive_depth() {
    let metadata = VariantMetadata::new(&[1, 1, 0, 1, b'a']);
    for objects in [false, true] {
        let value = nested_variant_bytes(MAX_VARIANT_NESTING_DEPTH + 1, objects);
        for order in [
            VariantObjectKeyOrder::ArrowUtf8,
            VariantObjectKeyOrder::SparkUtf16,
        ] {
            let error = variant_bytes(
                &metadata,
                Variant::new_with_metadata(metadata.clone(), &value),
                order,
            )
            .unwrap_err();
            assert!(error.to_string().contains("MALFORMED_VARIANT"), "{error}");
        }
    }
}

#[test]
fn normalize_rejects_excessive_typed_storage_depth() {
    with_variant_fixture_stack(|| {
        for objects in [false, true] {
            let input = nested_variant_storage(0, MAX_VARIANT_NESTING_DEPTH + 1, objects);
            let error = normalize_variant_array(&input, &target_field(false)).unwrap_err();
            assert!(error.to_string().contains("MALFORMED_VARIANT"), "{error}");
        }
    });
}

#[test]
fn normalize_scalar_and_list_typed_values_ignore_redundant_residuals() {
    let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![&[1_u8, 0, 0][..]]));
    let scalar: ArrayRef = Arc::new(arrow::array::StringArray::from(vec!["invalid"]));
    let element: ArrayRef = Arc::new(StructArray::from(vec![(
        Arc::new(Field::new("typed_value", DataType::Int64, true)),
        Arc::new(Int64Array::from(vec![7])) as ArrayRef,
    )]));
    let list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("element", element.data_type().clone(), true)),
        OffsetBuffer::new(vec![0, 1].into()),
        element,
        None,
    ));
    // Spark reads the present typed value even when the unused residual is malformed
    // or exceeds the nesting limit. It must not replace the typed string with null/1.
    for residual in [
        vec![0],
        vec![0x0c, 1], // Variant integer 1
        vec![0xff],
        nested_variant_bytes(MAX_VARIANT_NESTING_DEPTH + 1, false),
    ] {
        for typed in [&scalar, &list] {
            let input: ArrayRef = Arc::new(StructArray::from(vec![
                (
                    Arc::new(Field::new("metadata", DataType::Binary, false)),
                    Arc::clone(&metadata),
                ),
                (
                    Arc::new(Field::new("value", DataType::Binary, true)),
                    Arc::new(BinaryArray::from(vec![residual.as_slice()])) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("typed_value", typed.data_type().clone(), true)),
                    Arc::clone(typed),
                ),
            ]));
            let output = normalize_variant_array(&input, &target_field(false)).unwrap();
            let output = VariantArray::try_new(output.as_ref()).unwrap();
            let value = output.value(0);
            if matches!(typed.data_type(), DataType::Utf8) {
                assert_eq!(value.as_string(), Some("invalid"));
            } else {
                let list = value.as_list().unwrap();
                assert_eq!(list.len(), 1);
                assert_eq!(list.get(0).unwrap().as_int64(), Some(7));
            }
        }
    }
}

#[test]
fn normalize_rejects_invalid_inactive_states() {
    let metadata: ArrayRef = Arc::new(BinaryArray::from(vec![&[1_u8, 0, 0][..]]));
    // Schema validation must not depend on visiting a non-null row.
    let input: ArrayRef = Arc::new(StructArray::new(
        vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Int64, true),
        ]
        .into(),
        vec![metadata, Arc::new(Int64Array::from(vec![None]))],
        Some(NullBuffer::from(vec![false])),
    ));
    assert!(normalize_variant_array(&input, &target_field(true)).is_err());
}
