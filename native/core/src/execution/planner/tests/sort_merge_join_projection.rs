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

use super::{
    create_bound_reference, create_proto_datatype, create_sort_order, window_function_expr,
    PhysicalPlanner,
};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::windows::{get_ordered_partition_by_indices, BoundedWindowAggExec};
use datafusion::physical_plan::ExecutionPlan;
use datafusion_comet_operators::CometSortMergeJoinExec;
use datafusion_comet_proto::spark_operator::{self as op, operator::OpStruct, JoinType, Operator};

fn sorted_scan() -> Operator {
    let field = create_proto_datatype();
    Operator {
        children: vec![Operator {
            op_struct: Some(OpStruct::Scan(op::Scan {
                fields: vec![field.clone(); 2],
                ..Default::default()
            })),
            ..Default::default()
        }],
        op_struct: Some(OpStruct::Sort(op::Sort {
            sort_orders: vec![create_sort_order(0, field.type_id, false, true)],
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn sort_merge_join(join_type: JoinType, comet_impl: bool) -> Operator {
    Operator {
        plan_id: 1,
        children: vec![sorted_scan(), sorted_scan()],
        op_struct: Some(OpStruct::SortMergeJoin(op::SortMergeJoin {
            left_join_keys: vec![create_bound_reference(0)],
            right_join_keys: vec![create_bound_reference(0)],
            join_type: join_type as i32,
            sort_options: vec![create_sort_order(
                0,
                create_proto_datatype().type_id,
                false,
                true,
            )],
            comet_impl,
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn plan(op: &Operator) -> std::sync::Arc<dyn ExecutionPlan> {
    let (_, _, plan) = PhysicalPlanner::default()
        .create_plan(op, &mut vec![], 1)
        .unwrap();
    std::sync::Arc::clone(&plan.native_plan)
}

fn project_join(comet_impl: bool, project_list: Vec<i32>) -> std::sync::Arc<dyn ExecutionPlan> {
    let join = sort_merge_join(JoinType::Inner, comet_impl);
    let project = Operator {
        plan_id: 2,
        children: vec![join],
        op_struct: Some(OpStruct::Projection(op::Projection {
            project_list: project_list
                .into_iter()
                .map(create_bound_reference)
                .collect(),
        })),
        ..Default::default()
    };
    plan(&project)
}

#[test]
fn comet_impl_selects_the_operator_for_every_join_type() {
    for join_type in [
        JoinType::Inner,
        JoinType::LeftOuter,
        JoinType::RightOuter,
        JoinType::FullOuter,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        let comet = plan(&sort_merge_join(join_type, true));
        assert!(comet.is::<CometSortMergeJoinExec>(), "{join_type:?}");
        let datafusion = plan(&sort_merge_join(join_type, false));
        assert!(datafusion.is::<SortMergeJoinExec>(), "{join_type:?}");
    }
}

fn join_projection(join: &std::sync::Arc<dyn ExecutionPlan>) -> Option<Vec<usize>> {
    match join.downcast_ref::<CometSortMergeJoinExec>() {
        Some(join) => join.projection().map(<[usize]>::to_vec),
        None => join
            .downcast_ref::<SortMergeJoinExec>()
            .unwrap()
            .projection
            .clone(),
    }
}

#[test]
fn pushes_a_projection_into_the_sort_merge_join() {
    // Join columns: left key, left value, right key, right value. The join keeps the columns the
    // projection reads, also when it repeats them or reads none, and the projection reads them
    // from the join's new positions.
    for comet_impl in [true, false] {
        for (project_list, pruned, remapped) in [
            (vec![3, 1, 3], Some(vec![1, 3]), vec![1, 0, 1]),
            (vec![], Some(vec![]), vec![]),
            (vec![3, 2, 1, 0], None, vec![3, 2, 1, 0]),
        ] {
            let case = format!("comet_impl {comet_impl} projection {project_list:?}");
            let plan = project_join(comet_impl, project_list.clone());
            let projection = plan.downcast_ref::<ProjectionExec>().unwrap();
            let join = projection.input();
            assert_eq!(join_projection(join), pruned, "{case}");
            let width = pruned.as_ref().map_or(4, Vec::len);
            assert_eq!(join.schema().fields().len(), width, "{case}");
            let indices: Vec<usize> = projection
                .expr()
                .iter()
                .map(|e| e.expr.downcast_ref::<Column>().unwrap().index())
                .collect();
            assert_eq!(indices, remapped, "{case}");
            assert_eq!(plan.schema().fields().len(), project_list.len(), "{case}");
        }
    }
}

/// Spark adds no sort between its sort-merge join and a window partitioned by the join's
/// streamed key, since the join reports that order. The Comet operator keeps only the order of the
/// join keys, not the rest of its streamed input's order, so it has to declare the key order for
/// the window to find it.
#[test]
fn a_window_above_the_comet_sort_merge_join_finds_the_key_order() {
    let type_id = create_proto_datatype().type_id;
    for (join_type, key) in [
        (JoinType::Inner, 0),
        (JoinType::LeftOuter, 0),
        (JoinType::RightOuter, 2),
    ] {
        let window = Operator {
            plan_id: 2,
            children: vec![sort_merge_join(join_type, true)],
            op_struct: Some(OpStruct::Window(Box::new(op::Window {
                window_expr: vec![window_function_expr("row_number", None)],
                partition_by_list: vec![create_bound_reference(key)],
                input_sort_orders: vec![create_sort_order(key, type_id, false, true)],
                ..Default::default()
            }))),
            ..Default::default()
        };
        let window = plan(&window);
        let input = std::sync::Arc::clone(window.children()[0]);
        assert!(input.is::<CometSortMergeJoinExec>(), "{join_type:?}");
        let window = window.downcast_ref::<BoundedWindowAggExec>().unwrap();
        let partition_by = window.window_expr()[0].partition_by();
        let ordered = get_ordered_partition_by_indices(partition_by, &input).unwrap();
        assert_eq!(ordered, [0], "{join_type:?}");
    }
}
