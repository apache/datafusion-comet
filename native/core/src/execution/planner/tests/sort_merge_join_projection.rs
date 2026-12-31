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

use super::{create_bound_reference, create_proto_datatype, create_sort_order, PhysicalPlanner};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_plan::joins::SortMergeJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_comet_operators::CometSortMergeJoinExec;
use datafusion_comet_proto::spark_expression::{self as expr, expr::ExprStruct, Expr};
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

fn project_join(comet_impl: bool, project_list: Vec<Expr>) -> std::sync::Arc<dyn ExecutionPlan> {
    let join = sort_merge_join(JoinType::Inner, comet_impl);
    let project = Operator {
        plan_id: 2,
        children: vec![join],
        op_struct: Some(OpStruct::Projection(op::Projection { project_list })),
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
            let columns = project_list.iter().copied().map(create_bound_reference);
            let plan = project_join(comet_impl, columns.collect());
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

#[test]
fn prunes_only_the_comet_join_under_a_computed_projection() {
    // `right value IS NOT NULL` reads one column. Comet's join then keeps that column alone, and
    // DataFusion's join, as a filter, keeps all of them under a projection that computes.
    let is_not_null = Expr {
        expr_struct: Some(ExprStruct::IsNotNull(Box::new(expr::UnaryExpr {
            child: Some(Box::new(create_bound_reference(3))),
        }))),
        ..Default::default()
    };
    for (comet_impl, pruned, read) in [(true, Some(vec![3]), 0), (false, None, 3)] {
        let plan = project_join(comet_impl, vec![is_not_null.clone()]);
        let projection = plan.downcast_ref::<ProjectionExec>().unwrap();
        assert_eq!(
            join_projection(projection.input()),
            pruned,
            "comet_impl {comet_impl}"
        );
        let columns = collect_columns(&projection.expr()[0].expr);
        let indices: Vec<usize> = columns.iter().map(Column::index).collect();
        assert_eq!(indices, [read], "comet_impl {comet_impl}");
    }
}
