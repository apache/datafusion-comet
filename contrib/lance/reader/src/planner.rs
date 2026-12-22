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

use std::fmt::{self, Formatter};
use std::sync::Arc;

use comet::execution::contrib_scan;
use datafusion::arrow::{
    array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch},
    compute::cast,
    datatypes::{DataType, UInt64Type},
};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::{
    execution_plan::{Boundedness, EmissionType},
    stream::RecordBatchStreamAdapter,
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use datafusion_comet_proto::spark_operator::{LanceScan, LanceScanCommon};
use futures::TryStreamExt;
use lance::dataset::builder::DatasetBuilder;
use lance::io::RecordBatchStream;
use prost::Message;

pub(super) fn plan_lance_scan(payload: &[u8]) -> Result<Arc<dyn ExecutionPlan>> {
    let scan = LanceScan::decode(payload).map_err(|e| DataFusionError::External(Box::new(e)))?;
    let common = scan
        .common
        .ok_or_else(|| DataFusionError::Plan("Missing Lance scan data".into()))?;
    let partition = scan
        .partition
        .ok_or_else(|| DataFusionError::Plan("Missing Lance partition".into()))?;
    let output_schema = contrib_scan::output_schema(&common.projected_schema)?;
    let properties = PlanProperties::new(
        EquivalenceProperties::new(output_schema),
        Partitioning::UnknownPartitioning(1),
        EmissionType::Incremental,
        Boundedness::Bounded,
    );
    Ok(Arc::new(LanceScanExec {
        common,
        fragments: partition.fragment_ids,
        properties: Arc::new(properties),
    }))
}

struct LanceScanExec {
    common: LanceScanCommon,
    fragments: Vec<u32>,
    properties: Arc<PlanProperties>,
}

// Storage options may include credentials.
impl fmt::Debug for LanceScanExec {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("LanceScanExec")
            .field("fragments", &self.fragments)
            .finish()
    }
}

impl DisplayAs for LanceScanExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LanceScanExec: fragments={:?}, version={}",
            self.fragments, self.common.resolved_version
        )
    }
}

fn lance_error(e: lance::Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

impl ExecutionPlan for LanceScanExec {
    fn name(&self) -> &str {
        "LanceScanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn execute(&self, _: usize, _: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        let common = self.common.clone();
        let ids = self.fragments.clone();
        let schema = self.schema();
        let output = schema.clone();
        let batches = async_stream::try_stream! {
            let dataset = DatasetBuilder::from_uri(&common.dataset_uri)
                .with_version(common.resolved_version as u64)
                .with_storage_options(common.storage_options)
                .load().await.map_err(lance_error)?;
            let columns: Vec<_> = schema.fields().iter().map(|f| f.name()).collect();
            // Spark applies limit and offset separately to each fragment reader.
            for id in ids {
                let fragment = dataset.get_fragment(id as usize).ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Lance fragment {id} missing at version {}", common.resolved_version
                    ))
                })?;
                let mut scanner = fragment.scan();
                scanner.project(&columns).map_err(lance_error)?;
                scanner.batch_size(common.batch_size as usize);
                if let Some(filter) = &common.filter_sql {
                    scanner.filter(filter).map_err(lance_error)?;
                }
                scanner.limit(common.limit, common.offset).map_err(lance_error)?;
                let mut stream = scanner.try_into_stream().await.map_err(lance_error)?;
                let input = stream.schema();
                let indices = schema.fields().iter()
                    .map(|field| input.index_of(field.name()))
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                while let Some(batch) = stream.try_next().await.map_err(lance_error)? {
                    let columns = schema.fields().iter().zip(&indices).map(|(field, &i)| {
                        let array = batch.column(i);
                        if array.data_type() == field.data_type() {
                            Ok(Arc::clone(array))
                        } else if array.data_type() == &DataType::UInt64 && field.data_type() == &DataType::Int64 {
                            // Lance Spark exposes the raw unsigned bits through Spark LongType.
                            let unsigned = array.as_primitive::<UInt64Type>();
                            Ok(Arc::new(Int64Array::new(
                                unsigned.values().inner().clone().into(),
                                unsigned.nulls().cloned(),
                            )) as ArrayRef)
                        } else {
                            cast(array, field.data_type())
                        }
                    }).collect::<std::result::Result<Vec<_>, _>>()?;
                    yield RecordBatch::try_new(schema.clone(), columns)?;
                }
            }
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(output, batches)))
    }
}
