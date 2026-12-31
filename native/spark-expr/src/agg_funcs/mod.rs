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

mod approx_percentile;
mod avg;
mod avg_decimal;
mod collect;
mod correlation;
mod covariance;
mod hll_plus_plus;
mod hll_plus_plus_const;
mod hll_sketch;
mod hll_sketch_agg;
mod hll_union_agg;
mod list_agg;
mod max_min_by;
mod min_max;
mod min_max_struct;
mod mode;
mod percentile;
mod pivot_first;
mod quantile_summaries;
mod regr;
mod stddev;
mod sum_decimal;
mod sum_int;
mod variance;
mod welford;

use arrow::datatypes::{DataType, FieldRef};
use datafusion::common::{internal_err, Result};
use std::sync::Arc;

/// The item field of the `List` type an aggregate declares as its result.
pub(crate) fn list_item(list: &DataType) -> Result<FieldRef> {
    match list {
        DataType::List(item) => Ok(Arc::clone(item)),
        other => internal_err!("expected a List, got {other}"),
    }
}

pub use approx_percentile::ApproxPercentile;
pub use avg::Avg;
pub use avg_decimal::AvgDecimal;
pub use collect::{CometCollectList, CometCollectSet};
pub use correlation::Correlation;
pub use covariance::Covariance;
pub use hll_plus_plus::{hllpp_precision, HllPlusPlus};
pub use hll_sketch::{estimate_from_bytes, SparkHllSketch, SparkHllUnion};
pub use hll_sketch_agg::HllSketchAgg;
pub use hll_union_agg::HllUnionAgg;
pub use list_agg::SparkListAgg;
pub use max_min_by::MaxMinBy;
pub use min_max::SparkMinMax;
pub use min_max_struct::SparkStructMinMax;
pub use mode::Mode;
pub use percentile::{SparkPercentile, ZeroOrder};
pub use pivot_first::SparkPivotFirst;
pub use regr::{Regr, RegrType};
pub use stddev::Stddev;
pub use sum_decimal::SumDecimal;
pub use sum_int::SumInteger;
pub use variance::Variance;
