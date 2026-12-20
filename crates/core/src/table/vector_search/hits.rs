/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

//! The rows a search returns: the nearest rows of each query, with the other columns of
//! rows found by their base-file positions read in full once the scan is done.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow::compute::{concat_batches, interleave};
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, Float64Array, RecordBatch, RecordBatchOptions};
use arrow_schema::SchemaRef;
use futures::{StreamExt, TryStreamExt};

use super::distance::compare;
use super::top_k::TopK;
use crate::Result;
use crate::error::CoreError;
use crate::file_group::base_file::parquet::FooterSlot;
use crate::file_group::reader::PositionedRead;
use crate::file_group::reader_v2::buffer::record_positions::ROW_INDEX_TEMPORARY_COLUMN_NAME;
use crate::table::SnapshotSlice;
use crate::util::concurrency::spawn_aborting;

/// The rows of each slice `late` keeps a position of, read in full with the columns
/// `projection` names, up to `concurrency` slices at once. Each slice's base file opens with
/// the footer its search left in `footers`, so only the rows' pages are fetched. Keyed by the
/// slice's index, each holds its rows in position order, with
/// [`ROW_INDEX_TEMPORARY_COLUMN_NAME`] last.
pub(super) async fn read_rows_at(
    slices: &[SnapshotSlice],
    footers: &[Option<FooterSlot>],
    late: &[TopK],
    projection: Vec<String>,
    concurrency: usize,
) -> Result<HashMap<u32, RecordBatch>> {
    let mut wanted: BTreeMap<u32, BTreeSet<u64>> = BTreeMap::new();
    for top in late {
        let Some(rows) = top.rows() else {
            continue;
        };
        let positions = rows.column(0).as_primitive::<Int64Type>();
        for (position, index) in positions.values().iter().zip(top.slices()) {
            wanted.entry(*index).or_default().insert(*position as u64);
        }
    }
    futures::stream::iter(wanted)
        .map(|(index, positions)| {
            let positions: Arc<[u64]> = positions.into_iter().collect();
            let open = slices[index as usize].open_positioned(
                projection.clone(),
                PositionedRead {
                    column: ROW_INDEX_TEMPORARY_COLUMN_NAME.to_string(),
                    only: Some(positions.clone()),
                    footer: footers[index as usize].clone().unwrap_or_default(),
                },
            );
            spawn_aborting(async move {
                let batches: Vec<RecordBatch> = open.await?.try_collect().await?;
                let schema = batches.first().map(RecordBatch::schema).ok_or_else(|| {
                    CoreError::ReadFileSliceError(
                        "the base file returned none of the nearest rows".to_string(),
                    )
                })?;
                let rows = concat_batches(&schema, &batches)?;
                let read = rows
                    .column(rows.num_columns() - 1)
                    .as_primitive::<Int64Type>();
                if !read
                    .values()
                    .iter()
                    .map(|p| *p as u64)
                    .eq(positions.iter().copied())
                {
                    return Err(CoreError::ReadFileSliceError(format!(
                        "the base file returned {} rows for {} nearest positions",
                        rows.num_rows(),
                        positions.len()
                    )));
                }
                Ok((index, rows))
            })
        })
        .buffer_unordered(concurrency.max(1))
        .try_collect()
        .await
}

/// The nearest rows of one query, nearest first: their corpus columns and distances.
pub(super) struct Hits {
    rows: RecordBatch,
    distances: Vec<f64>,
}

impl Hits {
    pub(super) fn none(corpus: &SchemaRef) -> Self {
        Self {
            rows: RecordBatch::new_empty(corpus.clone()),
            distances: Vec::new(),
        }
    }

    /// The `k` nearest rows of `whole` and `late`, nearest first and in read order on a tie,
    /// as [`TopK::merge`] keeps them; a slice is searched one way only, so a tie between the
    /// two is ordered by slice. The corpus columns of a `late` row come from `rows`, the
    /// rows [`read_rows_at`] read.
    pub(super) fn merge(
        corpus: &SchemaRef,
        k: usize,
        whole: TopK,
        late: TopK,
        rows: &HashMap<u32, RecordBatch>,
    ) -> Result<Self> {
        let whole = whole.into_kept();
        let late = late.into_kept();
        if whole.distances.is_empty() && late.distances.is_empty() {
            return Ok(Self::none(corpus));
        }
        let mut sources: Vec<&RecordBatch> = whole.rows.iter().collect();
        let mut source_of: HashMap<u32, usize> = HashMap::new();
        let mut late_at = Vec::with_capacity(late.distances.len());
        if let Some(late_rows) = &late.rows {
            let positions = late_rows.column(0).as_primitive::<Int64Type>();
            for (position, slice) in positions.values().iter().zip(&late.slices) {
                let batch = rows.get(slice).ok_or_else(|| {
                    CoreError::ReadFileSliceError(format!("slice {slice} was not read"))
                })?;
                let read = batch
                    .column(batch.num_columns() - 1)
                    .as_primitive::<Int64Type>();
                let row = read.values().binary_search(position).map_err(|_| {
                    CoreError::ReadFileSliceError(format!(
                        "slice {slice} did not return position {position}"
                    ))
                })?;
                let source = *source_of.entry(*slice).or_insert_with(|| {
                    sources.push(batch);
                    sources.len() - 1
                });
                late_at.push((source, row));
            }
        }

        let total = k.min(whole.distances.len() + late.distances.len());
        let mut order = Vec::with_capacity(total);
        let mut distances = Vec::with_capacity(total);
        let (mut w, mut l) = (0, 0);
        while order.len() < total {
            let take_late = w == whole.distances.len()
                || (l < late.distances.len()
                    && compare(late.distances[l], whole.distances[w])
                        .then(late.slices[l].cmp(&whole.slices[w]))
                        == Ordering::Less);
            if take_late {
                order.push(late_at[l]);
                distances.push(late.distances[l]);
                l += 1;
            } else {
                order.push((0, w));
                distances.push(whole.distances[w]);
                w += 1;
            }
        }
        let columns = (0..corpus.fields().len())
            .map(|i| {
                let arrays: Vec<&dyn Array> =
                    sources.iter().map(|b| b.column(i).as_ref()).collect();
                interleave(&arrays, &order)
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let rows = RecordBatch::try_new_with_options(
            corpus.clone(),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(order.len())),
        )?;
        Ok(Self { rows, distances })
    }

    pub(super) fn len(&self) -> usize {
        self.distances.len()
    }

    /// The rows in `schema`: the corpus columns, `extra`, then the distance.
    pub(super) fn into_batch(self, schema: SchemaRef, extra: &[ArrayRef]) -> Result<RecordBatch> {
        let mut columns = self.rows.columns().to_vec();
        columns.extend(extra.iter().cloned());
        columns.push(Arc::new(Float64Array::from(self.distances)));
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}
