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
//! Brute-force k-nearest-neighbor search over a vector column, with the results of Hudi
//! Spark's `hudi_vector_search` and `hudi_vector_search_batch` table-valued functions.

#[cfg(test)]
mod bench;
mod distance;
mod hits;
mod top_k;

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::compute::{cast, concat_batches};
use arrow_array::cast::AsArray;
use arrow_array::types::Float64Type;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use futures::{StreamExt, TryStreamExt};

pub use distance::DistanceMetric;
use distance::{Query, distances, norms};
use hits::{Hits, read_rows_at};
use top_k::TopK;

use crate::Result;
use crate::config::read::HudiReadConfig;
use crate::error::CoreError;
use crate::file_group::base_file::parquet::FooterSlot;
use crate::file_group::reader::PositionedRead;
use crate::file_group::reader_v2::buffer::record_positions::ROW_INDEX_TEMPORARY_COLUMN_NAME;
use crate::table::{ReadOptions, SliceStreamFuture, Table};
use crate::util::concurrency::{cpu_job_slots, run_cpu_jobs, spawn_aborting};

/// The output column holding each row's distance to its query.
pub const DISTANCE_COLUMN: &str = "_hudi_distance";
/// The output column of a batch search holding the position of the query row.
pub const QUERY_INDEX_COLUMN: &str = "_hudi_query_index";
/// The prefix a batch search puts on a query column whose name a corpus column has.
pub const QUERY_COLUMN_PREFIX: &str = "_hudi_query_";

/// The parameters of a vector search: the embedding column, how many rows to return, the
/// distance metric, and an optional distance threshold.
///
/// See [`Table::vector_search`] for an example.
#[derive(Clone, Debug)]
pub struct VectorSearch {
    column: String,
    k: usize,
    metric: DistanceMetric,
    max_distance: Option<f64>,
    /// The fewest bytes beside the vector column a base file must hold for its slice to be
    /// searched late: [`LATE_MIN_OTHER_BYTES`] outside tests, which set 0 to search every
    /// eligible slice late and `u64::MAX` for the whole-row reference.
    #[cfg(test)]
    late_min_other_bytes: u64,
}

/// The fewest bytes beside the vector column, in a base file read alone, for which reading
/// that file's other columns for the nearest rows only pays off. Doing so reads the pages
/// that hold the nearest rows after the scan, where reading every row reads those columns
/// with the vectors. Pages are requested merged where they lie within 1 MiB of each other,
/// as `object_store` merges ranges, so a file costs about one request per projected column
/// chunk of each row group with a nearest row, one more for a chunk's dictionary page that
/// lies farther than that from the row's page, and at most one per page needed; a store
/// like S3 runs up to 10 of them at once, so for a few nearest rows they take about one round
/// trip. They can outnumber the requests of reading those row groups' columns whole, which
/// merges adjacent chunks into one range, but they fetch far fewer bytes. At about 20 ms a
/// round trip and the 8 parts of 8 MiB a large read runs at once, one round trip takes as
/// long as 16 MiB more of a read; a file with fewer bytes beside its vectors is searched
/// whole.
const LATE_MIN_OTHER_BYTES: u64 = 16 * 1024 * 1024;

impl VectorSearch {
    /// Search the vector column `column`, matched ignoring case, for the `k` nearest rows by
    /// cosine distance.
    pub fn new(column: impl Into<String>, k: usize) -> Self {
        Self {
            column: column.into(),
            k,
            metric: DistanceMetric::default(),
            max_distance: None,
            #[cfg(test)]
            late_min_other_bytes: LATE_MIN_OTHER_BYTES,
        }
    }

    /// Measure distance with `metric`.
    pub fn with_metric(mut self, metric: DistanceMetric) -> Self {
        self.metric = metric;
        self
    }

    /// Leave out rows farther than `max_distance` from the query. As in Spark, a NaN
    /// distance is farther than any number, and a NaN threshold keeps every row.
    pub fn with_max_distance(mut self, max_distance: f64) -> Self {
        self.max_distance = Some(max_distance);
        self
    }
}

impl Table {
    /// Find the rows whose vectors in `search`'s column are nearest to `query`.
    ///
    /// Reads the table with `options`, so its filters select the rows searched; only
    /// snapshot reads are supported. Every distance is computed in `f64` after widening the
    /// elements, and rows whose vector is null are skipped. Returns at most `k` rows,
    /// nearest first, with every column read except the vector column and a
    /// [`DISTANCE_COLUMN`] of `Float64`; a NaN distance sorts last, and rows at equal
    /// distance keep read order. Two file slices are read at once, each on its own task, and
    /// their batches are searched in parallel on the process's CPU job slots. Each slice
    /// keeps up to as many batches in flight as there are CPU job slots, so memory holds two
    /// opened slices, up to twice that many batches, and `k` rows per query for the result
    /// and for each slice and batch in flight.
    ///
    /// A slice read from its Parquet base file alone (no log file, or a read-optimized
    /// read) is searched on its vector and filter columns only, keeping each nearest row's
    /// position in the file; once the search is done, the other columns are read for those
    /// rows alone, from the pages that hold them, as many slices at once as
    /// `hoodie.read.file.slice.read.concurrency` allows. A slice merged with log files is
    /// searched with every column read.
    ///
    /// Only vector columns, Arrow `FixedSizeList`s, are searched; Spark also searches plain
    /// array columns.
    ///
    /// # Errors
    ///
    /// Fails when `k` is zero, the column is missing or not a vector of `Float32`, `Float64`
    /// or `Int8`, `query` has another dimension, `options` ask for an incremental read, or,
    /// for an `Int8` column, a query value is not a whole number in `[-128, 127]`.
    ///
    /// # Example
    ///
    /// ```
    /// # use std::collections::HashMap;
    /// # use std::sync::Arc;
    /// # use arrow_array::{ArrayRef, FixedSizeListArray, Float32Array, Int32Array, RecordBatch};
    /// # use arrow_schema::{DataType, Field, Schema};
    /// use hudi_core::table::{DistanceMetric, ReadOptions, Table, VectorSearch};
    ///
    /// # #[tokio::main]
    /// # async fn main() -> hudi_core::error::Result<()> {
    /// # let dir = tempfile::tempdir()?;
    /// # let uri = dir.path().to_str().unwrap();
    /// # let mut table = Table::create(uri)
    /// #     .with_table_name("docs")
    /// #     .with_record_key_fields(["id"])
    /// #     .create()
    /// #     .await?;
    /// # let item = Arc::new(Field::new("element", DataType::Float32, false));
    /// # let embedding = Field::new("embedding", DataType::FixedSizeList(item.clone(), 2), true)
    /// #     .with_metadata(HashMap::from([("hudi_type".into(), "VECTOR(2)".into())]));
    /// # let values = Float32Array::from(vec![1.0, 0.0, 0.0, 1.0]);
    /// # let batch = RecordBatch::try_new(
    /// #     Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false), embedding])),
    /// #     vec![
    /// #         Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
    /// #         Arc::new(FixedSizeListArray::new(item, 2, Arc::new(values), None)),
    /// #     ],
    /// # )?;
    /// # table.append([batch]).await?;
    /// let search = VectorSearch::new("embedding", 1).with_metric(DistanceMetric::L2);
    /// let nearest = table
    ///     .vector_search(&search, &[0.9, 0.1], &ReadOptions::new())
    ///     .await?;
    /// assert_eq!(nearest.num_rows(), 1);
    /// assert!(nearest.column_by_name("_hudi_distance").is_some());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn vector_search(
        &self,
        search: &VectorSearch,
        query: &[f64],
        options: &ReadOptions,
    ) -> Result<RecordBatch> {
        let corpus = self.search_corpus(search).await?;
        if query.len() != corpus.dimension {
            return Err(CoreError::Schema(format!(
                "Query vector dimension ({}) does not match corpus embedding dimension ({}) for \
                 column '{}'",
                query.len(),
                corpus.dimension,
                corpus.column
            )));
        }
        if corpus.element == DataType::Int8 {
            for v in query {
                if *v < f64::from(i8::MIN) || *v > f64::from(i8::MAX) {
                    return Err(CoreError::InvalidValue(format!(
                        "Query vector value {v:?} is out of range for byte corpus [-128, 127]"
                    )));
                }
                if v.trunc() != *v {
                    return Err(CoreError::InvalidValue(format!(
                        "Query vector value {v:?} is not a whole number. Byte corpus embeddings \
                         require integer-valued query vectors."
                    )));
                }
            }
        }
        let (schema, mut hits) = self
            .scan_nearest(search, &corpus, vec![Query::new(query.to_vec())], options)
            .await?;
        let output = output_schema(&schema, &[]);
        hits.pop()
            .unwrap_or_else(|| Hits::none(&schema))
            .into_batch(output, &[])
    }

    /// Find, for each row of `queries`, the rows nearest to its vector in `query_column`, as
    /// [`Self::vector_search`] does for one query.
    ///
    /// The query vectors, a `FixedSizeList`, `List` or `LargeList` column, must have the
    /// corpus vectors' element type and dimension; a query row whose vector is null is
    /// skipped. Each result row holds the corpus columns, the other query columns, with
    /// [`QUERY_COLUMN_PREFIX`] on a name a corpus column has, a [`QUERY_INDEX_COLUMN`] of
    /// `Int64`, and the [`DISTANCE_COLUMN`]. Rows are ordered by query index, then distance.
    ///
    /// The query index is the query row's position in `queries`, counting rows with a null
    /// vector. Spark's is an opaque id from `monotonically_increasing_id`.
    ///
    /// # Errors
    ///
    /// As [`Self::vector_search`], and when `query_column` is missing or its element type or
    /// dimension differs from the corpus column's.
    pub async fn vector_search_batch(
        &self,
        search: &VectorSearch,
        queries: &RecordBatch,
        query_column: &str,
        options: &ReadOptions,
    ) -> Result<RecordBatch> {
        let corpus = self.search_corpus(search).await?;
        let (query_index, vectors) = query_vectors(queries, query_column, &corpus)?;
        let positions: Vec<usize> = (0..vectors.len())
            .filter(|row| vectors[*row].is_some())
            .collect();
        let query_list: Vec<Query> = vectors.into_iter().flatten().map(Query::new).collect();
        let (corpus_schema, top) = self
            .scan_nearest(search, &corpus, query_list, options)
            .await?;

        let mut corpus_names: Vec<&str> = corpus_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        corpus_names.push(corpus.column.as_str());
        let query_indices: Vec<usize> = (0..queries.num_columns())
            .filter(|i| *i != query_index)
            .collect();
        let mut extra_fields: Vec<FieldRef> = query_indices
            .iter()
            .map(|i| {
                let field = queries.schema_ref().field(*i);
                let name = if corpus_names.contains(&field.name().as_str()) {
                    format!("{QUERY_COLUMN_PREFIX}{}", field.name())
                } else {
                    field.name().clone()
                };
                Arc::new(field.clone().with_name(name))
            })
            .collect();
        extra_fields.push(Arc::new(Field::new(
            QUERY_INDEX_COLUMN,
            DataType::Int64,
            false,
        )));
        let schema = output_schema(&corpus_schema, &extra_fields);
        let mut batches = Vec::with_capacity(positions.len());
        for (hits, position) in top.into_iter().zip(positions) {
            let rows = hits.len();
            let repeat = UInt32Array::from(vec![position as u32; rows]);
            let mut extra: Vec<ArrayRef> = query_indices
                .iter()
                .map(|i| arrow::compute::take(queries.column(*i), &repeat, None))
                .collect::<std::result::Result<_, _>>()?;
            extra.push(Arc::new(Int64Array::from(vec![position as i64; rows])));
            batches.push(hits.into_batch(schema.clone(), &extra)?);
        }
        Ok(concat_batches(&schema, &batches)?)
    }

    /// The vector column `search` names, checked as Spark's `HoodieVectorSearchPlanBuilder`
    /// checks the embedding column.
    async fn search_corpus(&self, search: &VectorSearch) -> Result<Corpus> {
        if search.k == 0 {
            return Err(CoreError::InvalidValue(
                "k must be a positive integer, got 0".to_string(),
            ));
        }
        let schema = self.get_schema().await?;
        let field = schema
            .fields()
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(&search.column))
            .ok_or_else(|| {
                let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
                CoreError::Schema(format!(
                    "Embedding column '{}' not found in table schema. Available columns: {}",
                    search.column,
                    names.join(", ")
                ))
            })?;
        match field.data_type() {
            DataType::FixedSizeList(item, dimension)
                if matches!(
                    item.data_type(),
                    DataType::Float32 | DataType::Float64 | DataType::Int8
                ) =>
            {
                Ok(Corpus {
                    column: field.name().clone(),
                    element: item.data_type().clone(),
                    dimension: *dimension as usize,
                })
            }
            other => Err(CoreError::Schema(format!(
                "Embedding column '{}' has type {other}, expected a vector of Float32, Float64 \
                 or Int8",
                search.column
            ))),
        }
    }

    /// Stream the table and keep the nearest rows to each query. Returns the schema of the
    /// corpus columns the result carries, the columns read less the vector column, and the
    /// nearest rows of each query.
    async fn scan_nearest(
        &self,
        search: &VectorSearch,
        corpus: &Corpus,
        queries: Vec<Query>,
        options: &ReadOptions,
    ) -> Result<(SchemaRef, Vec<Hits>)> {
        let mut read = options.clone();
        if let Some(projection) = read.projection.as_mut()
            && !projection.contains(&corpus.column)
        {
            projection.push(corpus.column.clone());
        }
        // The schema the read's batches carry, so a search that reads no batch returns the
        // same columns as one that does.
        let data_schema = self.data_schema_for_read().await?;
        let fields: Vec<FieldRef> = match &read.projection {
            Some(projection) => projection
                .iter()
                .map(|name| data_schema.field_with_name(name).cloned().map(Arc::new))
                .collect::<std::result::Result<_, _>>()?,
            None => data_schema.fields().iter().cloned().collect(),
        };
        let corpus_schema: SchemaRef = Arc::new(Schema::new(
            fields
                .into_iter()
                .filter(|f| f.name() != &corpus.column)
                .collect::<Vec<_>>(),
        ));
        if queries.is_empty() {
            return Ok((corpus_schema, Vec::new()));
        }
        let scan = Arc::new(Scan {
            column: corpus.column.clone(),
            metric: search.metric,
            max_distance: search.max_distance,
            k: search.k,
            queries,
        });
        let slices = self.read_snapshot_slices(&read).await?;
        // With no column to read but the vector, every slice is searched whole already.
        let late = !corpus_schema.fields().is_empty();
        #[cfg(test)]
        let min_other_bytes = search.late_min_other_bytes;
        #[cfg(not(test))]
        let min_other_bytes = LATE_MIN_OTHER_BYTES;
        let vector_bytes = corpus.vector_bytes();
        let mut footers: Vec<Option<FooterSlot>> =
            slices.iter().map(|_| Some(FooterSlot::default())).collect();
        let mut opened = Vec::with_capacity(slices.len());
        for (slice, footer) in slices.iter().zip(&footers) {
            let footer = footer.clone().unwrap_or_default();
            let wide = || {
                slice
                    .base_file_bytes_beside(vector_bytes)
                    .is_some_and(|bytes| bytes >= min_other_bytes)
            };
            opened.push(
                if late && slice.reads_parquet_base_file_alone()? && wide() {
                    SliceSearch::Late(slice.open_positioned(
                        vec![corpus.column.clone()],
                        PositionedRead {
                            column: ROW_INDEX_TEMPORARY_COLUMN_NAME.to_string(),
                            only: None,
                            footer: footer.clone(),
                        },
                    ))
                } else {
                    SliceSearch::Whole(slice.open())
                },
            );
        }
        let nearest = search_slices(scan, opened, &mut footers).await?;
        let projection: Vec<String> = corpus_schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let concurrency = self
            .hudi_configs
            .get_or_default(HudiReadConfig::FileSliceReadConcurrency)
            .into();
        let rows = read_rows_at(&slices, &footers, &nearest.late, projection, concurrency).await?;
        let hits = nearest
            .whole
            .into_iter()
            .zip(nearest.late)
            .map(|(whole, late)| Hits::merge(&corpus_schema, search.k, whole, late, &rows))
            .collect::<Result<_>>()?;
        Ok((corpus_schema, hits))
    }
}

/// How the batches of one file slice are searched.
enum SliceSearch {
    /// Batches carry every column read, and the nearest rows are kept whole.
    Whole(SliceStreamFuture),
    /// Batches carry the vector column and [`ROW_INDEX_TEMPORARY_COLUMN_NAME`], and the
    /// nearest rows are kept as their positions, to be read in full by [`read_rows_at`].
    Late(SliceStreamFuture),
}

/// The nearest rows of each query, from the slices searched each way. A
/// [`SliceSearch::Late`] row is its position in its slice's base file.
struct Nearest {
    whole: Vec<TopK>,
    late: Vec<TopK>,
}

/// How many file slices a search reads at once.
const SLICES_IN_FLIGHT: usize = 2;

/// Search `slices`, [`SLICES_IN_FLIGHT`] at a time, each read on its own task so that
/// decoding one slice does not wait for another. Partial results merge in read order, so
/// rows at equal distance keep the order a sequential scan gives them. The footer a slice
/// searched late leaves in `footers` is kept only while one of its rows is among the
/// nearest, see [`release_footers`].
async fn search_slices(
    scan: Arc<Scan>,
    slices: Vec<SliceSearch>,
    footers: &mut [Option<FooterSlot>],
) -> Result<Nearest> {
    let mut per_slice = futures::stream::iter(slices.into_iter().enumerate())
        .map(|(index, slice)| {
            let (late, slice) = match slice {
                SliceSearch::Whole(slice) => (false, slice),
                SliceSearch::Late(slice) => (true, slice),
            };
            let partial = spawn_aborting(search_slice(scan.clone(), index as u32, slice));
            async move { Ok::<_, CoreError>((late, partial.await?)) }
        })
        .buffered(SLICES_IN_FLIGHT);
    let mut nearest = Nearest {
        whole: scan.no_rows(),
        late: scan.no_rows(),
    };
    let mut held = BTreeSet::new();
    let mut index = 0_u32;
    while let Some((late, partial)) = per_slice.try_next().await? {
        if late {
            nearest.late = merge_in_read_order(&scan, nearest.late, partial).await?;
            held.insert(index);
        } else {
            nearest.whole = merge_in_read_order(&scan, nearest.whole, partial).await?;
            if let Some(footer) = footers.get_mut(index as usize) {
                *footer = None;
            }
        }
        release_footers(footers, &mut held, &nearest.late);
        index += 1;
    }
    Ok(nearest)
}

/// Drop the footers of the searched slices in `held` that hold none of the nearest rows in
/// `late`, so a search keeps at most one footer per slice with a nearest row, `k` per query,
/// beside those of the slices still being searched.
fn release_footers(footers: &mut [Option<FooterSlot>], held: &mut BTreeSet<u32>, late: &[TopK]) {
    if held.is_empty() {
        return;
    }
    let hit: BTreeSet<u32> = late
        .iter()
        .flat_map(|top| top.slices().iter().copied())
        .filter(|index| held.contains(index))
        .collect();
    held.retain(|index| {
        let keep = hit.contains(index);
        if !keep && let Some(footer) = footers.get_mut(*index as usize) {
            *footer = None;
        }
        keep
    });
}

/// The nearest rows of the slice at `index` in read order. Batches are searched side by
/// side as CPU jobs while the next ones are read, up to [`cpu_job_slots`] batches at a time.
async fn search_slice(scan: Arc<Scan>, index: u32, slice: SliceStreamFuture) -> Result<Vec<TopK>> {
    let mut partials = slice
        .await?
        .map_ok(|batch| {
            let scan = scan.clone();
            async move { one_cpu_job(move || scan.search(&batch, index)).await }
        })
        .try_buffered(cpu_job_slots());
    let mut top = scan.no_rows();
    while let Some(partial) = partials.try_next().await? {
        top = merge_in_read_order(&scan, top, partial).await?;
    }
    Ok(top)
}

/// Merge `partial`, whose rows follow `top`'s in read order, into `top`: on the calling task
/// when [`Scan::merges_on_task`] says so, as a CPU job otherwise.
async fn merge_in_read_order(scan: &Scan, top: Vec<TopK>, partial: Vec<TopK>) -> Result<Vec<TopK>> {
    let on_task = scan.merges_on_task(&top, &partial);
    let merge = move || {
        let mut top = top;
        for (top, partial) in top.iter_mut().zip(partial) {
            top.merge(partial)?;
        }
        Ok(top)
    };
    if on_task {
        merge()
    } else {
        one_cpu_job(merge).await
    }
}

/// The most bytes of kept rows a single-query scan merges on its own task: a merge copies
/// the rows it keeps, and a copy this small takes less time than a CPU job's hand-off.
const MERGE_ON_TASK_MAX_BYTES: usize = 256 * 1024;

struct Corpus {
    column: String,
    element: DataType,
    dimension: usize,
}

impl Corpus {
    /// The bytes of one row's vector uncompressed, at least its share of a base file.
    fn vector_bytes(&self) -> u64 {
        (self.dimension * self.element.primitive_width().unwrap_or(0)) as u64
    }
}

/// The query vectors of `queries`, widened, with the index of their column.
fn query_vectors(
    queries: &RecordBatch,
    query_column: &str,
    corpus: &Corpus,
) -> Result<(usize, Vec<Option<Vec<f64>>>)> {
    let schema = queries.schema();
    let (index, field) = schema
        .fields()
        .iter()
        .enumerate()
        .find(|(_, f)| f.name().eq_ignore_ascii_case(query_column))
        .ok_or_else(|| {
            CoreError::Schema(format!(
                "Embedding column '{query_column}' not found in the query batch"
            ))
        })?;
    let (item, dimension) = match field.data_type() {
        DataType::FixedSizeList(item, dimension) => (item, Some(*dimension as usize)),
        DataType::List(item) | DataType::LargeList(item) => (item, None),
        other => {
            return Err(CoreError::Schema(format!(
                "Embedding column '{query_column}' has type {other}, expected an array type"
            )));
        }
    };
    if item.data_type() != &corpus.element {
        return Err(CoreError::Schema(format!(
            "Corpus embedding column '{}' has element type {} but query embedding column \
             '{query_column}' has element type {}. Both must use the same element type.",
            corpus.column,
            corpus.element,
            item.data_type()
        )));
    }
    if let Some(dimension) = dimension
        && dimension != corpus.dimension
    {
        return Err(CoreError::Schema(format!(
            "Corpus embedding dimension ({}) does not match query embedding dimension \
             ({dimension})",
            corpus.dimension
        )));
    }
    let column = queries.column(index);
    let vectors = (0..column.len())
        .map(|row| {
            if column.is_null(row) {
                return Ok(None);
            }
            let vector = match column.data_type() {
                DataType::FixedSizeList(..) => column.as_fixed_size_list().value(row),
                DataType::List(_) => column.as_list::<i32>().value(row),
                _ => column.as_list::<i64>().value(row),
            };
            if vector.len() != corpus.dimension {
                return Err(CoreError::Schema(format!(
                    "Hudi vector search: vector dimension mismatch ({} vs {}). Ensure all \
                     embeddings have the same number of dimensions as the query vector.",
                    corpus.dimension,
                    vector.len()
                )));
            }
            let widened = cast(&vector, &DataType::Float64)?;
            Ok(Some(
                widened.as_primitive::<Float64Type>().values().to_vec(),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((index, vectors))
}

/// What a scan searches every batch for.
struct Scan {
    column: String,
    metric: DistanceMetric,
    max_distance: Option<f64>,
    k: usize,
    queries: Vec<Query>,
}

impl Scan {
    /// An empty result for each query.
    fn no_rows(&self) -> Vec<TopK> {
        self.queries.iter().map(|_| TopK::new(self.k)).collect()
    }

    /// Whether `partial` is merged into `top` on the calling task rather than as a CPU job.
    /// A scan merges once per batch; for a single query whose two results hold at most
    /// [`MERGE_ON_TASK_MAX_BYTES`], the merge is less work than handing it to a CPU job.
    /// With several queries a merge is one per query and stays a CPU job, as does one whose
    /// rows carry more bytes, such as wide payload columns.
    fn merges_on_task(&self, top: &[TopK], partial: &[TopK]) -> bool {
        self.queries.len() == 1
            && top
                .iter()
                .chain(partial)
                .map(TopK::memory_size)
                .sum::<usize>()
                <= MERGE_ON_TASK_MAX_BYTES
    }

    /// The nearest rows of `batch`, read from the slice at `slice` in read order, to each
    /// query. One query's distances are alive at a time; cosine norms of the rows are
    /// computed once for several queries.
    fn search(&self, batch: &RecordBatch, slice: u32) -> Result<Vec<TopK>> {
        let index = batch.schema().index_of(&self.column)?;
        let list = batch
            .column(index)
            .as_fixed_size_list_opt()
            .ok_or_else(|| {
                CoreError::Schema(format!(
                    "Embedding column '{}' read as {}",
                    self.column,
                    batch.column(index).data_type()
                ))
            })?;
        let keep: Vec<usize> = (0..batch.num_columns()).filter(|i| *i != index).collect();
        let rows = batch.project(&keep)?;
        let shared = (self.metric == DistanceMetric::Cosine && self.queries.len() > 1)
            .then(|| norms(list))
            .transpose()?;
        self.queries
            .iter()
            .map(|query| {
                let distances = distances(self.metric, list, query, shared.as_deref())?;
                let mut top = TopK::new(self.k);
                top.offer(&rows, &distances, self.max_distance, slice)?;
                Ok(top)
            })
            .collect()
    }
}

/// Run `job` as a CPU job on the process's shared job slots.
async fn one_cpu_job<T, F>(job: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T> + Send + 'static,
{
    run_cpu_jobs(vec![job])
        .await?
        .pop()
        .ok_or_else(|| CoreError::ReadFileSliceError("vector search job returned nothing".into()))
}

/// The corpus columns, then `extra`, then the distance.
fn output_schema(corpus: &SchemaRef, extra: &[FieldRef]) -> SchemaRef {
    let mut fields: Vec<FieldRef> = corpus.fields().iter().cloned().collect();
    fields.extend(extra.iter().cloned());
    fields.push(Arc::new(Field::new(
        DISTANCE_COLUMN,
        DataType::Float64,
        false,
    )));
    Arc::new(Schema::new(fields))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use arrow_array::{FixedSizeListArray, Float32Array, StringArray};
    use futures::FutureExt;

    use super::*;

    fn scan(queries: usize, k: usize) -> Scan {
        Scan {
            column: "v".into(),
            metric: DistanceMetric::L2,
            max_distance: None,
            k,
            queries: (0..queries).map(|_| Query::new(vec![1.0])).collect(),
        }
    }

    fn ids(top: TopK) -> Vec<String> {
        let rows = top.into_kept().rows.unwrap();
        // An id padded to widen its row is named by its first character.
        rows.column(0)
            .as_string::<i32>()
            .iter()
            .flatten()
            .map(|id| id[..1].to_string())
            .collect()
    }

    /// One row whose id is `id` followed by `pad` bytes.
    fn padded_row(id: &str, pad: usize) -> RecordBatch {
        one_row(&format!("{id}{}", "x".repeat(pad)))
    }

    fn kept(rows: &RecordBatch) -> TopK {
        let mut top = TopK::new(10);
        top.offer(rows, &[Some(0.0)], None, 0).unwrap();
        top
    }

    /// A single query merges on the slice's task while both results stay within the byte
    /// bound; more queries, or a result past the bound, merge as CPU jobs.
    #[test]
    fn test_only_a_single_query_with_small_results_merges_on_task() {
        let small = [kept(&one_row("a"))];
        let wide = [kept(&padded_row("a", MERGE_ON_TASK_MAX_BYTES))];
        assert!(scan(1, 10).merges_on_task(&small, &small));
        assert!(!scan(1, 10).merges_on_task(&small, &wide));
        assert!(!scan(1, 10).merges_on_task(&wide, &small));
        assert!(!scan(2, 10).merges_on_task(&small, &small));
    }

    /// A slice's batches merge in read order, on the slice's task or as CPU jobs: rows at
    /// equal distance in later batches lose the tie.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_a_slice_merges_its_batches_in_read_order() {
        for (queries, pad) in [(1, 0), (2, 0), (1, MERGE_ON_TASK_MAX_BYTES / 2)] {
            let slice: SliceStreamFuture = async move {
                let batches = ["a", "b", "c"].map(|id| Ok(padded_row(id, pad)));
                Ok(futures::stream::iter(batches).boxed())
            }
            .boxed();
            let scan = Arc::new(scan(queries, 2));
            let top = search_slice(scan, 0, slice).await.unwrap();
            assert_eq!(top.len(), queries);
            for top in top {
                assert_eq!(
                    ids(top),
                    ["a", "b"],
                    "{queries} queries, rows padded by {pad}"
                );
            }
        }
    }

    fn one_row(id: &str) -> RecordBatch {
        let item = Arc::new(Field::new("element", DataType::Float32, false));
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("v", DataType::FixedSizeList(item.clone(), 1), false),
        ]);
        let vectors =
            FixedSizeListArray::new(item, 1, Arc::new(Float32Array::from(vec![1.0])), None);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(StringArray::from(vec![id])), Arc::new(vectors)],
        )
        .unwrap()
    }

    /// The second slice is read while the first is still being read: the first slice's
    /// only batch arrives after the second slice yields one, which a scan reading one slice
    /// after the other never gets to. The first slice's row still comes first on the tie.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_slices_are_read_side_by_side_and_merged_in_read_order() {
        let (sent, received) = tokio::sync::oneshot::channel::<()>();
        let first: SliceStreamFuture = async move {
            let batch = async move {
                received
                    .await
                    .map_err(|e| CoreError::ReadFileSliceError(e.to_string()))?;
                Ok(one_row("first"))
            };
            Ok(futures::stream::once(batch).boxed())
        }
        .boxed();
        let second: SliceStreamFuture = async move {
            let batch = async move {
                let _ = sent.send(());
                Ok(one_row("second"))
            };
            Ok(futures::stream::once(batch).boxed())
        }
        .boxed();
        let scan = Arc::new(Scan {
            column: "v".into(),
            metric: DistanceMetric::L2,
            max_distance: None,
            k: 2,
            queries: vec![Query::new(vec![1.0])],
        });
        let mut nearest = tokio::time::timeout(
            Duration::from_secs(30),
            search_slices(
                scan,
                vec![SliceSearch::Whole(first), SliceSearch::Whole(second)],
                &mut [None, None],
            ),
        )
        .await
        .expect("the second slice was not read until the first one ended")
        .unwrap();
        let rows = nearest.whole.pop().unwrap().into_kept().rows.unwrap();
        let ids: Vec<&str> = rows.column(0).as_string::<i32>().iter().flatten().collect();
        assert_eq!(ids, ["first", "second"]);
    }

    /// `rows` rows keyed `{prefix}{i}` in partition `prefix`: a category, a note that is null
    /// on every fifth row,
    /// and a three-element vector from few distinct values, so distances tie, with a NaN
    /// vector on every seventeenth row and a null one on every thirteenth.
    fn corpus(prefix: &str, rows: usize, shift: f32) -> RecordBatch {
        use arrow_array::Int32Array;
        let item = Arc::new(Field::new("element", DataType::Float32, false));
        let mut values = Vec::with_capacity(rows * 3);
        for i in 0..rows {
            let x = if i % 17 == 0 {
                f32::NAN
            } else {
                (i % 4) as f32 + shift
            };
            values.extend([x, ((i / 4) % 2) as f32, 1.0]);
        }
        let valid: Vec<bool> = (0..rows).map(|i| i % 13 != 0).collect();
        let embedding = FixedSizeListArray::new(
            item.clone(),
            3,
            Arc::new(Float32Array::from(values)),
            Some(valid.into()),
        );
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("part", DataType::Utf8, false),
            Field::new("cat", DataType::Int32, false),
            Field::new("note", DataType::Utf8, true),
            Field::new("embedding", DataType::FixedSizeList(item, 3), true).with_metadata(
                std::collections::HashMap::from([(
                    "hudi_type".to_string(),
                    "VECTOR(3)".to_string(),
                )]),
            ),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("{prefix}{i:03}")),
                )),
                Arc::new(StringArray::from_iter_values((0..rows).map(|_| prefix))),
                Arc::new(Int32Array::from_iter_values(
                    (0..rows).map(|i| (i % 3) as i32),
                )),
                Arc::new(StringArray::from_iter(
                    (0..rows).map(|i| (i % 5 != 0).then(|| format!("note {i}"))),
                )),
                Arc::new(embedding),
            ],
        )
        .unwrap()
    }

    /// A table of two file groups, one per partition so that their read order is fixed; on
    /// merge-on-read, the first has log files from an upsert whose vectors tie with the
    /// second's.
    async fn two_file_groups(
        root: &std::path::Path,
        kind: crate::config::table::TableTypeValue,
    ) -> Table {
        let uri = root.to_str().unwrap();
        let mor = kind == crate::config::table::TableTypeValue::MergeOnRead;
        let mut table = Table::create(uri)
            .with_table_name("corpus")
            .with_table_type(kind)
            .with_record_key_fields(["id"])
            .with_partition_fields(["part"])
            .create()
            .await
            .unwrap();
        table.append([corpus("a", 60, 0.0)]).await.unwrap();
        table.append([corpus("b", 60, 0.0)]).await.unwrap();
        if mor {
            table.upsert([corpus("a", 20, 1.0)]).await.unwrap();
        }
        Table::new(uri).await.unwrap()
    }

    /// Searching a slice read from its base file alone on its vector column, then reading
    /// the nearest rows by position, returns exactly what searching every column returns:
    /// on copy-on-write, and on merge-on-read where a slice with log files is searched whole
    /// beside one searched late, with ties between the two; with and without a filter, a
    /// `k` above the row count, every column or a projection, one query or several.
    #[tokio::test]
    async fn test_late_rows_match_whole_rows() {
        use crate::config::table::TableTypeValue;

        for (kind, late_slices) in [
            (TableTypeValue::CopyOnWrite, vec![true, true]),
            (TableTypeValue::MergeOnRead, vec![false, true]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let table = two_file_groups(dir.path(), kind.clone()).await;
            let mut late: Vec<bool> = Vec::new();
            for slice in table
                .read_snapshot_slices(&ReadOptions::new())
                .await
                .unwrap()
            {
                late.push(slice.reads_parquet_base_file_alone().unwrap());
            }
            late.sort();
            assert_eq!(late, late_slices, "{kind:?}");

            for projection in [None, Some(vec!["note", "embedding", "id"])] {
                for filtered in [false, true] {
                    let mut options = ReadOptions::new().with_batch_size(7).unwrap();
                    if let Some(projection) = &projection {
                        options = options.with_projection(projection.clone());
                    }
                    if filtered {
                        options = options.with_filters([("cat", "=", "1")]).unwrap();
                    }
                    let case = format!("{kind:?} {projection:?} {filtered}");
                    assert_late_rows_match_whole_rows(&table, &options, &case).await;
                }
            }
        }
    }

    /// Searching late returns what searching every column returns, for `k` below and above
    /// the row count, both metrics, with and without a distance bound, one query or several.
    async fn assert_late_rows_match_whole_rows(table: &Table, options: &ReadOptions, case: &str) {
        use arrow::util::pretty::pretty_format_batches;

        let queries = {
            let item = Arc::new(Field::new("element", DataType::Float32, false));
            let values = Float32Array::from(vec![
                1.0, 0.0, 1.0, 2.0, 1.0, 1.0, 0.0, 0.0, 0.0, 3.0, 1.0, 1.0,
            ]);
            let q = FixedSizeListArray::new(
                item.clone(),
                3,
                Arc::new(values),
                Some(vec![true, true, false, true].into()),
            );
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("q", DataType::FixedSizeList(item, 3), true),
                    Field::new("id", DataType::Utf8, false),
                ])),
                vec![
                    Arc::new(q),
                    Arc::new(StringArray::from(vec!["q0", "q1", "q2", "q3"])),
                ],
            )
            .unwrap()
        };
        for k in [4, 1000] {
            for metric in [DistanceMetric::L2, DistanceMetric::Cosine] {
                for max_distance in [None, Some(0.5)] {
                    let mut late = VectorSearch::new("embedding", k).with_metric(metric);
                    late.late_min_other_bytes = 0;
                    if let Some(max_distance) = max_distance {
                        late = late.with_max_distance(max_distance);
                    }
                    let whole = VectorSearch {
                        late_min_other_bytes: u64::MAX,
                        ..late.clone()
                    };
                    let case = format!("{case} {k} {metric:?} {max_distance:?}");
                    let single = |search: VectorSearch| async move {
                        table
                            .vector_search(&search, &[2.0, 1.0, 1.0], options)
                            .await
                            .unwrap()
                    };
                    let batch = |search: VectorSearch| {
                        let queries = &queries;
                        async move {
                            table
                                .vector_search_batch(&search, queries, "q", options)
                                .await
                                .unwrap()
                        }
                    };
                    for (expected, actual) in [
                        (single(whole.clone()).await, single(late.clone()).await),
                        (batch(whole.clone()).await, batch(late.clone()).await),
                    ] {
                        assert!(expected.num_rows() > 0, "{case}");
                        if let Some(max_distance) = max_distance {
                            let distances = actual
                                .column_by_name(DISTANCE_COLUMN)
                                .unwrap()
                                .as_primitive::<Float64Type>();
                            assert!(
                                distances.values().iter().all(|d| *d <= max_distance),
                                "{case}"
                            );
                        }
                        assert_eq!(actual.schema(), expected.schema(), "{case}");
                        assert_eq!(
                            pretty_format_batches(&[actual]).unwrap().to_string(),
                            pretty_format_batches(&[expected]).unwrap().to_string(),
                            "{case}"
                        );
                    }
                }
            }
        }
    }

    /// The slices of `table` read late under `options`, in read order.
    async fn late_slices(table: &Table, options: &ReadOptions) -> Vec<bool> {
        let mut late = Vec::new();
        for slice in table.read_snapshot_slices(options).await.unwrap() {
            late.push(slice.reads_parquet_base_file_alone().unwrap());
        }
        late
    }

    /// Late rows match whole rows on a read-optimized read of merge-on-read slices with log
    /// files, which reads their base files alone.
    #[tokio::test]
    async fn test_late_rows_match_whole_rows_on_a_read_optimized_read() {
        let dir = tempfile::tempdir().unwrap();
        let mor = crate::config::table::TableTypeValue::MergeOnRead;
        let table = two_file_groups(dir.path(), mor).await;
        let options = ReadOptions::new()
            .with_batch_size(7)
            .unwrap()
            .with_hudi_option("hoodie.read.use.read_optimized.mode", "true");
        assert_eq!(late_slices(&table, &options).await, [true, true]);
        assert_late_rows_match_whole_rows(&table, &options, "read-optimized").await;
    }

    /// One query's nearest rows: `positions` of the slice at `slice`, nearest first.
    fn nearest_at(slice: u32, positions: &[i64]) -> TopK {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                ROW_INDEX_TEMPORARY_COLUMN_NAME,
                DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from(positions.to_vec()))],
        )
        .unwrap();
        let distances: Vec<Option<f64>> = (0..positions.len()).map(|i| Some(i as f64)).collect();
        let mut top = TopK::new(positions.len());
        top.offer(&batch, &distances, None, slice).unwrap();
        top
    }

    /// Reading nearest rows by position requests their pages merged within 1 MiB, as a store
    /// like S3 does. With two wide columns apart in each row group, each with a dictionary
    /// page at its start, a row costs four requests per row group holding one: its `id`
    /// page with the first column's dictionary page, which follows it, the first column's
    /// page, the second column's dictionary page and its page.
    #[tokio::test]
    async fn test_nearest_rows_cost_a_request_per_distant_chunk_of_their_row_group() {
        use crate::storage::counting::CountingObjectStore;
        use crate::table::builder::TableBuilder;

        let rows = 8000_u64;
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("corpus")
            .with_record_key_fields(["id"])
            // 4000 rows a row group: the block size over the record size estimate.
            .with_option("hoodie.parquet.block.size", "4096000")
            .create()
            .await
            .unwrap();
        let hex = |seed: u64| -> String {
            (0..128)
                .map(|j| format!("{:016x}", (seed * 128 + j).wrapping_mul(0x9e3779b97f4a7c15)))
                .collect()
        };
        let item = Arc::new(Field::new("element", DataType::Float32, false));
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("a", DataType::Utf8, false),
                Field::new("embedding", DataType::FixedSizeList(item.clone(), 2), false)
                    .with_metadata(std::collections::HashMap::from([(
                        "hudi_type".to_string(),
                        "VECTOR(2)".to_string(),
                    )])),
                Field::new("b", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("r{i:05}")),
                )),
                Arc::new(StringArray::from_iter_values((0..rows).map(&hex))),
                Arc::new(FixedSizeListArray::new(
                    item,
                    2,
                    Arc::new(Float32Array::from_iter_values(
                        (0..rows * 2).map(|i| i as f32),
                    )),
                    None,
                )),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| hex(i + rows)),
                )),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();

        // The same files under a remote base URL, so the reads take a remote store's path.
        let (store, counts) =
            CountingObjectStore::new(Arc::new(object_store::local::LocalFileSystem::new()));
        let mut remote = url::Url::parse("s3://bucket").unwrap();
        remote.set_path(dir.path().to_str().unwrap());
        let table = TableBuilder::from_base_uri(remote.as_str())
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        let slices = table
            .read_snapshot_slices(&ReadOptions::new())
            .await
            .unwrap();
        let footers = [Some(FooterSlot::default())];
        let scan = slices[0].open_positioned(
            vec!["embedding".to_string()],
            PositionedRead {
                column: ROW_INDEX_TEMPORARY_COLUMN_NAME.to_string(),
                only: None,
                footer: footers[0].clone().unwrap(),
            },
        );
        let _: Vec<RecordBatch> = scan.await.unwrap().try_collect().await.unwrap();
        let footer = footers[0].as_ref().unwrap().get().unwrap().clone();
        assert_eq!(footer.num_row_groups(), 2);
        // `a` and `b`, columns 6 and 8, are each wider than twice the merging gap.
        let groups = footer.row_groups();
        let sizes: Vec<i64> = groups
            .iter()
            .flat_map(|g| [g.column(6), g.column(8)])
            .map(|c| c.compressed_size())
            .collect();
        assert!(sizes.iter().all(|s| *s > 2 << 20), "{sizes:?}");
        for (positions, requests) in [(vec![2000], 4), (vec![2000, 6000], 8)] {
            let columns = ["id", "a", "b"].map(String::from).to_vec();
            let before = counts.gets();
            let read = read_rows_at(&slices, &footers, &[nearest_at(0, &positions)], columns, 1)
                .await
                .unwrap();
            assert_eq!(read[&0].num_rows(), positions.len());
            assert_eq!(counts.gets() - before, requests, "{positions:?}");
        }
    }

    /// Of three searched slices, only the one holding a nearest row keeps its footer; a
    /// slice not yet searched keeps its own.
    #[test]
    fn test_footers_are_kept_for_slices_with_nearest_rows_only() {
        let nearest = nearest_at(1, &[7]);
        let mut footers: Vec<_> = (0..4).map(|_| Some(FooterSlot::default())).collect();
        let mut held = BTreeSet::from([0, 1, 2]);
        release_footers(&mut footers, &mut held, &[nearest]);
        assert_eq!(held, BTreeSet::from([1]));
        let kept: Vec<bool> = footers.iter().map(Option::is_some).collect();
        assert_eq!(kept, [false, true, false, true]);
    }

    /// Reading the nearest rows by position fails when the base file does not return a row
    /// at every position asked for, rather than pairing rows with the wrong distances.
    #[tokio::test]
    async fn test_rows_missing_from_their_positions_fail_the_search() {
        use crate::config::table::TableTypeValue;

        let dir = tempfile::tempdir().unwrap();
        let table = two_file_groups(dir.path(), TableTypeValue::CopyOnWrite).await;
        let slices = table
            .read_snapshot_slices(&ReadOptions::new())
            .await
            .unwrap();
        let footers: Vec<Option<FooterSlot>> = slices.iter().map(|_| None).collect();
        let late = nearest_at(0, &[0, 10_000]);
        let err = read_rows_at(&slices, &footers, &[late], vec!["id".to_string()], 1)
            .await
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("the base file returned 1 rows for 2 nearest positions"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn test_other_columns_are_read_for_the_nearest_rows_only() {
        use crate::storage::counting::CountingObjectStore;
        use crate::table::builder::TableBuilder;
        use object_store::local::LocalFileSystem;
        use parquet::file::reader::{FileReader, SerializedFileReader};

        let rows = 8192;
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("corpus")
            .with_record_key_fields(["id"])
            // Pages of a write batch each, so one row's page is a small part of a column.
            .with_option("hoodie.parquet.page.size", "65536")
            .create()
            .await
            .unwrap();
        let item = Arc::new(Field::new("element", DataType::Float32, false));
        let embedding = FixedSizeListArray::new(
            item.clone(),
            2,
            Arc::new(Float32Array::from_iter_values(
                (0..rows * 2).map(|i| (i % 1000) as f32),
            )),
            None,
        );
        // Distinct hex strings, so this column is most of the file.
        let payload = StringArray::from_iter_values((0..rows).map(|i: u64| {
            (0..8)
                .map(|j| format!("{:016x}", (i * 8 + j).wrapping_mul(0x9e3779b97f4a7c15)))
                .collect::<String>()
        }));
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("payload", DataType::Utf8, false),
                Field::new("embedding", DataType::FixedSizeList(item, 2), false).with_metadata(
                    std::collections::HashMap::from([(
                        "hudi_type".to_string(),
                        "VECTOR(2)".to_string(),
                    )]),
                ),
            ])),
            vec![
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("r{i:05}")),
                )),
                Arc::new(payload),
                Arc::new(embedding),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();

        let slice = table.get_file_slices(&ReadOptions::new()).await.unwrap();
        let path = dir
            .path()
            .join(slice[0].base_file_relative_path().unwrap().unwrap());
        let footer = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
        let group = footer.metadata().row_group(0);
        let payload_bytes = (0..group.num_columns())
            .map(|i| group.column(i))
            .find(|c| c.column_path().string() == "payload")
            .unwrap()
            .compressed_size() as usize;

        let (store, counts) = CountingObjectStore::new(Arc::new(LocalFileSystem::new()));
        let table = TableBuilder::from_base_uri(uri)
            .with_object_store(store)
            .build()
            .await
            .unwrap();
        let search = |min_other_bytes: u64| VectorSearch {
            late_min_other_bytes: min_other_bytes,
            ..VectorSearch::new("embedding", 1).with_metric(DistanceMetric::L2)
        };
        let options = ReadOptions::new().with_projection(["id", "payload", "embedding"]);
        let vectors = ReadOptions::new().with_projection(["embedding"]);
        // Warm what a first call caches, so the measured calls fetch data and footers only.
        table.read(&vectors).await.unwrap();
        for min in [0, u64::MAX] {
            table
                .vector_search(&search(min), &[0.0, 0.0], &options)
                .await
                .unwrap();
        }
        let measure = |min_other_bytes: u64| {
            let (table, options, counts, search) = (&table, &options, &counts, &search);
            async move {
                let (gets, bytes) = (counts.gets(), counts.bytes_read());
                let found = table
                    .vector_search(&search(min_other_bytes), &[776.0, 777.0], options)
                    .await
                    .unwrap();
                assert_eq!(found.column(0).as_string::<i32>().value(0), "r00388");
                (counts.gets() - gets, counts.bytes_read() - bytes)
            }
        };
        let before = counts.bytes_read();
        table.read(&vectors).await.unwrap();
        let vector_bytes = counts.bytes_read() - before;
        assert!(vector_bytes > 0);
        let (late_gets, late_bytes) = measure(0).await;
        let (whole_gets, whole_bytes) = measure(u64::MAX).await;
        assert!(
            late_bytes < vector_bytes + payload_bytes / 4,
            "the search fetched {late_bytes} bytes: the vectors alone are {vector_bytes}, \
             and the payload column {payload_bytes}"
        );
        assert!(whole_bytes > vector_bytes + payload_bytes, "{whole_bytes}");
        // The scan loads the page index with the footer, one more request for a file this
        // small, which the footer hint does not cover; reading the nearest row afterwards
        // reuses that footer and fetches the row's pages in one request.
        assert_eq!(
            late_gets,
            whole_gets + 2,
            "{late_gets} against {whole_gets}"
        );
        // A file is searched late from the bytes it holds beside its vectors up: this one
        // holds far less than the default bound, so a default search reads every row.
        let slices = table.read_snapshot_slices(&options).await.unwrap();
        let beside = slices[0].base_file_bytes_beside(2 * 4).unwrap();
        assert!(
            beside > payload_bytes as u64 / 2 && beside < LATE_MIN_OTHER_BYTES,
            "{beside}"
        );
        assert_eq!(measure(beside).await, (late_gets, late_bytes));
        assert_eq!(measure(beside + 1).await, (whole_gets, whole_bytes));
        assert_eq!(
            measure(LATE_MIN_OTHER_BYTES).await,
            (whole_gets, whole_bytes)
        );
    }
}
