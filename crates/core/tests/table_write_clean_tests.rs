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
//! Planning a clean: which files each policy lets go, and what keeps them. Then
//! running it: what it deletes and records, and how it goes on after a stop.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::error::CoreError;
use hudi_core::metadata::commit::{HoodieCommitMetadata, HoodieWriteStat};
use hudi_core::metadata::compaction::{CompactionOperation, CompactionPlan};
use hudi_core::metadata::rollback::{HoodieInstantInfo, HoodieRollbackPlan};
use hudi_core::table::{CleanPlan, CleanResult, ReadOptions, SavepointOptions, Table};
use hudi_test::SampleTable;
use tempfile::tempdir;

const LATEST_VERSION_ONLY: &[(&str, &str)] = &[
    ("hoodie.clean.policy", "KEEP_LATEST_FILE_VERSIONS"),
    ("hoodie.clean.fileversions.retained", "1"),
];
const TWO_COMMITS: &[(&str, &str)] = &[("hoodie.clean.commits.retained", "2")];

fn row(value: i64) -> RecordBatch {
    row_in("sf", value)
}

fn row_in(city: &str, value: i64) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(StringArray::from(vec![city])),
            Arc::new(Int64Array::from(vec![value])),
        ],
    )
    .unwrap()
}

async fn create(dir: &Path, table_type: TableTypeValue, metadata_table: bool) -> Table {
    create_version(9, dir, table_type, metadata_table).await
}

async fn create_version(
    version: isize,
    dir: &Path,
    table_type: TableTypeValue,
    metadata_table: bool,
) -> Table {
    Table::create(dir.to_str().unwrap())
        .with_table_name("trips")
        .with_table_version(version)
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .with_metadata_table_enabled(metadata_table)
        .create()
        .await
        .unwrap()
}

/// Upsert the one row `values` times over and return each requested time.
async fn upserts(table: &mut Table, values: std::ops::Range<i64>) -> Vec<String> {
    let mut times = Vec::new();
    for value in values {
        let written = table.upsert([row(value)]).await.unwrap();
        times.push(written.requested_time.unwrap());
    }
    times
}

async fn plan(dir: &Path, options: &[(&str, &str)]) -> Result<CleanPlan, CoreError> {
    Table::new_with_options(dir.to_str().unwrap(), options.iter().copied())
        .await
        .unwrap()
        .plan_clean()
        .await
}

async fn values(dir: &Path, as_of: &str) -> Vec<i64> {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    let options = ReadOptions::new().with_as_of_timestamp(as_of);
    let mut values = Vec::new();
    for batch in table.read(&options).await.unwrap() {
        let column = batch.column_by_name("value").unwrap();
        let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
        values.extend(column.values().iter().copied());
    }
    values
}

/// The one partition directory of the table.
fn partition(dir: &Path) -> String {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| !name.starts_with('.'))
        .collect();
    assert_eq!(names.len(), 1, "{names:?}");
    names.remove(0)
}

/// The data files that carry one of `instants` in their name, by partition.
fn files_of(dir: &Path, instants: &[&String]) -> BTreeMap<String, Vec<String>> {
    let partition = partition(dir);
    let mut names: Vec<String> = std::fs::read_dir(dir.join(&partition))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| !name.starts_with(".hoodie") && !name.ends_with(".crc"))
        .filter(|name| instants.iter().any(|instant| name.contains(*instant)))
        .collect();
    names.sort();
    if names.is_empty() {
        BTreeMap::new()
    } else {
        BTreeMap::from([(partition, names)])
    }
}

fn all_files(dir: &Path) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(next) = dirs.pop() {
        for entry in std::fs::read_dir(next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                found.insert(path.to_string_lossy().to_string());
            }
        }
    }
    found
}

/// Each policy deletes what it should from storage listings and the metadata
/// table alike, planning writes nothing, and once the files are gone every
/// commit from the earliest retained one on reads as before.
#[tokio::test]
async fn test_plan_clean_of_updated_files() {
    for metadata_table in [false, true] {
        let dir = tempdir().unwrap();
        let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, metadata_table).await;
        let t = upserts(&mut table, 0..4).await;

        let before = all_files(dir.path());
        // Fewer commits than the default of 10 retains.
        assert_eq!(plan(dir.path(), &[]).await.unwrap(), CleanPlan::default());
        let versions = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
        assert_eq!(versions.earliest_commit_to_retain, None);
        assert_eq!(
            versions.files_to_delete,
            files_of(dir.path(), &[&t[0], &t[1], &t[2]])
        );
        // All four commits are within the last day.
        let hours = [("hoodie.clean.policy", "KEEP_LATEST_BY_HOURS")];
        let hours = plan(dir.path(), &hours).await.unwrap();
        assert_eq!(hours.earliest_commit_to_retain.as_ref(), Some(&t[0]));
        assert!(hours.files_to_delete.is_empty());

        // t[1] is the version just before the earliest retained commit.
        let commits = plan(dir.path(), TWO_COMMITS).await.unwrap();
        assert_eq!(commits.earliest_commit_to_retain.as_ref(), Some(&t[2]));
        assert_eq!(commits.files_to_delete, files_of(dir.path(), &[&t[0]]));
        assert!(commits.files_kept_by_savepoints.is_empty());
        assert_eq!(all_files(dir.path()), before);

        for (partition, names) in &commits.files_to_delete {
            for name in names {
                std::fs::remove_file(dir.path().join(partition).join(name)).unwrap();
            }
        }
        assert_eq!(values(dir.path(), &t[2]).await, [2]);
        assert_eq!(values(dir.path(), &t[3]).await, [3]);
    }
}

/// A slice of a merge-on-read table goes with its log files, and an uncompacted
/// one is the latest and stays.
#[tokio::test]
async fn test_plan_clean_of_compacted_slices() {
    for metadata_table in [false, true] {
        let dir = tempdir().unwrap();
        let mut table = create(dir.path(), TableTypeValue::MergeOnRead, metadata_table).await;
        let mut t = upserts(&mut table, 0..2).await;
        assert!(
            plan(dir.path(), LATEST_VERSION_ONLY)
                .await
                .unwrap()
                .files_to_delete
                .is_empty()
        );
        table.compact().await.unwrap();
        t.extend(upserts(&mut table, 2..3).await);

        let expected = files_of(dir.path(), &[&t[0], &t[1]]);
        assert_eq!(expected.values().flatten().count(), 2, "{expected:?}");
        let plan = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
        assert_eq!(plan.files_to_delete, expected);
    }
}

/// A replaced file group goes whole, its latest slice included, but only once
/// the commit that replaced it is older than the earliest one retained.
#[tokio::test]
async fn test_plan_clean_of_a_replaced_file_group() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..2).await;
    table.overwrite([row(2)]).await.unwrap();
    let replaced = files_of(dir.path(), &[&t[0], &t[1]]);

    let versions = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    assert_eq!(versions.files_to_delete, replaced);
    // The earliest commits retained are t[1], then the overwrite, then later.
    for (value, expected) in [(3, false), (4, true)] {
        let planned = plan(dir.path(), TWO_COMMITS).await.unwrap();
        assert!(planned.files_to_delete.is_empty(), "before {value}");
        table.upsert([row(value)]).await.unwrap();
        let planned = plan(dir.path(), TWO_COMMITS).await.unwrap();
        assert_eq!(planned.files_to_delete == replaced, expected, "{value}");
    }
}

/// A savepoint keeps its slice, which the plan names apart, until it is deleted.
/// One whose name does not parse fails the plan rather than lose its files.
#[tokio::test]
async fn test_plan_clean_keeps_savepointed_files() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let mut t = upserts(&mut table, 0..2).await;
    let savepoint = table
        .create_savepoint(SavepointOptions::default())
        .await
        .unwrap();
    assert_eq!(savepoint.requested_time, t[1]);
    t.extend(upserts(&mut table, 2..4).await);

    // Made before the savepoint is deleted, so the plan reloads the timeline.
    let stale = Table::new_with_options(
        dir.path().to_str().unwrap(),
        LATEST_VERSION_ONLY.iter().copied(),
    )
    .await
    .unwrap();
    let planned = stale.plan_clean().await.unwrap();
    assert_eq!(
        planned.files_to_delete,
        files_of(dir.path(), &[&t[0], &t[2]])
    );
    assert_eq!(
        planned.files_kept_by_savepoints,
        files_of(dir.path(), &[&t[1]])
    );

    table.delete_savepoint(&t[1]).await.unwrap();
    let planned = stale.plan_clean().await.unwrap();
    assert_eq!(
        planned.files_to_delete,
        files_of(dir.path(), &[&t[0], &t[1], &t[2]])
    );
    assert!(planned.files_kept_by_savepoints.is_empty());

    let name = format!("{}.savepoint", t[1]);
    std::fs::write(dir.path().join(".hoodie/timeline").join(&name), b"").unwrap();
    let error = stale.plan_clean().await.unwrap_err();
    assert!(matches!(error, CoreError::Timeline(_)), "{error:?}");
    assert!(error.to_string().contains(&name), "{error}");
}

/// The slice a pending compaction, log compaction or clustering reads stays,
/// with the ones after it.
#[tokio::test]
async fn test_plan_clean_keeps_slices_pending_plans_read() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..4).await;
    let partition = partition(dir.path());
    let read = files_of(dir.path(), &[&t[1]])[&partition][0].clone();
    let file_id = read.split('_').next().unwrap().to_string();
    let compaction = CompactionPlan {
        operations: Some(vec![CompactionOperation {
            base_instant_time: Some(t[1].clone()),
            file_id: Some(file_id),
            partition_path: Some(partition.clone()),
            data_file_path: Some(read.clone()),
            ..Default::default()
        }]),
        extra_metadata: Some(HashMap::new()),
        version: Some(CompactionPlan::LATEST_VERSION),
        ..Default::default()
    }
    .to_avro_bytes()
    .unwrap();
    let path = dir.path().join(&partition).join(&read);
    let clustering = clustering_plan(path.to_str().unwrap(), &partition);

    let unprotected = files_of(dir.path(), &[&t[0], &t[1], &t[2]]);
    // Another action that completed at the same requested time hides no plan.
    let other = "29990101000000000_29990101000000001.clean";
    std::fs::write(dir.path().join(".hoodie/timeline").join(other), b"").unwrap();
    for (action, bytes, protects) in [
        ("compaction", &compaction, true),
        ("logcompaction", &compaction, true),
        ("replacecommit", &clustering, true),
        ("clustering", &clustering, true),
        // An insert overwrite plans no clustering, and Java leaves it empty.
        ("replacecommit", &Vec::new(), false),
    ] {
        let requested = dir.path().join(format!(
            ".hoodie/timeline/29990101000000000.{action}.requested"
        ));
        std::fs::write(&requested, bytes).unwrap();
        let planned = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
        let expected = if protects {
            files_of(dir.path(), &[&t[0]])
        } else {
            unprotected.clone()
        };
        assert_eq!(planned.files_to_delete, expected, "{action}");
        std::fs::write(&requested, b"not avro").unwrap();
        let error = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap_err();
        assert!(error.to_string().contains(action), "{error}");
        std::fs::remove_file(requested).unwrap();
    }
}

/// Plans can spell a partition differently when storage keeps it under another
/// path, so neither its own files nor any others are cleaned around such a plan.
#[tokio::test]
async fn test_clean_refuses_a_partition_storage_respells() {
    let refused = |result: Result<(), CoreError>, partition: &str| {
        let error = result.unwrap_err();
        assert!(matches!(error, CoreError::Unsupported(_)), "{error:?}");
        let named = format!("partition {partition:?}");
        assert!(error.to_string().contains(&named), "{error}");
    };
    for city in ["x/../y", "a\tb"] {
        let dir = tempdir().unwrap();
        let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
        for value in 0..4 {
            table.upsert([row_in(city, value)]).await.unwrap();
        }
        let before = all_files(dir.path());
        let named = format!("city={city}");
        let planned = plan(dir.path(), LATEST_VERSION_ONLY).await;
        refused(planned.map(|_| ()), &named);
        let cleaned = clean(dir.path(), LATEST_VERSION_ONLY).await;
        refused(cleaned.map(|_| ()), &named);
        assert_eq!(all_files(dir.path()), before);
    }

    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..4).await;
    let partition = partition(dir.path());
    let read = files_of(dir.path(), &[&t[1]])[&partition][0].clone();
    let path = dir.path().join(&partition).join(&read);
    let respelled = format!("x/../{partition}");
    let requested = dir
        .path()
        .join(".hoodie/timeline/29990101000000000.replacecommit.requested");
    let clustering = clustering_plan(path.to_str().unwrap(), &respelled);
    std::fs::write(&requested, clustering).unwrap();
    let planned = plan(dir.path(), LATEST_VERSION_ONLY).await;
    refused(planned.map(|_| ()), &respelled);
}

/// Undoing the latest commit makes the slice before it the latest one, which a
/// clean would have deleted.
#[tokio::test]
async fn test_plan_clean_refused_while_a_commit_is_being_undone() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..2).await;
    let timeline = dir.path().join(".hoodie/timeline");
    let requested = timeline.join("29990101000000000.rollback.requested");
    for (undone, refused) in [(t[1].as_str(), true), ("29980101000000000", false)] {
        let rollback = HoodieRollbackPlan {
            instant_to_rollback: Some(HoodieInstantInfo {
                commit_time: undone.to_string(),
                action: "commit".to_string(),
            }),
            rollback_requests: Some(vec![]),
            version: Some(1),
        };
        std::fs::write(&requested, rollback.to_avro_bytes().unwrap()).unwrap();
        // Other actions at the same requested time do not hide the rollback.
        for others in [
            &[][..],
            &["29990101000000000_29990101000000001.clean"],
            &["29990101000000000.clean.requested"],
        ] {
            for other in others {
                std::fs::write(timeline.join(other), b"").unwrap();
            }
            let planned = plan(dir.path(), LATEST_VERSION_ONLY).await;
            if refused {
                let error = planned.unwrap_err().to_string();
                assert!(error.contains(undone), "{others:?}: {error}");
            } else {
                let first = files_of(dir.path(), &[&t[0]]);
                assert_eq!(planned.unwrap().files_to_delete, first);
            }
            for other in others {
                std::fs::remove_file(timeline.join(other)).unwrap();
            }
        }
    }
}

fn set_multiple_base_file_formats(dir: &Path) {
    let properties = dir.join(".hoodie/hoodie.properties");
    let key = "hoodie.table.multiple.base.file.formats.enable";
    let kept: String = std::fs::read_to_string(&properties)
        .unwrap()
        .lines()
        .filter(|line| !line.starts_with(key))
        .map(|line| format!("{line}\n"))
        .collect();
    std::fs::write(&properties, format!("{kept}{key}=true\n")).unwrap();
}

/// The files of the other base file formats are not listed.
#[tokio::test]
async fn test_plan_clean_refused_with_multiple_base_file_formats() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    upserts(&mut table, 0..2).await;
    set_multiple_base_file_formats(dir.path());
    let planned = plan(dir.path(), LATEST_VERSION_ONLY).await;
    assert!(
        matches!(&planned, Err(CoreError::Unsupported(m)) if m.contains("Cannot clean")),
        "{planned:?}"
    );
}

/// Reads take a stray file for one of the file group. One named for the latest
/// commit would leave the real latest file to be deleted.
#[tokio::test]
async fn test_plan_clean_keeps_a_file_group_with_a_stray_file() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, false).await;
    let t = upserts(&mut table, 0..2).await;
    let other = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(StringArray::from(vec!["b"])) as arrow_array::ArrayRef,
        ),
        ("city", Arc::new(StringArray::from(vec!["la"]))),
        ("value", Arc::new(Int64Array::from(vec![9]))),
    ])
    .unwrap();
    let sf = files_of(dir.path(), &[&t[0]]);
    let other = table.append([other]).await.unwrap().requested_time.unwrap();
    let (partition, names) = sf.iter().next().unwrap();
    let file_id = names[0].split('_').next().unwrap();
    assert_eq!(
        plan(dir.path(), LATEST_VERSION_ONLY)
            .await
            .unwrap()
            .files_to_delete,
        sf
    );
    for stray in [
        format!("{file_id}_0-1-1_{other}_backup.parquet"),
        format!("{file_id}_manual!_{other}.parquet"),
        format!(".{file_id}_{}.backup.1_manual", t[1]),
        format!(".{file_id}_{}.log.01_0-1-1", t[1]),
    ] {
        let path = dir.path().join(partition).join(&stray);
        std::fs::write(&path, b"").unwrap();
        let planned = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
        assert_eq!(planned.files_to_delete, BTreeMap::new(), "{stray}");
        std::fs::remove_file(path).unwrap();
    }
}

/// A replaced file group that cannot go whole fails the plan: a clean recorded
/// as past the replacecommit lets Java archive it, and the group would be read
/// again.
#[tokio::test]
async fn test_plan_clean_refuses_to_pass_a_replaced_file_group_it_keeps() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, false).await;
    let t = upserts(&mut table, 0..1).await;
    let replaced_by = table.overwrite([row(1)]).await.unwrap();
    let replaced_by = replaced_by.requested_time.unwrap();
    let replaced = files_of(dir.path(), &[&t[0]]);
    let (partition, names) = replaced.iter().next().unwrap();
    let file_id = names[0].split('_').next().unwrap();
    let stray = dir
        .path()
        .join(partition)
        .join(format!("{file_id}_0-1-1_{replaced_by}_backup.parquet"));
    let clustering = clustering_plan(
        dir.path().join(partition).join(&names[0]).to_str().unwrap(),
        partition,
    );
    let pending = dir
        .path()
        .join(".hoodie/timeline/29990101000000000.clustering.requested");

    for (path, bytes, reason) in [
        (&stray, Vec::new(), "_backup.parquet"),
        (&pending, clustering, "pending compaction or clustering"),
    ] {
        std::fs::write(path, bytes).unwrap();
        let error = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap_err();
        assert!(matches!(error, CoreError::InvalidValue(_)), "{error:?}");
        for part in [reason, replaced_by.as_str()] {
            assert!(error.to_string().contains(part), "{error}");
        }
        // The overwrite is among the commits retained, so no clean passes it.
        let planned = plan(dir.path(), TWO_COMMITS).await.unwrap();
        assert_eq!(planned.files_to_delete, BTreeMap::new(), "{reason}");
        std::fs::remove_file(path).unwrap();
    }
    let planned = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    assert_eq!(planned.files_to_delete, replaced);
}

/// A log file of an archived commit that neither a compaction plan nor the
/// history places may belong to a later slice, so its file group stays whole.
#[tokio::test]
async fn test_plan_clean_keeps_a_file_group_with_an_unplaced_log_file() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::MergeOnRead, false).await;
    let t = upserts(&mut table, 0..2).await;
    let compaction = table.compact().await.unwrap().requested_time.unwrap();
    let latest = upserts(&mut table, 2..3).await.remove(0);
    let compacted = files_of(dir.path(), &[&t[0], &t[1]]);
    let archive_before = |end: &str| {
        for entry in std::fs::read_dir(dir.path().join(".hoodie/timeline")).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().to_string();
            let instant: String = name.chars().take_while(char::is_ascii_digit).collect();
            if !instant.is_empty() && instant.as_str() < end {
                std::fs::remove_file(path).unwrap();
            }
        }
    };

    // The plan of the compaction, still active, places the log file.
    archive_before(&compaction);
    let planned = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    assert_eq!(planned.files_to_delete, compacted);

    // With the compaction gone too, and no history, nothing does.
    archive_before(&latest);
    let planned = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    assert_eq!(planned.files_to_delete, BTreeMap::new());
}

#[tokio::test]
async fn test_plan_clean_retains_from_before_a_pending_write() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..4).await;
    // Between the first two commits.
    let pending = std::fs::read_dir(dir.path().join(".hoodie/timeline"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .find_map(|name| {
            let completed = name.strip_prefix(&format!("{}_", t[0]))?;
            Some(completed.strip_suffix(".commit")?.to_string())
        })
        .unwrap();
    assert!(t[0] < pending && pending < t[1]);

    // The plans read no file group of the table.
    let compaction = CompactionPlan {
        operations: Some(Vec::new()),
        extra_metadata: Some(HashMap::new()),
        version: Some(CompactionPlan::LATEST_VERSION),
        ..Default::default()
    }
    .to_avro_bytes()
    .unwrap();
    let clustering = clustering_plan("/t/nyc/f9-0_0-1-1_20200101000000000.parquet", "nyc");
    for (action, bytes, bounds) in [
        ("commit", &Vec::new(), true),
        ("deltacommit", &Vec::new(), true),
        ("compaction", &compaction, true),
        ("logcompaction", &compaction, true),
        ("replacecommit", &Vec::new(), true),
        ("clustering", &clustering, true),
        ("indexing", &Vec::new(), false),
    ] {
        let requested = dir
            .path()
            .join(format!(".hoodie/timeline/{pending}.{action}.requested"));
        std::fs::write(&requested, bytes).unwrap();
        let planned = plan(dir.path(), TWO_COMMITS).await.unwrap();
        let (earliest, deleted) = if bounds {
            (&t[0], BTreeMap::new())
        } else {
            (&t[2], files_of(dir.path(), &[&t[0]]))
        };
        assert_eq!(
            planned.earliest_commit_to_retain.as_ref(),
            Some(earliest),
            "{action}"
        );
        assert_eq!(planned.files_to_delete, deleted, "{action}");
        std::fs::remove_file(requested).unwrap();
    }
}

/// `HoodieRequestedReplaceMetadata` clustering the slice of one base file.
fn clustering_plan(base_file: &str, partition: &str) -> Vec<u8> {
    use apache_avro::types::{Record, Value};
    let schema = apache_avro::Schema::parse_str(
        r#"{"type": "record", "name": "HoodieRequestedReplaceMetadata", "fields": [
            {"name": "operationType", "type": ["null", "string"]},
            {"name": "clusteringPlan", "type": ["null", {"type": "record",
             "name": "HoodieClusteringPlan", "fields": [
              {"name": "inputGroups", "type": ["null", {"type": "array", "items":
               {"type": "record", "name": "HoodieClusteringGroup", "fields": [
                {"name": "slices", "type": ["null", {"type": "array", "items":
                 {"type": "record", "name": "HoodieSliceInfo", "fields": [
                  {"name": "dataFilePath", "type": ["null", "string"]},
                  {"name": "deltaFilePaths",
                   "type": ["null", {"type": "array", "items": "string"}]},
                  {"name": "partitionPath", "type": ["null", "string"]}]}}]}]}}]}]}]}]}"#,
    )
    .unwrap();
    let some = |value| Value::Union(1, Box::new(value));
    let record = |fields: Vec<(&str, Value)>| {
        Value::Record(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
    };
    let slice = record(vec![
        ("dataFilePath", some(Value::String(base_file.into()))),
        ("deltaFilePaths", some(Value::Array(vec![]))),
        ("partitionPath", some(Value::String(partition.into()))),
    ]);
    let group = record(vec![("slices", some(Value::Array(vec![slice])))]);
    let plan = record(vec![("inputGroups", some(Value::Array(vec![group])))]);
    let mut requested = Record::new(&schema).unwrap();
    requested.put("operationType", some(Value::String("cluster".into())));
    requested.put("clusteringPlan", some(plan));
    let mut writer = apache_avro::Writer::new(&schema, Vec::new());
    writer.append(requested).unwrap();
    writer.into_inner().unwrap()
}

async fn clean(dir: &Path, options: &[(&str, &str)]) -> Result<Vec<CleanResult>, CoreError> {
    Table::new_with_options(dir.to_str().unwrap(), options.iter().copied())
        .await
        .unwrap()
        .clean()
        .await
}

const TIMELINE: &str = ".hoodie/timeline";
const METADATA_TIMELINE: &str = ".hoodie/metadata/.hoodie/timeline";

/// Names of the files of `instant` on a timeline, without completion times.
fn instant_files(dir: &Path, timeline: &str, instant: &str) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join(timeline))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .filter(|name| name.starts_with(instant))
        .map(|name| name.split_once('.').unwrap().1.to_string())
        .collect();
    names.sort();
    names
}

/// Delete the file of `instant` on a timeline that ends in `suffix`.
fn remove_instant_file(dir: &Path, timeline: &str, instant: &str, suffix: &str) {
    let found: Vec<_> = std::fs::read_dir(dir.join(timeline))
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with(instant) && name.ends_with(suffix)
        })
        .collect();
    assert_eq!(found.len(), 1, "{instant} {suffix}: {found:?}");
    std::fs::remove_file(&found[0]).unwrap();
}

/// The bytes of `files`, to put them back with [`restore`].
fn read_all(dir: &Path, files: &BTreeMap<String, Vec<String>>) -> Vec<(PathBuf, Vec<u8>)> {
    files
        .iter()
        .flat_map(|(partition, names)| names.iter().map(move |name| (partition, name)))
        .map(|(partition, name)| dir.join(partition).join(name))
        .map(|path| (path.clone(), std::fs::read(path).unwrap()))
        .collect()
}

fn restore(files: &[(PathBuf, Vec<u8>)]) {
    for (path, bytes) in files {
        std::fs::write(path, bytes).unwrap();
    }
}

/// A clean deletes what the plan names and nothing else, completes on both
/// timelines, and leaves a table that reads and writes as before. The next plan
/// finds nothing, so the metadata table no longer lists the files either.
#[tokio::test]
async fn test_clean_deletes_the_planned_files() {
    let cases = [8, 9].into_iter().flat_map(|version| {
        [
            (version, TableTypeValue::CopyOnWrite),
            (version, TableTypeValue::MergeOnRead),
        ]
    });
    for (version, table_type) in cases {
        for metadata_table in [false, true] {
            let is_mor = table_type == TableTypeValue::MergeOnRead;
            let dir = tempdir().unwrap();
            let mut table =
                create_version(version, dir.path(), table_type.clone(), metadata_table).await;
            let mut t = upserts(&mut table, 0..2).await;
            if is_mor {
                table.compact().await.unwrap();
            }
            t.extend(upserts(&mut table, 2..5).await);
            assert_eq!(clean(dir.path(), &[]).await.unwrap(), []);

            let expected = plan(dir.path(), TWO_COMMITS).await.unwrap();
            assert!(!expected.files_to_delete.is_empty());
            let before = all_files(dir.path());
            // This handle would index fewer columns than the files have stats of.
            let mut options = TWO_COMMITS.to_vec();
            options.push(("hoodie.metadata.index.column.stats.column.list", "id"));
            let cleaned = clean(dir.path(), &options).await.unwrap();
            assert_eq!(cleaned.len(), 1);
            let result = &cleaned[0];
            assert_eq!(result.files_deleted, expected.files_to_delete);
            assert_eq!(
                result.earliest_commit_to_retain,
                expected.earliest_commit_to_retain
            );
            let deleted: BTreeSet<String> = read_paths(dir.path(), &expected.files_to_delete);
            let after = all_files(dir.path());
            assert_eq!(
                before.difference(&after).cloned().collect::<BTreeSet<_>>(),
                deleted
            );
            assert_eq!(
                instant_files(dir.path(), TIMELINE, &result.instant_time),
                ["clean", "clean.inflight", "clean.requested"]
            );
            if metadata_table {
                assert_eq!(
                    instant_files(dir.path(), METADATA_TIMELINE, &result.instant_time),
                    [
                        "deltacommit",
                        "deltacommit.inflight",
                        "deltacommit.requested"
                    ]
                );
            }

            if metadata_table {
                // The one record of the partition, and not the list of partitions.
                let written = metadata_table_commit(dir.path(), &result.instant_time);
                assert_eq!(written["files"][0].num_writes, Some(1));
                let kept: BTreeSet<String> = all_files(&dir.path().join(partition(dir.path())))
                    .iter()
                    .filter(|path| path.ends_with(".parquet"))
                    .map(|path| path.rsplit_once('/').unwrap().1.to_string())
                    .collect();
                let mut indexed = files_with_column_stats(dir.path()).await;
                indexed.retain(|name| name.ends_with(".parquet"));
                assert_eq!(indexed, kept);
            }

            assert_eq!(clean(dir.path(), TWO_COMMITS).await.unwrap(), []);
            assert_eq!(values(dir.path(), &t[3]).await, [3]);
            assert_eq!(values(dir.path(), &t[4]).await, [4]);
            // Refused rather than answered from what is left.
            let old = Table::new(dir.path().to_str().unwrap()).await.unwrap();
            let as_of = ReadOptions::new().with_as_of_timestamp(&t[0]);
            assert!(old.read(&as_of).await.is_err());
            let latest = upserts(&mut table, 5..6).await;
            assert_eq!(values(dir.path(), &latest[0]).await, [5]);
        }
    }
}

#[tokio::test]
async fn test_clean_refused_on_table_version_6() {
    let path = SampleTable::V6Nonpartitioned.path_to_cow_fresh();
    let before = all_files(Path::new(&path));
    let planned = plan(Path::new(&path), LATEST_VERSION_ONLY).await;
    assert!(
        matches!(planned, Err(CoreError::Unsupported(_))),
        "{planned:?}"
    );
    let cleaned = clean(Path::new(&path), LATEST_VERSION_ONLY).await;
    assert!(
        matches!(cleaned, Err(CoreError::Unsupported(_))),
        "{cleaned:?}"
    );
    assert_eq!(all_files(Path::new(&path)), before);
}

/// What the metadata table's commit for `instant` wrote, by its partition.
fn metadata_table_commit(dir: &Path, instant: &str) -> HashMap<String, Vec<HoodieWriteStat>> {
    let timeline = std::fs::read_dir(dir.join(METADATA_TIMELINE)).unwrap();
    let completed = timeline
        .map(|e| e.unwrap().path())
        .find(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with(&format!("{instant}_"))
        })
        .unwrap();
    HoodieCommitMetadata::from_avro_bytes(&std::fs::read(completed).unwrap())
        .unwrap()
        .partition_to_write_stats
        .unwrap()
}

/// Names of the files the metadata table holds column stats of.
async fn files_with_column_stats(dir: &Path) -> BTreeSet<String> {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    let records = table
        .read_metadata_table_partition_arrow("column_stats", &[])
        .await
        .unwrap();
    let stats = records.column_by_name("ColumnStatsMetadata").unwrap();
    let stats = stats.as_struct();
    let names = stats.column_by_name("fileName").unwrap().as_string::<i32>();
    let deleted = stats.column_by_name("isDeleted").unwrap().as_boolean();
    (0..records.num_rows())
        .filter(|row| stats.is_valid(*row) && !deleted.value(*row))
        .map(|row| names.value(row).to_string())
        .collect()
}

fn read_paths(dir: &Path, files: &BTreeMap<String, Vec<String>>) -> BTreeSet<String> {
    let paths = files
        .iter()
        .flat_map(|(partition, names)| names.iter().map(move |name| (partition, name)));
    paths
        .map(|(partition, name)| {
            let path = dir.join(partition).join(name);
            path.to_string_lossy().to_string()
        })
        .collect()
}

/// Wherever a clean stopped, the next one finishes it under its own instant and
/// plan, whatever its own options say, and records it once.
#[tokio::test]
async fn test_clean_finishes_a_pending_clean() {
    // What the stop left: the plan alone; some of the files deleted; the files
    // gone and the metadata table half written; that too, but complete.
    let cases = (0..4).flat_map(|stopped_at| [(8, stopped_at), (9, stopped_at)]);
    for (version, stopped_at) in cases {
        let dir = tempdir().unwrap();
        let mut table =
            create_version(version, dir.path(), TableTypeValue::CopyOnWrite, true).await;
        let t = upserts(&mut table, 0..4).await;
        let files = files_of(dir.path(), &[&t[0], &t[1], &t[2]]);
        let saved = read_all(dir.path(), &files);
        let first = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
        assert_eq!(first[0].files_deleted, files);
        let instant = first[0].instant_time.as_str();

        remove_instant_file(dir.path(), TIMELINE, instant, ".clean");
        // Its name has its completion time, so writing it again would rename it.
        let recorded = find(&dir.path().join(METADATA_TIMELINE), instant, ".deltacommit");
        if stopped_at < 3 {
            std::fs::remove_file(&recorded).unwrap();
        }
        if stopped_at < 2 {
            for suffix in [".deltacommit.inflight", ".deltacommit.requested"] {
                remove_instant_file(dir.path(), METADATA_TIMELINE, instant, suffix);
            }
            restore(&saved[stopped_at..]);
        }
        if stopped_at == 0 {
            remove_instant_file(dir.path(), TIMELINE, instant, ".clean.inflight");
        }
        // A write in between goes on, and does not touch the pending clean.
        upserts(&mut table, 4..5).await;
        assert!(!instant_files(dir.path(), TIMELINE, instant).contains(&"clean".to_string()));

        let resumed = clean(dir.path(), &[]).await.unwrap();
        assert_eq!(resumed, first, "stopped at {stopped_at}");
        assert_eq!(recorded.exists(), stopped_at == 3);
        for (path, _) in &saved {
            assert!(!path.exists(), "{path:?}, stopped at {stopped_at}");
        }
        assert_eq!(
            instant_files(dir.path(), TIMELINE, instant),
            ["clean", "clean.inflight", "clean.requested"]
        );
        assert_eq!(
            instant_files(dir.path(), METADATA_TIMELINE, instant),
            [
                "deltacommit",
                "deltacommit.inflight",
                "deltacommit.requested"
            ]
        );
        // Only the slice the write in between replaced is left to clean.
        let next = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
        assert_eq!(next.files_to_delete, files_of(dir.path(), &[&t[3]]));
    }
}

/// A file that cannot be deleted fails the clean and leaves it pending, so the
/// file is neither forgotten nor dropped from the metadata table.
#[cfg(unix)]
#[tokio::test]
async fn test_clean_stays_pending_when_a_file_cannot_be_deleted() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..2).await;
    let files = files_of(dir.path(), &[&t[0]]);
    let partition = dir.path().join(partition(dir.path()));
    let mode = |mode| std::fs::Permissions::from_mode(mode);
    std::fs::set_permissions(&partition, mode(0o555)).unwrap();
    if std::fs::write(partition.join("probe"), b"").is_ok() {
        return; // The mode does not bind root.
    }
    let failed = clean(dir.path(), LATEST_VERSION_ONLY).await;
    std::fs::set_permissions(&partition, mode(0o755)).unwrap();
    assert!(matches!(failed, Err(CoreError::Storage(_))), "{failed:?}");
    assert_eq!(files_of(dir.path(), &[&t[0]]), files);
    let still_listed = plan(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    assert_eq!(still_listed.files_to_delete, files);

    let resumed = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    assert_eq!(resumed[0].files_deleted, files);
    assert!(files_of(dir.path(), &[&t[0]]).is_empty());
}

/// A setting the metadata table cannot be written with is refused before the
/// clean is planned on the timeline or a file is deleted.
#[tokio::test]
async fn test_clean_refuses_a_metadata_codec_before_deleting() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    upserts(&mut table, 0..3).await;
    let before = all_files(dir.path());
    let mut options = LATEST_VERSION_ONLY.to_vec();
    options.push(("hoodie.hfile.compression.algorithm", "SNAPPY"));
    assert!(clean(dir.path(), &options).await.is_err());
    assert_eq!(all_files(dir.path()), before);
}

/// Handles that clean at once complete one clean between them.
#[tokio::test(flavor = "multi_thread")]
async fn test_concurrent_cleans_complete_once() {
    for metadata_table in [false, true] {
        let dir = tempdir().unwrap();
        let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, metadata_table).await;
        let t = upserts(&mut table, 0..4).await;
        let files = files_of(dir.path(), &[&t[0], &t[1], &t[2]]);
        let cleans = (0..4).map(|_| clean(dir.path(), LATEST_VERSION_ONLY));
        for result in futures::future::join_all(cleans).await {
            for clean in result.unwrap() {
                assert_eq!(clean.files_deleted, files);
            }
        }
        let completed = std::fs::read_dir(dir.path().join(TIMELINE))
            .unwrap()
            .filter(|e| {
                let name = e.as_ref().unwrap().file_name();
                name.to_string_lossy().ends_with(".clean")
            })
            .count();
        assert_eq!(completed, 1);
        assert_eq!(values(dir.path(), &t[3]).await, [3]);
    }
}

/// Leave `cleaned` pending, as if it had stopped before the metadata table knew,
/// with `files` not deleted yet.
fn leave_pending(dir: &Path, cleaned: &CleanResult, files: &[(PathBuf, Vec<u8>)]) {
    let instant = &cleaned.instant_time;
    remove_instant_file(dir, TIMELINE, instant, ".clean");
    if dir.join(METADATA_TIMELINE).exists() {
        remove_instant_file(dir, METADATA_TIMELINE, instant, ".deltacommit");
    }
    restore(files);
}

/// A slice may be left with its base file alone, or with its log files alone.
#[tokio::test]
async fn test_clean_finishes_a_partly_deleted_slice() {
    for base_file_left in [true, false] {
        let dir = tempdir().unwrap();
        let mut table = create(dir.path(), TableTypeValue::MergeOnRead, true).await;
        let t = upserts(&mut table, 0..3).await;
        table.compact().await.unwrap();
        upserts(&mut table, 3..4).await;
        let files = files_of(dir.path(), &[&t[0], &t[1], &t[2]]);
        let mut saved = read_all(dir.path(), &files);
        let first = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
        assert_eq!(first[0].files_deleted, files);
        saved.retain(|(path, _)| path.to_string_lossy().ends_with(".parquet") == base_file_left);
        assert_eq!(saved.len(), if base_file_left { 1 } else { 2 });
        leave_pending(dir.path(), &first[0], &saved);
        assert_eq!(clean(dir.path(), &[]).await.unwrap(), first);
        assert!(files_of(dir.path(), &[&t[0], &t[1], &t[2]]).is_empty());
    }
}

/// The latest slice of a replaced file group goes too.
#[tokio::test]
async fn test_clean_finishes_a_replaced_file_group() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..2).await;
    table.overwrite([row(2)]).await.unwrap();
    let files = files_of(dir.path(), &[&t[0], &t[1]]);
    let saved = read_all(dir.path(), &files);
    let first = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    assert_eq!(first[0].files_deleted, files);
    leave_pending(dir.path(), &first[0], &saved);
    assert_eq!(clean(dir.path(), &[]).await.unwrap(), first);
    assert!(files_of(dir.path(), &[&t[0], &t[1]]).is_empty());
}

/// A file of the same name in another partition is another file.
#[tokio::test]
async fn test_clean_finishes_beside_a_file_of_the_same_name() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, false).await;
    let t = upserts(&mut table, 0..2).await;
    let saved = read_all(dir.path(), &files_of(dir.path(), &[&t[0]]));
    let first = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    leave_pending(dir.path(), &first[0], &saved);
    let (path, bytes) = &saved[0];
    let other = dir.path().join("la");
    std::fs::create_dir(&other).unwrap();
    let marker = ".hoodie_partition_metadata";
    std::fs::copy(path.with_file_name(marker), other.join(marker)).unwrap();
    let other = other.join(path.file_name().unwrap());
    std::fs::write(&other, bytes).unwrap();

    assert_eq!(clean(dir.path(), &[]).await.unwrap(), first);
    assert!(!path.exists());
    assert!(other.exists());
}

/// Finishing a clean deletes what its earlier run left in the metadata table by
/// its instant time, so nothing else may be there at that time.
#[tokio::test]
async fn test_clean_refuses_an_instant_time_the_metadata_table_reuses() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..2).await;
    let files = files_of(dir.path(), &[&t[0]]);
    let saved = read_all(dir.path(), &files);
    let first = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    leave_pending(dir.path(), &first[0], &saved);
    let instant = &first[0].instant_time;
    for name in [
        format!("{instant}.compaction.requested"),
        format!("{instant}_99990101000000000.commit"),
    ] {
        let path = dir.path().join(METADATA_TIMELINE).join(name);
        std::fs::write(&path, b"").unwrap();
        let refused = clean(dir.path(), &[]).await;
        assert!(
            matches!(refused, Err(CoreError::Unsupported(_))),
            "{refused:?}"
        );
        assert_eq!(files_of(dir.path(), &[&t[0]]), files);
        std::fs::remove_file(path).unwrap();
    }
    assert_eq!(clean(dir.path(), &[]).await.unwrap(), first);
}

/// A pending clean is not finished once the table needs a file it deletes, and
/// then deletes nothing.
#[tokio::test]
async fn test_clean_refuses_a_pending_clean_of_files_needed_since() {
    // Partition discovery on storage passes over a directory of the second name.
    for city in ["sf", "metadata"] {
        refuses_files_needed_since(city).await;
    }
}

async fn refuses_files_needed_since(city: &str) {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let mut t = Vec::new();
    let mut savepoint = Vec::new();
    for value in 0..3 {
        let written = table.upsert([row_in(city, value)]).await.unwrap();
        t.push(written.requested_time.unwrap());
        if value == 1 {
            let options = SavepointOptions::default();
            table.create_savepoint(options).await.unwrap();
            let stored = find(&dir.path().join(TIMELINE), &t[1], ".savepoint");
            savepoint = std::fs::read(stored).unwrap();
            table.delete_savepoint(&t[1]).await.unwrap();
        }
    }
    let files = files_of(dir.path(), &[&t[0], &t[1]]);
    let files_of_first = files_of(dir.path(), &[&t[0]]);
    let saved = read_all(dir.path(), &files);
    let first = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    leave_pending(dir.path(), &first[0], &saved);
    let timeline = dir.path().join(TIMELINE);
    let refused = async |expected: &str| {
        let error = clean(dir.path(), &[]).await.unwrap_err();
        assert!(matches!(error, CoreError::InvalidValue(_)), "{error:?}");
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(files_of(dir.path(), &[&t[0], &t[1]]), files);
    };

    // Java's savepoint does not look at pending cleans.
    let savepoint_file = timeline.join(format!("{}_99990101000000000.savepoint", t[1]));
    std::fs::write(&savepoint_file, savepoint).unwrap();
    refused("a savepoint made since").await;
    std::fs::remove_file(&savepoint_file).unwrap();

    // Not every file of such a table is listed, so none is known to be unneeded.
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let kept = std::fs::read_to_string(&properties).unwrap();
    set_multiple_base_file_formats(dir.path());
    let error = clean(dir.path(), &[]).await.unwrap_err();
    assert!(matches!(error, CoreError::Unsupported(_)), "{error:?}");
    assert_eq!(files_of(dir.path(), &[&t[0], &t[1]]), files);
    std::fs::write(&properties, kept).unwrap();

    let rollback = HoodieRollbackPlan {
        instant_to_rollback: Some(HoodieInstantInfo {
            commit_time: t[2].clone(),
            action: "commit".to_string(),
        }),
        rollback_requests: Some(vec![]),
        version: Some(1),
    };
    let requested = timeline.join("99990101000000000.rollback.requested");
    std::fs::write(&requested, rollback.to_avro_bytes().unwrap()).unwrap();
    refused("has not completed").await;

    // The rollback completes: the last commit and its file are gone, and the
    // file before it is the latest again.
    for (partition, names) in files_of(dir.path(), &[&t[2]]) {
        for name in names {
            std::fs::remove_file(dir.path().join(&partition).join(name)).unwrap();
        }
    }
    for entry in std::fs::read_dir(&timeline).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().to_string();
        if name.starts_with(&t[2]) {
            std::fs::remove_file(path).unwrap();
        }
    }
    let completed = timeline.join("99990101000000000_99990101000000001.rollback");
    std::fs::write(&completed, b"").unwrap();
    refused("is in the latest file slice").await;
    // The rollback is archived.
    std::fs::remove_file(completed).unwrap();
    std::fs::remove_file(requested).unwrap();
    refused("is in the latest file slice").await;
    // A stray file named for a later commit is listed as the latest one.
    let (partition, names) = files.iter().next().unwrap();
    let file_id = names[0].split('_').next().unwrap();
    let later = t[1].parse::<u64>().unwrap() + 1;
    let commit = |time: &str| format!("{time}_99990101000000002.commit");
    std::fs::copy(
        find(&timeline, &t[1], ".commit"),
        timeline.join(commit(&later.to_string())),
    )
    .unwrap();
    let stray = dir
        .path()
        .join(partition)
        .join(format!("{file_id}_0-1-1_{later}_backup.parquet"));
    std::fs::write(&stray, b"").unwrap();
    refused("is in the latest file slice").await;
    std::fs::remove_file(stray).unwrap();
    std::fs::remove_file(timeline.join(commit(&later.to_string()))).unwrap();

    // The way out the error names: a new clean then keeps the latest file.
    for state in ["inflight", "requested"] {
        let name = format!("{}.clean.{state}", first[0].instant_time);
        std::fs::remove_file(timeline.join(name)).unwrap();
    }
    let cleaned = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    assert_eq!(cleaned[0].files_deleted, files_of_first);
    assert_eq!(
        files_of(dir.path(), &[&t[0], &t[1]]),
        files_of(dir.path(), &[&t[1]])
    );
}

/// A pending clean is not finished while a pending clustering reads a file it
/// deletes.
#[tokio::test]
async fn test_clean_refuses_a_pending_clean_of_files_a_clustering_reads() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let t = upserts(&mut table, 0..2).await;
    let files = files_of(dir.path(), &[&t[0]]);
    let saved = read_all(dir.path(), &files);
    let first = clean(dir.path(), LATEST_VERSION_ONLY).await.unwrap();
    leave_pending(dir.path(), &first[0], &saved);
    let (partition, names) = files.iter().next().unwrap();
    let read = dir.path().join(partition).join(&names[0]);
    let clustering = dir
        .path()
        .join(TIMELINE)
        .join("29990101000000000.clustering.requested");
    std::fs::write(
        &clustering,
        clustering_plan(read.to_str().unwrap(), partition),
    )
    .unwrap();
    let error = clean(dir.path(), &[]).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("pending compaction or clustering"),
        "{error}"
    );
    assert_eq!(files_of(dir.path(), &[&t[0]]), files);
    std::fs::remove_file(clustering).unwrap();
    assert_eq!(clean(dir.path(), &[]).await.unwrap(), first);
}

/// A clean that stopped halfway has deleted some files, so a read as of a commit
/// it does not retain is refused rather than answered without their rows. One
/// that is only requested has deleted nothing.
#[tokio::test]
async fn test_time_travel_is_bounded_by_an_inflight_clean() {
    for metadata_table in [false, true] {
        let dir = tempdir().unwrap();
        let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, metadata_table).await;
        let t = upserts(&mut table, 0..4).await;
        let deleted = files_of(dir.path(), &[&t[0], &t[1]]);
        let saved = read_all(dir.path(), &deleted);
        let first = clean(dir.path(), &[("hoodie.clean.commits.retained", "1")])
            .await
            .unwrap();
        assert_eq!(first[0].files_deleted, deleted);
        leave_pending(dir.path(), &first[0], &[]);

        let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let as_of = |instant: &str| ReadOptions::new().with_as_of_timestamp(instant);
        let error = table.read(&as_of(&t[1])).await.unwrap_err();
        assert!(error.to_string().contains(&t[3]), "{error}");
        assert_eq!(values(dir.path(), &t[3]).await, [3]);

        restore(&saved);
        let inflight = format!("{}.clean.inflight", first[0].instant_time);
        std::fs::remove_file(dir.path().join(TIMELINE).join(inflight)).unwrap();
        assert_eq!(values(dir.path(), &t[1]).await, [1]);
    }
}

/// The file of `instant` in a timeline directory that ends in `suffix`.
fn find(timeline: &Path, instant: &str, suffix: &str) -> PathBuf {
    let paths = std::fs::read_dir(timeline).unwrap();
    paths
        .map(|e| e.unwrap().path())
        .find(|path| {
            let name = path.file_name().unwrap().to_string_lossy();
            name.starts_with(instant) && name.ends_with(suffix)
        })
        .unwrap()
}
