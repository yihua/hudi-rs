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
//! Planning a clean: which files each policy lets go, and what keeps them.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::error::CoreError;
use hudi_core::metadata::compaction::{CompactionOperation, CompactionPlan};
use hudi_core::metadata::rollback::{HoodieInstantInfo, HoodieRollbackPlan};
use hudi_core::table::{CleanPlan, ReadOptions, SavepointOptions, Table};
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
    Table::create(dir.to_str().unwrap())
        .with_table_name("trips")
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
/// path, so no clean is planned for its own files, or around such a plan.
#[tokio::test]
async fn test_plan_clean_refuses_a_partition_storage_respells() {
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

/// The files of the other base file formats are not listed.
#[tokio::test]
async fn test_plan_clean_refused_with_multiple_base_file_formats() {
    let dir = tempdir().unwrap();
    let mut table = create(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    upserts(&mut table, 0..2).await;
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let key = "hoodie.table.multiple.base.file.formats.enable";
    let kept: String = std::fs::read_to_string(&properties)
        .unwrap()
        .lines()
        .filter(|line| !line.starts_with(key))
        .map(|line| format!("{line}\n"))
        .collect();
    std::fs::write(&properties, format!("{kept}{key}=true\n")).unwrap();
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
