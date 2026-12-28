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

//! A completed clean instant, and the plan of a clean.

use crate::Result;
use crate::error::CoreError;
use crate::metadata::decode_first_record;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

const CLEAN_VERSION: i32 = 2;

const SAVEPOINTED_TIMESTAMPS: &str = "savepointed_timestamps";

/// The fields of `HoodieCleanMetadata` this crate reads.
///
/// `earliestCommitToRetain` is a top-level field in both clean metadata
/// versions; the versions differ only in how `partitionMetadata` names files,
/// which time travel does not consult.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CleanMetadata {
    /// Empty under `KEEP_LATEST_FILE_VERSIONS`, which retains by version count
    /// instead; read it through [`Self::earliest_commit_to_retain`].
    earliest_commit_to_retain: String,
}

impl CleanMetadata {
    /// Decode the bytes of a completed `.clean` instant, an Avro object
    /// container on both timeline layouts.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "clean metadata")
    }

    /// The earliest commit whose file slices the clean kept, if it recorded one.
    pub fn earliest_commit_to_retain(&self) -> Option<&str> {
        Some(self.earliest_commit_to_retain.as_str()).filter(|s| !s.is_empty())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CleanerPlan {
    #[serde(default)]
    files_to_be_deleted_per_partition: Option<HashMap<String, Vec<String>>>,
    #[serde(default)]
    file_paths_to_be_deleted_per_partition: Option<HashMap<String, Vec<CleanFileInfo>>>,
    #[serde(default)]
    partitions_to_be_deleted: Option<Vec<String>>,
    #[serde(default)]
    earliest_instant_to_retain: Option<ActionInstant>,
    #[serde(default)]
    last_completed_commit_timestamp: String,
    #[serde(default)]
    policy: String,
    #[serde(default)]
    version: Option<i32>,
    #[serde(default)]
    extra_metadata: Option<HashMap<String, String>>,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
struct ActionInstant {
    timestamp: String,
    action: String,
    state: String,
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct CleanFileInfo {
    file_path: Option<String>,
    #[serde(default)]
    is_bootstrap_base_file: Option<bool>,
}

impl CleanerPlan {
    pub fn new(
        base_uri: &str,
        policy: &str,
        files: &BTreeMap<String, Vec<String>>,
        earliest_to_retain: Option<(&str, &str)>,
        last_completed_commit: &str,
        savepoints: &[&str],
    ) -> Self {
        let base_uri = base_uri.trim_end_matches('/');
        let info = |partition: &str, name: &String| CleanFileInfo {
            file_path: Some(if partition.is_empty() {
                format!("{base_uri}/{name}")
            } else {
                format!("{base_uri}/{partition}/{name}")
            }),
            is_bootstrap_base_file: Some(false),
        };
        let files = files.iter().map(|(partition, names)| {
            let names = names.iter().map(|name| info(partition, name)).collect();
            (partition.clone(), names)
        });
        let mut extra_metadata = HashMap::new();
        if !savepoints.is_empty() {
            extra_metadata.insert(SAVEPOINTED_TIMESTAMPS.to_string(), savepoints.join(","));
        }
        Self {
            files_to_be_deleted_per_partition: Some(HashMap::new()),
            file_paths_to_be_deleted_per_partition: Some(files.collect()),
            partitions_to_be_deleted: Some(Vec::new()),
            earliest_instant_to_retain: earliest_to_retain.map(|(timestamp, action)| {
                ActionInstant {
                    timestamp: timestamp.to_string(),
                    action: action.to_string(),
                    state: "COMPLETED".to_string(),
                }
            }),
            last_completed_commit_timestamp: last_completed_commit.to_string(),
            policy: policy.to_string(),
            version: Some(CLEAN_VERSION),
            extra_metadata: Some(extra_metadata),
        }
    }

    pub fn to_avro_bytes(&self) -> Result<Vec<u8>> {
        use crate::schema::avsc::{encode_with_schema, hoodie_cleaner_plan_schema};
        encode_with_schema(self, hoodie_cleaner_plan_schema()?)
    }

    pub fn completed_avro_bytes(&self, start_time: &str, millis: i64) -> Result<Vec<u8>> {
        use crate::schema::avsc::{encode_with_schema, hoodie_clean_metadata_schema};
        let mut partitions: BTreeMap<String, CleanedPartition> = BTreeMap::new();
        for (partition, name) in self.deleted_files() {
            let cleaned = partitions
                .entry(partition.clone())
                .or_insert_with(|| CleanedPartition {
                    partition_path: partition,
                    policy: self.policy.clone(),
                    ..Default::default()
                });
            cleaned.delete_path_patterns.push(name.clone());
            cleaned.success_delete_files.push(name);
        }
        let deleted: usize = partitions
            .values()
            .map(|partition| partition.success_delete_files.len())
            .sum();
        let metadata = CompletedClean {
            start_clean_time: start_time.to_string(),
            time_taken_in_millis: millis,
            total_files_deleted: i32::try_from(deleted).unwrap_or(i32::MAX),
            earliest_commit_to_retain: self.earliest_retained().unwrap_or_default().to_string(),
            last_completed_commit_timestamp: self.last_completed_commit_timestamp.clone(),
            partition_metadata: partitions,
            version: CLEAN_VERSION,
            bootstrap_partition_metadata: BTreeMap::new(),
            extra_metadata: self.extra_metadata.clone().unwrap_or_default(),
        };
        encode_with_schema(&metadata, hoodie_clean_metadata_schema()?)
    }

    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        decode_first_record(bytes, "cleaner plan")
    }

    pub fn deleted_files(&self) -> Vec<(String, String)> {
        let version_1 = self
            .files_to_be_deleted_per_partition
            .iter()
            .flatten()
            .flat_map(|(partition, paths)| {
                paths
                    .iter()
                    .map(|path| (partition.clone(), file_name(path)))
            });
        let version_2 = self
            .file_paths_to_be_deleted_per_partition
            .iter()
            .flatten()
            .flat_map(|(partition, files)| {
                files
                    .iter()
                    .filter(|file| file.is_bootstrap_base_file != Some(true))
                    .filter_map(|file| file.file_path.as_deref())
                    .map(|path| (partition.clone(), file_name(path)))
            });
        version_1.chain(version_2).collect()
    }

    pub fn files_to_delete(&self) -> Result<Vec<(&str, String, &str)>> {
        let refused = |what: &str| Err(CoreError::Unsupported(format!("the plan {what}")));
        let version_1 = self.files_to_be_deleted_per_partition.iter().flatten();
        if self.version != Some(CLEAN_VERSION)
            || version_1.into_iter().any(|(_, files)| !files.is_empty())
        {
            return refused("is not of version 2");
        }
        if !self.deleted_partitions().is_empty() {
            return refused("deletes partition directories");
        }
        let mut files = Vec::new();
        let paths = self.file_paths_to_be_deleted_per_partition.iter().flatten();
        for (partition, infos) in paths {
            for info in infos {
                match info.file_path.as_deref() {
                    _ if info.is_bootstrap_base_file == Some(true) => {
                        return refused("deletes bootstrap source files");
                    }
                    None => return refused("leaves out the path of a file"),
                    Some(path) => files.push((partition.as_str(), file_name(path), path)),
                }
            }
        }
        files.sort_unstable();
        Ok(files)
    }

    pub fn earliest_retained(&self) -> Option<&str> {
        self.earliest_instant_to_retain
            .as_ref()
            .map(|instant| instant.timestamp.as_str())
            .filter(|instant| !instant.is_empty())
    }

    pub fn retains_by_commits(&self) -> bool {
        self.policy == "KEEP_LATEST_COMMITS"
    }

    pub fn deleted_partitions(&self) -> Vec<String> {
        self.partitions_to_be_deleted
            .iter()
            .flatten()
            .filter(|partition| !partition.is_empty())
            .cloned()
            .collect()
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CompletedClean {
    start_clean_time: String,
    time_taken_in_millis: i64,
    total_files_deleted: i32,
    earliest_commit_to_retain: String,
    last_completed_commit_timestamp: String,
    partition_metadata: BTreeMap<String, CleanedPartition>,
    version: i32,
    bootstrap_partition_metadata: BTreeMap<String, CleanedPartition>,
    extra_metadata: HashMap<String, String>,
}

#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct CleanedPartition {
    partition_path: String,
    policy: String,
    delete_path_patterns: Vec<String>,
    success_delete_files: Vec<String>,
    failed_delete_files: Vec<String>,
    is_partition_deleted: bool,
}

fn file_name(path: &str) -> String {
    path.rsplit('/').next().unwrap_or(path).to_string()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use apache_avro::types::Record;
    use apache_avro::{Schema, Writer};

    /// Encode one clean record under a schema holding only the fields every
    /// clean metadata version shares.
    pub(crate) fn encode(earliest_commit_to_retain: &str) -> Vec<u8> {
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "HoodieCleanMetadata", "fields": [
                {"name": "startCleanTime", "type": "string"},
                {"name": "timeTakenInMillis", "type": "long"},
                {"name": "totalFilesDeleted", "type": "int"},
                {"name": "earliestCommitToRetain", "type": "string"},
                {"name": "partitionMetadata", "type": {"type": "map", "values": "string"}},
                {"name": "version", "type": ["int", "null"], "default": 1}
            ]}"#,
        )
        .unwrap();
        let mut record = Record::new(&schema).unwrap();
        record.put("startCleanTime", "20240101000000003");
        record.put("timeTakenInMillis", 1i64);
        record.put("totalFilesDeleted", 1i32);
        record.put("earliestCommitToRetain", earliest_commit_to_retain);
        record.put(
            "partitionMetadata",
            apache_avro::types::Value::Map(Default::default()),
        );
        record.put(
            "version",
            apache_avro::types::Value::Union(0, Box::new(apache_avro::types::Value::Int(1))),
        );
        let mut writer = Writer::new(&schema, Vec::new());
        writer.append(record).unwrap();
        writer.into_inner().unwrap()
    }

    #[test]
    fn test_from_avro_bytes_reads_earliest_commit_to_retain() {
        let metadata = CleanMetadata::from_avro_bytes(&encode("20240101000000002")).unwrap();
        assert_eq!(
            metadata.earliest_commit_to_retain(),
            Some("20240101000000002")
        );
    }

    #[test]
    fn test_from_avro_bytes_empty_earliest_commit_to_retain_is_none() {
        let metadata = CleanMetadata::from_avro_bytes(&encode("")).unwrap();
        assert_eq!(metadata.earliest_commit_to_retain(), None);
    }

    #[test]
    fn test_from_avro_bytes_rejects_non_avro_bytes() {
        let result = CleanMetadata::from_avro_bytes(b"{}");
        assert!(
            matches!(result, Err(CoreError::CommitMetadata(_))),
            "{result:?}"
        );
    }

    fn record(bytes: &[u8]) -> (Schema, apache_avro::types::Value) {
        let mut reader = apache_avro::Reader::new(bytes).unwrap();
        let schema = reader.writer_schema().clone();
        (schema, reader.next().unwrap().unwrap())
    }

    const JAVA_PLAN: &[u8] = include_bytes!("../../tests/data/clean/java_1_2_1.clean.requested");
    const JAVA_CLEAN: &[u8] = include_bytes!("../../tests/data/clean/java_1_2_1.clean");

    #[test]
    fn test_plan_and_metadata_match_a_java_clean() {
        let java = CleanerPlan::from_avro_bytes(JAVA_PLAN).unwrap();
        let mut files: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (partition, name) in java.deleted_files() {
            files.entry(partition).or_default().push(name);
        }
        assert_eq!(files[""].len(), 4);
        let commit = "20261225070936949";
        let plan = CleanerPlan::new(
            "file:/tmp/hudi_resize_rollback/",
            "KEEP_LATEST_COMMITS",
            &files,
            Some((commit, "deltacommit")),
            commit,
            &[],
        );
        assert_eq!(record(&plan.to_avro_bytes().unwrap()), record(JAVA_PLAN));
        let clean = plan.completed_avro_bytes("20261225070938027", 163).unwrap();
        assert_eq!(record(&clean), record(JAVA_CLEAN));
        assert_eq!(
            CleanMetadata::from_avro_bytes(&clean)
                .unwrap()
                .earliest_commit_to_retain(),
            Some(commit)
        );
    }

    #[test]
    fn test_plan_of_a_partitioned_table_with_savepoints() {
        let files = BTreeMap::from([
            ("city=la".to_string(), vec!["b".to_string()]),
            (
                "city=sf".to_string(),
                vec!["a".to_string(), "c".to_string()],
            ),
        ]);
        let policy = "KEEP_LATEST_FILE_VERSIONS";
        let plan = CleanerPlan::new("s3://b/t", policy, &files, None, "3", &["1", "2"]);
        let read = CleanerPlan::from_avro_bytes(&plan.to_avro_bytes().unwrap()).unwrap();
        assert_eq!(read, plan);
        let paths = plan
            .file_paths_to_be_deleted_per_partition
            .as_ref()
            .unwrap();
        let path = paths["city=la"][0].file_path.as_deref();
        assert_eq!(path, Some("s3://b/t/city=la/b"));
        assert_eq!(plan.earliest_retained(), None);
        assert_eq!(
            plan.extra_metadata,
            Some([("savepointed_timestamps".to_string(), "1,2".to_string())].into())
        );
        let clean = plan.completed_avro_bytes("4", 1).unwrap();
        let retained = CleanMetadata::from_avro_bytes(&clean).unwrap();
        assert_eq!(retained.earliest_commit_to_retain(), None);
    }

    /// Only the time of the instant to retain is a boundary, so a plan that gives
    /// it an unknown action or state is finished with the same one.
    #[test]
    fn test_the_action_and_state_of_the_instant_to_retain_do_not_matter() {
        let files = BTreeMap::from([("p".to_string(), vec!["f".to_string()])]);
        for (timestamp, expected) in [("2", Some("2")), ("", None)] {
            let plan = CleanerPlan {
                earliest_instant_to_retain: Some(ActionInstant {
                    timestamp: timestamp.to_string(),
                    action: "someaction".to_string(),
                    state: "SOMESTATE".to_string(),
                }),
                ..CleanerPlan::new("file:/t", "KEEP_LATEST_COMMITS", &files, None, "3", &[])
            };
            let read = CleanerPlan::from_avro_bytes(&plan.to_avro_bytes().unwrap()).unwrap();
            assert_eq!(read, plan);
            assert_eq!(read.earliest_retained(), expected);
            let clean = read.completed_avro_bytes("4", 1).unwrap();
            let clean = CleanMetadata::from_avro_bytes(&clean).unwrap();
            assert_eq!(clean.earliest_commit_to_retain(), expected);
        }
    }

    #[test]
    fn test_files_to_delete_refuses_plans_that_are_not_implemented() {
        let files = BTreeMap::from([("p".to_string(), vec!["f".to_string()])]);
        let plan = CleanerPlan::new("file:/t", "", &files, None, "", &[]);
        assert_eq!(
            plan.files_to_delete().unwrap(),
            [("p", "f".to_string(), "file:/t/p/f")]
        );
        let by_partition = |file: CleanFileInfo| Some(HashMap::from([("p".into(), vec![file])]));
        let version_1 = Some(HashMap::from([("p".into(), vec!["/t/p/f".into()])]));
        for (refused, expected) in [
            (
                CleanerPlan {
                    files_to_be_deleted_per_partition: version_1,
                    ..plan.clone()
                },
                "version 2",
            ),
            (
                CleanerPlan {
                    version: Some(1),
                    ..plan.clone()
                },
                "version 2",
            ),
            (
                CleanerPlan {
                    version: Some(3),
                    ..plan.clone()
                },
                "version 2",
            ),
            (
                CleanerPlan {
                    partitions_to_be_deleted: Some(vec!["p".into()]),
                    ..plan.clone()
                },
                "partition directories",
            ),
            (
                CleanerPlan {
                    file_paths_to_be_deleted_per_partition: by_partition(CleanFileInfo {
                        file_path: Some("s3://source/f".into()),
                        is_bootstrap_base_file: Some(true),
                    }),
                    ..plan.clone()
                },
                "bootstrap",
            ),
            (
                CleanerPlan {
                    file_paths_to_be_deleted_per_partition: by_partition(CleanFileInfo {
                        file_path: None,
                        is_bootstrap_base_file: None,
                    }),
                    ..plan.clone()
                },
                "path of a file",
            ),
        ] {
            let error = refused.files_to_delete().unwrap_err().to_string();
            assert!(error.contains(expected), "{error}");
        }
    }

    #[test]
    fn test_cleaner_plan_reads_both_file_fields() {
        use apache_avro::types::Value;
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "HoodieCleanerPlan", "fields": [
                {"name": "filesToBeDeletedPerPartition", "type": ["null", {"type": "map",
                    "values": {"type": "array", "items": "string"}}], "default": null},
                {"name": "filePathsToBeDeletedPerPartition", "type": ["null", {"type": "map",
                    "values": {"type": "array", "items": {
                        "type": "record", "name": "HoodieCleanFileInfo", "fields": [
                            {"name": "filePath", "type": ["null", "string"], "default": null},
                            {"name": "isBootstrapBaseFile", "type": ["null", "boolean"],
                             "default": null}]}}}], "default": null}]}"#,
        )
        .unwrap();
        let some = |value| Value::Union(1, Box::new(value));
        let none = || Value::Union(0, Box::new(Value::Null));
        let info = |path: &str, bootstrap| {
            Value::Record(vec![
                ("filePath".into(), some(Value::String(path.into()))),
                ("isBootstrapBaseFile".into(), bootstrap),
            ])
        };
        let map = |files| some(Value::Map([("city=sf".to_string(), files)].into()));
        let version_1 = map(Value::Array(vec![Value::String("/t/city=sf/a".into())]));
        let version_2 = map(Value::Array(vec![
            info("s3://b/t/city=sf/b", none()),
            info("s3://b/t/city=sf/c", some(Value::Boolean(false))),
            info("s3://source/d", some(Value::Boolean(true))),
        ]));
        for (version_1, version_2, expected) in [
            (version_1, none(), vec!["a"]),
            (none(), version_2, vec!["b", "c"]),
            (none(), none(), vec![]),
        ] {
            let mut record = Record::new(&schema).unwrap();
            record.put("filesToBeDeletedPerPartition", version_1);
            record.put("filePathsToBeDeletedPerPartition", version_2);
            let mut writer = Writer::new(&schema, Vec::new());
            writer.append(record).unwrap();
            let plan = CleanerPlan::from_avro_bytes(&writer.into_inner().unwrap()).unwrap();
            let expected: Vec<(String, String)> = expected
                .into_iter()
                .map(|name| ("city=sf".to_string(), name.to_string()))
                .collect();
            assert_eq!(plan.deleted_files(), expected);
        }
    }

    #[test]
    fn test_cleaner_plan_reads_deleted_partitions() {
        use apache_avro::types::Value;
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "HoodieCleanerPlan", "fields": [
                {"name": "partitionsToBeDeleted", "type": ["null", {"type": "array",
                    "items": "string"}], "default": null}]}"#,
        )
        .unwrap();
        for (partitions, expected) in [(Some(vec!["city=sf", ""]), vec!["city=sf"]), (None, vec![])]
        {
            let mut record = Record::new(&schema).unwrap();
            let value = match partitions {
                Some(partitions) => {
                    let partitions = partitions.into_iter().map(Value::from).collect();
                    Value::Union(1, Box::new(Value::Array(partitions)))
                }
                None => Value::Union(0, Box::new(Value::Null)),
            };
            record.put("partitionsToBeDeleted", value);
            let mut writer = Writer::new(&schema, Vec::new());
            writer.append(record).unwrap();
            let plan = CleanerPlan::from_avro_bytes(&writer.into_inner().unwrap()).unwrap();
            assert_eq!(plan.deleted_partitions(), expected);
        }
    }
}
