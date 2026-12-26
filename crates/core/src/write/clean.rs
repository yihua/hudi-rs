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
//! Planning and running a clean: `docs/writer-design.md`, section 4.8.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Bound;
use std::str::FromStr;
use std::sync::Arc;

use futures::TryStreamExt;
use serde_json::Value;

use crate::Result;
use crate::config::HudiConfigs;
use crate::error::{CoreError, WriteConflictReason};
use crate::file_group::FileGroup;
use crate::file_group::builder::replaced_file_groups_from_replace_commit;
use crate::file_group::file_slice::FileSlice;
use crate::metadata::clean::CleanerPlan;
use crate::metadata::compaction::CompactionPlan;
use crate::metadata::replace_commit::HoodieRequestedReplaceMetadata;
use crate::storage::error::StorageError;
use crate::storage::file_metadata::FileMetadata;
use crate::table::Table;
use crate::table::fs_view::PartitionListing;
use crate::timeline::instant::{Action, Instant, State};
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};
use crate::write::append::{generate_instant_time, timeline_dir};
use crate::write::lock;
use crate::write::metadata::{
    CleanedFilesRecord, ensure_supported_metadata_layout, epoch_millis_to_instant_in,
    timeline_timezone,
};
use crate::write::rollback::{action_from_fencing_name, relative_to_base};
use crate::write::savepoint::{
    MAX_PLAN_ATTEMPTS, cleaner_plan, commits_being_undone, ensure_every_file_is_listed,
    file_group_and_instant, load_savepoint, refresh, slice_file_names,
};

const DELETE_CONCURRENCY: usize = 32;

const UNSUPPORTED_OPTIONS: [(&str, &str, &str); 4] = [
    (
        "hoodie.clean.max.commits.to.clean",
        "",
        "9223372036854775807",
    ),
    (
        "hoodie.clean.partition.filter.regex",
        "hoodie.cleaner.partition.filter.regex",
        "",
    ),
    (
        "hoodie.clean.partition.filter.selected",
        "hoodie.cleaner.partition.filter.selected",
        "",
    ),
    (
        "hoodie.clean.delete.bootstrap.base.file",
        "hoodie.cleaner.delete.bootstrap.base.file",
        "false",
    ),
];

/// How much history a clean keeps (Java `HoodieCleaningPolicy`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CleanPolicy {
    /// `KEEP_LATEST_COMMITS`: what a read as of any of the last N commits needs.
    Commits(usize),
    /// `KEEP_LATEST_BY_HOURS`: what a read as of any commit of the last N hours
    /// needs.
    Hours(usize),
    /// `KEEP_LATEST_FILE_VERSIONS`: the last N slices of every file group.
    FileVersions(usize),
}

impl CleanPolicy {
    pub(crate) fn from_configs(hudi_configs: &HudiConfigs) -> Result<Self> {
        let options = hudi_configs.as_options();
        let get = |key: &str, alternative: &str| {
            options
                .get(key)
                .or_else(|| options.get(alternative))
                .map(String::as_str)
        };
        let retained = |name: &str, default: usize| -> Result<usize> {
            let key = format!("hoodie.clean.{name}.retained");
            let Some(value) = get(&key, &format!("hoodie.cleaner.{name}.retained")) else {
                return Ok(default);
            };
            usize::from_str(value.trim())
                .ok()
                .filter(|retained| *retained > 0)
                .ok_or_else(|| {
                    CoreError::InvalidValue(format!("{key}={value} must be a whole number above 0"))
                })
        };
        for (key, alternative, default) in UNSUPPORTED_OPTIONS {
            if let Some(value) = get(key, alternative)
                && !value.eq_ignore_ascii_case(default)
            {
                return Err(CoreError::Unsupported(format!(
                    "Cannot clean with {key}={value}: the option is not yet implemented"
                )));
            }
        }
        let is_set = |name: &str| {
            get(
                &format!("hoodie.clean.{name}.retained"),
                &format!("hoodie.cleaner.{name}.retained"),
            )
            .is_some()
        };
        let inferred = match (is_set("commits"), is_set("hours"), is_set("fileversions")) {
            (false, true, false) => "KEEP_LATEST_BY_HOURS",
            (false, false, true) => "KEEP_LATEST_FILE_VERSIONS",
            _ => "KEEP_LATEST_COMMITS",
        };
        match get("hoodie.clean.policy", "hoodie.cleaner.policy").unwrap_or(inferred) {
            "KEEP_LATEST_COMMITS" => Ok(Self::Commits(retained("commits", 10)?)),
            "KEEP_LATEST_BY_HOURS" => Ok(Self::Hours(retained("hours", 24)?)),
            "KEEP_LATEST_FILE_VERSIONS" => Ok(Self::FileVersions(retained("fileversions", 3)?)),
            other => Err(CoreError::InvalidValue(format!(
                "hoodie.clean.policy={other} is not a clean policy"
            ))),
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Commits(_) => "KEEP_LATEST_COMMITS",
            Self::Hours(_) => "KEEP_LATEST_BY_HOURS",
            Self::FileVersions(_) => "KEEP_LATEST_FILE_VERSIONS",
        }
    }

    pub(crate) fn earliest_commit_to_retain<'a>(
        &self,
        completed: &'a [Instant],
        pending_writes: &HashSet<String>,
        hours_cutoff: &str,
    ) -> Option<&'a Instant> {
        match self {
            Self::Commits(retained) => {
                let nth = completed.get(completed.len().checked_sub(*retained)?)?;
                if completed.len() == *retained {
                    return None;
                }
                match pending_writes.iter().min() {
                    Some(pending) if *pending < nth.requested_time => completed
                        .iter()
                        .rev()
                        .find(|commit| commit.requested_time < *pending),
                    _ => Some(nth),
                }
            }
            Self::Hours(_) => completed
                .iter()
                .find(|commit| commit.requested_time.as_str() >= hours_cutoff),
            Self::FileVersions(_) => None,
        }
    }
}

/// What a clean would delete, by partition path.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CleanPlan {
    /// Requested time of the earliest commit this plan retains the files of. An
    /// earlier clean may have deleted some of them. `None` under
    /// `KEEP_LATEST_FILE_VERSIONS`, or when nothing can be cleaned: too few commits
    /// completed, none within the hours retained, or a pending write is older than
    /// all of them.
    pub earliest_commit_to_retain: Option<String>,
    /// Names of the files to delete, sorted.
    pub files_to_delete: BTreeMap<String, Vec<String>>,
    /// Names of the files that would be deleted but for a savepoint, sorted.
    pub files_kept_by_savepoints: BTreeMap<String, Vec<String>>,
}

/// Partition path and file id.
pub(crate) type FileGroupKey = (String, String);

/// What a clean keeps whatever its policy says.
#[derive(Debug, Default)]
pub(crate) struct Protected {
    /// Names of the files completed savepoints list.
    pub savepointed: HashSet<String>,
    /// For a file group a pending compaction, log compaction or clustering plan
    /// reads, the instant of the slice it reads. That slice and later ones stay.
    pub planned_from: HashMap<FileGroupKey, String>,
    /// File groups whose slices are not known for sure, kept whole. A log file
    /// may belong to a later slice than the one it is listed in, and a stray file
    /// may be taken for the latest slice.
    pub undecided: HashSet<FileGroupKey>,
}

/// The slices of one file group a clean deletes, and those it would delete but
/// for a savepoint.
#[derive(Debug, Default)]
pub(crate) struct SlicesToClean<'a> {
    pub delete: Vec<&'a FileSlice>,
    pub kept_by_savepoint: Vec<&'a FileSlice>,
}

fn is_cleaned_whole(
    policy: CleanPolicy,
    earliest_to_retain: Option<&str>,
    replaced_by: Option<&str>,
) -> bool {
    replaced_by.is_some_and(|replaced_by| {
        matches!(policy, CleanPolicy::FileVersions(_))
            || earliest_to_retain.is_some_and(|earliest| replaced_by < earliest)
    })
}

pub(crate) fn slices_to_clean<'a>(
    policy: CleanPolicy,
    earliest_to_retain: Option<&str>,
    file_group: &'a FileGroup,
    replaced_by: Option<&str>,
    protected: &Protected,
) -> SlicesToClean<'a> {
    let key = (
        file_group.partition_path.clone(),
        file_group.file_id.clone(),
    );
    if protected.undecided.contains(&key) {
        return SlicesToClean::default();
    }
    let planned_from = protected.planned_from.get(&key).map(String::as_str);
    let mut candidates: Vec<(&str, &FileSlice)> = file_group
        .file_slices
        .iter()
        .rev()
        .map(|(instant, slice)| (instant.as_str(), slice))
        .filter(|(instant, _)| planned_from.is_none_or(|from| *instant < from))
        .collect();
    match (replaced_by, policy, earliest_to_retain) {
        _ if is_cleaned_whole(policy, earliest_to_retain, replaced_by) => {}
        (None, CleanPolicy::FileVersions(retained), _) => {
            let needed_by_plan = candidates.len() < file_group.file_slices.len();
            let keep = retained - usize::from(needed_by_plan);
            candidates.drain(..keep.min(candidates.len()));
        }
        (None, _, Some(earliest)) => {
            let latest = file_group.file_slices.keys().next_back();
            let read_at_earliest = file_group
                .file_slices
                .range::<str, _>((Bound::Unbounded, Bound::Excluded(earliest)))
                .next_back()
                .map(|(instant, _)| instant.as_str());
            candidates.retain(|(instant, _)| {
                *instant < earliest
                    && Some(*instant) != latest.map(String::as_str)
                    && Some(*instant) != read_at_earliest
            });
        }
        _ => candidates.clear(),
    }
    let (kept_by_savepoint, delete) =
        candidates
            .into_iter()
            .map(|(_, slice)| slice)
            .partition(|slice| {
                slice_file_names(slice).any(|name| protected.savepointed.contains(&name))
            });
    SlicesToClean {
        delete,
        kept_by_savepoint,
    }
}

pub(crate) async fn plan_clean(table: &mut Table) -> Result<CleanPlan> {
    crate::write::ensure_writable_table_version(table)?;
    let timeline_files = reload_timeline(table).await?;
    plan_from(table, &timeline_files).await
}

async fn reload_timeline(table: &mut Table) -> Result<Vec<FileMetadata>> {
    let listed = table.timeline.list_active_timeline().await?;
    let timeline_files = listed.files.clone();
    table
        .timeline
        .reload_completed_commits_from(Some(listed))
        .await?;
    table.clear_read_caches();
    Ok(timeline_files)
}

async fn plan_from(table: &Table, timeline_files: &[FileMetadata]) -> Result<CleanPlan> {
    let policy = CleanPolicy::from_configs(&table.hudi_configs)?;
    let completed = &table.timeline.completed_commits;
    if completed.is_empty() {
        return Ok(CleanPlan::default());
    }
    ensure_every_file_is_listed(table, "clean").await?;
    let latest = table.timeline.get_latest_commit_time()?;
    let view = table.timeline.create_view_as_of(&latest).await?;
    if let Some(undone) = commits_being_undone(table, &view, timeline_files)
        .await?
        .first()
    {
        return Err(CoreError::InvalidValue(format!(
            "Cannot clean: a rollback or restore that undoes commit {undone} has not completed. \
             Complete it first"
        )));
    }
    let pending = pending_instants(timeline_files);
    let earliest_to_retain = policy
        .earliest_commit_to_retain(
            completed,
            &pending_writes(&pending),
            &hours_cutoff(
                policy,
                chrono::Utc::now().timestamp_millis(),
                &timeline_timezone(&table.hudi_configs),
            ),
        )
        .map(|commit| commit.requested_time.clone());
    if earliest_to_retain.is_none() && !matches!(policy, CleanPolicy::FileVersions(_)) {
        return Ok(CleanPlan::default());
    }

    let (savepointed, planned_from, replaced) = futures::try_join!(
        savepointed_files(table, timeline_files),
        slices_read_by_plans(table, &pending),
        replaced_file_groups(table),
    )?;
    let (file_groups, mut undecided) = table.all_file_groups().await?;
    for file_group in &file_groups {
        let key = (
            file_group.partition_path.clone(),
            file_group.file_id.clone(),
        );
        let stray = stray_file(file_group);
        let replaced_by = replaced.get(&key).map(String::as_str);
        if is_cleaned_whole(policy, earliest_to_retain.as_deref(), replaced_by) {
            let kept_because = if let Some(name) = &stray {
                Some(format!("{name} is not the name of a data file"))
            } else if undecided.contains(&key) {
                Some("the file slice of one of its log files is not known".to_string())
            } else {
                planned_from
                    .get(&key)
                    .filter(|from| file_group.file_slices.range(from.to_string()..).count() > 0)
                    .map(|_| "a pending compaction or clustering reads it".to_string())
            };
            if let Some(reason) = kept_because {
                return Err(CoreError::InvalidValue(format!(
                    "Cannot clean: file group {} in partition '{}', replaced by {}, cannot be \
                     deleted: {reason}. Once a clean has passed it, the replacecommit may be \
                     archived, and its rows would be read again",
                    file_group.file_id,
                    file_group.partition_path,
                    replaced_by.unwrap_or_default()
                )));
            }
        }
        if let Some(name) = stray {
            log::warn!(
                "Cleaning nothing of file group {} in partition '{}': {name} is not the name of \
                 a data file",
                file_group.file_id,
                file_group.partition_path
            );
            undecided.insert(key);
        }
    }
    let protected = Protected {
        savepointed,
        planned_from,
        undecided,
    };
    let mut plan = CleanPlan {
        earliest_commit_to_retain: earliest_to_retain,
        ..Default::default()
    };
    for file_group in &file_groups {
        let key = (
            file_group.partition_path.clone(),
            file_group.file_id.clone(),
        );
        let chosen = slices_to_clean(
            policy,
            plan.earliest_commit_to_retain.as_deref(),
            file_group,
            replaced.get(&key).map(String::as_str),
            &protected,
        );
        for (slices, files) in [
            (chosen.delete, &mut plan.files_to_delete),
            (chosen.kept_by_savepoint, &mut plan.files_kept_by_savepoints),
        ] {
            if !slices.is_empty() {
                files
                    .entry(file_group.partition_path.clone())
                    .or_default()
                    .extend(slices.into_iter().flat_map(slice_file_names));
            }
        }
    }
    for files in plan
        .files_to_delete
        .values_mut()
        .chain(plan.files_kept_by_savepoints.values_mut())
    {
        files.sort_unstable();
    }
    Ok(plan)
}

/// A clean that completed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CleanResult {
    /// Requested time of the clean.
    pub instant_time: String,
    /// Requested time of the earliest commit this clean retained the files of. An
    /// earlier clean may have deleted some of them. `None` under
    /// `KEEP_LATEST_FILE_VERSIONS`.
    pub earliest_commit_to_retain: Option<String>,
    /// Names of the files deleted, by partition path, sorted. A file that was
    /// already gone is among them.
    pub files_deleted: BTreeMap<String, Vec<String>>,
}

pub(crate) async fn clean(table: &mut Table) -> Result<Vec<CleanResult>> {
    lock::ensure_supported_concurrency(&table.hudi_configs)?;
    crate::write::ensure_writable_table_version(table)?;
    ensure_supported_metadata_layout(table).await?;
    for _ in 0..MAX_PLAN_ATTEMPTS {
        let timeline_files = reload_timeline(table).await?;
        let pending: Vec<PendingInstant> = pending_instants(&timeline_files)
            .into_iter()
            .filter(|instant| instant.action == "clean")
            .collect();
        if !pending.is_empty() {
            let record = CleanedFilesRecord::prepare(table).await?.map(Arc::new);
            let mut results = Vec::with_capacity(pending.len());
            for PendingInstant { timestamp, .. } in &pending {
                match resume_clean(table, timestamp, &timeline_files, record.clone()).await {
                    Ok(result) => results.push(result),
                    Err(error) => {
                        refresh(table).await;
                        return Err(error);
                    }
                }
            }
            refresh(table).await;
            return Ok(results);
        }
        let plan = plan_from(table, &timeline_files).await?;
        if plan.files_to_delete.is_empty() {
            return Ok(Vec::new());
        }
        let plan = cleaner_plan_to_store(table, &plan)?;
        let files = files_of_plan(table, &plan)?;
        let record = CleanedFilesRecord::prepare(table).await?.map(Arc::new);
        if let Some(timestamp) = request_clean(table, &plan, &timeline_files).await? {
            let result = run_clean(table, &timestamp, plan, files, record, false).await?;
            refresh(table).await;
            return Ok(vec![result]);
        }
    }
    Err(CoreError::WriteConflict {
        reason: WriteConflictReason::InstantLost,
        message: format!(
            "Cannot clean: the timeline changed while the clean was planned, in each of \
             {MAX_PLAN_ATTEMPTS} attempts"
        ),
    })
}

fn cleaner_plan_to_store(table: &Table, plan: &CleanPlan) -> Result<CleanerPlan> {
    let policy = CleanPolicy::from_configs(&table.hudi_configs)?;
    let base_url = table.base_url();
    let base_uri = percent_encoding::percent_decode_str(base_url.as_str())
        .decode_utf8()
        .map_err(|e| {
            CoreError::Unsupported(format!("Cannot clean: the base path is not UTF-8: {e}"))
        })?;
    let completed = &table.timeline.completed_commits;
    let earliest = plan.earliest_commit_to_retain.as_deref();
    let savepoints: Vec<&str> = table
        .timeline
        .listed
        .savepoints
        .iter()
        .map(|savepoint| savepoint.requested_time.as_str())
        .collect();
    Ok(CleanerPlan::new(
        &base_uri,
        policy.name(),
        &plan.files_to_delete,
        completed
            .iter()
            .find(|commit| Some(commit.requested_time.as_str()) == earliest)
            .map(|commit| (commit.requested_time.as_str(), commit.action.as_ref())),
        completed
            .last()
            .map_or("", |commit| commit.requested_time.as_str()),
        &savepoints,
    ))
}

fn plan_depends_on(files: &[FileMetadata]) -> BTreeSet<&str> {
    files
        .iter()
        .map(|file| file.name.as_str())
        .filter(|name| {
            name.starts_with(|c: char| c.is_ascii_digit())
                && name.split_once('.').is_some_and(|(_, suffix)| {
                    let action = suffix.split('.').next().unwrap_or_default();
                    !matches!(action, "commit" | "deltacommit" | "inflight")
                })
        })
        .collect()
}

async fn request_clean(
    table: &Table,
    plan: &CleanerPlan,
    planned_from: &[FileMetadata],
) -> Result<Option<String>> {
    let bytes = plan.to_avro_bytes()?;
    let timezone = timeline_timezone(&table.hudi_configs);
    let timeline = timeline_dir(table);
    let storage = table.file_system_view.storage.clone();
    let planned_from = planned_from.to_vec();
    let critical_section = lock::lock_provider_for(table).lock().await?;
    let request = async move {
        let _critical_section = critical_section;
        let files = storage.list_files(Some(&timeline)).await?;
        if plan_depends_on(&files) != plan_depends_on(&planned_from) {
            return Ok(None);
        }
        let timestamp = generate_instant_time(&timezone).await;
        storage
            .put_file_if_absent(&format!("{timeline}/{timestamp}.clean.requested"), bytes)
            .await?;
        Ok(Some(timestamp))
    };
    tokio::spawn(request)
        .await
        .map_err(|e| CoreError::Write(format!("clean task failed: {e}")))?
}

async fn resume_clean(
    table: &Table,
    timestamp: &str,
    timeline_files: &[FileMetadata],
    record: Option<Arc<CleanedFilesRecord>>,
) -> Result<CleanResult> {
    let instant = Instant {
        requested_time: timestamp.to_string(),
        completion_time: None,
        action: Action::Clean,
        state: State::Requested,
        epoch_millis: 0,
    };
    let plan = cleaner_plan(table, &instant).await?;
    let files = files_of_plan(table, &plan).map_err(|e| {
        CoreError::Unsupported(format!(
            "Cannot finish the clean requested at {timestamp}: {e}"
        ))
    })?;
    let refused = |why: String| {
        Err(CoreError::InvalidValue(format!(
            "Cannot finish the pending clean {timestamp}: {why}"
        )))
    };
    let savepointed = savepointed_files(table, timeline_files).await?;
    if let Some((_, name)) = files.iter().find(|(_, name)| savepointed.contains(name)) {
        return refused(format!(
            "a savepoint made since lists {name}, which the clean deletes. Delete the savepoint \
             first"
        ));
    }
    let latest = table.timeline.get_latest_commit_time()?;
    let view = table.timeline.create_view_as_of(&latest).await?;
    if let Some(undone) = commits_being_undone(table, &view, timeline_files)
        .await?
        .first()
    {
        return refused(format!(
            "a rollback or restore that undoes commit {undone} has not completed. Complete it \
             first"
        ));
    }
    ensure_every_file_is_listed(table, "finish a clean of").await?;
    let planned_from = slices_read_by_plans(table, &pending_instants(timeline_files)).await?;
    if let Some((partition, name)) = first_file_maybe_needed(table, &files, &planned_from).await? {
        return refused(format!(
            "{name} in partition '{partition}', which the clean deletes, is in the latest file \
             slice of its file group, as after a rollback, or is read by a pending compaction or \
             clustering, or is not known not to be. Do not finish this clean in Spark, which \
             would delete the file. Complete the compaction or clustering; or, with nothing \
             writing to the table, remove {timestamp}.clean.inflight and then \
             {timestamp}.clean.requested from its timeline, and clean again"
        ));
    }
    if let Some(record) = &record {
        record.ensure_no_other_action(table, timestamp).await?;
    }
    run_clean(table, timestamp, plan, files, record, true).await
}

async fn first_file_maybe_needed(
    table: &Table,
    files: &[(String, String)],
    planned_from: &HashMap<FileGroupKey, String>,
) -> Result<Option<(String, String)>> {
    let replaced = replaced_file_groups(table).await?;
    let latest = table.timeline.get_latest_commit_time()?;
    let timeline_view = table.timeline.create_view_as_of(&latest).await?;
    let mut by_partition: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for (partition, name) in files {
        by_partition.entry(partition).or_default().push(name);
    }
    let by_partition: Vec<(&str, Vec<&str>)> = by_partition.into_iter().collect();
    let (replaced, timeline_view) = (&replaced, &timeline_view);
    let needed = bounded_in_order(
        &by_partition,
        TIMELINE_READ_CONCURRENCY,
        |(partition, names)| async move {
            let listing = table
                .file_system_view
                .list_partition_on_storage(partition, timeline_view)
                .await?;
            let unneeded = unneeded_files(&listing, replaced, planned_from);
            let needed = names
                .iter()
                .find(|name| listing.file_names.contains(**name) && !unneeded.contains(**name));
            Ok(needed.map(|name| (partition.to_string(), name.to_string())))
        },
    )
    .await?;
    Ok(needed.into_iter().flatten().next())
}

fn unneeded_files(
    listing: &PartitionListing,
    replaced: &HashMap<FileGroupKey, String>,
    planned_from: &HashMap<FileGroupKey, String>,
) -> HashSet<String> {
    let mut unneeded = HashSet::new();
    for group in &listing.file_groups {
        if listing.undecided.contains(&group.file_id) || stray_file(group).is_some() {
            continue;
        }
        let key = (group.partition_path.clone(), group.file_id.clone());
        let latest = usize::from(!replaced.contains_key(&key));
        let planned_from = planned_from.get(&key);
        let earlier = group.file_slices.iter().rev().skip(latest);
        unneeded.extend(
            earlier
                .filter(|(instant, _)| planned_from.is_none_or(|from| *instant < from))
                .flat_map(|(_, slice)| slice_file_names(slice)),
        );
    }
    unneeded
}

async fn run_clean(
    table: &Table,
    timestamp: &str,
    plan: CleanerPlan,
    files: Vec<(String, String)>,
    record: Option<Arc<CleanedFilesRecord>>,
    resumed: bool,
) -> Result<CleanResult> {
    let started = std::time::Instant::now();
    let storage = table.file_system_view.storage.clone();
    let inflight = format!("{}/{timestamp}.clean.inflight", timeline_dir(table));
    match storage
        .put_file_if_absent(&inflight, Vec::<u8>::new())
        .await
    {
        Ok(_) | Err(StorageError::AlreadyExists(..)) => {}
        Err(error) => return Err(error.into()),
    }
    let storage = &storage;
    futures::stream::iter(files.iter().map(Ok))
        .try_for_each_concurrent(DELETE_CONCURRENCY, |(partition, name)| async move {
            let path = relative_path(partition, name);
            if let Err(error) = storage.delete_file(&path).await
                && storage.exists(&path).await.unwrap_or(true)
            {
                return Err(CoreError::from(error));
            }
            Ok(())
        })
        .await?;
    let result = CleanResult {
        instant_time: timestamp.to_string(),
        earliest_commit_to_retain: plan.earliest_retained().map(str::to_string),
        files_deleted: files.iter().fold(
            BTreeMap::new(),
            |mut by_partition: BTreeMap<String, Vec<String>>, (partition, name)| {
                let names = by_partition.entry(partition.clone()).or_default();
                names.push(name.clone());
                by_partition
            },
        ),
    };
    complete_clean(table, timestamp, plan, files, record, resumed, started).await?;
    Ok(result)
}

async fn complete_clean(
    table: &Table,
    timestamp: &str,
    plan: CleanerPlan,
    files: Vec<(String, String)>,
    record: Option<Arc<CleanedFilesRecord>>,
    resumed: bool,
    started: std::time::Instant,
) -> Result<()> {
    let critical_section = lock::lock_provider_for(table).lock().await?;
    let (table, timestamp) = (table.clone(), timestamp.to_string());
    let complete = async move {
        let _critical_section = critical_section;
        let storage = &table.file_system_view.storage;
        let timeline = timeline_dir(&table);
        let completed = format!("{timestamp}_");
        let listed = storage.list_files(Some(&timeline)).await?;
        if listed
            .iter()
            .any(|file| file.name.starts_with(&completed) && file.name.ends_with(".clean"))
        {
            return Ok(());
        }
        if let Some(record) = record
            && !files.is_empty()
        {
            record.write(&table, &timestamp, &files, resumed).await?;
        }
        let millis = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
        let bytes = plan.completed_avro_bytes(&timestamp, millis)?;
        let completion = generate_instant_time(&timeline_timezone(&table.hudi_configs)).await;
        storage
            .put_file_if_absent(&format!("{timeline}/{completed}{completion}.clean"), bytes)
            .await?;
        Ok(())
    };
    tokio::spawn(complete)
        .await
        .map_err(|e| CoreError::Write(format!("clean task failed: {e}")))?
}

fn files_of_plan(table: &Table, plan: &CleanerPlan) -> Result<Vec<(String, String)>> {
    let base = table.base_url();
    plan.files_to_delete()?
        .into_iter()
        .map(|(partition, name, path)| {
            let relative = relative_path(partition, &name);
            let is_inside = !relative
                .split('/')
                .any(|part| matches!(part, "" | "." | ".."))
                && !relative.starts_with(".hoodie/");
            if !is_inside || relative_to_base(&base, path)? != relative {
                return Err(CoreError::Unsupported(format!(
                    "the plan names {path} as a file of partition '{partition}'"
                )));
            }
            Ok((partition.to_string(), name))
        })
        .collect()
}

fn relative_path(partition: &str, name: &str) -> String {
    if partition.is_empty() {
        name.to_string()
    } else {
        format!("{partition}/{name}")
    }
}

fn stray_file(file_group: &FileGroup) -> Option<String> {
    let files = file_group.file_slices.values().flat_map(|slice| {
        let base = slice.base_file.iter();
        let base = base.map(|file| (&file.file_metadata, file.file_name()));
        let logs = slice.log_files.iter();
        base.chain(logs.map(|file| (&file.file_metadata, file.file_name())))
    });
    files
        .map(|(listed, parsed)| (listed.as_ref().map(|file| file.name.as_str()), parsed))
        .find(|(listed, parsed)| {
            listed.is_none_or(|listed| listed != parsed || !is_data_file_name(listed))
        })
        .map(|(listed, parsed)| listed.map_or(parsed, str::to_string))
}

fn is_data_file_name(name: &str) -> bool {
    let is_number = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let is_id = |part: &str| {
        !part.is_empty() && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    };
    let is_base_file = || {
        let (stem, extension) = name.split_once('.')?;
        let (file_id, rest) = stem.split_once('_')?;
        let (token, instant) = rest.split_once('_')?;
        let is_extension = extension.bytes().all(|b| b.is_ascii_alphanumeric());
        Some(is_id(file_id) && is_id(token) && is_number(instant) && is_extension)
    };
    let is_log_file = |name: &str| {
        let (file_id, rest) = name.split_once('_')?;
        let (_, rest) = rest.split_once('.')?;
        let (version, token) = rest.strip_prefix("log.")?.split_once('_')?;
        let token = token.strip_suffix(".cdc").unwrap_or(token);
        Some(
            !file_id.is_empty()
                && !file_id.contains('.')
                && is_number(version)
                && token.split('-').count() == 3
                && token.split('-').all(is_number),
        )
    };
    match name.strip_prefix('.') {
        Some(name) => is_log_file(name),
        None => is_base_file(),
    }
    .unwrap_or(false)
}

/// An action that was requested and has not completed.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct PendingInstant {
    timestamp: String,
    action: String,
}

fn pending_instants(files: &[FileMetadata]) -> BTreeSet<PendingInstant> {
    let completes_as = |action: &str| match action {
        "compaction" => "commit".to_string(),
        "logcompaction" => "deltacommit".to_string(),
        "clustering" => "replacecommit".to_string(),
        other => other.to_string(),
    };
    let mut completed = HashSet::new();
    let mut pending = BTreeSet::new();
    for FileMetadata { name, .. } in files {
        let timestamp: String = name.chars().take_while(char::is_ascii_digit).collect();
        if timestamp.is_empty() {
            continue;
        }
        if name.ends_with(".requested") || name.ends_with(".inflight") {
            let mut action = action_from_fencing_name(name, &timestamp);
            if action.is_empty() {
                action = "commit".to_string();
            }
            pending.insert(PendingInstant { timestamp, action });
        } else if let Some((_, action)) = name.split_once('.') {
            completed.insert((timestamp, completes_as(action)));
        }
    }
    pending.retain(|instant| {
        !completed.contains(&(instant.timestamp.clone(), completes_as(&instant.action)))
    });
    pending
}

fn pending_writes(pending: &BTreeSet<PendingInstant>) -> HashSet<String> {
    pending
        .iter()
        .filter(|instant| {
            matches!(
                instant.action.as_str(),
                "commit"
                    | "deltacommit"
                    | "replacecommit"
                    | "clustering"
                    | "compaction"
                    | "logcompaction"
            )
        })
        .map(|instant| instant.timestamp.clone())
        .collect()
}

fn hours_cutoff(policy: CleanPolicy, now_millis: i64, timezone: &str) -> String {
    let CleanPolicy::Hours(hours) = policy else {
        return String::new();
    };
    let retained = i64::try_from(hours)
        .unwrap_or(i64::MAX)
        .saturating_mul(3_600_000);
    let cutoff = now_millis.saturating_sub(retained);
    epoch_millis_to_instant_in(cutoff.max(0), timezone)
}

async fn savepointed_files(
    table: &Table,
    timeline_files: &[FileMetadata],
) -> Result<HashSet<String>> {
    let savepoints = &table.timeline.listed.savepoints;
    if let Some(unread) = timeline_files.iter().find(|file| {
        file.name.ends_with(".savepoint")
            && !savepoints
                .iter()
                .any(|savepoint| savepoint.file_name() == file.name)
    }) {
        return Err(CoreError::Timeline(format!(
            "Cannot plan a clean: '{}' is not a savepoint file name of this table's timeline \
             layout, so the files it keeps are not known",
            unread.name
        )));
    }
    let files = bounded_in_order(
        savepoints,
        TIMELINE_READ_CONCURRENCY,
        |instant| async move {
            let metadata = load_savepoint(table, instant).await?;
            Ok(metadata
                .partition_metadata
                .into_values()
                .flat_map(|partition| partition.savepoint_data_file)
                .collect::<Vec<_>>())
        },
    )
    .await?;
    Ok(files.into_iter().flatten().collect())
}

async fn slices_read_by_plans(
    table: &Table,
    pending: &BTreeSet<PendingInstant>,
) -> Result<HashMap<FileGroupKey, String>> {
    let planned: Vec<&PendingInstant> = pending
        .iter()
        .filter(|instant| {
            matches!(
                instant.action.as_str(),
                "compaction" | "logcompaction" | "replacecommit" | "clustering"
            )
        })
        .collect();
    let timeline = timeline_dir(table);
    let slices = bounded_in_order(&planned, TIMELINE_READ_CONCURRENCY, |instant| {
        let path = format!(
            "{timeline}/{}.{}.requested",
            instant.timestamp, instant.action
        );
        let is_clustering = matches!(instant.action.as_str(), "replacecommit" | "clustering");
        async move {
            let bytes = table.file_system_view.storage.get_file_data(&path).await?;
            let slices = if is_clustering {
                slices_to_cluster(&bytes)
            } else {
                slices_to_compact(&bytes)
            };
            slices.map_err(|e| CoreError::Timeline(format!("Failed to read plan {path}: {e}")))
        }
    })
    .await?;
    let mut earliest: HashMap<FileGroupKey, String> = HashMap::new();
    for (key, instant) in slices.into_iter().flatten() {
        earliest
            .entry(key)
            .and_modify(|known| {
                if instant < *known {
                    known.clone_from(&instant);
                }
            })
            .or_insert(instant);
    }
    Ok(earliest)
}

fn slices_to_compact(plan: &[u8]) -> Result<Vec<(FileGroupKey, String)>> {
    CompactionPlan::from_avro_bytes(plan)?
        .operations
        .into_iter()
        .flatten()
        .map(
            |operation| match (operation.file_id, operation.base_instant_time) {
                (Some(file_id), Some(instant)) => Ok((
                    (operation.partition_path.unwrap_or_default(), file_id),
                    instant,
                )),
                _ => Err(CoreError::CommitMetadata(
                    "a compaction operation names no file slice".to_string(),
                )),
            },
        )
        .collect()
}

fn slices_to_cluster(plan: &[u8]) -> Result<Vec<(FileGroupKey, String)>> {
    if plan.is_empty() {
        return Ok(Vec::new());
    }
    let requested = HoodieRequestedReplaceMetadata::from_avro_bytes(plan)?;
    if requested
        .clustering_plan
        .as_ref()
        .is_none_or(Value::is_null)
    {
        return Ok(Vec::new());
    }
    requested
        .clustering_slices()?
        .into_iter()
        .map(|slice| {
            let mut earliest: Option<(String, String)> = None;
            for name in slice.file_names() {
                let file = file_group_and_instant(name)?;
                if earliest.as_ref().is_none_or(|known| file.1 < known.1) {
                    earliest = Some(file);
                }
            }
            let (file_id, instant) = earliest.ok_or_else(|| {
                CoreError::CommitMetadata(
                    "a clustering plan names a slice with no file".to_string(),
                )
            })?;
            Ok(((slice.partition_path.unwrap_or_default(), file_id), instant))
        })
        .collect()
}

async fn replaced_file_groups(table: &Table) -> Result<HashMap<FileGroupKey, String>> {
    let commits: Vec<&Instant> = table
        .timeline
        .completed_commits
        .iter()
        .filter(|commit| commit.action == Action::ReplaceCommit)
        .collect();
    let replaced = bounded_in_order(&commits, TIMELINE_READ_CONCURRENCY, |commit| async move {
        let metadata = table.timeline.get_instant_metadata(commit).await?;
        replaced_file_groups_from_replace_commit(&metadata)
    })
    .await?;
    Ok(commits
        .iter()
        .zip(replaced)
        .flat_map(|(commit, file_groups)| {
            file_groups.into_iter().map(|file_group| {
                (
                    (file_group.partition_path, file_group.file_id),
                    commit.requested_time.clone(),
                )
            })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_group::base_file::BaseFile;
    use crate::file_group::log_file::LogFile;
    use crate::timeline::instant::Action;

    const FILE_ID: &str = "5a226868-2934-4f84-a16f-55124630c68d-0";

    fn time(n: u32) -> String {
        format!("202401010000{n:02}000")
    }

    fn base(n: u32) -> String {
        format!("{FILE_ID}_0-7-24_{}.parquet", time(n))
    }

    fn log(n: u32) -> String {
        format!(".{FILE_ID}_{}.log.1_0-51-115", time(n))
    }

    /// A file group in partition `p` with a base file per instant.
    fn group(instants: &[u32]) -> FileGroup {
        let mut group = FileGroup::new(FILE_ID.to_string(), "p".to_string());
        for n in instants {
            group.add_base_file_from_name(&base(*n)).unwrap();
        }
        group
    }

    fn key() -> FileGroupKey {
        ("p".to_string(), FILE_ID.to_string())
    }

    fn numbers(slices: &[&FileSlice]) -> Vec<u32> {
        let mut numbers: Vec<u32> = slices
            .iter()
            .map(|slice| slice.base_instant_time()[12..14].parse().unwrap())
            .collect();
        numbers.sort();
        numbers
    }

    fn deleted(
        policy: CleanPolicy,
        earliest: Option<u32>,
        slices: &[u32],
        replaced_by: Option<u32>,
        protected: &Protected,
    ) -> Vec<u32> {
        let group = group(slices);
        let earliest = earliest.map(time);
        let replaced_by = replaced_by.map(time);
        let chosen = slices_to_clean(
            policy,
            earliest.as_deref(),
            &group,
            replaced_by.as_deref(),
            protected,
        );
        numbers(&chosen.delete)
    }

    #[test]
    fn test_policy_from_configs() {
        let policy = |options: &[(&str, &str)]| {
            CleanPolicy::from_configs(&HudiConfigs::new(options.iter().copied()))
        };
        assert_eq!(policy(&[]).unwrap(), CleanPolicy::Commits(10));
        for (name, key, default, set) in [
            (
                "KEEP_LATEST_COMMITS",
                "commits",
                CleanPolicy::Commits(10),
                CleanPolicy::Commits(4),
            ),
            (
                "KEEP_LATEST_BY_HOURS",
                "hours",
                CleanPolicy::Hours(24),
                CleanPolicy::Hours(4),
            ),
            (
                "KEEP_LATEST_FILE_VERSIONS",
                "fileversions",
                CleanPolicy::FileVersions(3),
                CleanPolicy::FileVersions(4),
            ),
        ] {
            let current = format!("hoodie.clean.{key}.retained");
            let older = format!("hoodie.cleaner.{key}.retained");
            assert_eq!(policy(&[("hoodie.clean.policy", name)]).unwrap(), default);
            assert_eq!(
                policy(&[("hoodie.cleaner.policy", name), (&older, "4")]).unwrap(),
                set
            );
            assert_eq!(
                policy(&[
                    ("hoodie.clean.policy", name),
                    (&current, "4"),
                    (&older, "9")
                ])
                .unwrap(),
                set
            );
            for refused in ["0", "-1", "many"] {
                let error = policy(&[("hoodie.clean.policy", name), (&current, refused)])
                    .unwrap_err()
                    .to_string();
                assert!(
                    error.contains(&current) && error.contains(refused),
                    "{error}"
                );
            }
        }
        assert!(policy(&[("hoodie.clean.policy", "KEEP_ALL")]).is_err());
    }

    /// Java `HoodieCleanConfig.CLEANER_POLICY`'s infer function.
    #[test]
    fn test_policy_inferred_from_the_retention_set() {
        let policy = |options: &[(&str, &str)]| {
            CleanPolicy::from_configs(&HudiConfigs::new(options.iter().copied()))
        };
        for prefix in ["hoodie.clean", "hoodie.cleaner"] {
            let commits = format!("{prefix}.commits.retained");
            let hours = format!("{prefix}.hours.retained");
            let versions = format!("{prefix}.fileversions.retained");
            for (options, expected) in [
                (vec![(&commits, "4")], CleanPolicy::Commits(4)),
                (vec![(&hours, "4")], CleanPolicy::Hours(4)),
                (vec![(&versions, "4")], CleanPolicy::FileVersions(4)),
                // Several retentions infer nothing, so the default applies.
                (
                    vec![(&hours, "4"), (&versions, "4")],
                    CleanPolicy::Commits(10),
                ),
                (
                    vec![(&commits, "5"), (&hours, "4")],
                    CleanPolicy::Commits(5),
                ),
            ] {
                let options: Vec<(&str, &str)> =
                    options.iter().map(|(k, v)| (k.as_str(), *v)).collect();
                assert_eq!(policy(&options).unwrap(), expected, "{options:?}");
            }
            assert!(policy(&[(&versions, "0")]).is_err());
            let explicit = [
                ("hoodie.clean.policy", "KEEP_LATEST_COMMITS"),
                (&hours, "4"),
            ];
            assert_eq!(policy(&explicit).unwrap(), CleanPolicy::Commits(10));
        }
    }

    #[test]
    fn test_options_that_limit_a_clean_are_refused() {
        let policy =
            |key: &str, value: &str| CleanPolicy::from_configs(&HudiConfigs::new([(key, value)]));
        for (key, value) in [
            ("hoodie.clean.max.commits.to.clean", "1"),
            ("hoodie.clean.partition.filter.regex", "city=.*"),
            ("hoodie.cleaner.partition.filter.regex", "city=.*"),
            ("hoodie.clean.partition.filter.selected", "city=sf"),
            ("hoodie.cleaner.partition.filter.selected", "city=sf"),
            // The default of the first option is no default of this one.
            (
                "hoodie.clean.partition.filter.selected",
                "9223372036854775807",
            ),
            ("hoodie.clean.delete.bootstrap.base.file", "true"),
            ("hoodie.cleaner.delete.bootstrap.base.file", "true"),
        ] {
            let refused = policy(key, value);
            assert!(
                matches!(refused, Err(CoreError::Unsupported(_))),
                "{key}: {refused:?}"
            );
        }
        // Java's defaults.
        for (key, value) in [
            ("hoodie.clean.max.commits.to.clean", "9223372036854775807"),
            ("hoodie.clean.partition.filter.regex", ""),
            ("hoodie.clean.delete.bootstrap.base.file", "false"),
        ] {
            assert_eq!(policy(key, value).unwrap(), CleanPolicy::Commits(10));
        }
    }

    #[test]
    fn test_pending_instants_by_action() {
        let pending = |names: &[&str]| -> Vec<(String, String)> {
            let files: Vec<FileMetadata> = names
                .iter()
                .map(|name| FileMetadata::new(name.to_string(), 0))
                .collect();
            pending_instants(&files)
                .into_iter()
                .map(|instant| (instant.timestamp, instant.action))
                .collect()
        };
        let one = |action: &str| vec![("1".to_string(), action.to_string())];
        for (service, completes_as) in [
            ("compaction", "commit"),
            ("logcompaction", "deltacommit"),
            ("clustering", "replacecommit"),
        ] {
            let requested = format!("1.{service}.requested");
            let inflight = format!("1.{service}.inflight");
            let completed = format!("1_2.{completes_as}");
            assert_eq!(pending(&[&requested, &inflight, "1_2.clean"]), one(service));
            assert_eq!(pending(&["1_2.clean", &inflight, &requested]), one(service));
            assert_eq!(pending(&[&requested, &inflight, &completed]), []);
        }
        assert_eq!(
            pending(&["1.commit.requested", "1.inflight"]),
            one("commit")
        );
        assert_eq!(
            pending(&["1.commit.requested", "1.inflight", "1_2.commit"]),
            []
        );
        assert_eq!(
            pending(&["1.clean.requested", "1.clustering.requested", "hoodie"]),
            [one("clean"), one("clustering")].concat()
        );
    }

    #[test]
    fn test_stray_file_without_a_listed_name() {
        let listed = |name: &str| BaseFile::try_from(FileMetadata::new(name, 1)).unwrap();
        let mut group = FileGroup::new(FILE_ID.to_string(), "p".to_string());
        group.add_base_file(listed(&base(1))).unwrap();
        assert_eq!(stray_file(&group), None);
        group.add_base_file_from_name(&base(2)).unwrap();
        assert_eq!(stray_file(&group), Some(base(2)));
    }

    #[test]
    fn test_data_file_names() {
        for name in [
            base(1).as_str(),
            log(1).as_str(),
            ".f-0_20240101000001000.log.12_0-51-115.cdc",
        ] {
            assert!(is_data_file_name(name), "{name}");
        }
        for name in [
            ".f-0_20240101000001000.backup.1_0-1-1",
            ".f-0_20240101000001000.log.1_manual",
            ".f-0_20240101000001000.log.1_0-1",
            ".f-0_20240101000001000.log.1_0-1-1-1",
            ".f-0_20240101000001000.log.1_0-1-1.bak",
            ".f-0_20240101000001000.log.x_0-1-1",
            ".f.0_20240101000001000.log.1_0-1-1",
            "._20240101000001000.log.1_0-1-1",
            ".hoodie_partition_metadata",
            "f-0_0-1-1_20240101000001000_backup.parquet",
            "f-0_manual!_20240101000001000.parquet",
            "f-0_0-1-1_20240101000001000.bak.parquet",
            "f-0_0-1-1_now.parquet",
            "f-0_20240101000001000.parquet",
        ] {
            assert!(!is_data_file_name(name), "{name}");
        }
    }

    #[test]
    fn test_earliest_commit_to_retain() {
        let commits: Vec<Instant> = [10, 20, 30, 40]
            .map(|n| Instant::new_completed(time(n), Action::Commit, None).unwrap())
            .to_vec();
        let earliest = |policy: CleanPolicy, pending: &[u32], cutoff: u32| {
            policy
                .earliest_commit_to_retain(
                    &commits,
                    &pending.iter().map(|n| time(*n)).collect(),
                    &time(cutoff),
                )
                .map(|commit| commit.requested_time[12..14].parse::<u32>().unwrap())
        };
        // (retained, pending, earliest)
        for (retained, pending, expected) in [
            (1, &[][..], Some(40)),
            (3, &[], Some(20)),
            (4, &[], None),
            (5, &[], None),
            (1, &[45], Some(40)),
            (1, &[35], Some(30)),
            (1, &[35, 15], Some(10)),
            (1, &[5], None),
        ] {
            assert_eq!(
                earliest(CleanPolicy::Commits(retained), pending, 0),
                expected,
                "retained {retained}, pending {pending:?}"
            );
        }
        // Hours go by the cutoff alone, inclusive.
        assert_eq!(earliest(CleanPolicy::Hours(1), &[5], 20), Some(20));
        assert_eq!(earliest(CleanPolicy::Hours(1), &[], 21), Some(30));
        assert_eq!(earliest(CleanPolicy::Hours(1), &[], 41), None);
        assert_eq!(earliest(CleanPolicy::FileVersions(1), &[], 0), None);
    }

    /// The cutoff is in the zone the timeline's instants are in; a retention
    /// longer than the epoch retains everything.
    #[test]
    fn test_hours_cutoff() {
        // 2024-03-10T12:00:00.123Z
        let now = 1_710_072_000_123;
        let hours = CleanPolicy::Hours;
        assert_eq!(hours_cutoff(hours(1), now, "UTC"), "20240310110000123");
        assert_eq!(hours_cutoff(hours(36), now, "UTC"), "20240309000000123");
        assert_eq!(
            hours_cutoff(hours(usize::MAX), now, "UTC"),
            "19700101000000000"
        );
        let local = chrono::DateTime::from_timestamp_millis(now - 3_600_000)
            .unwrap()
            .with_timezone(&chrono::Local);
        assert_eq!(
            hours_cutoff(hours(1), now, "LOCAL"),
            local.format("%Y%m%d%H%M%S%3f").to_string()
        );
    }

    #[test]
    fn test_slices_of_a_live_file_group() {
        let none = Protected::default();
        let commits = CleanPolicy::Commits(2);
        for (earliest, slices, expected) in [
            // 20 is what a read as of 25 uses.
            (Some(25), &[10, 20, 30][..], &[10][..]),
            // 30 was written by the earliest commit, and 20 stays as in Java.
            (Some(30), &[10, 20, 30, 40], &[10]),
            (Some(50), &[10, 20, 30], &[10, 20]),
            (Some(50), &[10], &[]),
            (Some(5), &[10, 20], &[]),
            (None, &[10, 20, 30], &[]),
        ] {
            assert_eq!(
                deleted(commits, earliest, slices, None, &none),
                expected,
                "earliest {earliest:?}, slices {slices:?}"
            );
        }
        for (retained, expected) in [(1, &[10, 20][..]), (2, &[10]), (3, &[]), (4, &[])] {
            assert_eq!(
                deleted(
                    CleanPolicy::FileVersions(retained),
                    None,
                    &[10, 20, 30],
                    None,
                    &none
                ),
                expected,
                "retained {retained}"
            );
        }
    }

    #[test]
    fn test_slices_of_a_replaced_file_group() {
        let none = Protected::default();
        let by_commits = |earliest, replaced_by| {
            deleted(
                CleanPolicy::Commits(2),
                earliest,
                &[10, 20],
                Some(replaced_by),
                &none,
            )
        };
        assert_eq!(by_commits(Some(40), 30), [10, 20]);
        // A read as of a commit before the replacement still needs it.
        assert!(by_commits(Some(30), 30).is_empty());
        assert!(by_commits(Some(25), 30).is_empty());
        assert!(by_commits(None, 30).is_empty());
        assert_eq!(
            deleted(
                CleanPolicy::FileVersions(3),
                None,
                &[10, 20],
                Some(30),
                &none
            ),
            [10, 20]
        );
    }

    #[test]
    fn test_slices_a_pending_plan_needs_are_kept() {
        let planned = |from: u32| Protected {
            planned_from: HashMap::from([(key(), time(from))]),
            ..Default::default()
        };
        let all = [10, 20, 30, 40];
        assert_eq!(
            deleted(CleanPolicy::Hours(1), Some(50), &all, None, &planned(20)),
            [10]
        );
        // 20 to 40 count as one version, so one more is kept beside them.
        let versions = |retained, from| {
            deleted(
                CleanPolicy::FileVersions(retained),
                None,
                &all,
                None,
                &planned(from),
            )
        };
        assert_eq!(versions(1, 20), [10]);
        assert!(versions(2, 20).is_empty());
        assert_eq!(versions(2, 30), [10]);
        // The slice the plan names is gone: the latest one still stays.
        assert_eq!(versions(1, 45), [10, 20, 30]);
        assert_eq!(
            deleted(
                CleanPolicy::FileVersions(1),
                None,
                &all,
                Some(45),
                &planned(30)
            ),
            [10, 20]
        );
    }

    #[test]
    fn test_savepoints_and_undecided_log_files_keep_slices() {
        // The savepoint lists only the log file of slice 20.
        let mut group = group(&[10, 20, 30]);
        group.add_log_file_from_name(&log(20)).unwrap();
        let savepointed = Protected {
            savepointed: HashSet::from([log(20)]),
            ..Default::default()
        };
        for (policy, earliest, replaced_by, expected) in [
            (CleanPolicy::Commits(1), Some(time(40)), None, &[10][..]),
            (CleanPolicy::FileVersions(1), None, None, &[10]),
            (
                CleanPolicy::Commits(1),
                Some(time(40)),
                Some(time(35)),
                &[10, 30],
            ),
        ] {
            let chosen = slices_to_clean(
                policy,
                earliest.as_deref(),
                &group,
                replaced_by.as_deref(),
                &savepointed,
            );
            assert_eq!(numbers(&chosen.delete), expected);
            assert_eq!(numbers(&chosen.kept_by_savepoint), [20]);
        }
        let undecided = Protected {
            undecided: HashSet::from([key()]),
            ..Default::default()
        };
        for replaced_by in [None, Some(35)] {
            assert!(
                deleted(
                    CleanPolicy::Commits(1),
                    Some(40),
                    &[10, 20, 30],
                    replaced_by,
                    &undecided
                )
                .is_empty()
            );
        }
    }

    #[test]
    fn test_unneeded_files_of_a_partition() {
        let listed = |name: String| FileMetadata::new(name, 1);
        let mut live = FileGroup::new(FILE_ID.to_string(), "p".to_string());
        for n in [10, 20] {
            let file = BaseFile::try_from(listed(base(n))).unwrap();
            live.add_base_file(file).unwrap();
        }
        let file = LogFile::try_from(listed(log(10))).unwrap();
        live.add_log_file(file).unwrap();
        let mut listing = PartitionListing {
            file_names: HashSet::new(),
            file_groups: vec![live],
            undecided: HashSet::new(),
        };
        let none = HashMap::new();
        let replaced = HashMap::from([(key(), time(30))]);
        let earlier = [base(10), log(10)];
        assert_eq!(
            unneeded_files(&listing, &none, &none),
            HashSet::from(earlier.clone())
        );
        assert_eq!(
            unneeded_files(&listing, &replaced, &none),
            earlier.into_iter().chain([base(20)]).collect()
        );
        listing.undecided = HashSet::from([FILE_ID.to_string()]);
        assert!(unneeded_files(&listing, &none, &none).is_empty());
        assert!(unneeded_files(&listing, &replaced, &none).is_empty());
    }

    async fn table_in(dir: &std::path::Path) -> Table {
        Table::create(dir.to_str().unwrap())
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap()
    }

    /// Every path of a plan is checked before anything is deleted: a plan is read
    /// from storage, and may be another engine's.
    #[tokio::test]
    async fn test_plan_of_files_outside_the_table_is_refused() {
        // A base path that differs when escaped, as Java stores it unescaped.
        let dir = tempfile::Builder::new().prefix("a b%20").tempdir().unwrap();
        let table = table_in(dir.path()).await;
        let base = dir.path().to_str().unwrap();
        let plan = |base: &str, partition: &str, name: &str| {
            let files = BTreeMap::from([(partition.to_string(), vec![name.to_string()])]);
            CleanerPlan::new(base, "KEEP_LATEST_COMMITS", &files, None, "", &[])
        };
        for (partition, name) in [("", "f"), ("p=1/q=a%20b", "f")] {
            for base in [format!("file:{base}"), format!("file://{base}/")] {
                let files = files_of_plan(&table, &plan(&base, partition, name)).unwrap();
                assert_eq!(files, [(partition.to_string(), name.to_string())]);
            }
        }
        let inside = format!("file:{base}");
        for (base, partition, name) in [
            ("file:/elsewhere", "p", "f"),
            (&inside, "../other", "f"),
            (&inside, "p/..", "f"),
            (&inside, "p", ".."),
            (&inside, "p", ""),
            (&inside, "/p", "f"),
            (&inside, ".hoodie/timeline", "f"),
        ] {
            let result = files_of_plan(&table, &plan(base, partition, name));
            assert!(
                matches!(result, Err(CoreError::Unsupported(_))),
                "{base} {partition} {name}: {result:?}"
            );
        }
        // The partition a file is listed under is where the metadata table drops
        // it from, so it has to be the file's own.
        let mismatched = plan(&format!("{inside}/p2"), "p1", "f");
        assert!(files_of_plan(&table, &mismatched).is_err());
    }

    /// The plan is stored only against the timeline it was made from. Commits may
    /// come and go: those that complete later only leave more to clean.
    #[tokio::test]
    async fn test_clean_is_requested_only_on_the_planned_timeline() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = table_in(dir.path()).await;
        let timeline = dir.path().join(".hoodie/timeline");
        let requested = || {
            let files = std::fs::read_dir(&timeline).unwrap();
            files
                .filter(|e| {
                    let name = e.as_ref().unwrap().file_name();
                    name.to_string_lossy().ends_with(".clean.requested")
                })
                .count()
        };
        let plan = CleanerPlan::new("file:/t", "", &BTreeMap::new(), None, "", &[]);
        for name in [
            "20240101000000001.savepoint.inflight",
            "20240101000000001_20240101000000002.savepoint",
            "20240101000000003.clean.requested",
            "20240101000000003_20240101000000004.clean",
            "20240101000000003.rollback.requested",
            "20240101000000003.restore.requested",
            "20240101000000003.compaction.requested",
            "20240101000000003.logcompaction.requested",
            "20240101000000003.clustering.requested",
            "20240101000000003_20240101000000004.replacecommit",
        ] {
            let planned_from = reload_timeline(&mut table).await.unwrap();
            std::fs::write(timeline.join(name), b"").unwrap();
            let before = requested();
            let stored = request_clean(&table, &plan, &planned_from).await.unwrap();
            assert_eq!(stored, None, "{name}");
            assert_eq!(requested(), before, "{name}");
            std::fs::remove_file(timeline.join(name)).unwrap();
        }
        let planned_from = reload_timeline(&mut table).await.unwrap();
        for name in [
            "20240101000000001.inflight",
            "20240101000000001.commit.requested",
            "20240101000000002_20240101000000003.commit",
            "20240101000000004.deltacommit.inflight",
        ] {
            std::fs::write(timeline.join(name), b"").unwrap();
        }
        let stored = request_clean(&table, &plan, &planned_from).await.unwrap();
        assert!(stored.is_some());
        assert_eq!(requested(), 1);
    }
}
