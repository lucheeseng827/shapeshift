//! `add-files` for a table in an object store, and for one a REST catalog names: the local
//! run's rules ([`shapeshift_iceberg::plan_add_files`]), each file read where it is in the
//! table's store. A file in another store is refused: a table in a store reads its files from
//! that store (a path outside the table is read at its key there, whatever bucket the URL
//! names).
//!
//! The commit puts only the snapshot's manifests and its manifest list, and a refused commit
//! removes only those: never a file it adds. A catalog's commit is not rebuilt onto a newer
//! head; a conflict (exit 75) is planned again by running again.

use shapeshift_core::{Result, ShapeError};
use shapeshift_iceberg::{
    add_files_refusal, join_location, plan_add_files, run_in, validate_run_id, AddFilesOptions,
    AddFilesSummary, AddedPath, Anchors, MetadataArtifacts, NameMappingChange, PriorTable,
    RunSnapshot, NAME_MAPPING_KEY,
};

use crate::catalog::CatalogOptions;
use crate::{
    block_on, build_store, commit_to_catalog, find_run_at, load_catalog_table, load_head,
    moved_on_in_catalog, moved_on_in_store, sink_err, upload_table, CatalogConnection,
    ObjectStoreIcebergSink, StoreFiles, StorePlace,
};

#[cfg(test)]
thread_local! {
    /// What a test runs once, on this thread, just before a catalog run looks again at the table's
    /// name mapping: where another writer's change lands.
    pub(crate) static BEFORE_MAPPING_LOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

/// Add `files` (URLs in the table's store) to the Iceberg table at `url`: the object-store
/// twin of [`shapeshift_iceberg::add_files_local`], with the same rules. The manifests are put,
/// then the metadata file (the guarded commit), then the version hint.
pub fn add_files_iceberg(
    url: &str,
    files: &[String],
    options: &AddFilesOptions,
) -> Result<AddFilesSummary> {
    if let Some(id) = &options.run_id {
        validate_run_id(id)?;
    }
    let (store, base_key) = build_store(url)?;
    let base_url = url.trim_end_matches('/').to_string();
    let table =
        ObjectStoreIcebergSink::load_prior(&store, &base_key, &base_url)?.ok_or_else(|| {
            sink_err(format!(
                "no Iceberg table at {url}: add-files adds files to a table that exists"
            ))
        })?;
    if let Some(found) = run_in(options.run_id.as_deref(), Some(&table)) {
        return Ok(earlier_attempt(&found, options));
    }
    let added = store_paths(&base_url, files)?;
    let reader = StoreFiles::open(&base_url, Anchors::of(&table.metadata))?;
    let plan = plan_add_files(
        &reader,
        &table,
        &base_url,
        &added,
        options.run_id.as_deref(),
    )
    .map_err(|e| moved_on_in_store(e, table.version, &store, &base_key))?;
    let mut summary = plan.summary;
    if options.dry_run {
        // Nothing committed: no snapshot, no version.
        summary.dry_run = true;
        summary.snapshot_id = None;
        summary.version = None;
        return Ok(summary);
    }
    if let Err(e) = upload_table(&store, &base_key, Vec::new(), Vec::new(), plan.artifacts) {
        if let (Some(id), ShapeError::Conflict(_)) = (&options.run_id, &e) {
            if let Ok(Some(found)) = find_run_at(&store, &base_key, id) {
                return Ok(earlier_attempt(&found, options));
            }
        }
        return Err(e);
    }
    summary.committed = true;
    Ok(summary)
}

/// Add `files` to `table` (`namespace.name`) in the REST catalog `catalog`:
/// [`add_files_iceberg`] for a table a catalog names, committed through the catalog with the
/// name mapping as a table property (`set-properties`).
pub fn add_files_in_catalog(
    catalog: &CatalogConnection,
    table: &str,
    files: &[String],
    options: &AddFilesOptions,
) -> Result<AddFilesSummary> {
    add_files_through_catalog(catalog, table, files, options, CatalogOptions::default())
}

pub(crate) fn add_files_through_catalog(
    catalog: &CatalogConnection,
    table: &str,
    files: &[String],
    options: &AddFilesOptions,
    catalog_options: CatalogOptions,
) -> Result<AddFilesSummary> {
    if let Some(id) = &options.run_id {
        validate_run_id(id)?;
    }
    let (target, t) = load_catalog_table(catalog, table, catalog_options)?;
    if let Some(found) = run_in(options.run_id.as_deref(), Some(&t.prior)) {
        return Ok(earlier_attempt(&found, options));
    }
    let added = store_paths(&t.location, files)?;
    let reader = StoreFiles::open(&t.location, Anchors::at(&t.location))?;
    let plan = plan_add_files(
        &reader,
        &t.prior,
        &t.location,
        &added,
        options.run_id.as_deref(),
    )
    .map_err(|e| moved_on_in_catalog(e, &target))?;
    let mut summary = plan.summary;
    // The catalog numbers its own metadata files: there is no `vN` to report.
    summary.version = None;
    if options.dry_run {
        // Nothing committed: no snapshot, no version.
        summary.dry_run = true;
        summary.snapshot_id = None;
        summary.version = None;
        return Ok(summary);
    }
    // The catalog's protocol has no requirement on a property's value, so a name mapping another
    // writer changed since the load (in a commit that adds no snapshot) would be replaced by this
    // run's. Look again just before the commit, and refuse (exit 75: run again, on the table as it
    // now is) if it moved. This narrows the window to the moment between the look and the commit
    // (SPEC §7f says what a change landing in it loses). It costs one more load, only on a run
    // that writes or extends the mapping. The property is compared as the JSON it holds, so the
    // same mapping written again with other spacing or key order is no change ([`mapping_of`]).
    if summary.name_mapping != NameMappingChange::Kept {
        #[cfg(test)]
        if let Some(then) = BEFORE_MAPPING_LOOK.with(|h| h.borrow_mut().take()) {
            then();
        }
        let now = block_on(load_head(&target))?;
        if mapping_of(&now) != mapping_of(&t.prior.metadata) {
            return Err(ShapeError::Conflict(format!(
                "another writer changed {table}'s name mapping while this run planned; nothing of \
                 it was committed. Run it again"
            )));
        }
    }
    // `load_catalog_table` makes a target that does not append (`append: false`), so a refused
    // commit is never rebuilt: `commit_to_catalog` returns the conflict (exit 75) and does not
    // call this.
    let never = |_: PriorTable, _: u32| -> Result<MetadataArtifacts> {
        Err(sink_err("internal error: add-files is never rebuilt"))
    };
    let done = commit_to_catalog(
        &t.store,
        &t.base_key,
        Vec::new(),
        Vec::new(),
        plan.artifacts,
        &target,
        options.run_id.as_deref(),
        &never,
    )?;
    if done.earlier_attempt {
        return Ok(AddFilesSummary {
            snapshot_id: Some(done.snapshot_id),
            earlier_attempt: true,
            ..AddFilesSummary::default()
        });
    }
    summary.snapshot_id = Some(done.snapshot_id);
    summary.committed = true;
    Ok(summary)
}

/// A table's name mapping as the JSON its property holds (as its text where that is not JSON),
/// for comparing two looks at it: spacing and key order are no change, anything else is. A
/// property that is not text (which a catalog's properties never are) is compared as it is, so
/// it is never taken for no mapping.
fn mapping_of(meta: &serde_json::Value) -> Option<serde_json::Value> {
    use serde_json::Value;
    match &meta["properties"][NAME_MAPPING_KEY] {
        Value::Null => None,
        Value::String(text) => {
            Some(serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.clone())))
        }
        other => Some(other.clone()),
    }
}

/// The summary of a run an earlier attempt committed: its snapshot, nothing added again.
fn earlier_attempt(found: &RunSnapshot, options: &AddFilesOptions) -> AddFilesSummary {
    AddFilesSummary {
        snapshot_id: Some(found.snapshot_id),
        earlier_attempt: true,
        dry_run: options.dry_run,
        ..AddFilesSummary::default()
    }
}

/// The files to add to the table at `location`, as their manifest entries record them: one
/// under the table's location at its key under `location`, as shapeshift records its own
/// files; any other as given. Refused: a file that is not a URL of a store, one in another
/// store than the table's, one under the table's `metadata/` or `resync/` (its own files).
fn store_paths(location: &str, files: &[String]) -> Result<Vec<AddedPath>> {
    let table = StorePlace::of(location).ok_or_else(|| {
        sink_err(format!(
            "the table's location {location} is not a place in a store"
        ))
    })?;
    let mut problems = Vec::new();
    let mut out = Vec::with_capacity(files.len());
    for f in files {
        let Some(place) = StorePlace::of(f) else {
            problems.push(format!(
                "{f}: is not the URL of a file in a store (s3://, gs://, az://, abfss://, file://)"
            ));
            continue;
        };
        if place.store != table.store {
            problems.push(format!(
                "{f}: is in another store than the table ({location}), which reads its files \
                 from its own"
            ));
            continue;
        }
        if !place.under(&table) {
            out.push(AddedPath {
                recorded: f.clone(),
                outside: true,
            });
            continue;
        }
        let key = place
            .key
            .parts()
            .skip(table.key.parts().count())
            .map(|p| p.as_ref().to_string())
            .collect::<Vec<_>>()
            .join("/");
        let first = key.split('/').next().unwrap_or_default();
        if key.is_empty() || first == "metadata" || first == "resync" {
            problems.push(format!(
                "{f}: is under the table's `{first}`, which holds the table's own files"
            ));
            continue;
        }
        out.push(AddedPath {
            recorded: join_location(location, &key),
            outside: false,
        });
    }
    if !problems.is_empty() {
        return Err(add_files_refusal(&problems, files.len()));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_mapping_written_again_in_other_json_is_no_change() {
        let meta = |text: &str| json!({"properties": {NAME_MAPPING_KEY: text}});
        let one = r#"[{"field-id":1,"names":["id"]},{"field-id":2,"names":["name"]}]"#;
        // Other spacing and key order: the same mapping.
        let spaced =
            r#"[ { "names": ["id"], "field-id": 1 }, { "names": ["name"], "field-id": 2 } ]"#;
        assert_eq!(mapping_of(&meta(one)), mapping_of(&meta(spaced)));
        // A name added: a change.
        let more = r#"[{"field-id":1,"names":["id"]},{"field-id":2,"names":["name","label"]}]"#;
        assert_ne!(mapping_of(&meta(one)), mapping_of(&meta(more)));
        // None, and text that is not JSON, compared as they are.
        assert_eq!(mapping_of(&json!({"properties": {}})), None);
        assert_ne!(mapping_of(&meta("[oops")), mapping_of(&meta("[oops ")));
        assert_eq!(mapping_of(&meta("[oops")), mapping_of(&meta("[oops")));
        // A property that is not text is no mapping's absence.
        let number = json!({"properties": {NAME_MAPPING_KEY: 7}});
        assert_ne!(mapping_of(&number), None);
        assert_ne!(mapping_of(&number), mapping_of(&meta(one)));
    }
}
