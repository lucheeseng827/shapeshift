//! Adoption into a table at a URL (a resync, SPEC §5c): the object-store twin of
//! `shapeshift_iceberg::adopt_local_checked`, with the same rules and the same files.
//!
//! A rebuild at `<table>/resync/<name>` is made the table in one `overwrite` snapshot. What is
//! checked of it, and the snapshot itself, are the local adoption's own
//! ([`adoption_shape`], [`adoption_artifacts`], [`rewrite_tombstone_file`]); what differs is
//! where its files are:
//!
//! - **One at a time**: the lock (`metadata/adoption.lock`) and the marker
//!   (`metadata/adoption.json`) are created with the store's conditional create
//!   (`If-None-Match: *` on S3), as a commit's metadata file is: made only where there is none.
//! - **Every commit to a rebuild with a marker is refused**, at the commit
//!   ([`refuse_if_adopted`]: one `HEAD` before the metadata file is created, and one as its
//!   write opens). Only a rebuild makes that look ([`is_rebuild`]), as only a rebuild is
//!   adopted. The claim, the rebuild's next version published by the same conditional create,
//!   is what closes the gap between a step's look and its commit, as on a disk.
//! - **The commit** is the table's next metadata file, created only where there is none, after
//!   the snapshot's manifests and its tombstone file are in place. A refusal takes back what
//!   the adoption put; an outcome that cannot be told (an error after the store may have
//!   applied the write) keeps everything, marker included, and a run again reads the table to
//!   tell. Unlike a disk, a store may apply a write after it answered, so a commit whose
//!   answer was lost is never taken as not landed from a read just after it.
//! - **The clean-up** deletes the files the rebuild's metadata names and no snapshot of the
//!   table names (each under the rebuild, as recorded and as resolved), then the rebuild's
//!   `metadata/` with the marker last, with the adoption's record (`adopted.json`) beside its
//!   files. The lock goes as the run ends.
//!
//! A `file://` table is reached through the store's client, which follows links on the disk
//! under it: the local adoption, of a table named by its path, is the one that refuses them.
//!
//! Every function here blocks, as the rest of this crate's do: each call, and each undo as a
//! run stops, runs on a runtime of its own. Call them from outside an async runtime (from
//! `tokio::task::spawn_blocking` inside one): within one, starting a runtime panics.

use std::sync::Arc;

use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use uuid::Uuid;

use shapeshift_core::{Result, ShapeError};
use shapeshift_iceberg::{
    adopted_summary, adoption_artifacts, adoption_files, adoption_sequence, adoption_shape,
    adoption_snapshot_id, catalog_commit, check_tombstones_key, claimed_metadata, commit_identity,
    files_named, has_snapshot, judge_reload, main_snapshot, metadata_key, read_by_adoption,
    read_manifest_list, record_text, rewrite_tombstone_file, table_tombstones, this_host,
    tombstone_keys_named, under_base, AdoptCheck, AdoptSummary, AdoptionFiles, AdoptionMarker,
    AdoptionRead, AdoptionSnapshot, Anchors, CatalogBase, MetadataArtifacts, PriorTable, Reloaded,
    TableIdent, ADOPTED_RECORD, ADOPTION_LOCK, ADOPTION_MARKER,
};

use crate::catalog::{CatalogOptions, RestCatalog, Settled};
use crate::{
    block_on, build_store, catalog_manifest_list_key, child_key, client_err, get_bytes,
    get_opt_metadata, get_opt_text, is_plain_path, moved_on_in_store, publish_hint,
    publish_metadata, publish_metadata_unguarded, put_all, put_bytes, remove_all, run_bounded,
    sink_err, store_version, table_puts, CatalogConnection, NotCommitted, ObjectStoreIcebergSink,
    StoreFiles, TablePuts,
};

fn err(m: impl Into<String>) -> ShapeError {
    ShapeError::Sink(m.into())
}

/// Refuse a commit to a rebuild being adopted (its marker made), as every local commit is: the
/// adoption read it once its marker was, and adopts that. Asked of a rebuild only
/// ([`is_rebuild`]): no other table in a store is adopted, so none has a marker.
pub(crate) async fn refuse_if_adopted(
    store: &Arc<dyn ObjectStore>,
    base_key: &ObjPath,
) -> Result<()> {
    let marker = child_key(base_key, &format!("metadata/{ADOPTION_MARKER}"));
    match store.head(&marker).await {
        Err(object_store::Error::NotFound { .. }) => Ok(()),
        Ok(_) => Err(err(format!(
            "{base_key} is being adopted into its table (its marker {marker} is there), or its \
             adoption stopped short: nothing is committed to it. Run `sync adopt` to finish the \
             adoption"
        ))),
        Err(e) => Err(not_looked_for(base_key, &marker, &e)),
    }
}

/// Whether the table at `base_key` may be a rebuild: directly under a `resync/`, the only place
/// one is adopted from in a store (the adoption refuses any other before it makes a marker).
/// Only its writes look for an adoption's marker ([`refuse_if_adopted`]), and only its commits
/// for an adoption's record ([`take_back_if_adopted`]): a table elsewhere makes neither look,
/// and needs no access to either key. A table that merely lies in a directory named `resync`
/// pays both looks (a `HEAD` and a `GET` of keys not there), and is never refused or taken
/// back: only an adoption writes what they look for.
pub(crate) fn is_rebuild(base_key: &ObjPath) -> bool {
    let parts: Vec<String> = base_key.parts().map(|p| p.as_ref().to_string()).collect();
    parts.len() >= 2 && parts[parts.len() - 2] == "resync"
}

/// Take back a commit (of `version`, its metadata `bytes`) that landed in a rebuild after its
/// adoption claimed it, which the adoption therefore did not read. A step that looked for the
/// marker before the adoption made it can stall until the clean-up has removed the rebuild's
/// metadata, the adoption's claim among it, and then create the version it meant to. The
/// clean-up writes its record ([`ADOPTED_RECORD`]) before it removes any of that metadata, so
/// a commit whose create succeeds after it finds the record when it looks just after. The
/// record names the claim and what tells the commit the adoption read ([`read_by_adoption`]):
/// a commit it read (made before the claim, and found by the step only once the record was
/// written) is kept as committed, its files the table's now; one it did not read (past the
/// claim, or made again at the version it read once the clean-up removed that) has its metadata
/// file deleted, and is refused (its staged files go too; no snapshot of the table names them);
/// one the record cannot tell fails, and keeps its files and its metadata file. Only a rebuild
/// is looked at ([`is_rebuild`]): one `GET` of a key that is not there per commit. A look that
/// fails keeps the commit, its outcome unknown: a rebuild not adopted may have had it read by
/// an adoption begun since. A metadata file that could not be deleted keeps the commit's files
/// too (not `refused`), as that file still names them: the step fails, naming the file.
pub(crate) async fn take_back_if_adopted(
    store: &Arc<dyn ObjectStore>,
    base_key: &ObjPath,
    version: u64,
    bytes: &[u8],
) -> std::result::Result<(), NotCommitted> {
    let record = child_key(base_key, ADOPTED_RECORD);
    let key = child_key(base_key, &metadata_key(version));
    let unknown = |e: &dyn std::fmt::Display| NotCommitted {
        error: err(format!(
            "whether {base_key} was adopted while this commit ran cannot be told ({record} \
             could not be read: {e}): the commit of version {version} is kept, its outcome \
             unknown. The next step tells"
        )),
        refused: false,
    };
    let text = match store.get(&record).await {
        Ok(got) => got.bytes().await.map_err(|e| unknown(&e))?,
        Err(object_store::Error::NotFound { .. }) => return Ok(()),
        Err(e) => return Err(unknown(&e)),
    };
    match read_by_adoption(&text, version, bytes) {
        AdoptionRead::Read => {
            tracing::warn!(rebuild = %base_key, version,
                "the rebuild was adopted while this commit ran, and the adoption read it: it is \
                 kept, its files the table's");
            return Ok(());
        }
        AdoptionRead::Unknown => {
            return Err(NotCommitted {
                error: err(format!(
                    "{base_key} was adopted into its table while this commit ran (its record \
                     {record} is there), and whether the adoption read the commit of version \
                     {version} cannot be told: the record tells only the version the adoption \
                     read. The commit is kept, files and all, its outcome unknown. The table \
                     goes on from the rebuild as it was adopted"
                )),
                refused: false,
            })
        }
        AdoptionRead::NotRead => {}
    }
    // Gone already counts: the clean-up's removal of the metadata may have taken it too.
    match store.delete(&key).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Err(NotCommitted {
            error: err(format!(
                "{base_key} was adopted into its table while this commit ran (its record \
                 {record} is there), and the commit of version {version} is none the adoption \
                 read: it is taken back, and nothing of it lands. The table goes on from the \
                 rebuild as it was adopted"
            )),
            refused: true,
        }),
        Err(e) => Err(NotCommitted {
            error: err(format!(
                "{base_key} was adopted into its table while this commit ran (its record \
                 {record} is there), and the commit of version {version}, none the adoption \
                 read, could not be taken back ({e}): delete {key}. Its files are kept while \
                 that file names them. The table is not touched"
            )),
            refused: false,
        }),
    }
}

/// Why a commit is refused when its look for the marker fails. A store that refuses the look
/// itself is named as the likely cause: on S3, a role that may not list the bucket is answered
/// 403 for a key that is not there, so every commit to the table is refused until it may.
fn not_looked_for(base_key: &ObjPath, marker: &ObjPath, e: &object_store::Error) -> ShapeError {
    let hint = match e {
        object_store::Error::PermissionDenied { .. } => {
            ". The store refused the look: it needs read access to that key, and on S3 a key \
             that is not there is answered 403 rather than 404 without `s3:ListBucket` on the \
             bucket (see Upgrading in the changelog). Every table directly under a `resync/` is \
             taken for a rebuild, and looks"
        }
        _ => "",
    };
    err(format!(
        "whether {base_key} is being adopted cannot be told (its marker {marker} could not be \
         looked for: {e}): nothing is committed{hint}"
    ))
}

/// Why the rebuilds beside a table (`<url>/resync/`) cannot be read for its prune, which then
/// prunes nothing. A store that refuses the listing is named, as for the marker's look: a role
/// scoped to the table's `metadata/` and `data/` may not list `resync/`, and an empty listing
/// cannot be told from a refused one without it.
fn not_listed(url: &str, e: &object_store::Error) -> ShapeError {
    let hint = match e {
        object_store::Error::PermissionDenied { .. } => {
            ". The store refused the listing: on S3 it needs `s3:ListBucket` on that prefix, and \
             `s3:GetObject` under it (see Upgrading in the changelog)"
        }
        _ => "",
    };
    err(format!("{url}/resync cannot be listed: {e}{hint}"))
}

/// A table's place in a store: its URL as given (no trailing `/`), its store and its key. Every
/// call on it runs on a runtime of its own, which ends with it and closes the connections it
/// opened: the client's pool never sends on one from a runtime no longer driven (see
/// [`StoreFiles`] for why the files' reads have a client of their own).
struct Place {
    url: String,
    store: Arc<dyn ObjectStore>,
    key: ObjPath,
}

/// What a conditional create found.
enum Created {
    Made,
    /// Another file was there: what it holds.
    Taken(Vec<u8>),
}

impl Place {
    fn open(url: &str) -> Result<Place> {
        let (store, key) = build_store(url)?;
        Ok(Place {
            url: url.trim_end_matches('/').to_string(),
            store,
            key,
        })
    }

    fn at(&self, rel: &str) -> ObjPath {
        child_key(&self.key, rel)
    }

    fn url_of(&self, rel: &str) -> String {
        format!("{}/{rel}", self.url)
    }

    fn version(&self) -> Result<Option<u64>> {
        block_on(store_version(&self.store, &self.key))
    }

    /// The table, its current snapshot's manifests and all.
    fn load(&self) -> Result<Option<PriorTable>> {
        ObjectStoreIcebergSink::load_prior(&self.store, &self.key, &self.url)
    }

    /// Its metadata file of version `v`, if it is there.
    fn metadata_at(&self, v: u64) -> Result<Option<serde_json::Value>> {
        let rel = metadata_key(v);
        match self.get(&rel)? {
            Some(b) => serde_json::from_slice(&b)
                .map(Some)
                .map_err(|e| err(format!("{} cannot be read: {e}", self.url_of(&rel)))),
            None => Ok(None),
        }
    }

    /// Its current metadata, without its manifests.
    fn metadata(&self) -> Result<Option<serde_json::Value>> {
        block_on(async {
            let Some(v) = store_version(&self.store, &self.key).await? else {
                return Ok(None);
            };
            match get_opt_text(&self.store, &self.at(&metadata_key(v))).await? {
                Some(t) => serde_json::from_str(&t).map(Some).map_err(sink_err),
                None => Ok(None),
            }
        })
    }

    fn get(&self, rel: &str) -> Result<Option<Vec<u8>>> {
        block_on(async {
            match self.store.get(&self.at(rel)).await {
                Ok(r) => Ok(Some(r.bytes().await.map_err(client_err)?.to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(err(format!("{} cannot be read: {e}", self.url_of(rel)))),
            }
        })
    }

    fn exists(&self, rel: &str) -> Result<bool> {
        block_on(async {
            match self.store.head(&self.at(rel)).await {
                Ok(_) => Ok(true),
                Err(object_store::Error::NotFound { .. }) => Ok(false),
                Err(e) => Err(err(format!("{} cannot be read: {e}", self.url_of(rel)))),
            }
        })
    }

    /// Create `rel` holding `bytes`, only where there is none. An error after the store may
    /// have applied the put is read back: these exact bytes there are this put's. So `bytes`
    /// must be this attempt's alone, as every caller's are: the lock carries a run id of its
    /// own, the marker a tombstone file's name made fresh by each attempt, and the tombstone
    /// file is that name's.
    fn create(&self, rel: &str, bytes: Vec<u8>) -> Result<Created> {
        let key = self.at(rel);
        let url = self.url_of(rel);
        block_on(async {
            let opts = object_store::PutOptions {
                mode: object_store::PutMode::Create,
                ..Default::default()
            };
            let payload = bytes::Bytes::from(bytes);
            let e = match self
                .store
                .put_opts(&key, payload.clone().into(), opts)
                .await
            {
                Ok(_) => return Ok(Created::Made),
                Err(e) => e,
            };
            match self.store.get(&key).await {
                Ok(r) => {
                    let there = r.bytes().await.map_err(client_err)?;
                    Ok(if there[..] == payload[..] {
                        Created::Made
                    } else {
                        Created::Taken(there.to_vec())
                    })
                }
                Err(object_store::Error::NotFound { .. }) => {
                    Err(err(format!("{url} cannot be made: {e}")))
                }
                Err(e2) => Err(err(format!(
                    "{url} cannot be made ({e}), and cannot be read back ({e2})"
                ))),
            }
        })
    }

    /// Unconditional: whatever is at `rel` is written over. Under an adoption's marker key it is
    /// used only while the adoption's lock is held, so no other run writes the marker meanwhile.
    /// The lock is a file in the store, not state of this process, so this does not check it.
    fn put(&self, rel: &str, bytes: Vec<u8>) -> Result<()> {
        let url = self.url_of(rel);
        block_on(async {
            put_bytes(&self.store, &self.at(rel), bytes)
                .await
                .map_err(|e| err(format!("{url} cannot be written: {e}")))
        })
    }

    fn delete(&self, rel: &str) -> Result<()> {
        block_on(async {
            match self.store.delete(&self.at(rel)).await {
                Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(e) => Err(err(format!("{} cannot be deleted: {e}", self.url_of(rel)))),
            }
        })
    }
}

/// The table an adoption commits to: its place (in a store, at its location, where the
/// adoption's manifests and tombstone file are put), and what keeps its metadata.
struct Target {
    p: Place,
    keeper: Keeper,
}

enum Keeper {
    /// Its own metadata files and version hint, under its place.
    Files,
    /// A REST catalog: the table as the catalog loads it, and its commit the catalog's. (Its
    /// client boxed: a `Target` is moved whole, and the files' keeper holds nothing.)
    Catalog {
        catalog: Box<RestCatalog>,
        table: TableIdent,
        max_resends: u32,
    },
}

/// What a run again finds of the attempt its marker names, in the table as it loaded it.
enum Earlier {
    /// Its snapshot is the table's: the adoption is finished but for its clean-up.
    Landed,
    /// It may land yet (the table is where that attempt was built on): begun again as the same
    /// snapshot onto the same base, so that of the two commits at most one lands.
    MayLand,
    /// It never can (`main` moved past where it was built on, on another line): begun afresh.
    Never,
    /// Cannot be told: refused, saying why.
    Untold(String),
}

/// What the table, read after this run's commit was refused, says of an earlier attempt's.
enum AfterRefusal {
    /// It landed: the table as read, holding its snapshot.
    Landed(serde_json::Value),
    /// It never can.
    Never,
    /// It may land yet, or it cannot be told: why.
    Unknown(String),
}

/// Whose commit a run again's snapshot in the table is: the same snapshot, sent by this run and
/// by the attempt its marker names, each with a manifest list of its own.
enum Whose {
    Own,
    /// The earlier attempt's, which landed late.
    Earlier,
    /// Cannot be told: why.
    Untold(String),
}

impl Target {
    fn files(p: Place) -> Target {
        Target {
            p,
            keeper: Keeper::Files,
        }
    }

    /// The table as what is refused names it.
    fn name(&self) -> String {
        match &self.keeper {
            Keeper::Files => self.p.url.clone(),
            Keeper::Catalog { table, .. } => format!("{table} (at {})", self.p.url),
        }
    }

    /// Its current metadata; `None` with no table. A catalog's table that moved from the place
    /// this adoption found it at is refused: its files, and the adoption's, are there.
    fn metadata(&self) -> Result<Option<serde_json::Value>> {
        let (catalog, table) = match &self.keeper {
            Keeper::Files => return self.p.metadata(),
            Keeper::Catalog { catalog, table, .. } => (catalog, table),
        };
        let Some(loaded) = block_on(catalog.load(table))? else {
            return Ok(None);
        };
        let at = loaded.metadata["location"]
            .as_str()
            .unwrap_or_default()
            .trim_end_matches('/');
        if at != self.p.url {
            return Err(err(format!(
                "the catalog's {table} is at {at} now, not at {} where this adoption found it: \
                 nothing more is done. Run `sync adopt` again",
                self.p.url
            )));
        }
        Ok(Some(loaded.metadata))
    }

    /// The table, its current snapshot's manifests and all (version 0 in a catalog, which
    /// numbers its own metadata files).
    fn load(&self) -> Result<Option<PriorTable>> {
        if let Keeper::Files = self.keeper {
            return self.p.load();
        }
        let Some(metadata) = self.metadata()? else {
            return Ok(None);
        };
        let manifests = match main_snapshot(&metadata) {
            None => Vec::new(),
            Some(_) => {
                let key = catalog_manifest_list_key(&metadata, &self.p.url, &self.p.key)?;
                let store = self.p.store.clone();
                read_manifest_list(&block_on(async move { get_bytes(&store, &key).await })?)?
            }
        };
        Ok(Some(PriorTable {
            metadata,
            version: 0,
            manifests,
        }))
    }

    /// Its version as a summary gives it: none in a catalog.
    fn version(&self) -> Result<Option<u64>> {
        match self.keeper {
            Keeper::Files => Ok(Some(self.p.version()?.unwrap_or_default())),
            Keeper::Catalog { .. } => Ok(None),
        }
    }

    /// Where its recorded paths are read: every place its metadata names on a disk or in a
    /// store; under its location (or where a path says) in a catalog, as its own writes read it.
    fn anchors(&self, meta: &serde_json::Value) -> Anchors {
        match self.keeper {
            Keeper::Files => Anchors::of(meta),
            Keeper::Catalog { .. } => Anchors::at(&self.p.url),
        }
    }

    /// What an adoption loading `table` is built on, as its marker records it: the table's
    /// version, or in a catalog `main` and the table's `table-uuid`.
    fn base(&self, table: &PriorTable) -> Result<(u64, Option<CatalogBase>)> {
        match self.keeper {
            Keeper::Files => Ok((table.version, None)),
            Keeper::Catalog { .. } => {
                let uuid = table.metadata["table-uuid"]
                    .as_str()
                    .ok_or_else(|| err(format!("{} has no table-uuid", self.name())))?;
                Ok((
                    0,
                    Some(CatalogBase {
                        main: main_snapshot(&table.metadata),
                        uuid: uuid.to_string(),
                    }),
                ))
            }
        }
    }

    /// The version a commit of `art` made, as a summary gives it: none in a catalog.
    fn committed_version(&self, art_version: u64) -> Option<u64> {
        match self.keeper {
            Keeper::Files => Some(art_version),
            Keeper::Catalog { .. } => None,
        }
    }

    /// What became of the attempt `m` names, in `table` as this run loaded it.
    fn judge_earlier(&self, table: &PriorTable, m: &AdoptionMarker, rebuild_base: &str) -> Earlier {
        let what_to_do = format!(
            "Read the table's history: if it was adopted, delete the rebuild's `metadata/`; if \
             not, delete `metadata/{ADOPTION_MARKER}` and adopt again"
        );
        match (&self.keeper, &m.catalog_base) {
            (Keeper::Files, None) if has_snapshot(&table.metadata, m.snapshot_id) => {
                Earlier::Landed
            }
            (Keeper::Files, None) if table.version == m.base_version => Earlier::MayLand,
            (Keeper::Files, None) => Earlier::Untold(format!(
                "an adoption of the rebuild at {rebuild_base} was begun at the table's version {}, \
                 and the table is at {} without that adoption's snapshot {} in its history: \
                 whether it landed is not known here (an expiry may have removed it). {what_to_do}",
                m.base_version, table.version, m.snapshot_id
            )),
            (Keeper::Catalog { .. }, Some(b)) => {
                let uuid = table.metadata["table-uuid"].as_str().unwrap_or_default();
                let another = || {
                    Earlier::Untold(format!(
                        "an adoption of the rebuild at {rebuild_base} was begun into the table \
                         {}, and the catalog's table by that name is another now (its \
                         table-uuid {uuid}): whether that adoption's snapshot {} landed in the \
                         one it began on is not known here. {what_to_do}",
                        b.uuid, m.snapshot_id
                    ))
                };
                if b.is_another(&table.metadata) {
                    return another();
                }
                match judge_reload(&table.metadata, m.snapshot_id, b.main) {
                    Reloaded::Committed => Earlier::Landed,
                    Reloaded::Refused => Earlier::Never,
                    Reloaded::Unknown if main_snapshot(&table.metadata) == b.main => {
                        Earlier::MayLand
                    }
                    // `judge_reload` asks nothing of the uuid (told above); were it to find
                    // another table, it is said as one.
                    Reloaded::Replaced => another(),
                    Reloaded::Unknown => Earlier::Untold(format!(
                        "an adoption of the rebuild at {rebuild_base} was begun with the table's \
                         `main` at {}, and `main` is at {} now without that adoption's snapshot \
                         {}, and the history between the two is no longer all there (an expiry \
                         may have removed it): whether it landed is not known here. {what_to_do}",
                        shown(b.main),
                        shown(main_snapshot(&table.metadata)),
                        m.snapshot_id
                    )),
                }
            }
            (Keeper::Files, Some(_)) => Earlier::Untold(format!(
                "an adoption of the rebuild at {rebuild_base} was begun through a REST catalog \
                 (its marker records the table's `main`, not a version): adopt it into the table \
                 the catalog names, with a spec whose `output.catalog` names it, or {}",
                what_to_do.to_lowercase()
            )),
            (Keeper::Catalog { .. }, None) => Earlier::Untold(format!(
                "an adoption of the rebuild at {rebuild_base} was begun at a table's version, not \
                 through a REST catalog: adopt it into the table at its path or URL, or {}",
                what_to_do.to_lowercase()
            )),
        }
    }

    /// After this run's commit (of `snapshot_id`, wanting version `version` on a disk or in a
    /// store, or onto `base` in a catalog) was refused: what the table says of an earlier
    /// attempt's commit of the same snapshot. In a store, that version is read: holding the
    /// snapshot, it landed; another writer's, it never can; not there, it may yet. In a catalog,
    /// the table is loaded again and judged as a lost answer is.
    fn after_refusal(
        &self,
        snapshot_id: i64,
        version: u64,
        base: Option<&CatalogBase>,
    ) -> AfterRefusal {
        let Keeper::Catalog { .. } = self.keeper else {
            return match self.p.metadata_at(version) {
                Ok(Some(m)) if has_snapshot(&m, snapshot_id) => AfterRefusal::Landed(m),
                Ok(Some(_)) => AfterRefusal::Never,
                Ok(None) => AfterRefusal::Unknown(format!(
                    "it may land yet as version {version}: nothing is at that version yet"
                )),
                Err(e) => AfterRefusal::Unknown(format!(
                    "it may land yet as version {version}: that version cannot be read ({e})"
                )),
            };
        };
        let meta = match self.metadata() {
            Ok(Some(m)) => m,
            Ok(None) => {
                return AfterRefusal::Unknown(
                    "whether it landed cannot be told: the catalog has no such table now".into(),
                )
            }
            Err(e) => {
                return AfterRefusal::Unknown(format!(
                    "whether it landed cannot be told: the table cannot be loaded ({e})"
                ))
            }
        };
        // Another table by that name now: the earlier attempt's commit, sent to the one the
        // adoption began on, may be in that one (renamed, or dropped with its files kept).
        let uuid = meta["table-uuid"].as_str().unwrap_or_default();
        let another = || {
            AfterRefusal::Unknown(format!(
                "whether it landed cannot be told: the catalog's table by that name is another \
                 now (its table-uuid {uuid}, not {})",
                base.map_or("the one the adoption began on", |b| b.uuid.as_str())
            ))
        };
        if base.is_some_and(|b| b.is_another(&meta)) {
            return another();
        }
        let base_main = base.and_then(|b| b.main);
        match judge_reload(&meta, snapshot_id, base_main) {
            Reloaded::Committed => AfterRefusal::Landed(meta),
            Reloaded::Refused => AfterRefusal::Never,
            // `judge_reload` asks nothing of the uuid (told above); were it to find another
            // table, it is said as one.
            Reloaded::Replaced => another(),
            Reloaded::Unknown => AfterRefusal::Unknown(format!(
                "it may land yet: the table's `main` is at {}, and its history does not tell \
                 whether it moved past {} on another line",
                shown(main_snapshot(&meta)),
                shown(base_main)
            )),
        }
    }

    /// Whose commit of `snapshot_id` the table holds, once this run's is taken as landed: the
    /// snapshot names this run's manifest list (`own_list`) or another, the earlier attempt's.
    /// `read` is the table as the run read it then, if it did. A catalog's is loaded otherwise:
    /// it settles a lost answer by the snapshot's id alone. A store's commit that went through is
    /// this run's, its version created by this run. `base` is what the adoption was built on, in
    /// a catalog: a table by that name with another `table-uuid` is another table, and tells
    /// nothing of either attempt.
    fn whose(
        &self,
        read: Option<serde_json::Value>,
        base: Option<&CatalogBase>,
        snapshot_id: i64,
        own_list: &str,
    ) -> Whose {
        let meta = match (read, &self.keeper) {
            (Some(m), _) => m,
            (None, Keeper::Files) => return Whose::Own,
            (None, Keeper::Catalog { .. }) => match self.metadata() {
                Ok(Some(m)) => m,
                Ok(None) => return Whose::Untold("the catalog has no such table now".into()),
                Err(e) => return Whose::Untold(format!("the table cannot be loaded ({e})")),
            },
        };
        if let Some(base) = base {
            if base.is_another(&meta) {
                return Whose::Untold(format!(
                    "the catalog's table by that name is another now (its `table-uuid` is not \
                     {})",
                    base.uuid
                ));
            }
        }
        let list = meta["snapshots"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|s| s["snapshot-id"].as_i64() == Some(snapshot_id))
            .and_then(|s| s["manifest-list"].as_str());
        // Its file's name, made afresh by each attempt, whatever the path is spelled as
        // (`file:/` or `file:///`, a store's scheme as the catalog writes it). This holds a
        // catalog to keeping the name a commit gives the list, as the REST protocol has it do.
        // One that renamed it would have this run's commit judged an earlier attempt's: the
        // adoption finishes as that one, its rows the same, and nothing is lost.
        let name = |p: &str| p.rsplit('/').next().unwrap_or(p).to_string();
        match list {
            Some(l) if name(l) == name(own_list) => Whose::Own,
            Some(_) => Whose::Earlier,
            None => Whose::Untold("the table does not hold the snapshot now".into()),
        }
    }

    /// The adoption's commit of `art`, built on the table as loaded (`loaded`, its metadata).
    fn commit(
        &self,
        art: MetadataArtifacts,
        loaded: &serde_json::Value,
    ) -> std::result::Result<(), Failed> {
        match &self.keeper {
            Keeper::Files => commit(&self.p, art),
            Keeper::Catalog {
                catalog,
                table,
                max_resends,
            } => commit_through_catalog(&self.p, catalog, table, *max_resends, art, loaded),
        }
    }

    /// Why a commit known not to have landed was refused (`e`), the table having been at
    /// `table` as the adoption loaded it.
    fn refused(&self, e: ShapeError, table: &PriorTable) -> ShapeError {
        match self.keeper {
            Keeper::Files => moved_on_in_store(e, table.version, &self.p.store, &self.p.key),
            // The catalog's refusal says it: a conflict (409, or `main` moved meanwhile), or
            // another refusal as the catalog gave it.
            Keeper::Catalog { .. } => e,
        }
    }
}

/// A snapshot as a message shows `main`: its id, or `none`.
fn shown(id: Option<i64>) -> String {
    id.map_or_else(|| "none".to_string(), |id| id.to_string())
}

/// The table `table` (`namespace.name`) in the REST catalog `conn`, as an adoption's target: its
/// place at the location the catalog gives it.
fn catalog_target(
    conn: &CatalogConnection,
    table: &str,
    options: CatalogOptions,
) -> Result<Target> {
    let ident = TableIdent::parse(table)?;
    let (catalog, loaded) = {
        let ident = &ident;
        block_on(async move {
            let catalog = RestCatalog::connect(conn, options.timeout).await?;
            let loaded = catalog.load(ident).await?;
            Ok((catalog, loaded))
        })?
    };
    let loaded = loaded.ok_or_else(|| {
        err(format!(
            "the catalog at {} has no table {ident}",
            conn.uri.trim().trim_end_matches('/')
        ))
    })?;
    let location = loaded.metadata["location"]
        .as_str()
        .ok_or_else(|| err(format!("the catalog's {ident} has no location")))?;
    // A plain path would be opened as a directory on this machine, not where the catalog's own
    // writes put the table's files: refused, as `sync --into` refuses it. Spark's `s3a://` is S3.
    if !crate::is_object_url(&crate::same_store(location)) {
        return Err(err(format!(
            "the catalog gives {ident} the location {location}, a path on this machine: a \
             resync of a catalog's table needs a location that is a URL (`s3://`, `gs://`, \
             `az://`, `file:/`)"
        )));
    }
    Ok(Target {
        p: Place::open(location)?,
        keeper: Keeper::Catalog {
            catalog: Box::new(catalog),
            table: ident,
            max_resends: options.max_resends,
        },
    })
}

/// Make the table at `table_url` the rebuild at `rebuild_url` (under its `resync/`), in one
/// snapshot: [`adopt_in_store_checked`] with no check of the caller's.
pub fn adopt_in_store(table_url: &str, rebuild_url: &str) -> Result<AdoptSummary> {
    adopt_in_store_checked(table_url, rebuild_url, &|_, _| Ok(()))
}

/// The object-store twin of `shapeshift_iceberg::adopt_local_checked`, with the same rules (see
/// the module's documentation): the caller's `check` is run on the state the adoption reads,
/// once its marker keeps the rebuild's steps out.
pub fn adopt_in_store_checked(
    table_url: &str,
    rebuild_url: &str,
    check: AdoptCheck<'_>,
) -> Result<AdoptSummary> {
    adopt_places(Place::open(table_url)?, Place::open(rebuild_url)?, check)
}

/// [`adopt_in_store_checked`] for `table` (`namespace.name`) in the REST catalog `catalog`, its
/// rebuild at `rebuild_url` (`<location>/resync/<name>`, the location as the catalog gives it):
/// the same rules and the same snapshot, its commit and every read of the table through the
/// catalog. The marker records the table's `main` and `table-uuid` in place of a version
/// ([`CatalogBase`]), by which a run again judges an earlier attempt's commit, as a commit whose
/// answer was lost is judged.
pub fn adopt_in_catalog_checked(
    catalog: &CatalogConnection,
    table: &str,
    rebuild_url: &str,
    check: AdoptCheck<'_>,
) -> Result<AdoptSummary> {
    adopt_in_catalog_with(
        catalog,
        table,
        rebuild_url,
        check,
        CatalogOptions::default(),
    )
}

/// [`adopt_in_catalog_checked`] with how long one catalog call may take and how many times a
/// commit whose answer was lost is sent again.
pub(crate) fn adopt_in_catalog_with(
    catalog: &CatalogConnection,
    table: &str,
    rebuild_url: &str,
    check: AdoptCheck<'_>,
    options: CatalogOptions,
) -> Result<AdoptSummary> {
    let target = catalog_target(catalog, table, options)?;
    adopt_into(target, Place::open(rebuild_url)?, check)
}

/// Make the rebuild's table at `rebuild_url` with the schema of `table` (a catalog's table, its
/// metadata as loaded): its current schema, its default partition spec and sort order, and its
/// format version, with no snapshot, a `table-uuid` of its own and `rebuild_url` as its
/// location. A catalog may number a new table's columns its own way, and a rebuild made from the
/// spec could give its columns other ids than the table's; made this way, its writes take the
/// table's ids by name, as every write to a table with a schema does. Made only where no table
/// is: `false` when one is there (made by another first step meanwhile), which is left as it is.
pub fn make_rebuild_like(rebuild_url: &str, table: &serde_json::Value) -> Result<bool> {
    let p = Place::open(rebuild_url)?;
    let bytes = serde_json::to_vec(&rebuild_metadata_like(&p.url, table)?).map_err(sink_err)?;
    block_on(async {
        match publish_metadata(&p.store, &p.key, 1, bytes).await {
            Ok(()) => {
                publish_hint(&p.store, &p.key, 1).await;
                Ok(true)
            }
            Err(nc) if nc.refused => Ok(false),
            Err(nc) => Err(nc.error),
        }
    })
}

/// [`make_rebuild_like`]'s first metadata, at `location`.
fn rebuild_metadata_like(location: &str, table: &serde_json::Value) -> Result<serde_json::Value> {
    let format = table["format-version"].as_i64().unwrap_or(1);
    if format != 2 {
        return Err(err(format!(
            "the table is of Iceberg format version {format}: a rebuild is made of a table of \
             format version 2 in this build"
        )));
    }
    let current = |list: &str, id_key: &str, current_key: &str| {
        let id = &table[current_key];
        table[list]
            .as_array()
            .and_then(|l| l.iter().find(|e| &e[id_key] == id))
            .cloned()
            .ok_or_else(|| {
                err(format!(
                    "the table's {current_key} {id} is not in its {list}"
                ))
            })
    };
    let schema = current("schemas", "schema-id", "current-schema-id")?;
    // Required of format version 2: one missing would be written as `null`, and the rebuild
    // read as no table further on.
    let last_column_id = table["last-column-id"].as_i64().ok_or_else(|| {
        err(
            "the table's metadata has no `last-column-id`, which format version 2 requires: a \
             rebuild is not made of it",
        )
    })?;
    let spec = current("partition-specs", "spec-id", "default-spec-id")?;
    // A table with no sort order is unsorted (order 0).
    let order = match table["default-sort-order-id"].as_i64() {
        Some(_) => current("sort-orders", "order-id", "default-sort-order-id")?,
        None => serde_json::json!({ "order-id": 0, "fields": [] }),
    };
    let last_partition_id = table["last-partition-id"].as_i64().unwrap_or_else(|| {
        spec["fields"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|f| f["field-id"].as_i64())
            .max()
            .unwrap_or(999)
    });
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    Ok(serde_json::json!({
        "format-version": 2,
        "table-uuid": Uuid::new_v4().to_string(),
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": now_ms,
        "last-column-id": last_column_id,
        "current-schema-id": schema["schema-id"],
        "schemas": [schema],
        "default-spec-id": spec["spec-id"],
        "partition-specs": [spec],
        "last-partition-id": last_partition_id,
        "default-sort-order-id": order["order-id"],
        "sort-orders": [order],
        "properties": {},
        "current-snapshot-id": -1,
        "refs": {},
        "snapshots": [],
        "statistics": [],
        "snapshot-log": [],
        "metadata-log": [],
    }))
}

/// Whether `rebuild_url` is a rebuild's place beside the table at `table_url`: directly under its
/// `resync/` as written (`<table>/resync/<name>`), and as the store keys both, where a URL's
/// fragment (`#…`) or query (`?…`) is no part of the key and a name's `%2F` is a `/`. A rebuild
/// whose key is not the table's own followed by `resync/<name>` is refused before anything is
/// read or written there: its writes would land elsewhere (with a fragment, on the table's own
/// key), not where the table's prune and its adoption look. So is one whose URL's name holds a
/// `#` or a `?`: keyed without it, two names would be one rebuild. A plain path (from `/`)
/// keeps both as characters of its names.
pub fn check_rebuild_place(table_url: &str, rebuild_url: &str) -> Result<()> {
    check_places(&Place::open(table_url)?, &Place::open(rebuild_url)?)
}

/// [`check_rebuild_place`] of places already open.
fn check_places(table_p: &Place, rebuild_p: &Place) -> Result<()> {
    let (base, rebuild_base) = (&table_p.url, &rebuild_p.url);
    // Under the table's `resync/`, as written: its files are the table's to delete once it is
    // adopted (a store has no links to resolve, and a URL is compared as given). One name deep,
    // where the table's prune looks for rebuilds (a deeper one's unread log would not be held).
    let one_deep = rebuild_base
        .strip_prefix(&format!("{base}/resync/"))
        .map(|n| n.trim_end_matches('/'))
        .is_some_and(|n| !n.is_empty() && !n.contains('/'));
    // And as the store reads the key, where a name's `%2F` is a `/`, and a fragment or query
    // is dropped: the depth [`is_rebuild`] tells a rebuild's writes by, so every one adopted
    // makes the looks that guard it, and the key its steps write under.
    let parts = |k: &ObjPath| {
        k.parts()
            .map(|p| p.as_ref().to_string())
            .collect::<Vec<_>>()
    };
    let (t, r) = (parts(&table_p.key), parts(&rebuild_p.key));
    let one_deep =
        one_deep && r.len() == t.len() + 2 && r.starts_with(&t) && is_rebuild(&rebuild_p.key);
    // A URL's name with a fragment or a query is keyed without it: `r#1` and `r#2` would be one
    // rebuild (`resync/r`) under two names. In a plain path (one from `/`, told as `build_store`
    // tells it), `#` and `?` are characters of the name, kept in the key.
    let own_name = is_plain_path(rebuild_base) || !rebuild_base.contains(['#', '?']);
    if !under_base(&format!("{base}/resync"), rebuild_base) || !one_deep || !own_name {
        return Err(err(format!(
            "the rebuild at {rebuild_base} is not directly under the table's `resync/` \
             ({base}/resync) as the store keys it: rebuild it at `{base}/resync/<name>`, a name \
             of its own, with no `#` or `?` in either URL (a plain path from `/` may hold them)"
        )));
    }
    Ok(())
}

/// What an attempt that never lands leaves in the table, said when that is known (begun afresh,
/// or a run again's commit landed). Its manifests and manifest list are named afresh by every
/// attempt, and a marker names no file it deletes in the table (a name it gives is never
/// written or deleted there): they stay, named by no snapshot, as a writer's whose commit's
/// answer was lost leaves its own.
const ORPHANS: &str = "What it put under the table's `metadata/` is left, named by no \
     snapshot: its manifest list (`snap-<snapshot>-1-*.avro`, not the one a snapshot names), \
     its manifests and its tombstone file, if it wrote them. An orphan-file clean of the table \
     (one that deletes only files no snapshot names, older than any write still running) \
     removes them";

/// The adoption finished by the commit of the earlier attempt its marker (`begun`) names, which
/// landed, as this run's (`marker`) never can: the clean-up, and the summary of an adoption
/// finished earlier. This run's own files are the caller's: dropped, or left and said.
fn finish_as_earlier(
    target: &Target,
    rebuild_p: &Place,
    begun: Option<&AdoptionMarker>,
    marker: &AdoptionMarker,
    snapshot_id: i64,
    version: u64,
) -> AdoptSummary {
    // Its record carries the claim the earlier attempt read under, as its marker gave it (this
    // attempt's, made after, would tell a commit the earlier one read as unknown). A marker with
    // none (an older build's) gives this attempt's: every claim is past what was read.
    let landed = match begun.filter(|m| m.claimed.is_some()) {
        Some(m) => AdoptionMarker {
            claimed: m.claimed,
            claimed_uuid: m.claimed_uuid.clone(),
            claimed_from: m.claimed_from.clone(),
            ..marker.clone()
        },
        None => marker.clone(),
    };
    // The marker on disk holds this attempt's claim (written as it began): the landed one goes
    // over it first, so a clean-up that stops before its own rewrite leaves the claim a run
    // again records. A plain put, as nothing removes the marker meanwhile: this run holds the
    // adoption's lock (`_lock`) from before it read the marker to its return, and only an
    // adoption's clean-up removes one (a step of the rebuild refuses while it is there). This
    // run's own `undo`, dropped by the caller, never removes it (a run again's marker is the
    // earlier attempt's, `undo.marker` false), and its clean-up runs below. One an operator
    // deletes by hand, the lock taken from under a live run, is put back, and its clean-up,
    // here or by the next run, removes it.
    //
    // A put that fails does not stop the clean-up: one that finishes records the landed claim
    // all the same, and rewrites the marker with it once the files are dropped. Stopping here
    // instead would leave this attempt's claim on disk for every run after, as the marker it
    // reads. A clean-up that stops before its rewrite says so, as the record the next run writes
    // then names this attempt's claim: a commit that lands in the rebuild after that may be told
    // as unknown (kept, and said) where the landed claim would tell it read or not.
    let unput = rebuild_p
        .put(&marker_key(), landed.text().into_bytes())
        .err();
    if let Some(e) = &unput {
        tracing::warn!(error = %e,
            "the adoption's marker could not be given the landed attempt's claim: a clean-up \
             that stops before rewriting it leaves this attempt's");
    }
    let c = clean_up(target, rebuild_p, &landed);
    let clean_up_stopped = match (c.stopped, unput) {
        (Some(why), Some(e)) => Some(format!(
            "{why}. The adoption's marker could not be given the landed attempt's claim ({e}), \
             and may hold this run's: the record the next `sync adopt` writes would name it, and \
             a commit that lands in the rebuild after that may be told as unknown (kept, and \
             said) rather than as read or not"
        )),
        (stopped, _) => stopped,
    };
    AdoptSummary {
        snapshot_id,
        version: target.committed_version(version),
        files_dropped: c.dropped,
        finished_earlier: true,
        clean_up_stopped,
        files_left: c.left,
        ..AdoptSummary::default()
    }
}

/// [`adopt_in_store_checked`] of places already open (a test opens one on a store of its own).
fn adopt_places(table_p: Place, rebuild_p: Place, check: AdoptCheck<'_>) -> Result<AdoptSummary> {
    adopt_into(Target::files(table_p), rebuild_p, check)
}

/// The adoption into `target`, a table on a disk or in a store, or in a catalog (see the module's
/// documentation).
fn adopt_into(target: Target, rebuild_p: Place, check: AdoptCheck<'_>) -> Result<AdoptSummary> {
    let table_p = &target.p;
    check_places(table_p, &rebuild_p)?;
    let (base, rebuild_base) = (table_p.url.clone(), rebuild_p.url.clone());
    // A catalog's table was loaded to find where it is.
    if matches!(target.keeper, Keeper::Files) && table_p.version()?.is_none() {
        return Err(err(format!(
            "no Iceberg table at {base} (no metadata/version-hint.text or metadata)"
        )));
    }
    if let Some(done) = finished_before(&target, &rebuild_p)? {
        return Ok(done);
    }
    if rebuild_p.version()?.is_none() && !rebuild_p.exists(&marker_key())? {
        return Err(err(format!(
            "the rebuild at {rebuild_base} cannot be read: it has no table"
        )));
    }

    let _lock = Lock::take(&rebuild_p)?;
    let table = target
        .load()?
        .ok_or_else(|| err(format!("no Iceberg table at {}", target.name())))?;
    let begun = read_marker(&rebuild_p)?;
    // A run again: what became of the attempt its marker names. Begun afresh (that attempt can
    // never land), this run's marker replaces it, and goes if the run stops before its commit.
    let mut afresh = false;
    let snapshot_id = match &begun {
        None => adoption_snapshot_id(),
        Some(m) => match target.judge_earlier(&table, m, &rebuild_base) {
            Earlier::Landed => {
                let c = clean_up(&target, &rebuild_p, m);
                return Ok(AdoptSummary {
                    snapshot_id: m.snapshot_id,
                    version: target.committed_version(table.version),
                    files_dropped: c.dropped,
                    finished_earlier: true,
                    clean_up_stopped: c.stopped,
                    files_left: c.left,
                    ..AdoptSummary::default()
                });
            }
            Earlier::MayLand => m.snapshot_id,
            Earlier::Never => {
                tracing::warn!(rebuild = %rebuild_base, snapshot = m.snapshot_id,
                    "an earlier attempt of this adoption never landed, and never can (the \
                     table's `main` moved past where it began, on another line): it is begun \
                     afresh from the table as it is. {ORPHANS}");
                afresh = true;
                adoption_snapshot_id()
            }
            Earlier::Untold(why) => return Err(err(why)),
        },
    };
    let (base_version, catalog_base) = target.base(&table)?;
    // Its tombstone file's name, made fresh by this attempt (see the local adoption: a name a
    // marker gives is never written or deleted).
    let tombstones_key = format!("metadata/tombstones-{}.puffin", Uuid::new_v4());
    if let Some(earlier) = begun.as_ref().and_then(|m| m.tombstones_key.as_deref()) {
        if !tombstone_keys_named(&table.metadata).contains(earlier) && table_p.exists(earlier)? {
            tracing::warn!(file = %table_p.url_of(earlier),
                "an earlier attempt of this adoption may have written this tombstone file, which \
                 no snapshot of the table names yet: it is left (it is not known to be that \
                 attempt's, and that attempt may land yet). Once no adoption into the table is \
                 running, one that no snapshot names is an orphan");
        }
    }
    // Begun again, the earlier attempt's claim is carried until this one's is made (see the
    // local adoption).
    let marker = AdoptionMarker {
        snapshot_id,
        base_version,
        files_dropped: false,
        tombstones_key: Some(tombstones_key.clone()),
        claimed: begun.as_ref().and_then(|m| m.claimed),
        claimed_uuid: begun.as_ref().and_then(|m| m.claimed_uuid.clone()),
        claimed_from: begun.as_ref().and_then(|m| m.claimed_from.clone()),
        catalog_base: catalog_base.clone(),
    };
    match &begun {
        None => create_marker(&rebuild_p, &marker)?,
        Some(_) => rebuild_p.put(&marker_key(), marker.text().into_bytes())?,
    }
    // A run again keeps its marker whatever stops it before its commit: the earlier attempt's
    // commit, whose answer was lost, may still land, and the marker is what finishes it then.
    // Begun afresh, the marker is this run's own.
    let mut undo = Undo {
        table: table_p,
        rebuild: &rebuild_p,
        snapshot_id,
        marker: begun.is_none() || afresh,
        earlier: begun.is_some() && !afresh,
        tombstones: None,
    };
    // The claim, then the marker says it: the record carries it on, and a commit that lands
    // after the clean-up is told by it whether this adoption read it.
    let (claimed, claimed_uuid, claimed_from) = claim(&rebuild_p)?;
    let marker = AdoptionMarker {
        claimed: Some(claimed),
        claimed_uuid,
        claimed_from,
        ..marker
    };
    rebuild_p.put(&marker_key(), marker.text().into_bytes())?;

    let rebuild = rebuild_p
        .load()
        .map_err(|e| err(format!("the rebuild at {rebuild_base} cannot be read: {e}")))?
        .ok_or_else(|| err(format!("the rebuild at {rebuild_base} has no table")))?;
    if rebuild.metadata["current-snapshot-id"]
        .as_i64()
        .map_or(true, |id| id < 0)
    {
        return Err(err(format!(
            "the rebuild at {rebuild_base} has no snapshot: nothing to adopt"
        )));
    }
    check(&rebuild.metadata, &table.metadata).map_err(err)?;
    let tables = StoreFiles::open(&base, target.anchors(&table.metadata))?;
    let rebuilds = StoreFiles::open(&rebuild_base, Anchors::of(&rebuild.metadata))?;
    let shape = adoption_shape(&table, &rebuild)?;
    // Equality deletes are refused here, as by every merge.
    let old = adoption_files(&tables, &table)?;
    let new = adoption_files(&rebuilds, &rebuild)?;
    check_paths(table_p, &rebuild_p, &tables, &rebuilds, &new)?;

    let seq = adoption_sequence(&table)?;
    // The rebuild's tombstones, written again as a file of the table's, stamped with this
    // snapshot. Held whole in memory while written, as on a disk: a store's conditional create
    // is one put.
    let tombstones = match table_tombstones(&rebuild.metadata)? {
        Some(t) => {
            check_tombstones_key(&t.key)?;
            let from = rebuild_p.url_of(&t.key);
            let bytes = rebuild_p.get(&t.key)?.ok_or_else(|| {
                err(format!(
                    "the rebuild's tombstone file {from} is not there: nothing is adopted"
                ))
            })?;
            let mut out = Vec::new();
            let written =
                rewrite_tombstone_file(&from, bytes, &tombstones_key, snapshot_id, seq, &mut out)?;
            match table_p.create(&tombstones_key, out)? {
                Created::Made => undo.tombstones = Some(tombstones_key.clone()),
                Created::Taken(_) => {
                    return Err(err(format!(
                        "{} is there already, and is not this adoption's: nothing is adopted",
                        table_p.url_of(&tombstones_key)
                    )))
                }
            }
            Some(written)
        }
        None => None,
    };
    let art = adoption_artifacts(&AdoptionSnapshot {
        base: &base,
        table: &table,
        shape: &shape,
        old: &old,
        new: &new,
        snapshot_id,
        seq,
        tombstones: tombstones.as_ref(),
    })?;
    let version = art.version;
    // The rebuild as read is what is adopted (a last guard: the claim keeps steps out).
    match rebuild_p.version() {
        Ok(Some(now)) if now == rebuild.version => {}
        now => {
            return Err(ShapeError::Conflict(format!(
                "the rebuild at {rebuild_base} moved from version {} to {} while it was being \
                 adopted: nothing was committed. Run `sync adopt` again",
                rebuild.version,
                match now {
                    Ok(Some(v)) => v.to_string(),
                    Ok(None) => "none".to_string(),
                    Err(e) => format!("one that cannot be read ({e})"),
                }
            )))
        }
    }
    // This run's manifest list, named afresh: whose commit the snapshot in the table is, once it
    // is there, is told by it (an earlier attempt's names its own).
    let own_list = art.manifest_list_key.clone();
    // The table as read after a commit whose outcome was unknown, holding the snapshot.
    let mut read_after = None;
    // A catalog's table by the name that is not the one this adoption was built on.
    let another = |m: &serde_json::Value| catalog_base.as_ref().is_some_and(|b| b.is_another(m));
    match target.commit(art, &table.metadata) {
        Ok(()) => {}
        Err(Failed::Refused(e)) => {
            // This commit did not land. A run again's earlier attempt, begun on the same base,
            // wanted the same snapshot there, and its commit, whose answer was lost, may land yet
            // (a store or a catalog can apply a write after it answered). So the table is read
            // ([`Target::after_refusal`]). Holding the snapshot: that commit landed, and the
            // adoption is finished here (its marker kept for the clean-up; only this attempt's
            // tombstone file, which the landed snapshot does not name, deleted). Moved on
            // without it: that commit can never land, and all is undone, the marker too. Not
            // told: the marker is kept.
            if begun.is_some() && !afresh {
                match target.after_refusal(snapshot_id, version, catalog_base.as_ref()) {
                    AfterRefusal::Landed(m) => {
                        tracing::warn!(error = %e,
                            "the commit was refused, and its snapshot is in the table: an \
                             earlier attempt's commit landed");
                        if undo
                            .tombstones
                            .as_deref()
                            .is_some_and(|t| tombstone_keys_named(&m).contains(t))
                        {
                            undo.tombstones = None;
                        }
                        undo.earlier = false;
                        drop(undo);
                        return Ok(finish_as_earlier(
                            &target,
                            &rebuild_p,
                            begun.as_ref(),
                            &marker,
                            snapshot_id,
                            version,
                        ));
                    }
                    AfterRefusal::Never => {
                        tracing::warn!(rebuild = %rebuild_base, snapshot = snapshot_id,
                            "the commit was refused, and an earlier attempt of this adoption, \
                             whose answer was lost, never landed and never can (the table moved \
                             past where it began): the marker is deleted, and `sync adopt` begins \
                             the adoption afresh. {ORPHANS}");
                        undo.marker = true;
                        undo.earlier = false;
                    }
                    AfterRefusal::Unknown(why) => {
                        undo.earlier = false;
                        return Err(err(format!(
                            "the adoption's commit did not go through ({e}), and an earlier \
                             attempt's, whose answer was lost, {why}. Its marker is kept: run \
                             `sync adopt` again, which finishes the adoption if that commit \
                             landed"
                        )));
                    }
                }
            }
            // Known not to have landed: what this run made is undone as `undo` drops.
            return Err(target.refused(e, &table));
        }
        Err(Failed::Unknown(e)) => match target.metadata() {
            // In the table committed to: a catalog's table made again under its name may show
            // the snapshot (its history kept) and still not be the one that took it.
            Ok(Some(m)) if !another(&m) && has_snapshot(&m, snapshot_id) => {
                tracing::warn!(error = %e,
                    "the commit reported an error, and its snapshot is in the table");
                read_after = Some(m);
            }
            read => {
                undo.keep();
                let why = match read {
                    Ok(Some(m)) if another(&m) => format!(
                        "the catalog's table by that name is another now (its `table-uuid` is \
                         not {})",
                        catalog_base.as_ref().map_or("", |b| b.uuid.as_str())
                    ),
                    Ok(Some(_)) => "the table does not show it yet, and a store or a catalog \
                                    may apply a write after it answered"
                        .to_string(),
                    Ok(None) => "the table's metadata is not there".to_string(),
                    Err(e2) => format!("the table's metadata cannot be read ({e2})"),
                };
                return Err(err(format!(
                    "the adoption's commit failed ({e}), and whether it landed cannot be told: \
                     {why}. Its marker and files are kept: run `sync adopt` again, which \
                     finishes it if it landed and begins it again if not"
                )));
            }
        },
    }
    undo.keep();
    // A run again's snapshot in the table is this run's, or the earlier attempt's landed late
    // (the same snapshot, which a catalog's lost answer is settled by): its manifest list tells.
    // An `Ok` says no more: it may be such a lost answer settled by a reload, and the assertion
    // on `main` cannot tell the two, since both attempts assert the same base. A catalog's table
    // is loaded once more for it, on a run again only.
    if begun.is_some() && !afresh {
        match target.whose(read_after, catalog_base.as_ref(), snapshot_id, &own_list) {
            Whose::Own => tracing::warn!(rebuild = %rebuild_base, snapshot = snapshot_id,
                "this run's commit landed, as the same snapshot an earlier attempt of this \
                 adoption sent: that attempt's commit never can now. {ORPHANS}"),
            Whose::Earlier => {
                tracing::warn!(rebuild = %rebuild_base, snapshot = snapshot_id,
                    "the snapshot in the table is an earlier attempt's of this adoption (it names \
                     another manifest list than this run's {}): that attempt's commit landed, \
                     and this run's, sent onto the same base, never can now. What this run put \
                     under the table's `metadata/` is left, named by no snapshot: that manifest \
                     list, its manifests and its tombstone file, if it wrote one. An orphan-file \
                     clean of the table (one that deletes only files no snapshot names, older \
                     than any write still running) removes them",
                    table_p.url_of(&own_list));
                drop(undo);
                // `version` is the earlier attempt's too. In a store, a run again commits only
                // having loaded the table at the marker's base (a table past it is judged landed
                // or untold first), so both attempts put the one version after it, and the
                // earlier took it. In a catalog a summary gives no version.
                return Ok(finish_as_earlier(
                    &target,
                    &rebuild_p,
                    begun.as_ref(),
                    &marker,
                    snapshot_id,
                    version,
                ));
            }
            Whose::Untold(why) => tracing::warn!(rebuild = %rebuild_base, snapshot = snapshot_id,
                "this adoption's snapshot is in the table, and whether it is this run's commit or \
                 an earlier attempt's cannot be told ({why}): the other never can land now. \
                 {ORPHANS}"),
        }
    }
    let c = clean_up(&target, &rebuild_p, &marker);
    Ok(AdoptSummary {
        files_dropped: c.dropped,
        clean_up_stopped: c.stopped,
        files_left: c.left,
        ..adopted_summary(
            snapshot_id,
            target.committed_version(version),
            &old,
            &new,
            tombstones.as_ref(),
        )
    })
}

/// What a rebuild under a table's `resync/` in a store is, as the table's log prune reads it.
#[derive(Debug, Clone, PartialEq)]
pub enum RebuildInStore {
    /// Adopted: its record is there (its clean-up wrote it, the table holding its snapshot),
    /// or its marker names a snapshot the table has (its clean-up under way or stopped short).
    Adopted,
    /// A table: its current metadata.
    Table(serde_json::Value),
    /// No commit yet, and not adopted: the bytes of the file beside it that a first step writes
    /// before its source opens (the `start` given), if it is there.
    NotCommitted(Option<Vec<u8>>),
}

/// Each rebuild under the table at `table_url`'s `resync/`, one name deep (the only place one
/// is made in a store), as its URL and what it is ([`RebuildInStore`]). A prune reads every
/// rebuild beside its table, adopted ones left there included, so they are read through one
/// client on one runtime, several at once ([`run_bounded`]), the table's metadata at most once
/// (when a rebuild has a marker). More than `limit` names is refused, as is a `start` file past
/// 64 KiB.
pub fn rebuilds_in_store(
    table_url: &str,
    start: &str,
    limit: usize,
) -> Result<Vec<(String, RebuildInStore)>> {
    let url = table_url.trim_end_matches('/').to_string();
    let (store, key) = build_store(&url)?;
    rebuilds_beside(url, store, key, None, start, limit)
}

/// [`rebuilds_in_store`] of `table` (`namespace.name`) in the REST catalog `catalog`: the
/// rebuilds under the location the catalog gives it, an adopted one told by the snapshots the
/// catalog's table holds. A catalog that cannot be read fails it, as a listing refused does.
pub fn rebuilds_in_catalog(
    catalog: &CatalogConnection,
    table: &str,
    start: &str,
    limit: usize,
) -> Result<Vec<(String, RebuildInStore)>> {
    let target = catalog_target(catalog, table, CatalogOptions::default())?;
    let Target {
        p: Place { url, store, key },
        keeper,
    } = target;
    let Keeper::Catalog { catalog, table, .. } = keeper else {
        return Err(err("internal error: a catalog's table without its catalog"));
    };
    rebuilds_beside(url, store, key, Some((*catalog, table)), start, limit)
}

/// [`rebuilds_in_store`] of the table at `url` (its store and key), its metadata read from its
/// own files, or loaded from its catalog (`catalog`) when a marker asks for it.
fn rebuilds_beside(
    url: String,
    store: Arc<dyn ObjectStore>,
    key: ObjPath,
    catalog: Option<(RestCatalog, TableIdent)>,
    start: &str,
    limit: usize,
) -> Result<Vec<(String, RebuildInStore)>> {
    let start = start.to_string();
    block_on(async move {
        let resync = child_key(&key, "resync");
        let names: Vec<String> = match store.list_with_delimiter(Some(&resync)).await {
            Ok(l) => l
                .common_prefixes
                .into_iter()
                .filter_map(|p| p.filename().map(str::to_string))
                .collect(),
            Err(object_store::Error::NotFound { .. }) => Vec::new(),
            Err(e) => return Err(not_listed(&url, &e)),
        };
        if names.len() > limit {
            return Err(err(format!(
                "{url}/resync holds more than {limit} names: move what is not a rebuild out of it"
            )));
        }
        let places: Vec<(String, ObjPath)> = names
            .iter()
            .map(|n| (format!("{url}/resync/{n}"), child_key(&resync, n)))
            .collect();
        let seen = settled(
            run_bounded(
                places.clone(),
                |_| 0,
                |(at, rebuild)| {
                    let store = store.clone();
                    async move {
                        seen_in_store(&store, &rebuild, &at)
                            .await
                            .map_err(|e| err(format!("the rebuild at {at}: {e}")))
                    }
                },
            )
            .await,
        )?;
        // The table's metadata, read once if a marker asks for it.
        let table = match (seen.iter().any(|s| matches!(s, Seen::Marked(_))), &catalog) {
            (false, _) => None,
            (true, Some((catalog, table))) => catalog.load(table).await?.map(|t| t.metadata),
            (true, None) => match store_version(&store, &key).await? {
                Some(v) => get_opt_metadata(&store, &key, v).await?,
                None => None,
            },
        };
        let jobs: Vec<(String, ObjPath, bool)> = places
            .into_iter()
            .zip(seen)
            .map(|((at, rebuild), s)| {
                let adopted = match s {
                    Seen::Adopted => true,
                    Seen::Marked(id) => table.as_ref().is_some_and(|m| has_snapshot(m, id)),
                    Seen::Unmarked => false,
                };
                (at, rebuild, adopted)
            })
            .collect();
        settled(
            run_bounded(
                jobs,
                |_| 0,
                |(at, rebuild, adopted)| {
                    let (store, start) = (store.clone(), start.clone());
                    async move {
                        let what = match adopted {
                            true => RebuildInStore::Adopted,
                            false => unadopted_in_store(&store, &rebuild, &at, &start)
                                .await
                                .map_err(|e| err(format!("the rebuild at {at}: {e}")))?,
                        };
                        Ok((at, what))
                    }
                },
            )
            .await,
        )
    })
}

/// What a rebuild's first reads find: its adoption's record, or its marker (the snapshot it
/// names), or neither.
enum Seen {
    Adopted,
    Marked(i64),
    Unmarked,
}

/// Every result of a [`run_bounded`], or its first error (one never started comes after it).
fn settled<T>(results: Vec<Option<Result<T>>>) -> Result<Vec<T>> {
    let mut out = Vec::with_capacity(results.len());
    for r in results {
        match r {
            Some(Ok(t)) => out.push(t),
            Some(Err(e)) => return Err(e),
            None => return Err(err("a rebuild was not read: a read before it failed")),
        }
    }
    Ok(out)
}

/// [`rebuilds_in_store`]'s first reads of one rebuild (`rebuild`, its key; `at`, its URL).
async fn seen_in_store(store: &Arc<dyn ObjectStore>, rebuild: &ObjPath, at: &str) -> Result<Seen> {
    // Its record first: one request for each adopted rebuild left beside the table, the most
    // there are. Its clean-up writes it once the table holds its snapshot, and no step is taken
    // into a rebuild with one (`sync --into` refuses it).
    match store.head(&child_key(rebuild, ADOPTED_RECORD)).await {
        Ok(_) => return Ok(Seen::Adopted),
        Err(object_store::Error::NotFound { .. }) => {}
        Err(e) => return Err(err(format!("{at}/{ADOPTED_RECORD} cannot be read: {e}"))),
    }
    match get_opt_text(store, &child_key(rebuild, &marker_key())).await? {
        Some(text) => AdoptionMarker::parse(&text, &format!("{at}/{}", marker_key()))
            .map(|m| Seen::Marked(m.snapshot_id)),
        None => Ok(Seen::Unmarked),
    }
}

/// [`rebuilds_in_store`]'s reads of one rebuild not adopted: a table with a commit, or the start
/// beside it. With neither, the table is read again: a step removes the start only once a commit
/// names its position, so a commit landed (and the next step began) between the two reads. A
/// table with no snapshot (a rebuild of a catalog's table, made with its schema before its first
/// step writes) has no commit: its first step's start is read.
async fn unadopted_in_store(
    store: &Arc<dyn ObjectStore>,
    rebuild: &ObjPath,
    at: &str,
    start: &str,
) -> Result<RebuildInStore> {
    if let Some(m) = committed_table(store, rebuild).await? {
        return Ok(RebuildInStore::Table(m));
    }
    match store.get(&child_key(rebuild, start)).await {
        Ok(got) => {
            if got.meta.size > 1 << 16 {
                return Err(err(format!(
                    "{at}/{start} is {} bytes, past the 64 KiB read here",
                    got.meta.size
                )));
            }
            let bytes = got.bytes().await.map_err(client_err)?;
            Ok(RebuildInStore::NotCommitted(Some(bytes.to_vec())))
        }
        Err(object_store::Error::NotFound { .. }) => {
            Ok(match committed_table(store, rebuild).await? {
                Some(m) => RebuildInStore::Table(m),
                None => RebuildInStore::NotCommitted(None),
            })
        }
        Err(e) => Err(err(format!("{at}/{start} cannot be read: {e}"))),
    }
}

/// The current metadata of the rebuild at `rebuild` when it holds a commit (a snapshot).
async fn committed_table(
    store: &Arc<dyn ObjectStore>,
    rebuild: &ObjPath,
) -> Result<Option<serde_json::Value>> {
    let Some(v) = store_version(store, rebuild).await? else {
        return Ok(None);
    };
    Ok(get_opt_metadata(store, rebuild, v)
        .await?
        .filter(|m| main_snapshot(m).is_some()))
}

/// Whether the rebuild at `rebuild_url` carries an adoption's marker: being adopted, or its
/// adoption stopped short. A step of it is refused then.
pub fn adoption_marked(rebuild_url: &str) -> Result<bool> {
    Place::open(rebuild_url)?.exists(&marker_key())
}

fn marker_key() -> String {
    format!("metadata/{ADOPTION_MARKER}")
}

fn read_marker(p: &Place) -> Result<Option<AdoptionMarker>> {
    let Some(bytes) = p.get(&marker_key())? else {
        return Ok(None);
    };
    let at = p.url_of(&marker_key());
    let text = String::from_utf8(bytes).map_err(|e| err(format!("{at} cannot be read: {e}")))?;
    AdoptionMarker::parse(&text, &at).map(Some)
}

/// Make the marker where there is none.
fn create_marker(p: &Place, m: &AdoptionMarker) -> Result<()> {
    match p.create(&marker_key(), m.text().into_bytes())? {
        Created::Made => Ok(()),
        Created::Taken(_) => Err(err(format!(
            "another adoption of the rebuild at {} began meanwhile (its marker {} appeared): run \
             `sync adopt` again once it is done",
            p.url,
            p.url_of(&marker_key())
        ))),
    }
}

/// Claim the rebuild (see the local adoption's `claim`): its next version published, the same
/// state with its metadata log carried on, by the conditional create every commit uses. Returns
/// the version it took, the rebuild's `table-uuid`, and what tells the version it was made from.
fn claim(p: &Place) -> Result<(u64, Option<String>, Option<String>)> {
    let Some(v) = p.version()? else {
        return Err(err(format!(
            "the rebuild at {} cannot be read: it has no table",
            p.url
        )));
    };
    let (meta, from) = p
        .get(&metadata_key(v))?
        .ok_or_else(|| "it is not there".to_string())
        .and_then(|b| {
            let meta: serde_json::Value = serde_json::from_slice(&b).map_err(|e| e.to_string())?;
            Ok((meta, commit_identity(&b)))
        })
        .map_err(|e| {
            err(format!(
                "the rebuild's metadata {} cannot be read: {e}",
                p.url_of(&metadata_key(v))
            ))
        })?;
    let uuid = meta["table-uuid"].as_str().map(str::to_string);
    let bytes = claimed_metadata(meta, v, &p.url)?;
    block_on(async { Ok(publish_metadata_unguarded(&p.store, &p.key, v + 1, bytes).await) })?
        .map_err(|nc| match nc.error {
            ShapeError::Conflict(why) if nc.refused => ShapeError::Conflict(format!(
                "the rebuild at {} moved as its adoption began ({why}): nothing was committed. \
                 Run `sync adopt` again",
                p.url
            )),
            other => other,
        })?;
    Ok((v + 1, uuid, Some(from)))
}

/// Why a commit did not go through.
enum Failed {
    /// Known not to have landed: what it put is taken back.
    Refused(ShapeError),
    /// It may have: what it put stays.
    Unknown(ShapeError),
}

/// The adoption's commit: its manifests and manifest list, then the table's next metadata file,
/// created only where there is none, then the version hint.
fn commit(p: &Place, mut art: MetadataArtifacts) -> std::result::Result<(), Failed> {
    let version = art.version;
    let TablePuts { puts, .. } =
        table_puts(&p.key, Vec::new(), Vec::new(), &mut art).map_err(Failed::Refused)?;
    let staged: Vec<ObjPath> = puts.iter().map(|x| x.key().clone()).collect();
    let bytes = std::mem::take(&mut art.metadata_bytes);
    let done = block_on(async {
        // `put_all` removes every put of its batch when one fails (nothing names them yet).
        if let Err(e) = put_all(&p.store, puts).await {
            return Ok(Err(Failed::Refused(e)));
        }
        match publish_metadata(&p.store, &p.key, version, bytes).await {
            Ok(()) => {
                publish_hint(&p.store, &p.key, version).await;
                Ok(Ok(()))
            }
            Err(nc) if nc.refused => {
                remove_all(&p.store, staged).await;
                Ok(Err(Failed::Refused(nc.error)))
            }
            Err(nc) => Ok(Err(Failed::Unknown(nc.error))),
        }
    });
    match done {
        Ok(r) => r,
        Err(e) => Err(Failed::Unknown(e)),
    }
}

/// The adoption's commit through a catalog: its manifests and manifest list put under the
/// table's location, then one catalog commit asserting the table and `main` as the adoption
/// loaded them (`loaded`), the same body every write's commit sends ([`catalog_commit`]). A commit
/// whose answer was lost is settled as every catalog commit's is (`commit_resending`): sent again
/// while the table has neither moved nor taken it, up to `max_resends` times. Refused, what it
/// put is taken back; unknown, it stays.
fn commit_through_catalog(
    p: &Place,
    catalog: &RestCatalog,
    table: &TableIdent,
    max_resends: u32,
    mut art: MetadataArtifacts,
    loaded: &serde_json::Value,
) -> std::result::Result<(), Failed> {
    // Built before `table_puts` takes the manifests' bytes out of `art`: the change reads only
    // its metadata and snapshot id, which `table_puts` leaves as they are.
    let change = catalog_commit(&art, loaded).map_err(Failed::Refused)?;
    let TablePuts { puts, .. } =
        table_puts(&p.key, Vec::new(), Vec::new(), &mut art).map_err(Failed::Refused)?;
    let staged: Vec<ObjPath> = puts.iter().map(|x| x.key().clone()).collect();
    let done = block_on(async {
        // `put_all` removes every put of its batch when one fails (nothing names them yet).
        if let Err(e) = put_all(&p.store, puts).await {
            return Ok(Err(Failed::Refused(e)));
        }
        Ok(
            match catalog.commit_resending(table, &change, max_resends).await {
                Settled::Committed(_) => Ok(()),
                Settled::Refused(e) => {
                    remove_all(&p.store, staged).await;
                    Err(Failed::Refused(e))
                }
                Settled::Unknown { error, .. } => Err(Failed::Unknown(error)),
            },
        )
    });
    match done {
        Ok(r) => r,
        Err(e) => Err(Failed::Unknown(e)),
    }
}

/// Each live file of the rebuild's (`new`) is one the table may name: not under the rebuild's
/// `metadata/` (removed once it is adopted), recorded under the rebuild (so under the table, the
/// table's to delete), and resolved by the table to the very key the rebuild reads, under the
/// rebuild's own (a table that once lived where the rebuild is would read it as its own file).
fn check_paths(
    table_p: &Place,
    rebuild_p: &Place,
    tables: &StoreFiles,
    rebuilds: &StoreFiles,
    new: &AdoptionFiles,
) -> Result<()> {
    let (base, rebuild_base) = (&table_p.url, &rebuild_p.url);
    let rebuild_metadata = format!("{rebuild_base}/metadata");
    let rebuild_prefix = format!("{}/", rebuild_p.key);
    for path in new.paths() {
        if under_base(&rebuild_metadata, path) {
            return Err(err(format!(
                "the rebuild names {path} as a live file, under its own `metadata/`, which is \
                 removed once it is adopted: it is not adopted"
            )));
        }
        if !under_base(base, path) || !under_base(rebuild_base, path) {
            return Err(err(format!(
                "the rebuild names {path}, which is not under it ({rebuild_base}) as recorded: \
                 a rebuild moved since it was made, or one naming files elsewhere, would give \
                 the table paths that are not its files. Adopt a rebuild where it was made"
            )));
        }
        match (tables.key(path), rebuilds.key(path)) {
            (Ok(t), Ok(r)) if t == r && r.as_ref().starts_with(&rebuild_prefix) => {}
            _ => {
                return Err(err(format!(
                    "the table would read {path} as another file than the rebuild's (its \
                     history names a place it once lived at, under which the path lies): \
                     nothing is adopted. Rebuild under another name in `{base}/resync/`"
                )))
            }
        }
    }
    Ok(())
}

/// What a run undoes if it stops before its commit lands: the tombstone file it wrote, and the
/// marker if this run made it (`marker`). A run again's marker, an earlier attempt's whose
/// commit may land yet, is kept unless that commit is known never to land. Its claim of the
/// rebuild stays.
struct Undo<'a> {
    table: &'a Place,
    rebuild: &'a Place,
    snapshot_id: i64,
    marker: bool,
    /// The marker is an earlier attempt's, kept: said on the log if the run stops with it so.
    earlier: bool,
    tombstones: Option<String>,
}

impl Undo<'_> {
    fn keep(&mut self) {
        self.marker = false;
        self.earlier = false;
        self.tombstones = None;
    }
}

impl Drop for Undo<'_> {
    fn drop(&mut self) {
        if let Some(t) = &self.tombstones {
            if let Err(e) = self.table.delete(t) {
                tracing::warn!(file = %self.table.url_of(t), error = %e,
                    "this run's tombstone file, which no snapshot of the table names, was not \
                     deleted as the run stopped: delete it");
            }
        }
        if self.marker
            && matches!(read_marker(self.rebuild), Ok(Some(m)) if m.snapshot_id == self.snapshot_id)
        {
            if let Err(e) = self.rebuild.delete(&marker_key()) {
                tracing::warn!(marker = %self.rebuild.url_of(&marker_key()), error = %e,
                    "this run's marker was not deleted as the run stopped, and steps of the \
                     rebuild are refused while it is there: run `sync adopt` again, which \
                     begins the adoption again from it, or delete it");
            }
        }
        if self.earlier && !self.marker {
            tracing::warn!(rebuild = %self.rebuild.url,
                "this run of the adoption stopped before its commit; the marker an earlier attempt \
                 made is kept, as that attempt's commit, whose answer was lost, may land yet. Run \
                 `sync adopt` again: it finishes the adoption if that commit landed, and begins it \
                 again if not");
        }
    }
}

/// The lock of one adoption of a rebuild, created only where there is none, deleted when the
/// run ends (a run that crashes leaves it, and the next is refused until it is deleted).
struct Lock<'a> {
    place: &'a Place,
    /// What this run's lock holds (a run id of its own among it): deleted only while it holds
    /// that.
    says: Vec<u8>,
}

impl<'a> Lock<'a> {
    fn take(p: &'a Place) -> Result<Lock<'a>> {
        let rel = format!("metadata/{ADOPTION_LOCK}");
        let started_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        // Whose it is, for an operator deciding whether it is stale: a process id says little
        // on a store many machines reach, so the host and a run id of its own too.
        let says = serde_json::json!({
            "pid": std::process::id(),
            "host": this_host(),
            "started_ms": started_ms,
            "run": Uuid::new_v4().to_string(),
        });
        let says = says.to_string().into_bytes();
        match p.create(&rel, says.clone())? {
            Created::Made => Ok(Lock { place: p, says }),
            Created::Taken(there) => {
                let there = String::from_utf8_lossy(&there).trim().to_string();
                let age = serde_json::from_str::<serde_json::Value>(&there)
                    .ok()
                    .and_then(|v| v["started_ms"].as_u64())
                    .map(|began| {
                        format!(", begun {}s ago", started_ms.saturating_sub(began) / 1000)
                    })
                    .unwrap_or_default();
                Err(err(format!(
                    "another `sync adopt` of the rebuild at {} is running (its lock {} is there: \
                     {}{age}). If none is (one stopped without deleting it), delete the lock and \
                     run `sync adopt` again: its marker says what is left to do. Never delete \
                     the lock of a run still going: a second run would race it",
                    p.url,
                    p.url_of(&rel),
                    if there.is_empty() {
                        "it says nothing of whose it is"
                    } else {
                        there.as_str()
                    }
                )))
            }
        }
    }
}

/// The lock goes as the run ends, but only while it is this run's: one an operator deleted
/// (taking the run for stopped) and another run took since is that run's to delete. The read
/// and the delete are two requests (the store's client has no conditional delete), so a lock
/// deleted by hand and taken by another run between the two would be deleted too: reaching that
/// needs an operator to delete a live run's lock in that moment.
impl Drop for Lock<'_> {
    fn drop(&mut self) {
        let rel = format!("metadata/{ADOPTION_LOCK}");
        match self.place.get(&rel) {
            Ok(Some(there)) if there == self.says => {
                if let Err(e) = self.place.delete(&rel) {
                    tracing::warn!(lock = %self.place.url_of(&rel), error = %e,
                        "the adoption's lock was not deleted as the run ended: the next `sync \
                         adopt` of the rebuild is refused until it is; delete it");
                }
            }
            Ok(Some(_)) => tracing::warn!(
                lock = %self.place.url_of(&rel),
                "the adoption's lock is another run's now (this run's was deleted as it ran): left"
            ),
            Ok(None) => {}
            Err(e) => tracing::warn!(
                lock = %self.place.url_of(&rel), error = %e,
                "the adoption's lock could not be read, so it is left: if no `sync adopt` of the \
                 rebuild runs, delete it"
            ),
        }
    }
}

/// An adoption that finished before, its clean-up and all: its record, the snapshot it names in
/// the table's history, and no adoption's marker (whose own path finishes one stopped short). A
/// table there again is refused.
///
/// It relies on [`remove_metadata`]'s order: the record is written first and the marker removed
/// last, so a record with no marker and no table means the clean-up ran to its end, and a lock
/// left then is no running adoption's.
fn finished_before(target: &Target, rebuild_p: &Place) -> Result<Option<AdoptSummary>> {
    let Some(bytes) = rebuild_p.get(ADOPTED_RECORD)? else {
        return Ok(None);
    };
    let Some(snapshot_id) = serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .and_then(|v| v["snapshot_id"].as_i64())
    else {
        return Ok(None);
    };
    if rebuild_p.exists(&marker_key())? {
        return Ok(None);
    }
    // A table there again, its record kept and no marker: a step that looked for the marker
    // before the adoption made it, and committed after its clean-up removed the claim (a step
    // stalled across the whole adoption). No rebuild is made again where one was adopted
    // (`sync --into` refuses the place), so this is that step's commit: the adoption stands.
    // Its metadata file, not a version hint alone: a step whose commit the adoption read may
    // put its hint after the clean-up, naming a version that is gone.
    let again = match rebuild_p.version()? {
        Some(v) => rebuild_p.exists(&metadata_key(v))?.then_some(v),
        None => None,
    };
    if let Some(v) = again {
        return Err(err(format!(
            "the rebuild at {} was adopted (its record {} names snapshot {snapshot_id}), and \
             has a table again (version {v}): a step that began before the adoption committed \
             after its clean-up. The table holds the adoption, and that commit is no rebuild's: \
             delete the rebuild's `metadata/` (not its other files: the table names those it \
             adopted), and rebuild at a new name to resync again",
            rebuild_p.url,
            rebuild_p.url_of(ADOPTED_RECORD)
        )));
    }
    let Some(meta) = target.metadata()? else {
        return Ok(None);
    };
    if !has_snapshot(&meta, snapshot_id) {
        return Ok(None);
    }
    // A lock its run left, stopped after its marker went and before its guard deleted the lock:
    // no running adoption's, as every run asks this first and none takes the lock of a rebuild
    // adopted.
    let lock = format!("metadata/{ADOPTION_LOCK}");
    let stopped = rebuild_p
        .delete(&lock)
        .err()
        .map(|e| format!("its run's lock was not deleted: {e}"));
    Ok(Some(AdoptSummary {
        snapshot_id,
        version: target.version()?,
        finished_earlier: true,
        clean_up_stopped: stopped,
        ..AdoptSummary::default()
    }))
}

/// What a clean-up did: the files it deleted, those it left knowing them for no file of the
/// rebuild's, and why it stopped short if it did.
struct CleanUp {
    dropped: u64,
    left: u64,
    stopped: Option<String>,
}

#[derive(Default)]
struct Dropped {
    dropped: u64,
    left: u64,
    failed: u64,
}

/// The clean-up once the adoption's snapshot is the table's (see the local adoption's): every
/// file the rebuild's metadata names that no snapshot of the table names is deleted, then the
/// rebuild's metadata, its marker last.
fn clean_up(target: &Target, rebuild_p: &Place, m: &AdoptionMarker) -> CleanUp {
    let mut counts = Dropped::default();
    let stopped = clean_up_counting(target, rebuild_p, m, &mut counts)
        .err()
        .map(|e| e.to_string());
    CleanUp {
        dropped: counts.dropped,
        left: counts.left,
        stopped,
    }
}

fn clean_up_counting(
    target: &Target,
    rebuild_p: &Place,
    m: &AdoptionMarker,
    counts: &mut Dropped,
) -> Result<()> {
    // A marker with no rebuild's metadata beside it: an earlier clean-up removed the metadata,
    // which it does only once the files are dropped, and a late write put the marker back (an
    // earlier attempt's, or a clean-up's rewrite of it, applied after it answered: a store can).
    // Nothing is left to drop: the record is written and the marker removed.
    let rebuild = match m.files_dropped {
        true => None,
        false => rebuild_p.metadata()?,
    };
    if !m.files_dropped && rebuild.is_none() {
        tracing::warn!(rebuild = %rebuild_p.url,
            "the adoption's marker is there and the rebuild's metadata is not (a clean-up \
             removes it once the files are dropped): nothing is left to drop, and the marker \
             is removed");
    }
    if let Some(rebuild) = rebuild {
        let table = target
            .metadata()?
            .ok_or_else(|| err(format!("no Iceberg table at {}", target.name())))?;
        // What the table names is what is kept, so the table must be the one the adoption
        // committed to. A catalog's table made again under its name meanwhile names none of the
        // rebuild's files, while the one committed to (renamed, or dropped with its files kept)
        // may hold the adoption's snapshot: nothing is deleted, and the marker stays.
        if let Some(base) = &m.catalog_base {
            if base.is_another(&table) {
                return Err(err(format!(
                    "the catalog's table by that name is another now (its `table-uuid` is not \
                     {}, the one the adoption committed to): nothing of the rebuild is deleted, \
                     and its marker is kept",
                    base.uuid
                )));
            }
        }
        let tables = StoreFiles::open(&target.p.url, target.anchors(&table))?;
        let rebuilds = StoreFiles::open(&rebuild_p.url, Anchors::of(&rebuild))?;
        let table_named = files_named(&tables, &table)?;
        let named = files_named(&rebuilds, &rebuild)?;
        *counts = drop_named(
            &rebuilds,
            rebuild_p,
            named.iter().filter(|p| !table_named.contains(*p)),
        );
        if counts.failed > 0 {
            return Err(err(format!(
                "{} of the rebuild's file(s) that no snapshot of the table names could not be \
                 deleted (the log says which)",
                counts.failed
            )));
        }
        rebuild_p.put(
            &marker_key(),
            AdoptionMarker {
                files_dropped: true,
                ..m.clone()
            }
            .text()
            .into_bytes(),
        )?;
    }
    // Its record first, beside the rebuild's files: once `metadata/` is gone, a run again
    // finds it there, and says the adoption finished.
    let m = &with_recorded_claim(rebuild_p, m)?;
    rebuild_p.put(ADOPTED_RECORD, record_text(m).into_bytes())?;
    remove_metadata(rebuild_p)
}

/// `m`, with the claim the record a clean-up wrote before names, when `m` names none and the
/// record is this adoption's: a marker written back late (an attempt's, applied after it
/// answered) may be one from before its claim, and the record keeps what a late commit is told
/// by ([`read_by_adoption`]).
fn with_recorded_claim(rebuild_p: &Place, m: &AdoptionMarker) -> Result<AdoptionMarker> {
    if m.claimed.is_some() {
        return Ok(m.clone());
    }
    let Some(bytes) = rebuild_p.get(ADOPTED_RECORD)? else {
        return Ok(m.clone());
    };
    let r: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
    if r["snapshot_id"].as_i64() != Some(m.snapshot_id) {
        return Ok(m.clone());
    }
    Ok(AdoptionMarker {
        claimed: r["claimed"].as_u64(),
        claimed_uuid: r["claimed_uuid"].as_str().map(str::to_string),
        claimed_from: r["claimed_from"].as_str().map(str::to_string),
        ..m.clone()
    })
}

/// Delete the files `paths` names that lie under the rebuild, as recorded and as its files
/// resolve them. A missing file counts as deleted (the store's many-delete says gone either
/// way). One not under the rebuild is left, and said on the log.
fn drop_named<'a>(
    rebuilds: &StoreFiles,
    rebuild_p: &Place,
    paths: impl Iterator<Item = &'a String>,
) -> Dropped {
    let mut out = Dropped::default();
    let prefix = format!("{}/", rebuild_p.key);
    let mut keys = Vec::new();
    let mut shown = Vec::new();
    for path in paths {
        let key = if under_base(&rebuild_p.url, path) {
            rebuilds.key(path).ok()
        } else {
            None
        };
        match key.filter(|k| k.as_ref().starts_with(&prefix)) {
            Some(k) => {
                keys.push(k);
                shown.push(path.clone());
            }
            None => {
                out.left += 1;
                tracing::warn!(file = %path, rebuild = %rebuild_p.url,
                    "a file the rebuild names is not under it: left");
            }
        }
    }
    let gone = block_on(async { Ok(remove_all(&rebuild_p.store, keys).await) }).unwrap_or_default();
    for (path, gone) in shown
        .iter()
        .zip(gone.iter().chain(std::iter::repeat(&false)))
    {
        if *gone {
            out.dropped += 1;
        } else {
            out.failed += 1;
            tracing::warn!(file = %path, "a file the rebuild did not adopt was not deleted");
        }
    }
    out
}

/// Remove the rebuild's metadata: every key under its `metadata/` but the lock, then the marker
/// last, so a removal that stops short leaves the marker (a run again finishes it). The lock is
/// the run's own [`Lock`]'s to delete as the run ends: deleted here, a second run could take it
/// before the first's guard deleted it again, that second run's lock and all.
///
/// [`finished_before`] relies on this order (the record before it, the marker last): keep it.
fn remove_metadata(p: &Place) -> Result<()> {
    let dir = p.at("metadata");
    let lock = p.at(&format!("metadata/{ADOPTION_LOCK}"));
    let marker = p.at(&marker_key());
    block_on(async {
        let mut keys = Vec::new();
        let mut listed = p.store.list(Some(&dir));
        while let Some(meta) = std::future::poll_fn(|cx| listed.as_mut().poll_next(cx)).await {
            let meta = meta.map_err(|e| {
                err(format!(
                    "the rebuild's metadata {} cannot be listed: {e}",
                    p.url_of("metadata")
                ))
            })?;
            if meta.location != lock && meta.location != marker {
                keys.push(meta.location);
            }
        }
        let n = keys.len();
        let gone = remove_all(&p.store, keys).await;
        let left = gone.iter().filter(|g| !**g).count();
        if left > 0 {
            return Err(err(format!(
                "the rebuild's metadata {} was not all removed: {left} of {n} file(s) were not \
                 deleted",
                p.url_of("metadata")
            )));
        }
        match p.store.delete(&marker).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(err(format!(
                "the rebuild's metadata {} was not all removed: {marker}: {e}",
                p.url_of("metadata")
            ))),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{json, Value};
    use shapeshift_core::{
        ApplyMode, ChangesSpec, ColumnSpec, ColumnType, Compression, Shaper, Sink,
    };

    /// The feed a step records its position in (`of`), as the Kafka source names it.
    const FEED: &str = "kafka:127.0.0.1:9/pg.public.orders";

    /// Whose commit a run again's snapshot is, told by its manifest list's name; and nothing told
    /// of a table by the name that is another now (another `table-uuid` than the one built on).
    #[test]
    fn whose_snapshot_is_told_by_its_manifest_list_in_the_table_built_on() {
        let d = tmp("whose");
        let target = Target::files(Place::open(&url(&d)).unwrap());
        let meta = |uuid: &str| {
            json!({ "table-uuid": uuid, "snapshots": [
                { "snapshot-id": 7, "manifest-list": "file:/t/metadata/snap-7-1-aaa.avro" }
            ] })
        };
        let base = CatalogBase {
            main: None,
            uuid: "u1".into(),
        };
        let own = "metadata/snap-7-1-aaa.avro";
        let other = "metadata/snap-7-1-bbb.avro";
        let whose =
            |m: Value, b: Option<&CatalogBase>, list: &str| target.whose(Some(m), b, 7, list);
        assert!(matches!(whose(meta("u1"), Some(&base), own), Whose::Own));
        assert!(matches!(
            whose(meta("u1"), Some(&base), other),
            Whose::Earlier
        ));
        assert!(matches!(whose(meta("u1"), None, other), Whose::Earlier));
        match whose(meta("u2"), Some(&base), other) {
            Whose::Untold(why) => assert!(why.contains("another now"), "{why}"),
            _ => panic!("another table told as an attempt's"),
        }
        assert!(matches!(
            target.whose(Some(meta("u1")), Some(&base), 8, own),
            Whose::Untold(_)
        ));
        std::fs::remove_dir_all(&d).ok();
    }

    fn tmp(name: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!("ss-store-adopt-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// The table at `p` as a URL: `file://` on the disk; or, with `SHAPESHIFT_TEST_STORE` set to
    /// a store URL (`s3://lake/adopt`, the store's endpoint and keys in its own environment, as
    /// the merge check's moto and keep-alive proxy give them), the same names under it, so that
    /// these tests run over the store's protocol.
    fn url(p: &std::path::Path) -> String {
        match std::env::var("SHAPESHIFT_TEST_STORE") {
            Ok(base) if !base.is_empty() => {
                let rel = p.strip_prefix(std::env::temp_dir()).unwrap_or(p);
                format!("{}/{}", base.trim_end_matches('/'), rel.display())
            }
            _ => format!("file://{}", p.display()),
        }
    }

    /// A table is looked at as a rebuild only directly under a `resync/`, where every rebuild in
    /// a store is: not deeper, and not the table that holds `resync/` itself.
    #[test]
    fn a_rebuild_is_a_table_directly_under_a_resync() {
        let key = |k: &str| ObjPath::from(k);
        assert!(is_rebuild(&key("w/orders/resync/r1")));
        assert!(!is_rebuild(&key("w/orders/resync/a/r1")));
        assert!(!is_rebuild(&key("w/orders")));
        assert!(!is_rebuild(&key("w/resync")));
        assert!(!is_rebuild(&key("r1")));
    }

    fn col(name: &str, ty: ColumnType) -> ColumnSpec {
        ColumnSpec {
            name: name.into(),
            from: None,
            ty,
            transform: None,
            required: false,
            default: None,
        }
    }

    fn c(op: &str, id: i64, v: &str, ver: i64) -> Value {
        json!({ "op": op, "id": id, "v": v, "ver": ver })
    }

    /// A sync step's write to the table at `at_url`: `changes` merged on `id` in `ver` order,
    /// with the feed's position (`at`) and the sync's state and seed recorded with them.
    fn step(at_url: &str, changes: &[Value], at: i64, extra: bool) -> Result<()> {
        step_with(at_url, None, changes, at, extra)
    }

    /// [`step`] whose writes and commit go through `store` (one wrapping the table's).
    fn step_on(
        at_url: &str,
        store: Arc<dyn ObjectStore>,
        changes: &[Value],
        at: i64,
    ) -> Result<()> {
        step_with(at_url, Some(store), changes, at, false)
    }

    /// Every file the table's metadata names is there.
    fn assert_files_there(table: &str) {
        let p = Place::open(table).unwrap();
        let meta = p.metadata().unwrap().unwrap();
        let files = StoreFiles::open(table, Anchors::of(&meta)).unwrap();
        let named = files_named(&files, &meta).unwrap();
        assert!(!named.is_empty());
        for path in named.iter() {
            let key = files.key(path).unwrap();
            let store = p.store.clone();
            let there = block_on(async move { Ok(store.head(&key).await.is_ok()) }).unwrap();
            assert!(there, "{path} is named by the table, and is not there");
        }
    }

    fn step_with(
        at_url: &str,
        store: Option<Arc<dyn ObjectStore>>,
        changes: &[Value],
        at: i64,
        extra: bool,
    ) -> Result<()> {
        let feed = ChangesSpec {
            preset: None,
            op: "op".into(),
            insert: vec![json!("c")],
            update: vec![json!("u")],
            delete: vec![json!("d")],
            skip: vec![],
            row: None,
            key_from: None,
            order_by: vec!["ver".into()],
            tombstone_retention: None,
        };
        let mut cols = vec![
            col("id", ColumnType::Int64),
            col("v", ColumnType::String),
            col("ver", ColumnType::Int64),
        ];
        // A column the table does not have: a rebuild of another shape.
        if extra {
            cols.push(col("w", ColumnType::String));
        }
        let mut sh = Shaper::new(cols, false)?.with_changes(
            &feed,
            ApplyMode::Upsert,
            &["id".to_string()],
        )?;
        for ch in changes {
            sh.push(ch)?;
        }
        let mut sink = ObjectStoreIcebergSink::create_merge(
            at_url,
            sh.table_schema(),
            Compression::Snappy,
            &[],
            &["id".to_string()],
        )?;
        if let Some(store) = store {
            sink.store = store;
        }
        sink.order_changes_by(&["ver".to_string()], 7 * 86_400_000)?;
        sink.set_source_position("kafka", &json!({ "at": { "0": at }, "of": FEED }))?;
        let seed = json!({
            "of": { "system": "7", "database": "shop", "table": "orders" },
            "after": null, "done": true, "rows": 3,
        });
        sink.set_summary(&[
            ("shapeshift.sync.state".to_string(), "level".to_string()),
            ("shapeshift.sync.seed".to_string(), seed.to_string()),
        ])?;
        if let Some(b) = sh.flush()? {
            sink.write_batch(&b)?;
        }
        sink.finish().map(|_| ())
    }

    /// The table's live keys, in order.
    fn ids(at_url: &str) -> Vec<i64> {
        let mut out = Vec::new();
        crate::for_each_live_batch_iceberg(at_url, |b| {
            let col = b.column_by_name("id").unwrap();
            let a = col
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            out.extend(a.iter().flatten());
            Ok(())
        })
        .unwrap();
        out.sort_unstable();
        out
    }

    fn version(at_url: &str) -> Option<u64> {
        Place::open(at_url).unwrap().version().unwrap()
    }

    /// A run's lock goes as it ends only while it is that run's: one deleted as the run went on
    /// (an operator taking it for stopped) and taken by another run is left to that run.
    #[test]
    fn a_runs_lock_is_deleted_only_while_it_is_that_runs() {
        let dir = tmp("lock");
        let p = Place::open(&url(&dir.join("orders/resync/r1"))).unwrap();
        let rel = format!("metadata/{ADOPTION_LOCK}");
        let first = Lock::take(&p).unwrap();
        assert!(Lock::take(&p).is_err());
        p.delete(&rel).unwrap();
        let second = Lock::take(&p).unwrap();
        drop(first);
        assert!(
            p.exists(&rel).unwrap(),
            "the second run's lock was deleted by the first"
        );
        drop(second);
        assert!(!p.exists(&rel).unwrap());
    }

    /// A commit refused because the store refused its look for the marker (a 403) names what
    /// the look needs, as does a prune whose listing of `resync/` was refused; any other failure
    /// says only what it was.
    #[test]
    fn a_refused_look_for_the_marker_names_what_it_needs() {
        let base = ObjPath::from("lake/orders");
        let marker = ObjPath::from("lake/orders/metadata/adoption.json");
        let denied = object_store::Error::PermissionDenied {
            path: marker.to_string(),
            source: "403 Forbidden".into(),
        };
        let other = object_store::Error::Generic {
            store: "S3",
            source: "connection reset".into(),
        };
        let e = not_looked_for(&base, &marker, &denied).to_string();
        assert!(e.contains("nothing is committed"), "{e}");
        assert!(e.contains("s3:ListBucket"), "{e}");
        let e = not_looked_for(&base, &marker, &other).to_string();
        assert!(e.contains("connection reset"), "{e}");
        assert!(!e.contains("s3:ListBucket"), "{e}");

        // The prune's listing of the rebuilds beside the table, the same way.
        let e = not_listed("s3://lake/orders", &denied).to_string();
        assert!(
            e.contains("s3://lake/orders/resync cannot be listed"),
            "{e}"
        );
        assert!(e.contains("s3:ListBucket"), "{e}");
        let e = not_listed("s3://lake/orders", &other).to_string();
        assert!(e.contains("connection reset"), "{e}");
        assert!(!e.contains("s3:ListBucket"), "{e}");
    }

    /// A level rebuild on a store is adopted in one snapshot: the table's rows, position and
    /// tombstones become the rebuild's, the rebuild's metadata goes (its record stays), nothing
    /// of it is left that no snapshot of the table names, a run again says it finished, and the
    /// table's next step goes on from it.
    #[test]
    fn a_level_rebuild_on_a_store_is_adopted_and_the_table_goes_on_from_it() {
        let dir = tmp("adopted");
        let table = url(&dir.join("orders"));
        step(
            &table,
            &[c("c", 1, "a", 1), c("c", 2, "b", 1), c("c", 4, "d", 1)],
            5,
            false,
        )
        .unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 1, "A", 3), c("c", 3, "C", 3)], 30, false).unwrap();
        // A second step: a delete the table's history never saw (a tombstone), and a file the
        // first step wrote that a compaction then supersedes.
        step(&rebuild, &[c("d", 9, "", 4), c("u", 3, "C2", 5)], 40, false).unwrap();
        crate::compact_iceberg(&rebuild, &shapeshift_iceberg::CompactOptions::default()).unwrap();
        let before = version(&table).unwrap();

        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert!(!s.finished_earlier, "{s:?}");
        assert_eq!(s.version, Some(before + 1), "{s:?}");
        assert_eq!(s.tombstones, 1, "{s:?}");
        assert_eq!(s.clean_up_stopped, None, "{s:?}");
        assert!(
            s.data_files_added >= 1 && s.data_files_removed >= 1,
            "{s:?}"
        );
        // The compaction's inputs, which only the rebuild's earlier snapshots name.
        assert!(s.files_dropped >= 1, "{s:?}");
        assert_eq!(s.files_left, 0, "{s:?}");
        assert_eq!(ids(&table), vec![1, 3]);
        assert_eq!(
            crate::source_position(&table, "kafka").unwrap(),
            Some(json!({ "at": { "0": 40 }, "of": FEED }))
        );

        // The rebuild's metadata is gone, its record left; every file left under it is one the
        // table names.
        let left = crate::objects_under(&rebuild, 1000).unwrap();
        assert!(left.iter().all(|k| !k.starts_with("metadata/")), "{left:?}");
        assert!(left.iter().any(|k| k == ADOPTED_RECORD), "{left:?}");
        let meta = crate::table_metadata(&table).unwrap().unwrap();
        let files = StoreFiles::open(&table, Anchors::of(&meta)).unwrap();
        let named = files_named(&files, &meta).unwrap();
        for k in left.iter().filter(|k| *k != ADOPTED_RECORD) {
            assert!(
                named.contains(&format!("{rebuild}/{k}")),
                "{k} is named by no snapshot"
            );
        }

        // Run again: finished earlier, nothing committed.
        let again = adopt_in_store(&table, &rebuild).unwrap();
        assert!(again.finished_earlier, "{again:?}");
        assert_eq!(again.snapshot_id, s.snapshot_id);
        assert_eq!(version(&table), s.version);
        // Its run stopped after its marker went and before its guard deleted its lock: the
        // lock, which no run holds, is deleted by a run again.
        let r = Place::open(&rebuild).unwrap();
        r.put(&format!("metadata/{ADOPTION_LOCK}"), b"{}".to_vec())
            .unwrap();
        let again = adopt_in_store(&table, &rebuild).unwrap();
        assert!(again.finished_earlier, "{again:?}");
        assert_eq!(again.clean_up_stopped, None, "{again:?}");
        assert!(crate::objects_under(&format!("{rebuild}/metadata"), 1)
            .unwrap()
            .is_empty());

        // The table's next step merges onto the adopted rows.
        step(&table, &[c("c", 5, "e", 6), c("u", 1, "A2", 6)], 41, false).unwrap();
        assert_eq!(ids(&table), vec![1, 3, 5]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A rebuild with an adoption's marker takes no step (refused as its sink opens, before it
    /// stages a file, and at its commit), and one with a lock is not adopted a second time; with
    /// both gone it is. A run whose marker is there still (its clean-up not finished) refuses a
    /// second run by its lock; once the marker is gone, a second run says the adoption finished.
    #[test]
    fn a_rebuild_being_adopted_takes_no_step_and_no_second_adoption() {
        let dir = tmp("marked");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2)], 9, false).unwrap();
        let r = Place::open(&rebuild).unwrap();

        r.put(&marker_key(), b"{}".to_vec()).unwrap();
        assert!(adoption_marked(&rebuild).unwrap());
        let e = step(&rebuild, &[c("c", 3, "c", 3)], 10, false).unwrap_err();
        assert!(e.to_string().contains("being adopted"), "{e}");
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            true,
        )]));
        let e = ObjectStoreIcebergSink::create(&rebuild, schema, Compression::Snappy, false, &[])
            .err()
            .expect("refused as it opens")
            .to_string();
        assert!(e.contains("being adopted"), "{e}");
        r.delete(&marker_key()).unwrap();

        r.put(
            &format!("metadata/{ADOPTION_LOCK}"),
            br#"{"pid":1}"#.to_vec(),
        )
        .unwrap();
        let e = adopt_in_store(&table, &rebuild).unwrap_err().to_string();
        assert!(
            e.contains("another `sync adopt`") && e.contains(r#""pid":1"#),
            "{e}"
        );
        assert!(
            !adoption_marked(&rebuild).unwrap(),
            "refused before its marker"
        );
        r.delete(&format!("metadata/{ADOPTION_LOCK}")).unwrap();

        adopt_in_store(&table, &rebuild).unwrap();
        assert_eq!(ids(&table), vec![2]);
        assert!(!adoption_marked(&rebuild).unwrap(), "its marker is gone");

        // A run at the end of its clean-up, its marker there still and its lock held: a second
        // run is refused, and the lock left. With the marker gone (its guard not yet dropped),
        // the second run says the adoption finished and deletes the lock it left: the first's
        // guard then finds none, and no run takes the lock of a rebuild adopted.
        let lock = format!("metadata/{ADOPTION_LOCK}");
        r.put(&marker_key(), b"{}".to_vec()).unwrap();
        r.put(&lock, br#"{"pid":2}"#.to_vec()).unwrap();
        let e = adopt_in_store(&table, &rebuild).unwrap_err().to_string();
        assert!(e.contains("another `sync adopt`"), "{e}");
        assert!(r.exists(&lock).unwrap(), "the first run's lock is left");
        r.delete(&marker_key()).unwrap();
        let again = adopt_in_store(&table, &rebuild).unwrap();
        assert!(again.finished_earlier, "{again:?}");
        assert!(!r.exists(&lock).unwrap());
        assert_eq!(ids(&table), vec![2]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// What the table's log prune reads of each rebuild in its `resync/`: one with a commit is a
    /// table (a marker naming a snapshot the table lacks changes nothing); one whose marker names
    /// a snapshot the table has, or whose record is there, is adopted; one with neither gives its
    /// start file's bytes, or none. More names than the limit is refused.
    #[test]
    fn the_rebuilds_beside_a_table_in_a_store_are_read_as_its_prune_holds_for_them() {
        let dir = tmp("rebuilds");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        assert_eq!(rebuilds_in_store(&table, "start.json", 10).unwrap(), vec![]);

        let at = |name: &str| format!("{table}/resync/{name}");
        let put = |name: &str, rel: &str, bytes: Vec<u8>| {
            Place::open(&at(name)).unwrap().put(rel, bytes).unwrap()
        };
        step(&at("table"), &[c("c", 2, "b", 2)], 9, false).unwrap();
        step(&at("adopted"), &[c("c", 3, "c", 3)], 10, false).unwrap();
        adopt_in_store(&table, &at("adopted")).unwrap();
        let meta = crate::table_metadata(&table).unwrap().unwrap();
        let snapshot = meta["current-snapshot-id"].as_i64().unwrap();
        let lacked = snapshot.wrapping_add(1);
        assert!(!has_snapshot(&meta, lacked));
        let marker = |snapshot_id| {
            AdoptionMarker {
                snapshot_id,
                base_version: 1,
                files_dropped: false,
                tombstones_key: None,
                claimed: None,
                claimed_uuid: None,
                claimed_from: None,
                catalog_base: None,
            }
            .text()
            .into_bytes()
        };
        // Stopped short after its commit: its marker names the table's snapshot.
        step(&at("marked"), &[c("c", 4, "d", 4)], 11, false).unwrap();
        put("marked", &marker_key(), marker(snapshot));
        step(&at("unmarked"), &[c("c", 5, "e", 5)], 12, false).unwrap();
        put("unmarked", &marker_key(), marker(lacked));
        put("begun", "start.json", br#"{"at":1}"#.to_vec());
        put("empty", "data/x.parquet", b"x".to_vec());

        let mut got = rebuilds_in_store(&table, "start.json", 10).unwrap();
        got.sort_by(|a, b| a.0.cmp(&b.0));
        let table_of =
            |name: &str| RebuildInStore::Table(crate::table_metadata(&at(name)).unwrap().unwrap());
        assert_eq!(
            got,
            vec![
                (at("adopted"), RebuildInStore::Adopted),
                (
                    at("begun"),
                    RebuildInStore::NotCommitted(Some(br#"{"at":1}"#.to_vec()))
                ),
                (at("empty"), RebuildInStore::NotCommitted(None)),
                (at("marked"), RebuildInStore::Adopted),
                (at("table"), table_of("table")),
                (at("unmarked"), table_of("unmarked")),
            ]
        );

        let e = rebuilds_in_store(&table, "start.json", 5)
            .unwrap_err()
            .to_string();
        assert!(e.contains("more than 5 names"), "{e}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Refused, with nothing committed to the table: a rebuild outside its `resync/`, and one of
    /// another shape (its marker undone; its claim, a version like any, stays).
    #[test]
    fn a_rebuild_elsewhere_or_of_another_shape_is_refused_and_nothing_is_committed() {
        let dir = tmp("refused");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let before = version(&table);

        let beside = url(&dir.join("beside"));
        step(&beside, &[c("c", 2, "b", 2)], 9, false).unwrap();
        let e = adopt_in_store(&table, &beside).unwrap_err().to_string();
        assert!(
            e.contains("not directly under the table's `resync/`"),
            "{e}"
        );
        let inside = format!("{table}/data/r1");
        let e = adopt_in_store(&table, &inside).unwrap_err().to_string();
        assert!(
            e.contains("not directly under the table's `resync/`"),
            "{e}"
        );
        // Under its `resync/`, but deeper than one name: not where the table's prune looks.
        let deeper = format!("{table}/resync/a/r1");
        step(&deeper, &[c("c", 2, "b", 2)], 9, false).unwrap();
        let e = adopt_in_store(&table, &deeper).unwrap_err().to_string();
        assert!(
            e.contains("not directly under the table's `resync/`"),
            "{e}"
        );
        // One name as written, two as the store reads it (`%2F` is a `/` in its key): the
        // same rebuild, refused alike.
        let encoded = format!("{table}/resync/a%2Fr1");
        assert_eq!(
            Place::open(&encoded).unwrap().key,
            Place::open(&deeper).unwrap().key
        );
        let e = adopt_in_store(&table, &encoded).unwrap_err().to_string();
        assert!(
            e.contains("not directly under the table's `resync/`"),
            "{e}"
        );
        // The table named with a fragment or a query, which the store's key drops: its rebuild
        // as written keys to the table itself. Refused before anything is read or written.
        for odd in ["#x", "?x"] {
            let named = format!("{table}{odd}");
            let rebuild = format!("{named}/resync/r1");
            assert_eq!(
                Place::open(&rebuild).unwrap().key,
                Place::open(&table).unwrap().key,
                "{rebuild} keys to the table"
            );
            let e = check_rebuild_place(&named, &rebuild)
                .unwrap_err()
                .to_string();
            assert!(e.contains("with no `#` or `?`"), "{e}");
            let e = adopt_in_store(&named, &rebuild).unwrap_err().to_string();
            assert!(
                e.contains("not directly under the table's `resync/`"),
                "{e}"
            );
        }
        // The rebuild named with one: `r1#a` and `r1#b` would be one rebuild (`resync/r1`).
        for odd in ["#a", "?a"] {
            let rebuild = format!("{table}/resync/r1{odd}");
            assert_eq!(
                Place::open(&rebuild).unwrap().key,
                Place::open(&format!("{table}/resync/r1")).unwrap().key,
                "{rebuild} keys to r1"
            );
            let e = check_rebuild_place(&table, &rebuild)
                .unwrap_err()
                .to_string();
            assert!(e.contains("with no `#` or `?`"), "{e}");
            let e = adopt_in_store(&table, &rebuild).unwrap_err().to_string();
            assert!(
                e.contains("not directly under the table's `resync/`"),
                "{e}"
            );
        }
        check_rebuild_place(&table, &format!("{table}/resync/r1")).unwrap();
        // A plain path keeps `#` and `?` as characters of its names, in its key too: taken.
        let plain = dir.join("orders#archive").display().to_string();
        for name in ["r1", "r1#a", "r1?a"] {
            let rebuild = format!("{plain}/resync/{name}");
            check_rebuild_place(&plain, &rebuild).unwrap_or_else(|e| panic!("{rebuild}: {e}"));
        }
        assert_eq!(version(&table), before, "nothing committed");

        let other = format!("{table}/resync/wide");
        step(
            &other,
            &[json!({ "op": "c", "id": 2, "v": "b", "ver": 2, "w": "x" })],
            9,
            true,
        )
        .unwrap();
        let claimed = version(&other).unwrap() + 1;
        let e = adopt_in_store(&table, &other).unwrap_err().to_string();
        assert!(e.contains("schema is not the table's"), "{e}");
        assert!(!adoption_marked(&other).unwrap(), "its marker is undone");
        assert_eq!(version(&other), Some(claimed), "its claim stays");
        assert_eq!(version(&table), before, "nothing committed");
        assert_eq!(ids(&table), vec![1]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A step of the table that commits while it adopts (after its checks, before its commit)
    /// takes the version the adoption would: the adoption is a conflict, and nothing of it is
    /// left (its marker and its tombstone file undone). Run again, it lands.
    #[test]
    fn a_table_that_moves_on_while_it_adopts_makes_it_a_conflict_and_leaves_nothing() {
        let dir = tmp("moved");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
        let tombstone_files = || {
            crate::objects_under(&format!("{table}/metadata"), 1000)
                .unwrap()
                .into_iter()
                .filter(|k| k.starts_with("tombstones-"))
                .count()
        };
        let before = tombstone_files();
        let moved = std::cell::Cell::new(false);
        let e = adopt_in_store_checked(&table, &rebuild, &|_, _| {
            if !moved.replace(true) {
                step(&table, &[c("c", 3, "x", 4)], 6, false).map_err(|e| e.to_string())?;
            }
            Ok(())
        })
        .unwrap_err();
        assert!(matches!(e, ShapeError::Conflict(_)), "{e}");
        assert!(!adoption_marked(&rebuild).unwrap(), "its marker undone");
        assert_eq!(tombstone_files(), before, "its tombstone file undone");
        assert_eq!(ids(&table), vec![1, 3], "the step's commit stands");

        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert_eq!(s.tombstones, 1, "{s:?}");
        assert_eq!(ids(&table), vec![2]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A marker left by an adoption that did not land: begun again as the same snapshot while
    /// the table has not moved, refused once it has.
    #[test]
    fn an_adoption_begun_before_is_begun_again_as_the_same_snapshot_or_refused() {
        let dir = tmp("again");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2)], 9, false).unwrap();
        let r = Place::open(&rebuild).unwrap();
        let at = version(&table).unwrap();

        // Begun at a version the table has moved past: whether it landed cannot be told.
        let stale = AdoptionMarker {
            snapshot_id: 77,
            base_version: at - 1,
            files_dropped: false,
            tombstones_key: None,
            claimed: None,
            claimed_uuid: None,
            claimed_from: None,
            catalog_base: None,
        };
        r.put(&marker_key(), stale.text().into_bytes()).unwrap();
        let e = adopt_in_store(&table, &rebuild).unwrap_err().to_string();
        assert!(e.contains("was begun at the table's version"), "{e}");

        // Begun at the table's version: begun again, as the snapshot it chose.
        let begun = AdoptionMarker {
            base_version: at,
            ..stale
        };
        r.put(&marker_key(), begun.text().into_bytes()).unwrap();
        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert_eq!(s.snapshot_id, 77, "{s:?}");
        assert_eq!(ids(&table), vec![2]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A store whose conditional create of one key (`lost`, a commit's metadata file) answers
    /// with an error, after it applied the put or before (`applied`), and whose every read of
    /// that key fails after (`tripped`): a commit whose outcome cannot be told, read back or by
    /// the table. Before the create, the key reads as the inner store has it (missing: the
    /// table's next version, which every look at the table's version reads for). A put not
    /// applied is held (`held`), to land late. With `late`, it is no lost answer: the create
    /// of `lost` puts `late` first, an earlier commit landing late, and is then refused; and
    /// with `blind` (`n`) too, `n` reads of `lost` are served after it (the commit's own
    /// read-back the first) and every read after fails.
    #[derive(Debug)]
    struct LostCommit {
        inner: Arc<dyn ObjectStore>,
        lost: ObjPath,
        applied: bool,
        tripped: std::sync::atomic::AtomicBool,
        /// Reads of `lost` served once tripped, before they fail.
        reads_left: std::sync::atomic::AtomicUsize,
        held: std::sync::Mutex<Option<object_store::PutPayload>>,
        late: Option<object_store::PutPayload>,
        blind: Option<usize>,
        /// A key deleted as the run again's commit is refused (with `late`): as an operator
        /// deleting a marker by hand while that run holds the lock.
        gone: std::sync::Mutex<Option<ObjPath>>,
        /// A key whose next put after the run again's commit is refused (with `late`) fails.
        unput: std::sync::Mutex<Option<ObjPath>>,
        unput_armed: std::sync::Mutex<Option<ObjPath>>,
    }

    impl LostCommit {
        /// The table at `table` as a place on such a store, its commit of `version` the one
        /// lost; and the store, to read what it held.
        fn on(
            table: &str,
            version: u64,
            applied: bool,
            late: Option<object_store::PutPayload>,
            blind: Option<usize>,
        ) -> (Place, Arc<LostCommit>) {
            let (inner, key) = build_store(table).unwrap();
            let lost = child_key(&key, &metadata_key(version));
            let store = Arc::new(LostCommit {
                inner,
                lost,
                applied,
                tripped: Default::default(),
                reads_left: Default::default(),
                held: Default::default(),
                late,
                blind,
                gone: Default::default(),
                unput: Default::default(),
                unput_armed: Default::default(),
            });
            let p = Place {
                url: table.to_string(),
                store: store.clone(),
                key,
            };
            (p, store)
        }
    }

    impl std::fmt::Display for LostCommit {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "LostCommit")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for LostCommit {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            {
                let mut armed = self.unput_armed.lock().unwrap();
                if armed.as_ref() == Some(location) {
                    *armed = None;
                    return Err(object_store::Error::Generic {
                        store: "LostCommit",
                        source: "the put timed out".into(),
                    });
                }
            }
            if *location == self.lost && matches!(opts.mode, object_store::PutMode::Create) {
                if let Some(first) = &self.late {
                    self.inner
                        .put_opts(location, first.clone(), opts.clone())
                        .await?;
                    let refused = self.inner.put_opts(location, payload, opts).await;
                    let gone = self.gone.lock().unwrap().take();
                    if let Some(key) = gone {
                        self.inner.delete(&key).await?;
                    }
                    *self.unput_armed.lock().unwrap() = self.unput.lock().unwrap().take();
                    if let Some(n) = self.blind {
                        self.reads_left
                            .store(n, std::sync::atomic::Ordering::SeqCst);
                        self.tripped
                            .store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    return refused;
                }
                self.tripped
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                if self.applied {
                    self.inner.put_opts(location, payload, opts).await?;
                } else {
                    *self.held.lock().unwrap() = Some(payload);
                }
                return Err(object_store::Error::Generic {
                    store: "LostCommit",
                    source: "the connection was reset".into(),
                });
            }
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        // Rust 1.100 renames `fetch_update` to `try_update`, which 1.85 (the workspace's
        // `rust-version`) does not have.
        #[allow(deprecated)]
        async fn get_opts(
            &self,
            location: &ObjPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if *location == self.lost
                && self.tripped.load(std::sync::atomic::Ordering::SeqCst)
                && self
                    .reads_left
                    .fetch_update(
                        std::sync::atomic::Ordering::SeqCst,
                        std::sync::atomic::Ordering::SeqCst,
                        |n| n.checked_sub(1),
                    )
                    .is_err()
            {
                return Err(object_store::Error::Generic {
                    store: "LostCommit",
                    source: "the read timed out".into(),
                });
            }
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures_core::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> futures_core::stream::BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures_core::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A store that, once the conditional create of one key (`at`, a step's metadata file) has
    /// landed, runs `then` to its end on a thread of its own before it answers: a step stalled
    /// just after its create, while another run (an adoption) goes on. [`When`] says where else
    /// it may run.
    struct PauseAfterCreate {
        inner: Arc<dyn ObjectStore>,
        at: ObjPath,
        then: Then,
        when: When,
    }

    /// What a [`PauseAfterCreate`] runs, once: shared with a delete's keys as they are read.
    type Then = Arc<std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>>;

    fn then(f: impl FnOnce() + Send + 'static) -> Then {
        Arc::new(std::sync::Mutex::new(Some(Box::new(f))))
    }

    /// Run `then` to its end on a thread of its own, if it has not run.
    fn run(then: &Then) {
        let f = then.lock().unwrap().take();
        if let Some(f) = f {
            std::thread::spawn(f).join().unwrap();
        }
    }

    /// Where a [`PauseAfterCreate`] runs its `then`.
    #[derive(Clone, Copy, PartialEq)]
    enum When {
        /// Once the create of `at` has landed, before it answers.
        AfterCreate,
        /// Before the create of `at` is sent: a step stalled after its look for the marker, its
        /// files staged.
        BeforeCreate,
        /// Before a read of `at` is sent: a reader stalled between two reads.
        BeforeGet,
        /// Before the delete of `at` is sent, as the store reads it from the keys to delete.
        BeforeDelete,
    }

    /// The keys a delete is sent for, `then` run before the one at `at` goes on.
    struct BeforeDelete {
        keys: futures_core::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        at: ObjPath,
        then: Then,
    }

    impl futures_core::Stream for BeforeDelete {
        type Item = object_store::Result<ObjPath>;
        fn poll_next(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<Self::Item>> {
            let next = self.keys.as_mut().poll_next(cx);
            if let std::task::Poll::Ready(Some(Ok(k))) = &next {
                if *k == self.at {
                    run(&self.then);
                }
            }
            next
        }
    }

    impl std::fmt::Debug for PauseAfterCreate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PauseAfterCreate({})", self.at)
        }
    }

    impl std::fmt::Display for PauseAfterCreate {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "PauseAfterCreate")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for PauseAfterCreate {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: object_store::PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            let create = matches!(opts.mode, object_store::PutMode::Create) && *location == self.at;
            if create && self.when == When::BeforeCreate {
                self.pause();
            }
            let put = self.inner.put_opts(location, payload, opts).await;
            if create && self.when == When::AfterCreate && put.is_ok() {
                self.pause();
            }
            put
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if self.when == When::BeforeGet && *location == self.at {
                self.pause();
            }
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures_core::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> futures_core::stream::BoxStream<'static, object_store::Result<ObjPath>> {
            match self.when {
                When::BeforeDelete => self.inner.delete_stream(Box::pin(BeforeDelete {
                    keys: locations,
                    at: self.at.clone(),
                    then: self.then.clone(),
                })),
                _ => self.inner.delete_stream(locations),
            }
        }
        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures_core::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    impl PauseAfterCreate {
        fn pause(&self) {
            run(&self.then);
        }
    }

    /// The clean-up's order, which [`finished_before`] relies on: the record is written and the
    /// rebuild's metadata removed before its marker goes, so a run cut short is begun again
    /// with its marker, or finds its record with no marker and says it finished. Looked at as
    /// the marker's delete is sent: the record is there, and of `metadata/` only the marker and
    /// the run's lock.
    #[test]
    fn an_adoptions_record_is_written_before_its_marker_goes() {
        let dir = tmp("order");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2)], 9, false).unwrap();
        let (inner, key) = build_store(&rebuild).unwrap();
        let seen = Arc::new(std::sync::Mutex::new(None));
        let (r, got) = (rebuild.clone(), seen.clone());
        let store: Arc<dyn ObjectStore> = Arc::new(PauseAfterCreate {
            inner,
            at: child_key(&key, &marker_key()),
            then: then(move || {
                *got.lock().unwrap() = Some(crate::objects_under(&r, 1000).unwrap());
            }),
            when: When::BeforeDelete,
        });
        let rebuild_p = Place {
            url: rebuild.clone(),
            store,
            key,
        };
        let s = adopt_places(Place::open(&table).unwrap(), rebuild_p, &|_, _| Ok(())).unwrap();
        assert_eq!(s.clean_up_stopped, None, "{s:?}");
        let left = seen
            .lock()
            .unwrap()
            .take()
            .expect("the marker's delete was sent");
        assert!(left.iter().any(|k| k == ADOPTED_RECORD), "{left:?}");
        let lock = format!("metadata/{ADOPTION_LOCK}");
        let meta: Vec<_> = left.iter().filter(|k| k.starts_with("metadata/")).collect();
        assert!(meta.iter().any(|k| **k == marker_key()), "{left:?}");
        assert!(
            meta.iter().all(|k| **k == marker_key() || **k == lock),
            "{left:?}"
        );
        assert!(!adoption_marked(&rebuild).unwrap(), "its clean-up finished");
        let again = adopt_in_store(&table, &rebuild).unwrap();
        assert!(again.finished_earlier, "{again:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A rebuild read by the table's prune between its first commit and its next step: the
    /// prune finds no commit, then (the commit landed, and the next step removed the start
    /// meanwhile) no start. It reads the table again, and holds for the commit's position.
    #[test]
    fn a_prune_that_reads_a_rebuild_as_its_start_goes_holds_for_its_commit() {
        let dir = tmp("handoff");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        let start = "log-start.json";
        let (inner, key) = build_store(&rebuild).unwrap();
        let start_key = child_key(&key, start);
        let (s, k) = (inner.clone(), start_key.clone());
        block_on(async move { Ok(s.put(&k, b"{}".to_vec().into()).await.map(|_| ())) })
            .unwrap()
            .unwrap();
        let r = rebuild.clone();
        let store: Arc<dyn ObjectStore> = Arc::new(PauseAfterCreate {
            inner,
            at: start_key,
            then: then(move || {
                step(&r, &[c("c", 2, "b", 2)], 9, false).unwrap();
                // The next step's removal, through a client of its own: the paused reader's
                // holds a connection of a runtime that is not driven while it waits.
                let (s, key) = build_store(&r).unwrap();
                let k = child_key(&key, "log-start.json");
                block_on(async move { Ok(s.delete(&k).await) })
                    .unwrap()
                    .unwrap();
            }),
            when: When::BeforeGet,
        });
        let read =
            block_on(async move { unadopted_in_store(&store, &key, "the rebuild", start).await })
                .unwrap();
        match read {
            RebuildInStore::Table(m) => assert_eq!(
                shapeshift_iceberg::table_source_position(&m, "kafka").unwrap(),
                Some(json!({ "at": { "0": 9 }, "of": FEED })),
                "{m}"
            ),
            other => panic!("the commit is not held for: {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A step stalled just after its create, while the adoption reads the version it made,
    /// adopts it and finishes its clean-up (its record written): resumed, the step finds the
    /// record, and its commit, which the adoption read, is kept, its files the table's. A
    /// commit made after the claim, at the version the claim took, is taken back; and the
    /// adoption run again says it finished, the stalled step's version hint notwithstanding.
    #[test]
    fn a_step_read_by_the_adoption_it_stalled_across_keeps_its_files() {
        let dir = tmp("stalled");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2)], 9, false).unwrap();
        let v = version(&rebuild).unwrap();

        // The rebuild's next step, held just after its create of version v + 1 while the
        // adoption runs to its end.
        let (inner, key) = build_store(&rebuild).unwrap();
        let (t, r) = (table.clone(), rebuild.clone());
        let adopted: Arc<std::sync::Mutex<Option<AdoptSummary>>> = Default::default();
        let got = adopted.clone();
        let pause = Arc::new(PauseAfterCreate {
            inner,
            at: child_key(&key, &metadata_key(v + 1)),
            then: then(move || {
                *got.lock().unwrap() = Some(adopt_in_store(&t, &r).unwrap());
            }),
            when: When::AfterCreate,
        });
        step_on(&rebuild, pause, &[c("c", 3, "c", 3)], 12).unwrap();
        let s = adopted.lock().unwrap().take().expect("the adoption ran");
        assert!(!s.finished_earlier, "{s:?}");
        assert_eq!(
            ids(&table),
            vec![2, 3],
            "the stalled step's commit was adopted"
        );
        assert_files_there(&table);
        let record: Value = serde_json::from_slice(
            &Place::open(&rebuild)
                .unwrap()
                .get(ADOPTED_RECORD)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(record["claimed"], json!(v + 2), "{record}");

        // Run again (its report lost): finished, though the step put its hint after the
        // clean-up.
        let again = adopt_in_store(&table, &rebuild).unwrap();
        assert!(again.finished_earlier, "{again:?}");

        // A commit at the version the claim took, after the clean-up: taken back.
        let late = json!({ "table-uuid": Value::Null })
            .to_string()
            .into_bytes();
        let (store, key) = build_store(&rebuild).unwrap();
        let nc = block_on(async move { Ok(publish_metadata(&store, &key, v + 2, late).await) })
            .unwrap()
            .unwrap_err();
        assert!(nc.refused, "{}", nc.error);
        assert!(nc.error.to_string().contains("taken back"), "{}", nc.error);
        assert!(!Place::open(&rebuild)
            .unwrap()
            .exists(&metadata_key(v + 2))
            .unwrap());
        assert_eq!(ids(&table), vec![2, 3]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Two steps of a rebuild make the same version: the second is held after its look for the
    /// marker, its files staged, and before its create. Meanwhile the first makes that version,
    /// and the adoption reads it, adopts it and cleans up, the version made free again. Resumed,
    /// the second step's create lands, and it finds the record: its commit is not the one the
    /// adoption read at that version, so it is taken back, and fails. The table holds the first
    /// step's commit, every file it names there.
    #[test]
    fn a_step_that_makes_again_the_version_the_adoption_read_is_taken_back() {
        let dir = tmp("made-again");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2)], 9, false).unwrap();
        let v = version(&rebuild).unwrap();

        let (inner, key) = build_store(&rebuild).unwrap();
        let (t, r) = (table.clone(), rebuild.clone());
        let adopted: Arc<std::sync::Mutex<Option<AdoptSummary>>> = Default::default();
        let got = adopted.clone();
        let pause = Arc::new(PauseAfterCreate {
            inner,
            at: child_key(&key, &metadata_key(v + 1)),
            then: then(move || {
                step(&r, &[c("c", 3, "c", 3)], 12, false).unwrap();
                *got.lock().unwrap() = Some(adopt_in_store(&t, &r).unwrap());
            }),
            when: When::BeforeCreate,
        });
        let e = step_on(&rebuild, pause, &[c("c", 4, "d", 4)], 12)
            .unwrap_err()
            .to_string();
        assert!(e.contains("none the adoption read"), "{e}");
        let s = adopted.lock().unwrap().take().expect("the adoption ran");
        assert!(!s.finished_earlier, "{s:?}");
        let record: Value = serde_json::from_slice(
            &Place::open(&rebuild)
                .unwrap()
                .get(ADOPTED_RECORD)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(record["claimed"], json!(v + 2), "{record}");
        assert!(
            record["claimed_from"]
                .as_str()
                .is_some_and(|f| f.starts_with("sha256:")),
            "{record}"
        );
        assert_eq!(
            ids(&table),
            vec![2, 3],
            "the first step's commit was adopted"
        );
        assert_files_there(&table);
        assert!(
            !Place::open(&rebuild)
                .unwrap()
                .exists(&metadata_key(v + 1))
                .unwrap(),
            "the second step's metadata file is deleted"
        );
        // Run again: finished, with no table there again.
        let again = adopt_in_store(&table, &rebuild).unwrap();
        assert!(again.finished_earlier, "{again:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Two expiries of a rebuild planned from one version in the same millisecond: each keeps
    /// the current snapshot and records that time, but one keeps more history. The first lands,
    /// and the adoption reads it, adopts it and cleans up, the version made free again. The
    /// second, stalled before its create, then makes that version: it is none the adoption
    /// read, though its time and current snapshot are the first's, so it is taken back and
    /// refused (the expiry deletes nothing). The first's metadata file, made there again, is
    /// the one read: kept.
    #[test]
    fn an_expiry_made_again_in_its_millisecond_at_the_version_the_adoption_read_is_taken_back() {
        let dir = tmp("expired-again");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        for (id, at) in [(2, 9), (3, 10), (4, 11)] {
            step(&rebuild, &[c("c", id, "b", id)], at, false).unwrap();
        }
        let (store, key) = build_store(&rebuild).unwrap();
        let prior = ObjectStoreIcebergSink::load_prior(&store, &key, &rebuild)
            .unwrap()
            .expect("a rebuild");
        let anchors = Anchors::of(&prior.metadata);
        let files = StoreFiles::open(&rebuild, anchors.clone()).unwrap();
        let plan = |retain_last| {
            let options = shapeshift_iceberg::ExpireOptions {
                older_than_ms: i64::MAX,
                retain_last,
                dry_run: false,
            };
            shapeshift_iceberg::plan_expiry(&prior, &anchors, &rebuild, &files, &options, 1_000)
                .unwrap()
                .commit
                .expect("snapshots to expire")
        };
        let (first, second) = (plan(2), plan(1));
        assert_eq!(first.version, second.version);
        let meta = |b: &[u8]| serde_json::from_slice::<Value>(b).unwrap();
        let (a, b) = (meta(&first.metadata_bytes), meta(&second.metadata_bytes));
        assert_eq!(a["last-updated-ms"], b["last-updated-ms"]);
        assert_eq!(a["current-snapshot-id"], b["current-snapshot-id"]);
        assert_ne!(a["snapshots"], b["snapshots"]);

        // Through the plan's own client and runtime, as an expiry publishes.
        let publish = |bytes: Vec<u8>| {
            files.rt.block_on(async {
                publish_metadata(&files.store, &files.base_key, first.version, bytes).await?;
                publish_hint(&files.store, &files.base_key, first.version).await;
                Ok::<_, NotCommitted>(())
            })
        };
        publish(first.metadata_bytes.clone())
            .map_err(|nc| nc.error)
            .unwrap();
        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert!(!s.finished_earlier, "{s:?}");
        assert_eq!(ids(&table), vec![2, 3, 4], "the rebuild is the table");

        let nc = publish(second.metadata_bytes).unwrap_err();
        assert!(
            nc.error.to_string().contains("none the adoption read"),
            "{}",
            nc.error
        );
        assert!(nc.refused, "{}", nc.error);
        let at = metadata_key(first.version);
        assert!(!Place::open(&rebuild).unwrap().exists(&at).unwrap());
        assert_files_there(&table);

        publish(first.metadata_bytes)
            .map_err(|nc| nc.error)
            .unwrap();
        assert!(Place::open(&rebuild).unwrap().exists(&at).unwrap());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// An adoption into the table at `table` whose commit's answer is lost (see [`LostCommit`]):
    /// it says the outcome cannot be told, and keeps its marker and its tombstone file. Its
    /// marker, as it was left.
    fn adopt_losing_the_commit(table: &str, rebuild: &str, applied: bool) -> AdoptionMarker {
        adopt_losing(table, rebuild, applied).0
    }

    /// [`adopt_losing_the_commit`], and the commit's metadata file if it was not applied.
    fn adopt_losing(
        table: &str,
        rebuild: &str,
        applied: bool,
    ) -> (AdoptionMarker, Option<object_store::PutPayload>) {
        let next = version(table).unwrap() + 1;
        let (table_p, store) = LostCommit::on(table, next, applied, None, None);
        let rebuild_p = Place::open(rebuild).unwrap();
        let e = adopt_places(table_p, rebuild_p, &|_, _| Ok(()))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("whether it landed cannot be told")
                && e.contains("Its marker and files are kept"),
            "{e}"
        );
        assert!(adoption_marked(rebuild).unwrap(), "its marker is kept");
        let m = read_marker(&Place::open(rebuild).unwrap())
            .unwrap()
            .expect("a marker");
        let t = m.tombstones_key.as_deref().expect("a tombstone file named");
        assert!(
            Place::open(table).unwrap().exists(t).unwrap(),
            "its tombstone file is kept"
        );
        let held = store.held.lock().unwrap().clone();
        (m, held)
    }

    /// A commit that landed though its answer was lost: the table reads as adopted, and
    /// `adopt` run again finds the snapshot and finishes the adoption (its clean-up).
    #[test]
    fn a_commit_whose_answer_was_lost_but_landed_is_finished_by_a_run_again() {
        let dir = tmp("lost-landed");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
        let begun = adopt_losing_the_commit(&table, &rebuild, true);
        assert_eq!(ids(&table), vec![2], "the commit landed");

        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert!(s.finished_earlier, "{s:?}");
        assert_eq!(s.snapshot_id, begun.snapshot_id, "{s:?}");
        assert!(!adoption_marked(&rebuild).unwrap(), "its marker removed");
        assert!(crate::objects_under(&format!("{rebuild}/metadata"), 1)
            .unwrap()
            .is_empty());
        assert_eq!(ids(&table), vec![2]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A commit that did not land, its answer lost: the table has not moved, and `adopt` run
    /// again begins it again as the same snapshot. The first attempt's tombstone file, which no
    /// snapshot names, is left (it is not known to be that attempt's).
    #[test]
    fn a_commit_whose_answer_was_lost_and_did_not_land_is_begun_again_as_the_same_snapshot() {
        let dir = tmp("lost-not-landed");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
        let at = version(&table).unwrap();
        let begun = adopt_losing_the_commit(&table, &rebuild, false);
        assert_eq!(version(&table), Some(at), "the commit did not land");
        assert_eq!(ids(&table), vec![1]);

        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert!(!s.finished_earlier, "{s:?}");
        assert_eq!(s.snapshot_id, begun.snapshot_id, "{s:?}");
        assert_eq!(ids(&table), vec![2]);
        let first = begun.tombstones_key.unwrap();
        let meta = Place::open(&table).unwrap().metadata().unwrap().unwrap();
        assert!(
            !tombstone_keys_named(&meta).contains(first.as_str())
                && Place::open(&table).unwrap().exists(&first).unwrap(),
            "the first attempt's tombstone file is left, and named by no snapshot"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A commit whose answer was lost and which had not landed, landing late: after a run again
    /// read the table (unmoved) and began the adoption again, and before its own commit, which
    /// the version taken refuses. That run finds its snapshot in the table and finishes the
    /// adoption: its marker is not undone, the table is not adopted a second time, and only its
    /// own tombstone file, which no snapshot names, is deleted.
    #[test]
    fn a_lost_commit_that_lands_late_is_finished_by_the_run_again_it_refuses() {
        let dir = tmp("lost-late");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
        let at = version(&table).unwrap();
        let (begun, held) = adopt_losing(&table, &rebuild, false);
        assert_eq!(version(&table), Some(at), "the commit did not land");
        let tombstone_files = || -> Vec<String> {
            crate::objects_under(&format!("{table}/metadata"), 1000)
                .unwrap()
                .into_iter()
                .filter(|k| k.starts_with("tombstones-"))
                .collect()
        };
        let before = tombstone_files();

        let (table_p, _) = LostCommit::on(&table, at + 1, false, held, None);
        let s = adopt_places(table_p, Place::open(&rebuild).unwrap(), &|_, _| Ok(())).unwrap();
        assert!(s.finished_earlier, "{s:?}");
        assert_eq!(s.snapshot_id, begun.snapshot_id, "{s:?}");
        assert_eq!(s.version, Some(at + 1), "{s:?}");
        assert_eq!(s.clean_up_stopped, None, "{s:?}");
        assert_eq!(version(&table), Some(at + 1), "adopted once");
        assert_eq!(ids(&table), vec![2]);
        assert!(!adoption_marked(&rebuild).unwrap(), "its clean-up finished");
        assert!(crate::objects_under(&format!("{rebuild}/metadata"), 1)
            .unwrap()
            .is_empty());
        let meta = Place::open(&table).unwrap().metadata().unwrap().unwrap();
        let first = begun.tombstones_key.unwrap();
        assert!(tombstone_keys_named(&meta).contains(first.as_str()));
        assert_eq!(
            tombstone_files(),
            before,
            "the run's own tombstone file is gone"
        );
        // The record carries the claim the landed attempt read under, not the run again's
        // (made after it, one version on).
        let record: Value = serde_json::from_slice(
            &Place::open(&rebuild)
                .unwrap()
                .get(ADOPTED_RECORD)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        let claimed = begun.claimed.expect("the first attempt claimed");
        assert_eq!(record["claimed"], json!(claimed), "{record}");
        assert_eq!(
            record["claimed_from"].as_str(),
            begun.claimed_from.as_deref(),
            "{record}"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A run again that stops before its commit (here, its caller's check refuses) keeps the
    /// marker an earlier attempt made, whose commit, its answer lost, may land yet. A run again
    /// after it adopts as that snapshot.
    #[test]
    fn a_run_again_that_stops_before_its_commit_keeps_the_earlier_attempts_marker() {
        let dir = tmp("again-stops");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
        let begun = adopt_losing_the_commit(&table, &rebuild, false);

        let e = adopt_in_store_checked(&table, &rebuild, &|_, _| Err("not now".to_string()))
            .unwrap_err()
            .to_string();
        assert!(e.contains("not now"), "{e}");
        let kept = read_marker(&Place::open(&rebuild).unwrap())
            .unwrap()
            .expect("the marker is kept");
        assert_eq!(kept.snapshot_id, begun.snapshot_id);
        let own = kept.tombstones_key.expect("a tombstone file named");
        assert!(
            !Place::open(&table).unwrap().exists(&own).unwrap(),
            "no tombstone file of the run's own is left"
        );
        assert_eq!(ids(&table), vec![1]);

        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert_eq!(s.snapshot_id, begun.snapshot_id, "{s:?}");
        assert_eq!(ids(&table), vec![2]);
        assert!(!adoption_marked(&rebuild).unwrap());
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A run again whose commit is refused, the version it wanted taken, and which cannot read
    /// that version to tell whose it is: the marker is kept. The earlier attempt's commit did
    /// land there late, and a run again finishes the adoption.
    #[test]
    fn a_refused_run_again_that_cannot_read_the_version_taken_keeps_the_marker() {
        let dir = tmp("lost-late-blind");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
        let at = version(&table).unwrap();
        let (begun, held) = adopt_losing(&table, &rebuild, false);

        let (table_p, _) = LostCommit::on(&table, at + 1, false, held, Some(1));
        let e = adopt_places(table_p, Place::open(&rebuild).unwrap(), &|_, _| Ok(()))
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("cannot be read") && e.contains("Its marker is kept"),
            "{e}"
        );
        assert!(adoption_marked(&rebuild).unwrap(), "its marker is kept");
        assert_eq!(version(&table), Some(at + 1), "the earlier commit landed");

        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert!(s.finished_earlier, "{s:?}");
        assert_eq!(s.snapshot_id, begun.snapshot_id, "{s:?}");
        assert_eq!(s.clean_up_stopped, None, "{s:?}");
        assert_eq!(version(&table), Some(at + 1), "adopted once");
        assert!(!adoption_marked(&rebuild).unwrap());
        assert_eq!(ids(&table), vec![2]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A run again that finds the earlier attempt's commit landed, and whose clean-up stops
    /// before it rewrites the marker (here, the table cannot be read again): the marker holds
    /// the claim the landed attempt read under, not the run again's, and a run after records it.
    #[test]
    fn a_landed_attempts_claim_is_kept_when_the_clean_up_stops_early() {
        let dir = tmp("lost-late-stopped");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
        let at = version(&table).unwrap();
        let (begun, held) = adopt_losing(&table, &rebuild, false);
        let claimed = begun.claimed.expect("the first attempt claimed");

        // Served: the commit's read-back and the look at the version taken; the clean-up's
        // read of the table fails.
        let (table_p, _) = LostCommit::on(&table, at + 1, false, held, Some(2));
        let s = adopt_places(table_p, Place::open(&rebuild).unwrap(), &|_, _| Ok(())).unwrap();
        assert!(s.finished_earlier, "{s:?}");
        assert!(s.clean_up_stopped.is_some(), "{s:?}");
        let kept = read_marker(&Place::open(&rebuild).unwrap())
            .unwrap()
            .expect("the marker is kept");
        assert_eq!(kept.snapshot_id, begun.snapshot_id);
        assert_eq!(kept.claimed, Some(claimed), "{kept:?}");
        assert_eq!(kept.claimed_from, begun.claimed_from, "{kept:?}");

        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert!(s.finished_earlier, "{s:?}");
        assert_eq!(s.clean_up_stopped, None, "{s:?}");
        assert!(!adoption_marked(&rebuild).unwrap());
        let record: Value = serde_json::from_slice(
            &Place::open(&rebuild)
                .unwrap()
                .get(ADOPTED_RECORD)
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(record["claimed"], json!(claimed), "{record}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A marker deleted by hand while a run again holds the lock, as that run finds the earlier
    /// attempt's commit landed: the run's put, which needs no condition, writes it back with the
    /// landed claim, and its clean-up removes it, the adoption finished. A clean-up that stops
    /// (the table cannot be read again) leaves it, put back, for the next run, which finishes it.
    #[test]
    fn a_marker_deleted_by_hand_as_the_landed_claim_is_written_is_put_back_and_finished() {
        for stops in [false, true] {
            let dir = tmp(&format!("lost-late-gone-{}", stops as u8));
            let table = url(&dir.join("orders"));
            step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
            let rebuild = format!("{table}/resync/r1");
            step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
            let at = version(&table).unwrap();
            let (begun, held) = adopt_losing(&table, &rebuild, false);
            let claimed = begun.claimed.expect("the first attempt claimed");
            let (table_p, store) = LostCommit::on(&table, at + 1, false, held, stops.then_some(2));
            let rebuild_p = Place::open(&rebuild).unwrap();
            *store.gone.lock().unwrap() = Some(child_key(&rebuild_p.key, &marker_key()));
            let s = adopt_places(table_p, rebuild_p, &|_, _| Ok(())).unwrap();
            assert!(
                store.gone.lock().unwrap().is_none(),
                "the marker was deleted"
            );
            assert!(s.finished_earlier, "{stops}: {s:?}");
            assert_eq!(s.clean_up_stopped.is_some(), stops, "{s:?}");
            if stops {
                let back = read_marker(&Place::open(&rebuild).unwrap())
                    .unwrap()
                    .expect("the marker is put back");
                assert_eq!(back.snapshot_id, begun.snapshot_id);
                assert_eq!(back.claimed, Some(claimed), "{back:?}");
                let s = adopt_in_store(&table, &rebuild).unwrap();
                assert!(s.finished_earlier, "{s:?}");
                assert_eq!(s.clean_up_stopped, None, "{s:?}");
            }
            assert!(!adoption_marked(&rebuild).unwrap(), "{stops}");
            let record: Value = serde_json::from_slice(
                &Place::open(&rebuild)
                    .unwrap()
                    .get(ADOPTED_RECORD)
                    .unwrap()
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(record["claimed"], json!(claimed), "{stops}: {record}");
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// A run again that finds the earlier attempt's commit landed and cannot put the landed
    /// claim into the marker: a clean-up that finishes records that claim all the same; one
    /// that stops (the table cannot be read again) says the marker may hold this run's.
    #[test]
    fn a_landed_claim_that_cannot_be_put_is_recorded_or_said() {
        for stops in [false, true] {
            let dir = tmp(&format!("lost-late-unput-{}", stops as u8));
            let table = url(&dir.join("orders"));
            step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
            let rebuild = format!("{table}/resync/r1");
            step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
            let at = version(&table).unwrap();
            let (begun, held) = adopt_losing(&table, &rebuild, false);
            let claimed = begun.claimed.expect("the first attempt claimed");
            let (table_p, store) = LostCommit::on(&table, at + 1, false, held, stops.then_some(2));
            // The rebuild on the same store, so that its marker's put goes through it.
            let rebuild_p = Place {
                url: rebuild.clone(),
                store: store.clone(),
                key: Place::open(&rebuild).unwrap().key,
            };
            *store.unput.lock().unwrap() = Some(child_key(&rebuild_p.key, &marker_key()));
            let s = adopt_places(table_p, rebuild_p, &|_, _| Ok(())).unwrap();
            assert!(
                store.unput.lock().unwrap().is_none()
                    && store.unput_armed.lock().unwrap().is_none(),
                "the landed claim's put failed"
            );
            assert!(s.finished_earlier, "{stops}: {s:?}");
            match stops {
                false => {
                    assert_eq!(s.clean_up_stopped, None, "{s:?}");
                    assert!(!adoption_marked(&rebuild).unwrap());
                    let record: Value = serde_json::from_slice(
                        &Place::open(&rebuild)
                            .unwrap()
                            .get(ADOPTED_RECORD)
                            .unwrap()
                            .unwrap(),
                    )
                    .unwrap();
                    assert_eq!(record["claimed"], json!(claimed), "{record}");
                }
                true => {
                    let why = s.clean_up_stopped.expect("the clean-up stopped");
                    assert!(
                        why.contains("could not be given the landed attempt's claim"),
                        "{why}"
                    );
                    let kept = read_marker(&Place::open(&rebuild).unwrap())
                        .unwrap()
                        .expect("the marker is kept");
                    assert_ne!(kept.claimed, Some(claimed), "this run's: {kept:?}");
                }
            }
            let _ = std::fs::remove_dir_all(&dir);
        }
    }

    /// After an adoption finished: a marker written back (a late write, applied after it
    /// answered) is removed by a run again, which says the adoption finished; a step's commit
    /// to the rebuild after the clean-up (one stalled across the adoption, between its look for
    /// the marker and its create) is taken back, the table's files untouched; and a table there
    /// again all the same (a write the store applied late) is refused, the adoption standing,
    /// and the prune still reads the rebuild as adopted.
    #[test]
    fn a_marker_or_a_table_back_after_the_clean_up_is_finished_or_refused() {
        let dir = tmp("back");
        let table = url(&dir.join("orders"));
        step(&table, &[c("c", 1, "a", 1)], 5, false).unwrap();
        let rebuild = format!("{table}/resync/r1");
        step(&rebuild, &[c("c", 2, "b", 2), c("d", 9, "", 3)], 9, false).unwrap();
        let s = adopt_in_store(&table, &rebuild).unwrap();
        assert!(!adoption_marked(&rebuild).unwrap());

        let stale = AdoptionMarker {
            snapshot_id: s.snapshot_id,
            base_version: s.version.unwrap() - 1,
            files_dropped: false,
            tombstones_key: None,
            claimed: None,
            claimed_uuid: None,
            claimed_from: None,
            catalog_base: None,
        };
        Place::open(&rebuild)
            .unwrap()
            .put(&marker_key(), stale.text().into_bytes())
            .unwrap();
        let again = adopt_in_store(&table, &rebuild).unwrap();
        assert!(again.finished_earlier, "{again:?}");
        assert_eq!(again.snapshot_id, s.snapshot_id, "{again:?}");
        assert_eq!(again.clean_up_stopped, None, "{again:?}");
        assert!(!adoption_marked(&rebuild).unwrap(), "the marker is removed");
        assert!(crate::objects_under(&format!("{rebuild}/metadata"), 1)
            .unwrap()
            .is_empty());

        let e = step(&rebuild, &[c("c", 5, "e", 9)], 50, false)
            .unwrap_err()
            .to_string();
        assert!(e.contains("taken back"), "{e}");
        assert!(crate::objects_under(&format!("{rebuild}/metadata"), 1)
            .unwrap()
            .is_empty());
        assert_eq!(version(&table), s.version);
        assert_eq!(ids(&table), vec![2], "the table's files are its own still");

        let meta = Place::open(&table)
            .unwrap()
            .get(&metadata_key(s.version.unwrap()))
            .unwrap()
            .unwrap();
        Place::open(&rebuild)
            .unwrap()
            .put(&metadata_key(1), meta)
            .unwrap();
        let e = adopt_in_store(&table, &rebuild).unwrap_err().to_string();
        assert!(e.contains("has a table again"), "{e}");
        assert_eq!(version(&table), s.version, "the adoption stands");
        assert_eq!(ids(&table), vec![2]);
        assert_eq!(
            rebuilds_in_store(&table, "start.json", 10).unwrap(),
            vec![(rebuild.clone(), RebuildInStore::Adopted)]
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
