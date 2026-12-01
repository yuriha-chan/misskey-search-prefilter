use anyhow::{anyhow, Context, Result};
use bitmaptrie_storage::{Order, Storage};
use rocksdb::{ColumnFamily, Direction, IteratorMode, WriteBatch, WriteOptions, DB};
use std::collections::HashSet;
use std::path::Path;
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex, RwLock, RwLockWriteGuard};

use super::{posting_id, posting_key, POSTING_END_ID};

pub(super) const BITMAP_STATE_CF: &str = "bitmap_state";
const NEXT_SET: &[u8] = b"next";
const TERM_PREFIX: u8 = b't';
const PENDING_POSTING_PREFIX: u8 = b'p';
const BUILD_BATCH: usize = 4096;

#[derive(Clone, Copy)]
struct TermState {
    set: u32,
    ready: bool,
}

impl TermState {
    fn bytes(self) -> [u8; 5] {
        let mut bytes = [0; 5];
        bytes[..4].copy_from_slice(&self.set.to_le_bytes());
        bytes[4] = u8::from(self.ready);
        bytes
    }
}

pub(super) struct BitmapPostings {
    core: Arc<Core>,
    jobs: SyncSender<String>,
}

struct Core {
    db: Arc<DB>,
    storage: RwLock<Option<Storage>>,
    queued: Mutex<HashSet<String>>,
}

impl BitmapPostings {
    pub(super) fn open(db: Arc<DB>, path: &Path, enabled: bool) -> Result<Self> {
        let storage = if !enabled {
            None
        } else if path.try_exists()? {
            match Storage::open(path) {
                Ok(mut storage) => match replay_pending_postings(&db, &mut storage) {
                    Ok(()) => Some(storage),
                    Err(err) => {
                        log::error!("cannot replay bitmap postings, using RocksDB: {err:#}");
                        None
                    }
                },
                Err(err) => {
                    log::error!("cannot open bitmap index, using RocksDB: {err}");
                    None
                }
            }
        } else {
            // A missing bitmap directory cannot certify any existing ready markers.
            let cf = db.cf_handle(BITMAP_STATE_CF).expect("bitmap state column family");
            let mut batch = WriteBatch::default();
            batch.delete_range_cf(cf, [TERM_PREFIX], [TERM_PREFIX + 1]);
            batch.delete_range_cf(cf, [PENDING_POSTING_PREFIX], [PENDING_POSTING_PREFIX + 1]);
            batch.delete_cf(cf, NEXT_SET);
            db.write_opt(batch, &sync_writes())?;
            match Storage::create(path, u32::MAX) {
                Ok(storage) => Some(storage),
                Err(err) => {
                    log::error!("cannot create bitmap index, using RocksDB: {err}");
                    None
                }
            }
        };
        let core = Arc::new(Core {
            db,
            storage: RwLock::new(storage),
            queued: Mutex::new(HashSet::new()),
        });
        let (jobs, pending) = mpsc::sync_channel::<String>(64);
        let worker = Arc::clone(&core);
        std::thread::Builder::new()
            .name("bitmap-backfill".into())
            .spawn(move || {
                for term in pending {
                    if let Err(err) = worker.build(&term) {
                        log::error!("cannot build bitmap index for {term:?}: {err:#}");
                    }
                    worker.queued.lock().unwrap().remove(&term);
                }
            })?;
        Ok(Self { core, jobs })
    }

    pub(super) fn begin_posting_update(&self) -> BitmapPostingUpdate<'_> {
        BitmapPostingUpdate {
            core: &self.core,
            storage: self.core.storage.write().unwrap(),
            postings: Vec::new(),
        }
    }

    pub(super) fn search(
        &self,
        clauses: &[Vec<String>],
        eligible: &HashSet<&str>,
        start: u64,
        end: u64,
        forward: bool,
        limit: usize,
    ) -> Result<Option<Vec<u64>>> {
        let storage = self.core.storage.read().unwrap();
        let Some(bitmap) = storage.as_ref() else {
            return Ok(None);
        };
        let mut ready = true;
        let mut indexed = Vec::with_capacity(clauses.len());
        for clause in clauses {
            let mut sets = Vec::with_capacity(clause.len());
            for term in clause {
                if !eligible.contains(term.as_str()) {
                    ready = false;
                    continue;
                }
                match self.core.term(term)? {
                    Some(state) if state.ready => sets.push(state.set),
                    _ => {
                        ready = false;
                        self.schedule(term);
                    }
                }
            }
            indexed.push(sets);
        }
        if !ready {
            return Ok(None);
        }
        if start >= end || limit == 0 {
            return Ok(Some(Vec::new()));
        }
        let order = if forward {
            Order::Ascending
        } else {
            Order::Descending
        };
        let mut result = vec![0; limit];
        let n = match indexed.as_slice() {
            [sets] if sets.len() == 2 && start == 0 && end == POSTING_END_ID => {
                bitmap.intersection(sets[0], sets[1], order, &mut result)?
            }
            _ if start == 0 && end == POSTING_END_ID => bitmap.search_dnf(&indexed, order, &mut result)?,
            _ => bitmap.search_dnf_in_range(&indexed, start..=end - 1, order, &mut result)?,
        };
        result.truncate(n);
        Ok(Some(result))
    }

    fn schedule(&self, term: &str) {
        let mut queued = self.core.queued.lock().unwrap();
        if queued.insert(term.to_owned()) && self.jobs.try_send(term.to_owned()).is_err() {
            queued.remove(term);
        }
    }
}

/// Holds the same write lock across the RocksDB commit and the BitmapTrie
/// update, excluding BitmapTrie searches and backfill completion.
pub(super) struct BitmapPostingUpdate<'a> {
    core: &'a Core,
    storage: RwLockWriteGuard<'a, Option<Storage>>,
    postings: Vec<(u32, u64)>,
}

impl BitmapPostingUpdate<'_> {
    pub(super) fn queue_bitmap_postings(
        &mut self,
        terms: &[&str],
        id: u64,
        rocksdb_batch: &mut WriteBatch,
    ) -> Result<bool> {
        if id >= POSTING_END_ID {
            return Ok(false);
        }
        let cf = self.core.cf();
        for &term in terms {
            if let Some(state) = self.core.term(term)? {
                let posting = (state.set, id);
                rocksdb_batch.put_cf(cf, pending_posting_key(posting), []);
                self.postings.push(posting);
            }
        }
        Ok(!self.postings.is_empty())
    }

    pub(super) fn write_to_bitmap(mut self) {
        let Some(bitmap) = self.storage.as_mut() else {
            return;
        };
        if let Err(err) = apply_pending_postings(&self.core.db, bitmap, &self.postings) {
            log::error!("cannot update bitmap index, using RocksDB: {err:#}");
            *self.storage = None;
        }
    }
}

fn apply_pending_postings(db: &DB, bitmap: &mut Storage, postings: &[(u32, u64)]) -> Result<()> {
    if postings.is_empty() {
        return Ok(());
    }
    bitmap.insert_batch(postings.iter().copied())?;
    let cf = db.cf_handle(BITMAP_STATE_CF).expect("bitmap state column family");
    let mut completed = WriteBatch::default();
    for &posting in postings {
        completed.delete_cf(cf, pending_posting_key(posting));
    }
    // Replaying an already applied posting is safe if the deletion is lost.
    db.write(completed)?;
    Ok(())
}

fn replay_pending_postings(db: &DB, bitmap: &mut Storage) -> Result<()> {
    let cf = db.cf_handle(BITMAP_STATE_CF).expect("bitmap state column family");
    let mut postings = Vec::new();
    let start = [PENDING_POSTING_PREFIX];
    for entry in db.iterator_cf(cf, IteratorMode::From(&start, Direction::Forward)) {
        let (key, _) = entry?;
        let Some(bytes) = key.strip_prefix(&start) else { break };
        let [a, b, c, d, id @ ..] = bytes else {
            return Err(anyhow!("invalid pending bitmap posting key"));
        };
        let set = u32::from_be_bytes([*a, *b, *c, *d]);
        let id = u64::from_be_bytes(id.try_into().context("invalid pending bitmap posting ID")?);
        postings.push((set, id));
        if postings.len() == BUILD_BATCH {
            apply_pending_postings(db, bitmap, &postings)?;
            postings.clear();
        }
    }
    apply_pending_postings(db, bitmap, &postings)
}

fn pending_posting_key((set, id): (u32, u64)) -> [u8; 13] {
    let mut key = [PENDING_POSTING_PREFIX; 13];
    key[1..5].copy_from_slice(&set.to_be_bytes());
    key[5..].copy_from_slice(&id.to_be_bytes());
    key
}

impl Core {
    fn cf(&self) -> &ColumnFamily {
        self.db
            .cf_handle(BITMAP_STATE_CF)
            .expect("bitmap state column family")
    }

    fn term(&self, term: &str) -> Result<Option<TermState>> {
        self.db
            .get_cf(self.cf(), state_key(term))?
            .map(|value| {
                let [a, b, c, d, ready @ 0..=1] = value[..] else {
                    return Err(anyhow!("invalid bitmap state"));
                };
                let set = u32::from_le_bytes([a, b, c, d]);
                Ok(TermState {
                    set,
                    ready: ready != 0,
                })
            })
            .transpose()
    }

    fn begin_build(&self, term: &str) -> Result<Option<u32>> {
        let storage = self.storage.read().unwrap();
        if storage.is_none() {
            return Ok(None);
        }
        if let Some(state) = self.term(term)? {
            return Ok((!state.ready).then_some(state.set));
        }

        let cf = self.cf();
        let set = match self.db.get_cf(cf, NEXT_SET)? {
            Some(bytes) => u32::from_le_bytes(
                bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| anyhow!("invalid bitmap set allocator"))?,
            ),
            None => 0,
        };
        let next = set.checked_add(1).context("bitmap set IDs exhausted")?;
        let mut batch = WriteBatch::default();
        batch.put_cf(cf, NEXT_SET, next.to_le_bytes());
        batch.put_cf(cf, state_key(term), TermState { set, ready: false }.bytes());
        // Sync the primary WAL before copying postings into durable bitmap files.
        self.db.write_opt(batch, &sync_writes())?;
        Ok(Some(set))
    }

    fn build(&self, term: &str) -> Result<()> {
        let Some(set) = self.begin_build(term)? else {
            return Ok(());
        };
        let first = posting_key(term, 0);
        let snapshot = self.db.snapshot();
        let mut postings = Vec::with_capacity(BUILD_BATCH);
        for item in snapshot.iterator(IteratorMode::From(&first, Direction::Forward)) {
            let (key, _) = item?;
            if !key.starts_with(term.as_bytes()) {
                break;
            }
            if let Some(id) = posting_id(term, &key) {
                if id < POSTING_END_ID {
                    postings.push((set, id));
                    if postings.len() == BUILD_BATCH {
                        self.copy(&postings)?;
                        postings.clear();
                    }
                }
            }
        }
        self.copy(&postings)?;
        let storage = self.storage.read().unwrap();
        if storage.is_some() {
            self.db.put_cf_opt(
                self.cf(),
                state_key(term),
                TermState { set, ready: true }.bytes(),
                &sync_writes(),
            )?;
        }
        Ok(())
    }

    fn copy(&self, postings: &[(u32, u64)]) -> Result<()> {
        let mut storage = self.storage.write().unwrap();
        let bitmap = storage.as_mut().context("bitmap index unavailable")?;
        if let Err(err) = bitmap.insert_batch(postings.iter().copied()) {
            *storage = None;
            return Err(err.into());
        }
        Ok(())
    }
}

pub(super) fn sync_writes() -> WriteOptions {
    let mut options = WriteOptions::default();
    options.set_sync(true);
    options
}

fn state_key(term: &str) -> Vec<u8> {
    let mut key = vec![TERM_PREFIX];
    key.extend_from_slice(term.as_bytes());
    key
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Result<Self> {
            let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let path =
                std::env::temp_dir().join(format!("bitmap-postings-{}-{timestamp}", std::process::id()));
            fs::create_dir(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn complete_terms_support_native_and_and_dnf_with_bounds() -> Result<()> {
        let dir = TestDir::new()?;
        let index = super::super::InvertedIndex::new(&dir.0, 100_000)?;
        let bitmap = &index.bitmap_postings;
        for (tokens, key) in [(&["a", "b"][..], 7), (&["a"][..], 8), (&["c"][..], 9)] {
            index.index_note(
                &tokens.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
                key,
            )?;
        }

        for term in ["a", "b", "c"] {
            bitmap.core.build(term)?;
        }
        let and = [vec!["a".into(), "b".into()]];
        let only_a_eligible = HashSet::from(["a"]);
        assert_eq!(
            bitmap.search(&and, &only_a_eligible, 0, POSTING_END_ID, false, 16)?,
            None
        );
        let all_eligible = HashSet::from(["a", "b", "c"]);
        assert_eq!(
            bitmap.search(&and, &all_eligible, 0, POSTING_END_ID, false, 16)?,
            Some(vec![7])
        );

        index.index_note(&["a".into(), "b".into(), "untracked".into()], 10)?;
        for term in ["a", "b", "untracked"] {
            assert!(index.index_store.get(posting_key(term, 10))?.is_some());
        }
        assert!(bitmap.core.term("a")?.unwrap().ready);
        assert!(bitmap.core.term("untracked")?.is_none());
        let dnf = [and[0].clone(), vec!["c".into()]];
        assert_eq!(
            bitmap.search(&dnf, &all_eligible, 7, 10, false, 1)?,
            Some(vec![9])
        );
        assert_eq!(
            bitmap.search(&dnf, &all_eligible, 7, 11, true, 3)?,
            Some(vec![7, 9, 10])
        );
        Ok(())
    }

    #[test]
    fn first_query_schedules_backfill_for_existing_rocksdb_postings() -> Result<()> {
        let dir = TestDir::new()?;
        let db_path = dir.0.join("index");
        {
            let db = DB::open_default(&db_path)?;
            db.put(posting_key("a", 7), [])?;
            db.put(posting_key("ab", 8), [])?;
        }
        let index = super::super::InvertedIndex::new(&dir.0, 100_000)?;
        assert!(index.index_store.get(posting_key("a", 7))?.is_some());
        let bitmap = &index.bitmap_postings;
        let query = [vec!["a".into()]];
        assert_eq!(
            bitmap.search(&query, &HashSet::new(), 0, POSTING_END_ID, false, 16)?,
            None
        );
        assert!(bitmap.core.term("a")?.is_none());

        let eligible = HashSet::from(["a"]);
        assert_eq!(bitmap.search(&query, &eligible, 0, POSTING_END_ID, false, 16)?, None);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if let Some(ids) = bitmap.search(&query, &eligible, 0, POSTING_END_ID, false, 16)? {
                assert_eq!(ids, [7]);
                return Ok(());
            }
            assert!(
                std::time::Instant::now() < deadline,
                "backfill did not complete"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    #[test]
    fn restart_replays_postings_without_changing_build_completion() -> Result<()> {
        let dir = TestDir::new()?;
        let path = dir.0.join("bitmap");
        let index = super::super::InvertedIndex::new(&dir.0, 100_000)?;
        let db = Arc::clone(&index.index_store);
        let bitmap = &index.bitmap_postings;
        index.index_note(&["a".into()], 7)?;
        assert!(bitmap.core.begin_build("a")?.is_some());
        assert!(!bitmap.core.term("a")?.unwrap().ready);
        bitmap.core.build("a")?;
        assert!(bitmap.core.term("a")?.unwrap().ready);

        // Stop after the primary RocksDB commit and before applying to BitmapTrie.
        let state = bitmap.core.term("a")?.unwrap();
        let mut pending = WriteBatch::default();
        pending.put(posting_key("a", 10), []);
        let mut update = bitmap.begin_posting_update();
        assert!(update.queue_bitmap_postings(&["a"], 10, &mut pending)?);
        db.write_opt(pending, &sync_writes())?;
        assert!(bitmap.core.term("a")?.unwrap().ready);
        drop(update);
        bitmap.core.storage.write().unwrap().take();
        drop(index);

        let bitmap = BitmapPostings::open(Arc::clone(&db), &path, true)?;
        assert!(bitmap.core.term("a")?.unwrap().ready);
        assert!(db.get_cf(bitmap.core.cf(), pending_posting_key((state.set, 10)))?.is_none());
        let query = [vec!["a".into()]];
        let eligible = HashSet::from(["a"]);
        assert_eq!(
            bitmap.search(&query, &eligible, 0, POSTING_END_ID, false, 16)?,
            Some(vec![10, 7])
        );

        bitmap.core.storage.write().unwrap().take();
        drop(bitmap);
        let bitmap = BitmapPostings::open(db, &path, true)?;
        assert!(bitmap.core.term("a")?.unwrap().ready);
        assert_eq!(
            bitmap.search(&query, &eligible, 0, POSTING_END_ID, false, 16)?,
            Some(vec![10, 7])
        );
        Ok(())
    }
}
