use anyhow::{anyhow, Context, Result};
use bitmaptrie_storage::{Order, Storage};
use rocksdb::{ColumnFamily, Direction, IteratorMode, Options, WriteBatch, WriteOptions, DB};
use std::collections::HashSet;
use std::path::Path;
use std::sync::mpsc::{self, SyncSender};
use std::sync::{Arc, Mutex, RwLock};

pub(super) const STATE_CF: &str = "bitmap_state";
pub(super) const END_ID: u64 = (1 << 56) - 1;
const NEXT_SET: &[u8] = b"next";
const TERM_PREFIX: u8 = b't';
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

pub(super) struct Auxiliary {
    core: Arc<Core>,
    jobs: SyncSender<String>,
}

struct Core {
    db: Arc<DB>,
    storage: RwLock<Option<Storage>>,
    queued: Mutex<HashSet<String>>,
}

impl Auxiliary {
    pub(super) fn open(db: Arc<DB>, path: &Path, enabled: bool) -> Result<Self> {
        let storage = if !enabled {
            None
        } else if path.try_exists()? {
            match Storage::open(path) {
                Ok(storage) => Some(storage),
                Err(err) => {
                    log::error!("cannot open bitmap index, using RocksDB: {err}");
                    None
                }
            }
        } else {
            // A missing bitmap directory cannot certify any existing ready markers.
            let cf = db.cf_handle(STATE_CF).expect("bitmap state column family");
            let mut batch = WriteBatch::default();
            batch.delete_range_cf(cf, [TERM_PREFIX], [TERM_PREFIX + 1]);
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

    pub(super) fn insert(&self, tokens: &[String], id: u64) -> Result<Vec<usize>> {
        let mut storage = self.core.storage.write().unwrap();
        let cf = self.core.cf();
        let mut seen = HashSet::new();
        let mut inserted = Vec::new();
        let mut postings = WriteBatch::default();
        let mut affected = Vec::new();
        for (i, term) in tokens.iter().enumerate() {
            if !seen.insert(term) {
                continue;
            }
            let key = posting_key(term, id);
            if self.core.db.get(&key)?.is_some() {
                continue;
            }
            postings.put(key, []);
            inserted.push(i);
            if id < END_ID {
                if let Some(state) = self.core.term(term)? {
                    if state.ready {
                        postings.put_cf(
                            cf,
                            state_key(term),
                            TermState {
                                ready: false,
                                ..state
                            }
                            .bytes(),
                        );
                    }
                    affected.push((term, state));
                }
            }
        }
        if inserted.is_empty() {
            return Ok(inserted);
        }
        if affected.is_empty() {
            self.core.db.write(postings)?;
            return Ok(inserted);
        }

        // In one durable RocksDB batch, record the documents and revoke readiness.
        // A crash before restoring readiness causes a full, idempotent backfill.
        self.core.db.write_opt(postings, &sync_writes())?;
        let Some(bitmap) = storage.as_mut() else {
            return Ok(inserted);
        };
        if let Err(err) = bitmap.insert_batch(affected.iter().map(|(_, state)| (state.set, id))) {
            log::error!("cannot update bitmap index, using RocksDB: {err}");
            *storage = None;
            return Ok(inserted);
        }

        let mut completed = WriteBatch::default();
        for (term, state) in affected.into_iter().filter(|(_, state)| state.ready) {
            completed.put_cf(cf, state_key(term), state.bytes());
        }
        if !completed.is_empty() {
            if let Err(err) = self.core.db.write_opt(completed, &sync_writes()) {
                log::error!("cannot restore bitmap readiness: {err}");
            }
        }
        Ok(inserted)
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
            [sets] if sets.len() == 2 && start == 0 && end == END_ID => {
                bitmap.intersection(sets[0], sets[1], order, &mut result)?
            }
            _ if start == 0 && end == END_ID => bitmap.search_dnf(&indexed, order, &mut result)?,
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

impl Core {
    fn cf(&self) -> &ColumnFamily {
        self.db
            .cf_handle(STATE_CF)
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
                if id < END_ID {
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

fn sync_writes() -> WriteOptions {
    let mut options = WriteOptions::default();
    options.set_sync(true);
    options
}

fn state_key(term: &str) -> Vec<u8> {
    let mut key = vec![TERM_PREFIX];
    key.extend_from_slice(term.as_bytes());
    key
}

pub(super) fn posting_key(term: &str, id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(term.len() + 8);
    key.extend_from_slice(term.as_bytes());
    key.extend_from_slice(&id.to_be_bytes());
    key
}

pub(super) fn posting_id(term: &str, key: &[u8]) -> Option<u64> {
    let suffix = key.strip_prefix(term.as_bytes())?;
    Some(u64::from_be_bytes(suffix.try_into().ok()?))
}

/// Preserve the server's 56-bit exclusive upper bound.
pub(super) fn range_end(end: u64) -> u64 {
    end & END_ID
}

pub(super) fn open_primary(path: &Path) -> Result<DB, rocksdb::Error> {
    let mut options = Options::default();
    options.create_if_missing(true);
    options.create_missing_column_families(true);
    DB::open_cf(&options, path, [STATE_CF])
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
                std::env::temp_dir().join(format!("bitmap-aux-{}-{timestamp}", std::process::id()));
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
        let db = Arc::new(open_primary(&dir.0.join("index"))?);
        let aux = Auxiliary::open(Arc::clone(&db), &dir.0.join("bitmap"), true)?;
        for (tokens, key) in [(&["a", "b"][..], 7), (&["a"][..], 8), (&["c"][..], 9)] {
            aux.insert(
                &tokens.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>(),
                key,
            )?;
        }

        for term in ["a", "b", "c"] {
            aux.core.build(term)?;
        }
        let and = [vec!["a".into(), "b".into()]];
        let only_a_eligible = HashSet::from(["a"]);
        assert_eq!(
            aux.search(&and, &only_a_eligible, 0, END_ID, false, 16)?,
            None
        );
        let all_eligible = HashSet::from(["a", "b", "c"]);
        assert_eq!(
            aux.search(&and, &all_eligible, 0, END_ID, false, 16)?,
            Some(vec![7])
        );

        aux.insert(&["a".into(), "b".into()], 10)?;
        assert!(aux.core.term("a")?.unwrap().ready);
        let dnf = [and[0].clone(), vec!["c".into()]];
        assert_eq!(
            aux.search(&dnf, &all_eligible, 7, 10, false, 1)?,
            Some(vec![9])
        );
        assert_eq!(
            aux.search(&dnf, &all_eligible, 7, 11, true, 3)?,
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
        let db = Arc::new(open_primary(&db_path)?);
        let aux = Auxiliary::open(db, &dir.0.join("bitmap"), true)?;
        let query = [vec!["a".into()]];
        assert_eq!(
            aux.search(&query, &HashSet::new(), 0, END_ID, false, 16)?,
            None
        );
        assert!(aux.core.term("a")?.is_none());

        let eligible = HashSet::from(["a"]);
        assert_eq!(aux.search(&query, &eligible, 0, END_ID, false, 16)?, None);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if let Some(ids) = aux.search(&query, &eligible, 0, END_ID, false, 16)? {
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
    fn interrupted_posting_update_is_rebuilt_before_ready() -> Result<()> {
        let dir = TestDir::new()?;
        let db = Arc::new(open_primary(&dir.0.join("index"))?);
        let path = dir.0.join("bitmap");
        let aux = Auxiliary::open(Arc::clone(&db), &path, true)?;
        aux.insert(&["a".into()], 7)?;
        aux.core.build("a")?;

        // Simulate termination immediately after the primary WAL was written.
        let state = aux.core.term("a")?.unwrap();
        let mut pending = WriteBatch::default();
        pending.put(posting_key("a", 10), []);
        pending.put_cf(
            aux.core.cf(),
            state_key("a"),
            TermState {
                ready: false,
                ..state
            }
            .bytes(),
        );
        db.write_opt(pending, &sync_writes())?;
        // Release the bitmap explicitly before the detached worker exits.
        aux.core.storage.write().unwrap().take();
        drop(aux);

        let aux = Auxiliary::open(Arc::clone(&db), &path, true)?;
        assert!(!aux.core.term("a")?.unwrap().ready);
        let query = [vec!["a".into()]];
        let eligible = HashSet::from(["a"]);
        // Suppress the automatic job so the fallback and rebuild can be checked separately.
        aux.core.queued.lock().unwrap().insert("a".into());
        assert_eq!(aux.search(&query, &eligible, 0, END_ID, false, 16)?, None);
        aux.core.build("a")?;
        assert_eq!(
            aux.search(&query, &eligible, 0, END_ID, false, 16)?,
            Some(vec![10, 7])
        );

        aux.core.storage.write().unwrap().take();
        drop(aux);
        let aux = Auxiliary::open(db, &path, true)?;
        assert!(aux.core.term("a")?.unwrap().ready);
        assert_eq!(
            aux.search(&query, &eligible, 0, END_ID, false, 16)?,
            Some(vec![10, 7])
        );
        Ok(())
    }
}
