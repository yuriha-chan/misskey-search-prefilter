use rocksdb::{Options, DB, ReadOptions};
use std::sync::Arc;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::path::Path;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use lindera::LinderaResult;
use rocksdb_inverted_index::language_detector;
use rocksdb_inverted_index::tokenizer;
use rocksdb_inverted_index::query;

#[path = "index_server/bitmap_postings.rs"]
mod bitmap_postings;

#[cfg(test)]
#[path = "index_server/test_support.rs"]
mod test_support;

use bitmap_postings::{BitmapPostings, BITMAP_STATE_CF};

const POSTING_END_ID: u64 = (1 << 56) - 1;

#[derive(Clone)]
struct InvertedIndex {
    unigram_store: Arc<DB>,
    index_store: Arc<DB>,
    bitmap_postings: Arc<BitmapPostings>,
    bitmap_min_count: u64,
}

impl InvertedIndex {
    fn new(base_path: &Path, bitmap_min_count: u64) -> anyhow::Result<Self> {
        std::fs::create_dir_all(base_path)?;
        let index_dir = base_path.join("index");
        let unigram_dir = base_path.join("unigrams");

        let mut opts = Options::default();
        opts.create_if_missing(true);
        let unigram_store = Arc::new(DB::open(&opts, unigram_dir)?);

        // Store RocksDB postings in the default column family and BitmapTrie
        // build status in the bitmap_state column family.
        opts.create_missing_column_families(true);
        let index_store = Arc::new(DB::open_cf(&opts, index_dir, [BITMAP_STATE_CF])?);
        let bitmap_postings = Arc::new(BitmapPostings::open(
            Arc::clone(&index_store),
            &base_path.join("bitmap"),
            bitmap_min_count != 0,
        )?);

        Ok(Self { unigram_store, index_store, bitmap_postings, bitmap_min_count })
    }

    fn index_note(&self, tokens: &[String], id: u64) -> anyhow::Result<()> {
        let bitmap_update = self.bitmap_postings.begin_posting_update();
        let terms: HashSet<_> = tokens.iter().map(String::as_str).collect();
        for &term in &terms {
            let key = posting_key(term, id);
            if self.index_store.get(&key)?.is_none() {
                self.index_store.put(key, [])?;
                if let Err(err) = db_increment(&self.unigram_store, term.as_bytes()) {
                    log::error!("cannot update unigram frequency: {err}");
                }
            }
        }
        // Retry BitmapTrie writes for terms whose postings already exist in RocksDB.
        bitmap_update.write_to_bitmap(&terms, id)
    }

    fn contains_posting(&self, term: &str, id: u64) -> bool {
        match self.index_store.get_pinned(posting_key(term, id)) {
            Ok(posting) => posting.is_some(),
            Err(err) => {
                log::error!("cannot check RocksDB posting for {term:?}: {err}");
                false
            }
        }
    }

    fn range_iter<'a>(
        &'a self,
        term: &'a str,
        start: u64,
        end: u64,
        forward: bool,
    ) -> impl Iterator<Item = u64> + 'a {
        debug_assert!(start < end);
        let start_key = posting_key(term, start);
        let end_key = posting_key(term, end);
        let mut options = ReadOptions::default();
        options.set_iterate_lower_bound(start_key.as_slice());
        options.set_iterate_upper_bound(end_key);

        let mut postings = self.index_store.raw_iterator_opt(options);
        if forward {
            postings.seek(&start_key);
        } else {
            postings.seek_for_prev(posting_key(term, end - 1));
        }

        // Leave the RocksDB cursor on the returned key until the caller asks
        // for another ID. The merge can stop without advancing that cursor.
        let mut advance = false;
        std::iter::from_fn(move || loop {
            if advance {
                if forward {
                    postings.next();
                } else {
                    postings.prev();
                }
            }
            let key = postings.key()?;
            advance = true;
            if let Some(id) = posting_id(term, key) {
                return Some(id);
            }
        })
        .fuse()
    }
}

// no lock, approximate
fn db_increment(db: &DB, key: &[u8]) -> Result<(), rocksdb::Error> {
   let current = db_get(db, key)?;
   db.put(key, (current + 1).to_le_bytes())
}

fn db_get(db: &DB, key: &[u8]) -> Result<u64, rocksdb::Error> {
  return match db.get(key)? {
    Some(bytes) => Ok(u64::from_le_bytes(bytes.try_into().unwrap())),
    None => Ok(0),
  };
}

fn format_radix(mut x: u64, radix: u64) -> String {
    let mut result = vec![];

    loop {
        let m = x % radix;
        x = x / radix;

        // will panic if you use a bad radix (< 2 or > 36).
        result.push(std::char::from_digit(m.try_into().unwrap(), radix.try_into().unwrap()).unwrap());
        if x == 0 {
            break;
        }
    }
    result.into_iter().rev().collect()
}

fn decode_base36_id(s: &str) -> u64 {
    u64::from_str_radix(s, 36).expect("id format error")
}

fn encode_base36_id(id: u64) -> String {
    format_radix(id, 36)
}

fn posting_key(term: &str, id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(term.len() + 8);
    key.extend_from_slice(term.as_bytes());
    key.extend_from_slice(&id.to_be_bytes());
    key
}

fn posting_id(term: &str, key: &[u8]) -> Option<u64> {
    let suffix = key.strip_prefix(term.as_bytes())?;
    Some(u64::from_be_bytes(suffix.try_into().ok()?))
}

fn parse_range(s: &str) -> (u64, u64) {
    let mut split = s.splitn(2, '-');

    let left = split.next().unwrap_or("");
    let right = split.next().unwrap_or("");

    let start = if left.is_empty() {
        0
    } else {
        decode_base36_id(left)
    };

    let end = if right.is_empty() {
        u64::MAX
    } else {
        decode_base36_id(right)
    };

    (start, end)
}

async fn handle_client(stream: TcpStream, index: InvertedIndex, detector: Arc<language_detector::LanguageDetector>) -> LinderaResult<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();

    while reader.read_line(&mut line).await.unwrap() > 0 {
        let parts: Vec<&str> = line.trim().split_whitespace().collect();
        if parts.is_empty() {
            line.clear();
            continue;
        }

        match parts[0] {
            "i" => {
                if parts.len() >= 3 {
                    let id = decode_base36_id(parts[1]);
                    let text = parts[2..].join(" ");

                    let tokens = tokenizer::tokenize(&text, Arc::clone(&detector));
                    if let Err(err) = index.index_note(&tokens, id) {
                        log::error!("cannot index note {id}: {err:#}");
                        writer.write_all(b"Er\n").await.unwrap();
                        line.clear();
                        continue;
                    }
                }
                writer.write_all(b"Ok\n").await.unwrap();
            }
            "q" => {
                if parts.len() >= 5 {
                    let forward: bool;
                    match parts[1] {
                        "a" => {
                            forward = true;
                        }
                        "d" => {
                            forward = false;
                        }
                        &_ => todo!()
                    }
                    let limit = parts[2].parse::<usize>().unwrap();
                    let (start, end) = parse_range(parts[3]);
                    let text = parts[4..].join(" ");
                    let result = evaluate_query(&index, &text, Arc::clone(&detector), start, end, forward, limit);
                    let out: Vec<String> = result.into_iter().map(encode_base36_id).collect();
                    writer.write_all(b"Ok ").await.unwrap();
                    writer.write_all(out.join(" ").as_bytes()).await.unwrap();
                    writer.write_all(b"\n").await.unwrap();
                }
            }
            _ => {
                writer.write_all(b"Er\n").await.unwrap();
            }
        }

        line.clear();
    }
    Ok(())
}

fn has_difference(query: &query::Query) -> bool {
    match query {
        query::Query::Diff(..) => true,
        query::Query::Or(left, right) | query::Query::And(left, right) => {
            has_difference(left) || has_difference(right)
        }
        query::Query::Keyword(_) => false,
    }
}

fn min_freq_token(
    tokens: &[String],
    lookup: &mut impl FnMut(&str) -> Option<u64>,
) -> (u64, String) {
    let mut min_freq = u64::MAX;
    let mut min_token = String::new();
    for token in tokens {
        if let Some(freq) = lookup(token) {
            if freq < min_freq {
                min_freq = freq;
                min_token.clone_from(token);
            }
        }
    }
    (min_freq, min_token)
}

fn evaluate_query(
    index: &InvertedIndex,
    query_str: &str,
    detector: Arc<language_detector::LanguageDetector>,
    start: u64,
    end: u64,
    forward: bool,
    limit: usize,
) -> Vec<u64> {
    let end = end & POSTING_END_ID;
    if start >= end || limit == 0 {
        return Vec::new();
    }
    let mut parser = query::QueryParser::new(query_str);
    let ast = parser.parse_expr();
    let supports_bitmap = index.bitmap_min_count != 0 && !has_difference(&ast);
    // Preserve atom boundaries for frequency tie-breaking in the RocksDB path.
    // Both search paths use these token groups.
    let clauses: Vec<Vec<Vec<String>>> = query::to_dnf(ast)
        .into_iter()
        .map(|clause| {
            clause.atoms.into_iter().map(|atom| {
                tokenizer::tokenize(&atom.key, Arc::clone(&detector))
            }).collect()
        })
        .collect();

    let mut frequencies = HashMap::new();
    let mut lookup = |token: &str| {
        if let Some(&frequency) = frequencies.get(token) {
            return frequency;
        }
        let frequency = db_get(&index.unigram_store, token.as_bytes()).ok();
        frequencies.insert(token.to_owned(), frequency);
        frequency
    };

    if supports_bitmap && clauses.iter().flatten().all(|tokens| !tokens.is_empty()) {
        let mut bitmap_clauses = Vec::with_capacity(clauses.len());
        let mut eligible = HashSet::new();
        for clause in &clauses {
            let mut tokens: Vec<_> = clause.iter().flatten().cloned().collect();
            tokens.sort_unstable();
            tokens.dedup();
            bitmap_clauses.push(tokens);
        }
        for token in bitmap_clauses.iter().flatten() {
            if lookup(token).is_some_and(|count| count >= index.bitmap_min_count) {
                eligible.insert(token.as_str());
            }
        }
        match index.bitmap_postings.search(&bitmap_clauses, &eligible, start, end, forward, limit) {
            Ok(Some(ids)) => return ids,
            Ok(None) => (),
            Err(err) => log::error!("bitmap search failed, using RocksDB: {err:#}"),
        }
    }

    search_rocksdb(index, &clauses, &mut lookup, start, end, forward, limit)
}

fn search_rocksdb(
    index: &InvertedIndex,
    clauses: &[Vec<Vec<String>>],
    lookup: &mut impl FnMut(&str) -> Option<u64>,
    start: u64,
    end: u64,
    forward: bool,
    limit: usize,
) -> Vec<u64> {
    // Clauses with the same rarest token can share one posting iterator.
    let mut filters_by_token: HashMap<String, Vec<Vec<&str>>> = HashMap::new();
    for clause in clauses {
        let mut min_freq = u64::MAX;
        let mut min_token = String::new();
        for tokens in clause {
            let (freq, token) = min_freq_token(tokens, lookup);
            if freq <= min_freq {
                min_freq = freq;
                min_token = token;
            }
        }
        if min_token.is_empty() {
            continue;
        }
        let mut required: Vec<_> = clause.iter().flatten()
            .map(String::as_str)
            .filter(|&token| token != min_token)
            .collect();
        required.sort_unstable();
        required.dedup();
        filters_by_token.entry(min_token).or_default().push(required);
    }

    let candidates: Vec<_> = filters_by_token.iter().collect();
    let mut streams: Vec<_> = candidates.iter()
        .map(|(token, _)| index.range_iter(token, start, end, forward))
        .collect();
    merge_and_take(&mut streams, limit, forward, |stream, id| {
        candidates[stream].1.iter().any(|clause| {
            clause.iter().all(|term| index.contains_posting(term, id))
        })
    })
}

/// Merges sorted candidate streams and returns up to `limit` distinct passing IDs.
fn merge_and_take(
    streams: &mut [impl Iterator<Item = u64>],
    limit: usize,
    ascending: bool,
    mut passes: impl FnMut(usize, u64) -> bool,
) -> Vec<u64> {
    if limit == 0 {
        return Vec::new();
    }
    if let [stream] = streams {
        return stream.filter(|&id| passes(0, id)).take(limit).collect();
    }

    // BinaryHeap is a max heap. Invert the ID for ascending queries.
    let priority = |id: u64| if ascending { !id } else { id };
    let mut heads = BinaryHeap::with_capacity(streams.len());
    for (index, stream) in streams.iter_mut().enumerate() {
        if let Some(id) = stream.next() {
            heads.push((priority(id), index, id));
        }
    }

    let mut result = Vec::new();
    while let Some((_, index, id)) = heads.pop() {
        if result.last() != Some(&id) && passes(index, id) {
            result.push(id);
            if result.len() == limit {
                break;
            }
        }

        if let Some(next) = streams[index].next() {
            heads.push((priority(next), index, next));
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::TestDir;
    use anyhow::Result;
    use std::cell::Cell;

    #[test]
    fn rocksdb_or_merge_respects_ranges_and_deduplicates_in_both_orders() -> Result<()> {
        let dir = TestDir::new()?;
        let index = InvertedIndex::new(&dir.0, 0)?;
        for (term, ids) in [("a", &[1, 3, 5, 8][..]), ("b", &[2, 3, 6, 9]), ("ab", &[4])] {
            for &id in ids {
                index.index_store.put(posting_key(term, id), [])?;
            }
        }

        for (ascending, expected) in [(true, [3, 5]), (false, [6, 5])] {
            let mut streams = ["a", "b", "missing"].map(|term| index.range_iter(term, 3, 8, ascending));
            assert_eq!(merge_and_take(&mut streams, 2, ascending, |_, _| true), expected);
        }
        let mut streams = ["a", "b"].map(|term| index.range_iter(term, 3, 8, false));
        assert_eq!(merge_and_take(&mut streams, 10, false, |_, _| true), [6, 5, 3]);
        Ok(())
    }

    #[test]
    fn rocksdb_and_filters_each_clause_before_the_or_limit() -> Result<()> {
        let dir = TestDir::new()?;
        let index = InvertedIndex::new(&dir.0, 0)?;
        for (term, ids) in [
            ("a", &[1, 4, 5, 7, 9][..]),
            ("b", &[2, 4, 6, 8, 9]),
            ("x", &[5, 7]),
            ("y", &[2, 4, 6, 9]),
            ("z", &[1, 5]),
        ] {
            for &id in ids {
                index.index_store.put(posting_key(term, id), [])?;
            }
        }
        let clauses = [
            vec![vec!["a".into()], vec!["x".into()]],
            vec![vec!["b".into(), "y".into()]],
            vec![vec!["a".into()], vec!["z".into()]],
        ];
        let mut lookup = |token: &str| Some(if matches!(token, "a" | "b") { 1 } else { 10 });
        let search = search_rocksdb;
        assert_eq!(search(&index, &clauses[..2], &mut lookup, 1, 10, true, 2), [2, 4]);
        assert_eq!(search(&index, &clauses[..2], &mut lookup, 1, 10, false, 3), [9, 7, 6]);
        assert_eq!(search(&index, &clauses[..1], &mut lookup, 1, 10, true, 2), [5, 7]);
        assert_eq!(search(&index, &clauses, &mut lookup, 1, 10, true, 8), [1, 2, 4, 5, 6, 7, 9]);
        Ok(())
    }

    #[test]
    fn merge_advances_only_the_selected_stream_until_the_limit() {
        let reads = [Cell::new(0), Cell::new(0)];
        let postings = [[1, 2, 3, 4], [100, 101, 102, 103]];
        let mut streams = std::array::from_fn::<_, 2, _>(|index| {
            let read = &reads[index];
            postings[index].iter().copied().inspect(move |_| read.set(read.get() + 1))
        });

        assert!(merge_and_take(&mut streams, 0, true, |_, _| true).is_empty());
        assert_eq!([reads[0].get(), reads[1].get()], [0, 0]);
        assert_eq!(merge_and_take(&mut streams, 2, true, |_, _| true), [1, 2]);
        assert_eq!([reads[0].get(), reads[1].get()], [2, 1]);
    }

    #[test]
    fn merge_reselects_after_rejection_and_only_counts_passing_ids() {
        let mut streams = [[1, 4, 7].into_iter(), [2, 4, 6].into_iter()];
        let mut checked = Vec::new();
        let ids = merge_and_take(&mut streams, 2, true, |index, id| {
            checked.push((index, id));
            (index, id) == (1, 2) || (index, id) == (0, 4)
        });
        assert_eq!(ids, [2, 4]);
        assert_eq!(checked, [(0, 1), (1, 2), (1, 4), (0, 4)]);

        let mut single = [[1, 2, 3, 4].into_iter()];
        assert_eq!(merge_and_take(&mut single, 2, true, |_, id| id % 2 == 0), [2, 4]);
    }
}

#[tokio::main]
async fn main() {
    env_logger::init();
    let bitmap_min_count = match std::env::var("BITMAP_MIN_TERM_COUNT") {
        Ok(value) => value.parse().expect("BITMAP_MIN_TERM_COUNT must be an unsigned integer"),
        Err(std::env::VarError::NotPresent) => 100_000,
        Err(err) => panic!("cannot read BITMAP_MIN_TERM_COUNT: {err}"),
    };
    let index = InvertedIndex::new(Path::new("./data"), bitmap_min_count)
        .expect("cannot open search prefilter index");

    let listener = TcpListener::bind("0.0.0.0:8080").await.unwrap();
    let detector = Arc::new(language_detector::LanguageDetector::new());

    loop {
        let Ok((socket, _)) = listener.accept().await else { continue };
        let idx = index.clone();
        let det = Arc::clone(&detector);
        tokio::spawn(async move {
            _ = handle_client(socket, idx, det).await;
        });
    }
}
