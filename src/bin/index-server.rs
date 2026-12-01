use rocksdb::{Direction, IteratorMode, Options, DB, ReadOptions, WriteBatch};
use std::sync::Arc;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use lindera::LinderaResult;
use rocksdb_inverted_index::language_detector;
use rocksdb_inverted_index::tokenizer;
use rocksdb_inverted_index::query;

#[path = "index_server/bitmap_postings.rs"]
mod bitmap_postings;

use bitmap_postings::{sync_writes, BitmapPostings, BITMAP_STATE_CF};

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

        // The default column family still holds the original RocksDB postings.
        // Readiness lives alongside it so a posting and its readiness update
        // can be committed in one RocksDB write batch.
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
        let mut inserted = Vec::new();
        {
            let mut bitmap_update = self.bitmap_postings.begin_posting_update();
            let mut rocksdb_batch = WriteBatch::default();
            let mut seen = HashSet::new();
            for term in tokens.iter().map(String::as_str) {
                if !seen.insert(term) {
                    continue;
                }
                let key = posting_key(term, id);
                if self.index_store.get(&key)?.is_none() {
                    rocksdb_batch.put(key, []);
                    inserted.push(term);
                }
            }
            if inserted.is_empty() {
                return Ok(());
            }

            // Record the postings and any incomplete markers in the same RocksDB batch.
            if bitmap_update.mark_incomplete(&inserted, id, &mut rocksdb_batch)? {
                self.index_store.write_opt(rocksdb_batch, &sync_writes())?;
                bitmap_update.write_to_bitmap(id);
            } else {
                self.index_store.write(rocksdb_batch)?;
            }
        }
        for term in inserted {
            if let Err(err) = db_increment(&self.unigram_store, term.as_bytes()) {
                log::error!("cannot update unigram frequency: {err}");
            }
        }
        Ok(())
    }

    fn range_iter(&self, term: &str, start: u64, end: u64, forward: bool, limit: usize) -> Vec<u64> {
        if start >= end || limit == 0 {
            return Vec::new();
        }
        let start_key = posting_key(term, start);
        let end_key = posting_key(term, end);

        let mut ro = ReadOptions::default();
        ro.set_iterate_upper_bound(&*end_key);
        ro.set_iterate_lower_bound(&*start_key);

        let mode = if forward {
            IteratorMode::From(&*start_key, Direction::Forward)
        } else {
            IteratorMode::From(&*end_key, Direction::Reverse)
        };
        self.index_store.iterator_opt(mode, ro)
            .filter_map(|res| res.ok())
            .filter_map(|(key, _)| posting_id(term, &key))
            .take(limit)
            .collect()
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
    // Keep token groups per atom so the RocksDB fallback can select the same
    // rarest token as before without tokenizing the expression a second time.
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

    // RocksDB: select the rarest token for each DNF clause.
    let search_tokens: HashSet<_> = clauses.iter().map(|clause| {
        let mut min_freq = u64::MAX;
        let mut min_token = String::new();
        for tokens in clause {
            let (freq, token) = min_freq_token(tokens, &mut lookup);
            if freq <= min_freq {
                min_freq = freq;
                min_token = token;
            }
        }
        min_token
    }).collect();

    let ids_streams: Vec<_> = search_tokens.into_iter()
        .map(|token| index.range_iter(&token, start, end, forward, limit))
        .collect();
    merge_and_take(&ids_streams, limit, forward)
}

fn merge_and_take(streams: &[Vec<u64>], limit: usize, ascending: bool) -> Vec<u64> {
    let k = streams.len();
    if k == 0 {
        return vec![];
    }
    let mut indices = vec![0; k]; // 各ストリームの現在位置
    let mut result = Vec::with_capacity(limit);
    let mut last_id: Option<u64> = None;

    loop {
        let heads = streams.iter().enumerate().filter(|(i, stream)| indices[*i] < stream.len()).map(|(i, stream)| (i, stream[indices[i]]));
        if let Some((stream_idx, selected)) = if ascending { heads.min_by_key(|(_, val)| *val) } else { heads.max_by_key(|(_, val)| *val) } {
            if Some(selected) != last_id {
                result.push(selected);
                last_id = Some(selected);
                if result.len() == limit {
                    break;
                }
            }
            indices[stream_idx] += 1;
        } else {
            break; // ストリームを使い切った
        };
    }
    result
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
