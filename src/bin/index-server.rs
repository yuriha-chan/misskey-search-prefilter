use rocksdb::{Direction, IteratorMode, Options, DB, ReadOptions};
use std::sync::Arc;
use std::collections::HashSet;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use lindera::LinderaResult;
use rocksdb_inverted_index::language_detector;
use rocksdb_inverted_index::tokenizer;
use rocksdb_inverted_index::query;

#[derive(Clone)]
struct InvertedIndex {
    unigram_store: Arc<DB>,
    // bigram_store: Arc<DB>,
    index_store: Arc<DB>,
}

impl InvertedIndex {
    fn new(base_path: &str) -> Self {
        std::fs::create_dir_all(base_path).unwrap();

        let index_dir = format!("{}/index", base_path);
        let unigram_dir = format!("{}/unigrams", base_path);

        let mut opts = Options::default();
        opts.create_if_missing(true);

        let index_store = Arc::new(DB::open(&opts, index_dir).unwrap());
        let unigram_store = Arc::new(DB::open(&opts, unigram_dir).unwrap());

        Self {
            unigram_store,
            index_store,
        }
    }

    fn index(&mut self, term: &str, id: u64) {
        let mut key = Vec::with_capacity(term.len() + 8);
        key.extend_from_slice(term.as_bytes());
        key.extend_from_slice(&id.to_be_bytes());
        match self.index_store.get(&key).unwrap() {
            Some(_) => {
            }
            None => {
                self.index_store.put(key, b"").unwrap();
                _ = db_increment(&self.unigram_store, term.as_bytes());
            }
        }
    }

    fn range_iter(&self, term: &str, start: u64, end: u64, forward: bool, limit: usize) -> Vec<u64> {
        let mut start_key = Vec::with_capacity(term.len() + 8);
        start_key.extend_from_slice(term.as_bytes());
        start_key.extend_from_slice(&start.to_be_bytes());

        let mut end_key = Vec::with_capacity(term.len() + 8);
        end_key.extend_from_slice(term.as_bytes());
        // ensure 56 bits
        end_key.extend_from_slice(&(end << 8 >> 8).to_be_bytes());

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
            .filter_map(|(k, _v)| {
                if k.len() < term.len() + 8 {
                    return None;
                }
                let id_bytes: [u8; 8] = k[k.len()-8..].try_into().ok()?;
                Some(u64::from_be_bytes(id_bytes))
            })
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

async fn handle_client(stream: TcpStream, mut index: InvertedIndex, detector: Arc<language_detector::LanguageDetector>) -> LinderaResult<()> {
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
                    for token in tokens.iter() {
                        index.index(&token, id);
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

fn min_freq_token<E>(atom: query::Atom, lookup: &impl Fn(&[u8]) -> Result<u64, E>, detector: Arc<language_detector::LanguageDetector>) -> (u64, String) {
    let tokens = tokenizer::tokenize(&atom.key, detector);
    let mut min_freq = u64::MAX;
    let mut min_token = String::new();
    for t in tokens {
        if let Ok(f) = lookup(t.as_bytes()) {
            if f < min_freq {
                min_freq = f;
                min_token = t.to_string();
            }
        }
    }
    (min_freq, min_token)
}

fn evaluate_query(index: &InvertedIndex, query_str: &str, detector: Arc<language_detector::LanguageDetector>, start: u64, end: u64, forward: bool, limit: usize) -> Vec<u64> {
    let mut parser = query::QueryParser::new(query_str);
    let ast = parser.parse_expr();

    // convert to DNF
    let clauses = query::to_dnf(ast);
    if clauses.is_empty() {
        return vec![];
    }

    // find most significant token for each DNF clause
    let unigram_lookup = |bytes: &[u8]| db_get(&index.unigram_store, bytes);
    let search_tokens: HashSet<_> = clauses.into_iter().map(|clause| {
        let mut min_freq = u64::MAX;
        let mut min_token = String::new();
        for atom in clause.atoms {
            let (f, t) = min_freq_token(atom, &unigram_lookup, detector.clone());
            if f <= min_freq {
                min_freq = f;
                min_token = t.to_string();
            }
        }
        min_token}).collect();

    // get document IDs
    let ids_streams: Vec<_> = search_tokens.into_iter().map(|token| {
         index.range_iter(&token, start, end, forward, limit)
    }).collect();

    if ids_streams.is_empty() {
        return vec![];
    }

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
    let base_path = "./data".to_string();
    let index = InvertedIndex::new(&base_path);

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
