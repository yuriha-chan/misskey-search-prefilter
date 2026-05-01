use rocksdb::{DB, Options};
use std::env;

fn main() {
    let args: Vec<String> = env::args().collect();
    let path = args.get(1).map(|p| p.as_str()).unwrap_or(".");
    let opts = Options::default();
    let db = DB::open_for_read_only(&opts, path, true).unwrap();
    
    let iter = db.iterator(rocksdb::IteratorMode::Start);
    for item in iter {
        let (key, value) = item.unwrap();
        if let Ok(s) = std::str::from_utf8(&key) {
            println!("{:?} -> {:?}", s, value);
        } else {
            println!("{:?} -> {:?}", key, value);
        }
    }
}
