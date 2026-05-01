use regex::Regex;
use anyhow::{anyhow, Context, Result};
use std::env;
use std::time::Duration;
use tokio::io::{AsyncWriteExt, AsyncReadExt};
use tokio::net::TcpStream;
use tokio::time::interval;
use tokio_postgres::{Client, Config, NoTls, Row};
use indicatif::{ProgressBar, ProgressStyle};

pub fn transform(input: &str) -> String {
    // Step 1: Process $[ ... ] blocks
    let bracket_re = Regex::new(r"\$\[([^\[\]]*)\]").unwrap();
    let after_brackets = bracket_re.replace_all(input, |caps: &regex::Captures| {
        let inner = caps[1].trim();
        if inner.is_empty() {
            return String::new();
        }

        // Split into tokens by whitespace
        let tokens: Vec<&str> = inner.split_whitespace().collect();
        if tokens.is_empty() {
            return String::new();
        }

        // First token may contain command and optional attributes (e.g., "position.x=2,y=3")
        let first = tokens[0];
        let (command, _attrs) = if let Some(dot_pos) = first.find('.') {
            (first[..dot_pos].to_string(), Some(first[dot_pos + 1..].to_string()))
        } else {
            (first.to_string(), None)
        };

        // Remaining tokens are the text content
        let text_tokens = &tokens[1..];

        match command.as_str() {
            "ruby" => {
                if !text_tokens.is_empty() {
                    text_tokens[0].to_string()
                } else {
                    String::new()
                }
            }
            _ => text_tokens.join(" "),
        }
    });

    // Step 2: Remove HTML tags (both opening and closing)
    let tag_re = Regex::new(r"</?[a-zA-Z][^>]*>").unwrap();
    let no_tags = tag_re.replace_all(&after_brackets, "");

    // Step 3: Remove URLs
    let url_re = Regex::new(r"https?://\S+").unwrap();
    let no_urls = url_re.replace_all(&no_tags, "");

    // Step 4: Remove shortcodes like :hoge:
    let shortcode_re = Regex::new(r":[a-zA-Z_][a-zA-Z0-9_]*:").unwrap();
    let no_shortcodes = shortcode_re.replace_all(&no_urls, "");

    // Step 5: Normalize whitespace: collapse multiple spaces and trim
    let normalized = no_shortcodes
        .split_whitespace()
        .collect::<Vec<&str>>()
        .join(" ");

    normalized
}

/// PostgreSQL に接続する
async fn connect_db(host: &str, port: u16, dbname: &str, user: &str, password: &str) -> Result<Client> {
    let mut config = Config::new();
    config
        .host(host)
        .port(port)
        .dbname(dbname)
        .user(user)
        .password(password);
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            log::error!("PostgreSQL connection error: {}", e);
        }
    });
    Ok(client)
}

/// index サーバーにソケット接続する
async fn connect_socket(host: &str, port: u16) -> Result<TcpStream> {
    let addr = format!("{}:{}", host, port);
    TcpStream::connect(&addr)
        .await
        .with_context(|| format!("Failed to connect to socket server {}", addr))
}

/// ソケットにデータを書き込み、サーバーからの "Ok\n" を読み取る
async fn write_and_read_ok(socket: &mut TcpStream, data: &[u8]) -> Result<()> {
    socket.write_all(data).await?;
    let mut buf = [0u8; 3];
    let _ = socket.read_exact(&mut buf).await;
    Ok(())
}

/// メッセージをソケットに送信し、失敗時は再接続して再送する
async fn send_with_reconnect(
    socket: &mut TcpStream,
    host: &str,
    port: u16,
    data: &[u8],
) -> Result<()> {
    if let Err(e) = write_and_read_ok(socket, data).await {
        log::warn!("Send failed: {}. Trying to reconnect...", e);
        *socket = connect_socket(host, port).await?;
        write_and_read_ok(socket, data).await
            .context("Reconnected but still failed to send")?;
        log::info!("Reconnected and resent message");
    }
    Ok(())
}

/// 1つの投稿を index サーバーへ送信する
async fn send_post(
    socket: &mut TcpStream,
    index_host: &str,
    index_port: u16,
    id: &str,
    text: &str,
) -> Result<()> {
    for line in text.split('\n') {
        let msg = format!("i {} {}\n", id, transform(line));
        send_with_reconnect(socket, index_host, index_port, msg.as_bytes()).await?;
    }
    Ok(())
}

/// 複数の行（id, text）をまとめて処理し、最後の id を返す
async fn process_rows(
    rows: &[Row],
    socket: &mut TcpStream,
    index_host: &str,
    index_port: u16,
) -> Result<String> {
    let mut last_id = String::new();
    for row in rows {
        let id: String = row.get(0);
        if let Some(text) = row.get::<_, Option<String>>(1) {
            send_post(socket, index_host, index_port, &id, &text).await?;
        }
        last_id = id;
    }
    Ok(last_id)
}

/// 現在の最大 id を取得する（常時監視モード用）
async fn get_max_id(client: &Client) -> Result<String> {
    let sql = "SELECT id FROM note ORDER BY id DESC LIMIT 1";
    let row = client.query_one(sql, &[]).await?;
    let max_id: String = row.get(0);
    Ok(max_id)
}

/// last_id より大きな行を取得する（常時監視モード用）
async fn fetch_new_rows(client: &Client, last_id: &str) -> Result<Vec<Row>> {
    let sql = "SELECT id, text FROM note WHERE id > $1 ORDER BY id";
    let rows = client.query(sql, &[&last_id]).await?;
    Ok(rows)
}

/// 指定された開始 id 以降の行を limit 件取得する（バッチモード用）
async fn fetch_rows_from(client: &Client, start_id: &str, limit: i64) -> Result<Vec<Row>> {
    let sql = "SELECT id, text FROM note WHERE id >= $1 ORDER BY id LIMIT $2";
    let rows = client.query(sql, &[&start_id, &limit]).await?;
    Ok(rows)
}

/// 指定された id より大きな行を limit 件取得する（バッチモードのページング用）
async fn fetch_rows_after(client: &Client, last_id: &str, limit: i64) -> Result<Vec<Row>> {
    let sql = "SELECT id, text FROM note WHERE id > $1 ORDER BY id LIMIT $2";
    let rows = client.query(sql, &[&last_id, &limit]).await?;
    Ok(rows)
}

/// 常時監視モード（30秒ごとにポーリング）
async fn run_monitor_mode(
    db_host: &str,
    db_port: u16,
    db_name: &str,
    db_user: &str,
    db_pass: &str,
    index_host: &str,
    index_port: u16,
) -> Result<()> {
    let db_client = connect_db(db_host, db_port, db_name, db_user, db_pass).await?;
    let mut socket = connect_socket(index_host, index_port).await?;

    let mut last_id = get_max_id(&db_client).await?;
    log::info!("Initial last_id = {}", last_id);

    let mut interval = interval(Duration::from_secs(30));
    loop {
        interval.tick().await;
        log::debug!("Polling for new posts...");

        let rows = fetch_new_rows(&db_client, &last_id).await?;
        if !rows.is_empty() {
            let new_last_id = process_rows(&rows, &mut socket, index_host, index_port).await?;
            last_id = new_last_id;
            log::info!("Processed posts up to id {}", last_id);
        }
    }
}

/// バッチモード（start_id から num 件処理して終了）
async fn run_batch_mode(
    db_host: &str,
    db_port: u16,
    db_name: &str,
    db_user: &str,
    db_pass: &str,
    index_host: &str,
    index_port: u16,
    start_id: &str,
    num: usize,
) -> Result<()> {
    let db_client = connect_db(db_host, db_port, db_name, db_user, db_pass).await?;
    let mut socket = connect_socket(index_host, index_port).await?;

    let pb = ProgressBar::new(num as u64);
    pb.set_style(
        ProgressStyle::default_bar()
            .template("{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {pos}/{len} ({eta})")
            .unwrap()
            .progress_chars("=> "),
    );

    let mut processed = 0;
    let mut last_processed_id: Option<String> = None;
    let mut final_id = String::new();
    const PAGE_SIZE: i64 = 1000;

    while processed < num {
        let remaining = (num - processed) as i64;
        let limit = PAGE_SIZE.min(remaining);

        let rows = if let Some(ref last_id) = last_processed_id {
            fetch_rows_after(&db_client, last_id, limit).await?
        } else {
            fetch_rows_from(&db_client, start_id, limit).await?
        };

        if rows.is_empty() {
            break;
        }

        let last_id = process_rows(&rows, &mut socket, index_host, index_port).await?;
        let rows_count = rows.len();
        processed += rows_count;
        last_processed_id = Some(last_id.clone());
        final_id = last_id;
        pb.inc(rows_count as u64);
    }

    pb.finish_with_message("done");
    println!("Final processed id: {}", final_id);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::init();
    let args: Vec<String> = env::args().collect();
    match args.len() {
        8 => {
            let db_host = &args[1];
            let db_port: u16 = args[2].parse()?;
            let db_name = &args[3];
            let db_user = &args[4];
            let db_pass = &args[5];
            let index_host = &args[6];
            let index_port: u16 = args[7].parse()?;

            run_monitor_mode(
                db_host, db_port, db_name, db_user, db_pass,
                index_host, index_port,
            ).await
        }
        10 => {
            let db_host = &args[1];
            let db_port: u16 = args[2].parse()?;
            let db_name = &args[3];
            let db_user = &args[4];
            let db_pass = &args[5];
            let index_host = &args[6];
            let index_port: u16 = args[7].parse()?;
            let start_id = &args[8];
            let num: usize = args[9].parse()?;

            run_batch_mode(
                db_host, db_port, db_name, db_user, db_pass,
                index_host, index_port,
                start_id, num,
            ).await
        }
        _ => {
            eprintln!(
                "Usage (monitor): {} <db_host> <db_port> <db_name> <db_user> <db_pass> <index_host> <index_port>",
                args[0]
            );
            eprintln!(
                "Usage (batch):   {} <db_host> <db_port> <db_name> <db_user> <db_pass> <index_host> <index_port> <start_id> <num>",
                args[0]
            );
            std::process::exit(1);
        }
    }
}
