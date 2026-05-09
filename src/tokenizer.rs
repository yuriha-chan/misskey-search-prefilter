use regex::Regex;
use lindera::tokenizer::Tokenizer as LinderaTokenizer;
use lindera::tokenizer::TokenizerBuilder;
use lindera::token::Token;
use lindera::LinderaResult;
use lazy_static::lazy_static;
use std::collections::HashMap;
use std::cmp;
use std::sync::Arc;
use std::collections::HashSet;
use std::path::Path;
use std::fs;
use crate::language_detector;

trait Tokenizer: Send + Sync {
    fn tokenize(&self, text: &str) -> Vec<String>;
}

struct LinderaWrapper {
    tokenizer: LinderaTokenizer,
    lang: language_detector::Language,
    stop_words: HashSet<String>,
}

impl LinderaWrapper {
    fn new(config_path: &str, stopwords_path: &str, lang: language_detector::Language) -> LinderaResult<Self> {
        let tokenizer = TokenizerBuilder::from_file(Path::new(config_path))?.build()?;
        let stop_words: HashSet<String> = fs::read_to_string(stopwords_path).unwrap()
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
            .map(String::from)
            .collect();
        Ok(Self { tokenizer, lang, stop_words })
    }

    fn filter_token(&self, token: &mut Token) -> bool {
        if self.stop_words.contains(&token.surface.to_string()) {
            return false;
        }
        if has_repetition(&token.surface.to_string()) {
            return false;
        }

        match self.lang {
            language_detector::Language::Japanese => {
                // UniDic: details[4]=品詞大分類, details[5]=品詞中分類
                    let pos = token.get_detail(0).unwrap_or("*").to_string();
                    let sub = token.get_detail(1).unwrap_or("*").to_string();
                    // 助詞、助動詞、記号、非自立可能を除外
                    if pos == "接続詞" || pos == "助詞" || pos == "助動詞" || pos == "補助記号" || sub == "非自立可能" {
                        return false;
                    }
                true
            }
            language_detector::Language::Chinese => {
                true
            }
            language_detector::Language::Korean => {
                // フィルタ対象: 助詞(J), 語尾(E), 接尾辞(X), 記号(S)
                    let pos = token.get_detail(0).unwrap_or("*").to_string();
                    // 助詞(J*), 語尾(E*), 接尾辞(X*), 記号(S*), 感嘆詞(I) などを除外
                    if pos.starts_with('J') || pos.starts_with('E') || pos.starts_with('X') ||
                       pos.starts_with('S') || pos == "IC" {
                        return false;
                    }
                // 短すぎるトークン (1文字) を除外 (例: 은, 는, 이, 가)
                if token.surface.len() <= 1 {
                    return false;
                }
                true
            }
            _ => true,
        }
    }
}

impl Tokenizer for LinderaWrapper {
    fn tokenize(&self, text: &str) -> Vec<String> {
        let suffixed = text.to_owned() + "@";
        let mut tokens = match self.tokenizer.tokenize(&suffixed) {
            Ok(ts) => ts,
            Err(_) => return vec![],
        };
        tokens.pop();
        tokens.retain_mut(|t| self.filter_token(t));
        tokens.iter()
            .map(|t| t.surface.to_string())
            .collect::<Vec<_>>().iter()
            .flat_map(|t| t.split("・"))
            .map(|t| t.trim_start_matches('ー').to_string())
            .collect()
    }
}

struct SimpleTokenizer;

impl Tokenizer for SimpleTokenizer {
    fn tokenize(&self, text: &str) -> Vec<String> {
        text.split_whitespace()
            .flat_map(|word| {
                word.split(|c: char| !c.is_alphanumeric() && c != '\'')
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_lowercase())
                    .collect::<Vec<_>>()
            })
            .collect()
    }
}

fn collapse_repeated_chars(s: &str, collapse_set: &str) -> String {
    let set: HashSet<char> = collapse_set.chars().collect();
    let mut result = String::new();
    let mut prev_collapsible = None;

    for ch in s.chars() {
        if !set.contains(&ch) {
            // 対象外の文字は常に追加し、直前の対象文字情報をリセット
            result.push(ch);
            prev_collapsible = None;
        } else {
            // 対象文字の場合、直前と同じならスキップ、異なるなら追加
            if Some(ch) != prev_collapsible {
                result.push(ch);
                prev_collapsible = Some(ch);
            }
        }
    }
    result
}

pub fn clean_text(input: &str) -> String {
    // Remove $[ ... ] blocks
    let bracket_re = Regex::new(r"\$\[([^\[\]]*)\]").unwrap();
    let result = bracket_re.replace_all(input, |caps: &regex::Captures| {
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

    // Remove HTML tags (both opening and closing)
    let tag_re = Regex::new(r"</?[a-zA-Z][^>]*>").unwrap();
    let result = tag_re.replace_all(&result, "");

    // Remove URLs
    let url_re = Regex::new(r"https?://\S+").unwrap();
    let result = url_re.replace_all(&result, "");

    // Remove shortcodes (like :hoge:)
    let shortcode_re = Regex::new(r":[a-zA-Z_][a-zA-Z0-9_]*:").unwrap();
    let result = shortcode_re.replace_all(&result, "");

    // Remove mentions
    let mention_re = Regex::new(r"@[a-zA-Z0-9_\.-]+").unwrap();
    let result = mention_re.replace_all(&result, "");

    // Remove symbols
    let nwsp_emoji_re = Regex::new(r"\u{200B}|\p{Emoji}|\u{22}").unwrap();
    let result = nwsp_emoji_re.replace_all(&result, "");

    // Collapse repetitions
    let result = collapse_repeated_chars(&result, "ぁぃぅぇぉっァィゥェォッー～!");

    // Step 6: Normalize whitespace: collapse multiple spaces and trim
    let result = result
        .split_whitespace()
        .collect::<Vec<&str>>()
        .join(" ");

    result
}

lazy_static! {
    static ref TOKENIZERS: HashMap<language_detector::Language, Box<dyn Tokenizer>> = {
        let mut map: HashMap<language_detector::Language, Box<dyn Tokenizer>> = HashMap::new();


        LinderaWrapper::new("./Japanese.yml", "./Japanese.stop", language_detector::Language::Japanese).unwrap();
        if let Ok(tokenizer) = LinderaWrapper::new("./Japanese.yml", "./Japanese.stop", language_detector::Language::Japanese) {
            map.insert(language_detector::Language::Japanese, Box::new(tokenizer));
        } else {
            eprintln!("Warning: Japanese dictionary not found at ./lindera-unidic");
            map.insert(language_detector::Language::Japanese, Box::new(SimpleTokenizer));
        }

        if let Ok(tokenizer) = LinderaWrapper::new("./Chinese.yml", "./Chinese.stop", language_detector::Language::Chinese) {
            map.insert(language_detector::Language::Chinese, Box::new(tokenizer));
        } else {
            eprintln!("Warning: Chinese dictionary not found at ./lindera-cc-cedict");
            map.insert(language_detector::Language::Chinese, Box::new(SimpleTokenizer));
        }

        if let Ok(tokenizer) = LinderaWrapper::new("./Korean.yml", "./Korean.stop", language_detector::Language::Korean) {
            map.insert(language_detector::Language::Korean, Box::new(tokenizer));
        } else {
            eprintln!("Warning: Korean dictionary not found at ./lindera-ko-dic");
            map.insert(language_detector::Language::Korean, Box::new(SimpleTokenizer));
        }

        map.insert(language_detector::Language::English, Box::new(SimpleTokenizer));
        map
    };
}

pub fn tokenize(text: &str, detector: Arc<language_detector::LanguageDetector>) -> Vec<String> {
    let detected = detector.detect(text);
    let tokenizer = TOKENIZERS.get(&detected).unwrap_or(&TOKENIZERS[&language_detector::Language::English]);
    tokenizer.tokenize(text)
}

// filter functions
fn has_repetition(s: &str) -> bool {
    let chars: Vec<char> = s.chars().collect();
    let n = chars.len();
    for pattern_len in 1..= cmp::min(6, n / 4) {
        let mut i = 0;
        while i <= n - 4 * pattern_len {
            let pattern = &chars[i..i + pattern_len];
            let mut rep = 1;

            while i + (rep + 1) * pattern_len <= n
                && &chars[i + rep * pattern_len..i + (rep + 1) * pattern_len] == pattern
            {
                rep += 1;
            }

            if rep >= 4 {
                return true
            } else {
                i += 1;
            }
        }
    }
    false
}
