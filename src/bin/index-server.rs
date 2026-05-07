use rocksdb::{Direction, IteratorMode, Options, DB, ReadOptions};
use std::cmp;
use std::sync::Arc;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::fs;
use itertools::Itertools;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use lindera::tokenizer::Tokenizer as LinderaTokenizer;
use lindera::tokenizer::TokenizerBuilder;
use lindera::token::Token;
use lindera::LinderaResult;

use lazy_static::lazy_static;

trait Tokenizer: Send + Sync {
    fn tokenize(&self, text: &str) -> Vec<String>;
}

struct LinderaWrapper {
    tokenizer: LinderaTokenizer,
    lang: Language,
    stop_words: HashSet<String>,
}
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

impl LinderaWrapper {
    fn new(config_path: &str, stopwords_path: &str, lang: Language) -> LinderaResult<Self> {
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
            Language::Japanese => {
                // UniDic: details[4]=品詞大分類, details[5]=品詞中分類
                    let pos = token.get_detail(0).unwrap_or("*").to_string();
                    let sub = token.get_detail(1).unwrap_or("*").to_string();
                    // 助詞、助動詞、記号、非自立可能を除外
                    if pos == "接続詞" || pos == "助詞" || pos == "助動詞" || pos == "補助記号" || sub == "非自立可能" {
                        return false;
                    }
                true
            }
            Language::Chinese => {
                true
            }
            Language::Korean => {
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

lazy_static! {
    static ref TOKENIZERS: HashMap<Language, Box<dyn Tokenizer>> = {
        let mut map: HashMap<Language, Box<dyn Tokenizer>> = HashMap::new();


        if let Ok(tokenizer) = LinderaWrapper::new("./Japanese.yml", "./Japanese.stop", Language::Japanese) {
            map.insert(Language::Japanese, Box::new(tokenizer));
        } else {
            eprintln!("Warning: Japanese dictionary not found at ./lindera-unidic");
            map.insert(Language::Japanese, Box::new(SimpleTokenizer));
        }

        if let Ok(tokenizer) = LinderaWrapper::new("./Chinese.yml", "./Chinese.stop", Language::Chinese) {
            map.insert(Language::Chinese, Box::new(tokenizer));
        } else {
            eprintln!("Warning: Chinese dictionary not found at ./lindera-cc-cedict");
            map.insert(Language::Chinese, Box::new(SimpleTokenizer));
        }

        if let Ok(tokenizer) = LinderaWrapper::new("./Korean.yml", "./Korean.stop", Language::Korean) {
            map.insert(Language::Korean, Box::new(tokenizer));
        } else {
            eprintln!("Warning: Korean dictionary not found at ./lindera-ko-dic");
            map.insert(Language::Korean, Box::new(SimpleTokenizer));
        }

        map.insert(Language::English, Box::new(SimpleTokenizer));
        map
    };
}

fn tokenize(text: &str, detector: Arc<LanguageDetector>) -> Vec<String> {
    let detected = detector.detect(text);
    let tokenizer = TOKENIZERS.get(&detected).unwrap_or(&TOKENIZERS[&Language::English]);
    tokenizer.tokenize(text)
}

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

async fn handle_client(stream: TcpStream, mut index: InvertedIndex, detector: Arc<LanguageDetector>) -> LinderaResult<()> {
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

                    let tokens = tokenize(&text, Arc::clone(&detector));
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


#[derive(Debug, PartialEq, Eq, Hash)]
enum Language {
    Japanese,
    Korean,
    Chinese,
    English,
}

impl std::fmt::Display for Language {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Language::Japanese => write!(f, "Japanese"),
            Language::Korean => write!(f, "Korean"),
            Language::Chinese => write!(f, "Chinese"),
            Language::English => write!(f, "English"),
        }
    }
}

struct LanguageDetector {
    japanese_kanji: HashSet<char>,
    chinese_kanji: HashSet<char>,
    chinese_bigram: HashSet<&'static str>,
}

impl LanguageDetector {
    fn new() -> Self {
        LanguageDetector {
            japanese_kanji: "発戦関県対駅実経売気録団変楽鉄歴続収産広総権撃様番転営説伝両脚戸乗覧応巻歳催査観込図継沢挙曜専衆黒浜験済単円芸増廃仕闘辺徳蔵帰価従帯歩豊悪検訳頃児証弾読満付毎販瀬働薬絵画効翌郷囲舎庁処労徴撮姿釈抜恵壊絶拠圧仮雑険扱頼戻覚締賞栄値駆掲隣弁竜岐拡株霊姫携軽仏剣桜亜敷顔俳稲塁銃姉沼惑焼縄浅塩潟税堀隠枠聴埼押緑舗圏捜譲誘欠獣触縁濃択寛腕筋繰幌厳払柄盗齢穂亀髪弥暦覇脳渋崩阜募託歯遅笠暮閲残滝畑診窓鉱渉賛剤踏勲傾咲炭駒幡斎掘埋斉縦削垣氷耐猫僚軸披漁鎌墳狭塾穴抑菱輩荘雇僕詰陥糸悟脇啓旬棟嶋飼狙綾逮栃祉浄償贈踊偽顕筒拝菅狩謎眠騒塗挿淳債帳貸滋喫慮昼賃稚尻浴哉篠奨禄捨竣勧繋撲巣滞卵曽涼闇慎送寝握嵐傘呉弓悩稼邸耕隷箇賊蒸悠斬萩励晩銭肩媛纂誇臓霧辻摂紛畿瞬慣謡峠匠俺罰猿扉晃溝汚勉駿昔懸潤磯昧叢菓貧呪涙貯虐緩宰栽堤掃磐謙釣戯釜酷曖椎劣彫槻脅薦簿噴魅傍勘桁泣渓挟訟聡紗倶祈拘唄祀懐薫杏履篤牡墜酵笹誓腰搬慰黙芽妊犠秩禅妨践諏鋭刃堺叩暁芦籠湿瞳浸嗣牲喚諭粋揃橘虜讐嬢淵腐碁揺炉帽俣勅扇酔疫蹴壮巳凍窪佑舶遥蓄萌癖繊眞殻蒼唆刈隅鷲腫梶隼裸喪胴囚馴庵綿鍋讃枢瓶凶憧棚畜忌猟奮瑠噂淀疎絞雰岬稀暖鴨隈髄肺茎拾縛栖盆牽湊肌腸穏菩懲尿伎粘郁膨笛鍛樋剰帖靴畠漏惨娠樽砕癌隙肝頑悦賠捉牝邑歓賭賜駄喧柿砦錬剥渕嘘哨遼閥鳩膝哀荻臭喰膚峯鞍麓漠朽牟粛殴酬鶏窟弧髙燥憎缶壌粧抄嫡鋳冥嘩宴椅爪醸痴潰捧貼廻臼癒睦詐樺汁冨欺粟箕褐辱椿胆勾鉛悔欄拐甥痕厩鞭瀧綴絆疲悼吊輌稔糧礁帥綬恥穀枯﨑褒抹詠窮雌溜紳煮豚絹遮畳暇紡紺憑汎稽湧鎧憂愚寅嘆亘俵漂妄姦漆罠惚舘挨殆拶胤纏腺惣婿灘瘍鵜舷掴宛骸鵬麺戚恨".chars().collect(),
            chinese_kanji: "是國斯为會德站其尔於學个拉于而與區克动机到亞爾时賽维發此來镇巴县灣卡體罗东已內亚戰长對马语发號现军樂或經电這縣尼员后这參车數华關稱对聯當將但级總开组经总獎并屬间业圖臺链划图铁过乐說兰战种联查视广赛只些线單运进场黑團页蒙兩网傳哈类关达點统收编實專畫奧跨為据勒单份乡书歷队據门历计产每迪资该它义设很姆俱哥黃莱處們輯纳论无报托洛且你錄苏肯游擊约张阳曾變從產标实说權议埃龙权应传沒汉两曼黨见佛鐵增她务雙协澳从亦们帶條帕舉氣播步另团术纪藏轉户风记牌蒂导戲萨艾选刪变际堡专处卷奖歐护库莫圣结觀兒师菲升还题拿俄岛效诺聲宁别监營弗什坦剧做戶领头裝屆积园鲁桥创赫简辑带复节陆爭陈刘萊伦劃贝辖红乌认獻连續洲济云卫爱寶頓樣仍醫获鄉气请范餘假兴魯转则馆邊寫问娜职訊构辦值录办戏址圍吳览溪观质樓眾翰彈鏈歲删惠沃话榜註调證獨讓廢强营许禮裡盃决濟样讨售冰杨规榮击檔坡顿晚繼举环确譯麥佩响靈庆热项艺鬥浏狀乘溫农儿离隨换评顯读霍碼杰捷廣费备芬滿鄭讀按擔胜给丽边壓穆飞错卻戈证词豐织歡汪误亲遗戴牙賓找拔萬啟缺默拜贡歧瑪某韩泽么嗎吴码银輕塘扩终孙聚徽釋采劍跟蔡谢浙细雖舊鰭卢续董價莎围攝乎搜款凱较极试尤几赵綫闻树麼杀坐众阅齐远圈孩验仔译絕宫楚驗显载絲圓态紐姐瑟柯鱼盖玛轨妮斷廳继伍雜哪覺贵厄炸熙葡畢软佈层戀丰临晉优腦亨邮嚴岁满药毫慧琳仅扎昂况靠严沟庙炮兹检茲韦惡舍让识彭穿测綠勞簽您潘频險凯孟歸鲜盧轮价郑劳喬脊乔灵蛋萄徵荣难驻翠释顺异銷习齊螺厂氧藥凤钟拼疆埔套归箭吧负毕弹瓦莊辽尖覽幫饰压擴瓜獸纽輻绍韋圳蓝踪诗檢锦执夠耀橫岭旺舰腳徑绝欣鼠涉冲填佔詹泛责亂蛛壞輛頒滨络屏销咸杂厅输鯉齒姬预靜寨旁宾寬租舒班聽裔隧娛涅霸插懷纲启跑鋒錢吃杭賴订允侧估鄰把锡綜截框珊袁顶废賣寻匈邨崔阁廟勳翁败审恢緣觉坎签颱娃餐匯斤蟲鯰氪盘怀譽晨诸鸟撒财摄货燈陕圆閱陷壽貓势币颗傅钱扬恆擎沉拥漸吕罕养宽岗蕨撞亿欢掉琪迈伤顏枪薇迁绿鍾针駛潭详邀仪喀遜媽补姊臘曆拆轻卜呢哦啊哟嘛".chars().collect(),
            chinese_bigram: ["可以", "所以", "没有", "方案", "或者", "等等", "如果", "任何"].iter().copied().collect(),
        }
    }

    fn is_hiragana(c: char) -> bool {
        let code = c as u32;
        (0x3040..=0x309F).contains(&code)
    }

    fn is_katakana(c: char) -> bool {
        let code = c as u32;
        (0x30A0..=0x30FF).contains(&code)
    }

    fn is_cjk_han(c: char) -> bool {
        let code = c as u32;
        (0x4E00..=0x9FFF).contains(&code) ||   // 基本漢字
        (0x3400..=0x4DBF).contains(&code)      // 拡張A
    }

    fn is_hangul(c: char) -> bool {
        let code = c as u32;
        (0x1100..=0x11FF).contains(&code) ||   // Hangul Jamo
        (0x3130..=0x318F).contains(&code) ||   // Hangul Compatibility Jamo
        (0xA960..=0xA97F).contains(&code) ||   // Hangul Jamo Extended-A
        (0xD7B0..=0xD7FF).contains(&code) ||   // Hangul Jamo Extended-B
        (0xAC00..=0xD7AF).contains(&code)      // Hangul Syllables
    }

    fn count_japanese(&self, text: &str) -> usize {
        text.chars()
            .filter(|c| {
                Self::is_hiragana(*c)
                    || Self::is_katakana(*c)
                    || self.japanese_kanji.contains(c)
            })
            .count()
    }

    fn count_chinese(&self, text: &str) -> usize {
        let unigram_count = text.chars()
            .filter(|c| self.chinese_kanji.contains(c))
            .count();
        let chars: Vec<char> = text.chars().collect();
        let mut bigram_count = 0;
        for window in chars.windows(2) {
            let bigram: String = window.iter().collect();
            if self.chinese_bigram.contains(&bigram.as_str()) {
                bigram_count += 1;
            }
        }
        unigram_count + bigram_count
    }

    fn count_korean(&self, text: &str) -> usize {
        text.chars().filter(|c| Self::is_hangul(*c)).count()
    }

    fn cjk_char_ratio(&self, text: &str) -> f64 {
        let total_chars = text.chars().count();
        if total_chars == 0 {
            return 0.0;
        }
        let target_count = text
            .chars()
            .filter(|c| {
                Self::is_hiragana(*c)
                    || Self::is_katakana(*c)
                    || Self::is_cjk_han(*c)
                    || Self::is_hangul(*c)
            })
            .count();
        target_count as f64 / total_chars as f64
    }

    fn detect(&self, text: &str) -> Language {
        if self.cjk_char_ratio(text) < 0.1 {
            return Language::English;
        }

        let jp = self.count_japanese(text);
        let kr = self.count_korean(text);
        let cn = self.count_chinese(text);

        if jp >= kr && jp >= cn {
            Language::Japanese
        } else if kr > jp && kr >= cn {
            Language::Korean
        } else {
            Language::Chinese
        }
    }
}

#[derive(Debug, Clone)]
enum Query {
    Keyword(String),
    Or(Box<Query>, Box<Query>),
    And(Box<Query>, Box<Query>),
    Diff(Box<Query>, Box<Query>),
}

#[derive(Debug, Clone)]
struct Clause {
    atoms: Vec<Atom>,
}

#[derive(Debug, Clone)]
struct Atom {
    key: String,
}

struct QueryParser {
    tokens: Vec<String>,
    pos: usize,
}

impl QueryParser {
    pub fn new(input: &str) -> Self {
        let mut tokens = Vec::new();
        let mut chars = input.chars().peekable();
        while let Some(&c) = chars.peek() {
            if c.is_whitespace() {
                chars.next();
                continue;
            }
            // 括弧のトークン化
            if c == '(' || c == ')' {
                tokens.push(c.to_string());
                chars.next();
                continue;
            }
            // マイナス演算子（後続スペースの有無を問わない）
            if c == '-' {
                tokens.push("-".to_string());
                chars.next();
                continue;
            }
            // OR 演算子（大文字小文字を区別しない）
            let rest: String = chars.clone().collect();
            if rest.starts_with("OR") {
                tokens.push("OR".to_string());
                for _ in 0..2 {
                    chars.next();
                }
                continue;
            }
            // 引用符で囲まれたフレーズ
            if c == '"' {
                chars.next(); // 開き引用符をスキップ
                let mut phrase = String::new();
                while let Some(&ch) = chars.peek() {
                    if ch == '"' {
                        chars.next();
                        break;
                    }
                    phrase.push(ch);
                    chars.next();
                }
                tokens.push(phrase);
                continue;
            }
            // 通常のキーワード（スペース/括弧/OR/-/引用符以外の連続）
            let mut kw = String::new();
            while let Some(&ch) = chars.peek() {
                if ch.is_whitespace() || ch == '(' || ch == ')' || ch == '-' || ch == '"' {
                    break;
                }
                // OR の先頭と被る場合（例: "organic"）はそこで止める
                let ahead: String = chars.clone().take(2).collect();
                if ahead == "OR" {
                    break;
                }
                kw.push(ch);
                chars.next();
            }
            if !kw.is_empty() {
                tokens.push(kw);
            }
        }
        QueryParser { tokens, pos: 0 }
    }

    fn peek(&self) -> Option<&String> {
        self.tokens.get(self.pos)
    }

    fn consume(&mut self) -> Option<String> {
        let token = self.tokens.get(self.pos).cloned();
        self.pos += 1;
        token
    }

    pub fn parse_expr(&mut self) -> Query {
        self.parse_or()
    }

    fn parse_or(&mut self) -> Query {
        let mut left = self.parse_and();
        while let Some(tok) = self.peek() {
            if tok == "OR" {
                self.consume();
                let right = self.parse_and();
                left = Query::Or(Box::new(left), Box::new(right));
            } else {
                break; // ')' や EOF もここで止まる
            }
        }
        left
    }

    fn parse_and(&mut self) -> Query {
        let mut left = self.parse_term();
        while let Some(tok) = self.peek() {
            match tok.as_str() {
                "OR" => break,
                ")" => break,
                "-" => {
                    self.consume(); // '-' を消費
                    let right = self.parse_term();
                    left = Query::Diff(Box::new(left), Box::new(right));
                }
                _ => {
                    // 暗黙の AND（スペース区切り）
                    let right = self.parse_term();
                    left = Query::And(Box::new(left), Box::new(right));
                }
            }
        }
        left
    }

    fn parse_term(&mut self) -> Query {
        match self.peek() {
            Some(tok) if tok == "(" => {
                self.consume(); // '('
                let expr = self.parse_expr();
                match self.peek() {
                    Some(t) if t == ")" => {
                        self.consume(); // ')'
                        expr
                    }
                    _ => panic!("Missing closing parenthesis"),
                }
            }
            Some(tok) if tok.starts_with('"') || tok.contains(' ') => {
                let phrase = self.consume().unwrap();
                let words = phrase.trim_matches('"').to_string();
                Query::Keyword(words)
            }
            Some(_tok) => {
                let kw = self.consume().unwrap();
                Query::Keyword(kw)
            }
            None => Query::Keyword("".to_string()),
        }
    }
}

fn to_dnf(query: Query) -> Vec<Clause> {
    match query {
        Query::Or(l, r) => {
            let left_dnf = to_dnf(*l);
            let right_dnf = to_dnf(*r);
            left_dnf.into_iter().chain(right_dnf).collect()
        }
        Query::And(l, r) => {
            let left_dnf = to_dnf(*l);
            let right_dnf = to_dnf(*r);
            let mut result = Vec::new();
            for lc in left_dnf {
                for rc in &right_dnf {
                    let mut atoms = lc.atoms.clone();
                    atoms.extend(rc.atoms.clone());
                    result.push(Clause { atoms });
                }
            }
            result
        }
        Query::Diff(l, _) => to_dnf(*l), // Diffは左だけ使う
        Query::Keyword(kw) => {
            vec![Clause { atoms: vec![Atom { key: kw.clone() }] } ]
        }
    }
}

fn min_freq_token<E>(atom: Atom, lookup: &impl Fn(&[u8]) -> Result<u64, E>, detector: Arc<LanguageDetector>) -> (u64, String) {
    let tokens = tokenize(&atom.key, detector);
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

fn evaluate_query(index: &InvertedIndex, query_str: &str, detector: Arc<LanguageDetector>, start: u64, end: u64, forward: bool, limit: usize) -> Vec<u64> {
    let mut parser = QueryParser::new(query_str);
    let ast = parser.parse_expr();

    // convert to DNF
    let clauses = to_dnf(ast);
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
    let detector = Arc::new(LanguageDetector::new());

    loop {
        let Ok((socket, _)) = listener.accept().await else { continue };
        let idx = index.clone();
        let det = Arc::clone(&detector);
        tokio::spawn(async move {
            _ = handle_client(socket, idx, det).await;
        });
    }
}
