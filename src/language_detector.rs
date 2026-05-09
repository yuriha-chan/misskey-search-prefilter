use std::collections::HashSet;

#[derive(Debug, PartialEq, Eq, Hash)]
pub enum Language {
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

pub struct LanguageDetector {
    japanese_kanji: HashSet<char>,
    chinese_kanji: HashSet<char>,
    chinese_bigram: HashSet<&'static str>,
}

impl LanguageDetector {
    pub fn new() -> Self {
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

    pub fn detect(&self, text: &str) -> Language {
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
