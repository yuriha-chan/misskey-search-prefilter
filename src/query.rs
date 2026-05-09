#[derive(Debug, Clone)]
pub enum Query {
    Keyword(String),
    Or(Box<Query>, Box<Query>),
    And(Box<Query>, Box<Query>),
    Diff(Box<Query>, Box<Query>),
}

#[derive(Debug, Clone)]
pub struct Clause {
    pub atoms: Vec<Atom>,
}

#[derive(Debug, Clone)]
pub struct Atom {
    pub key: String,
}

pub struct QueryParser {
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

pub fn to_dnf(query: Query) -> Vec<Clause> {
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
