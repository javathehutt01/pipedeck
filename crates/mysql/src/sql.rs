//! Os comandos que aparecem em texto no binlog.
//!
//! As linhas chegam prontas, mas uma mudança de estrutura vem como o comando que a pessoa escreveu. Aqui só interessa
//! uma coisa: o comando muda uma tabela do pipeline de um jeito que as linhas não contam?

use crate::names::TableName;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// Nada que mude uma tabela do pipeline.
    None,
    Begin,
    Commit,
    Rollback,
    /// Volta para um ponto no meio da transação.
    RollbackTo,
    XaStart,
    /// As colunas podem ter mudado, e talvez também as linhas que já existiam.
    Altered(TableName, Rewrite),
    /// Linhas saíram ou entraram sem aparecer no log. O texto completa a frase "Alguém ...".
    Lost(TableName, &'static str),
    /// Uma mudança de linhas em texto, que não dá para repetir.
    Statement(TableName),
    /// Uma função chamada em texto. Ela pode ter mudado qualquer tabela, e o comando não diz qual.
    Function,
}

/// O que um `ALTER TABLE` faz com as linhas que já existem. O binlog não mostra nada disso.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rewrite {
    None,
    /// Uma coluna muda de tipo ou de nome. As colunas de antes e de depois dizem se o valor muda.
    Retyped,
    /// Uma coluna nova já vem com um valor.
    Filled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    /// Uma palavra sem aspas.
    Word(String),
    /// Um nome entre crases ou aspas.
    Name(String),
    Text,
    Mark(char),
}

impl Token {
    fn is(&self, word: &str) -> bool {
        matches!(self, Self::Word(w) if w.eq_ignore_ascii_case(word))
    }
    fn name(&self) -> Option<&str> {
        match self {
            Self::Word(w) | Self::Name(w) => Some(w),
            _ => None,
        }
    }
}

/// As partes de um comando. De um `INSERT` enorme bastam as primeiras, que têm os nomes das tabelas. Um `DROP TABLE` pode
/// ter milhares de nomes, e todos contam.
fn tokens(sql: &str) -> Vec<Token> {
    const ROWS: usize = 4_096;
    let mut out = Vec::new();
    let mut rest = sql;
    while let Some(first) = rest.chars().next().filter(|_| {
        let first = out.first().filter(|_| out.len() >= ROWS);
        !first.is_some_and(|t: &Token| CHANGES.iter().any(|w| t.is(w)))
    }) {
        let tail = &rest[first.len_utf8()..];
        let until = |text: &'_ str, end: &str| text.find(end).map_or(text.len(), |at| at + end.len());
        match first {
            c if c.is_whitespace() => rest = tail,
            '#' => rest = &rest[until(rest, "\n")..],
            '-' if tail.starts_with('-') && tail[1..].chars().next().is_none_or(char::is_whitespace) => {
                rest = &rest[until(rest, "\n")..];
            }
            '/' if tail.starts_with("*!") => {
                // O MySQL executa o que está dentro deste comentário.
                rest = tail[2..].trim_start_matches(|c: char| c.is_ascii_digit());
            }
            '/' if tail.starts_with('*') => rest = &tail[1..][until(&tail[1..], "*/")..],
            '*' if tail.starts_with('/') => rest = &tail[1..],
            '\'' | '"' | '`' => {
                let mut text = String::new();
                let mut chars = tail.char_indices().peekable();
                let mut end = tail.len();
                while let Some((at, c)) = chars.next() {
                    if c == '\\' && first != '`' {
                        chars.next();
                    } else if c != first {
                        text.push(c);
                    } else if chars.peek().is_some_and(|(_, next)| *next == first) {
                        text.push(c);
                        chars.next();
                    } else {
                        end = at + 1;
                        break;
                    }
                }
                // Aspas duplas podem ser um nome, com `ANSI_QUOTES`. Um texto com cara de nome não faz mal aqui.
                out.push(if first == '\'' { Token::Text } else { Token::Name(text) });
                rest = &tail[end..];
            }
            c if c.is_alphanumeric() || matches!(c, '_' | '$' | '@') => {
                let end =
                    rest.find(|c: char| !(c.is_alphanumeric() || matches!(c, '_' | '$' | '@'))).unwrap_or(rest.len());
                out.push(Token::Word(rest[..end].to_owned()));
                rest = &rest[end..];
            }
            c => {
                out.push(Token::Mark(c));
                rest = tail;
            }
        }
    }
    out
}

/// Os comandos que mudam linhas.
const CHANGES: [&str; 7] = ["INSERT", "REPLACE", "UPDATE", "DELETE", "LOAD", "WITH", "CALL"];

struct Reader<'a> {
    tokens: &'a [Token],
    database: &'a str,
}

impl Reader<'_> {
    fn skip(&mut self, words: &[&str]) -> bool {
        let found = self.tokens.len() >= words.len() && self.tokens.iter().zip(words).all(|(t, w)| t.is(w));
        if found {
            self.tokens = &self.tokens[words.len()..];
        }
        found
    }
    fn mark(&mut self, mark: char) -> bool {
        let found = self.tokens.first() == Some(&Token::Mark(mark));
        if found {
            self.tokens = &self.tokens[1..];
        }
        found
    }
    fn one(&mut self) -> Option<String> {
        let (first, rest) = self.tokens.split_first()?;
        let name = first.name()?.to_owned();
        self.tokens = rest;
        Some(name)
    }
    /// `tabela` ou `banco.tabela`.
    fn table(&mut self) -> Option<TableName> {
        let first = self.one()?;
        if self.mark('.') {
            Some(TableName::new(first, self.one()?))
        } else {
            Some(TableName::new(self.database, first))
        }
    }
    fn has(&self, words: &[&str]) -> bool {
        self.tokens.windows(words.len()).any(|w| w.iter().zip(words).all(|(t, w)| t.is(w)))
    }
}

/// O que o comando faz com as tabelas para as quais `ours` responde sim. `database` é o banco da sessão que o rodou.
pub fn effect(
    sql: &str,
    database: &str,
    ours: impl Fn(&TableName) -> bool,
    any_named: impl Fn(&str) -> bool,
) -> Effect {
    let list = tokens(sql);
    let mut from = Reader { tokens: &list, database };
    let first = match list.first() {
        Some(Token::Word(word)) => word.to_ascii_uppercase(),
        _ => return Effect::None,
    };
    let lost = |tables: Vec<Option<TableName>>, how| {
        tables.into_iter().flatten().find(|t| ours(t)).map_or(Effect::None, |t| Effect::Lost(t, how))
    };
    match first.as_str() {
        "BEGIN" => Effect::Begin,
        "COMMIT" => Effect::Commit,
        "ROLLBACK" if from.has(&["TO"]) => Effect::RollbackTo,
        "ROLLBACK" => Effect::Rollback,
        "XA" if from.skip(&["XA", "START"]) || from.skip(&["XA", "BEGIN"]) => Effect::XaStart,
        "TRUNCATE" => {
            from.skip(&["TRUNCATE"]);
            from.skip(&["TABLE"]);
            lost(vec![from.table()], "esvaziou a tabela com TRUNCATE")
        }
        "DROP" => {
            from.skip(&["DROP"]);
            if from.skip(&["DATABASE"]) || from.skip(&["SCHEMA"]) {
                from.skip(&["IF", "EXISTS"]);
                let Some(gone) = from.one() else { return Effect::None };
                // Qualquer tabela do banco serve para responder: `*` pergunta por todas.
                let all = TableName::new(gone, "*");
                return if ours(&all) { Effect::Lost(all, "apagou o banco") } else { Effect::None };
            }
            if !(from.skip(&["TABLE"]) || from.skip(&["TABLES"])) {
                return Effect::None;
            }
            from.skip(&["IF", "EXISTS"]);
            let mut tables = vec![from.table()];
            while from.mark(',') {
                tables.push(from.table());
            }
            lost(tables, "apagou a tabela")
        }
        "RENAME" => {
            if !(from.skip(&["RENAME", "TABLE"]) || from.skip(&["RENAME", "TABLES"])) {
                return Effect::None;
            }
            let mut tables = Vec::new();
            loop {
                tables.push(from.table());
                from.skip(&["TO"]);
                tables.push(from.table());
                if !from.mark(',') {
                    break;
                }
            }
            lost(tables, "trocou o nome da tabela")
        }
        "ALTER" => {
            from.skip(&["ALTER"]);
            _ = from.skip(&["ONLINE"]) || from.skip(&["OFFLINE"]);
            _ = from.skip(&["IGNORE"]);
            if !from.skip(&["TABLE"]) {
                return Effect::None;
            }
            let Some(table) = from.table() else { return Effect::None };
            if from.has(&["EXCHANGE", "PARTITION"]) {
                let at = from.tokens.iter().position(|t| t.is("TABLE")).map_or(from.tokens.len(), |at| at + 1);
                from.tokens = &from.tokens[at..];
                return lost(vec![Some(table), from.table()], "trocou uma partição da tabela");
            }
            if !ours(&table) {
                // Outra tabela pode tomar o nome de uma nossa.
                let named = from.tokens.iter().position(|t| t.is("RENAME")).map(|at| &from.tokens[at + 1..]);
                let Some(rest) = named else { return Effect::None };
                from.tokens = rest;
                _ = from.skip(&["TO"]) || from.skip(&["AS"]) || from.mark('=');
                return lost(vec![from.table()], "trocou o nome da tabela");
            }
            if ["DROP", "TRUNCATE"].iter().any(|verb| from.has(&[verb, "PARTITION"])) {
                return Effect::Lost(table, "esvaziou uma partição da tabela");
            }
            if from.has(&["TABLESPACE"]) && (from.has(&["DISCARD"]) || from.has(&["IMPORT"])) {
                return Effect::Lost(table, "trocou o arquivo da tabela");
            }
            let renames = from.tokens.iter().enumerate().any(|(at, t)| {
                let next = from.tokens.get(at + 1);
                t.is("RENAME") && !next.is_some_and(|n| n.is("COLUMN") || n.is("INDEX") || n.is("KEY"))
            });
            if renames {
                Effect::Lost(table, "trocou o nome da tabela")
            } else {
                Effect::Altered(table, rewrite(from.tokens))
            }
        }
        // O servidor só escreve uma consulta no binlog quando ela chama uma função que muda dados.
        "SELECT" | "DO" => Effect::Function,
        word if CHANGES.contains(&word) => {
            // Um comando aninhado ou com várias tabelas tem muitas formas. Basta o nome aparecer.
            let named = list.iter().filter_map(Token::name).find(|n| any_named(n));
            named.map_or(Effect::None, |n| Effect::Statement(TableName::new(database, n)))
        }
        _ => Effect::None,
    }
}

/// O efeito das partes de um `ALTER TABLE`, separadas por vírgula fora de parênteses.
fn rewrite(tokens: &[Token]) -> Rewrite {
    const NOT_COLUMNS: [&str; 9] =
        ["INDEX", "KEY", "UNIQUE", "PRIMARY", "CONSTRAINT", "FOREIGN", "FULLTEXT", "SPATIAL", "CHECK"];
    let mut depth = 0_usize;
    let parts = tokens.split(|t| {
        match t {
            Token::Mark('(') => depth += 1,
            Token::Mark(')') => depth = depth.saturating_sub(1),
            _ => {}
        }
        depth == 0 && *t == Token::Mark(',')
    });
    let mut found = Rewrite::None;
    for part in parts {
        let is = |at: usize, words: &[&str]| part.get(at).is_some_and(|t| words.iter().any(|w| t.is(w)));
        if is(0, &["ADD"]) && !is(1, &NOT_COLUMNS) && !is(1, &["PARTITION"]) {
            let filled = (1..part.len()).any(|at| {
                is(at, &["GENERATED", "AS", "AUTO_INCREMENT", "SERIAL"])
                    || (is(at, &["NOT"]) && is(at + 1, &["NULL"]))
                    || (is(at, &["DEFAULT"]) && !is(at + 1, &["NULL"]))
            });
            if filled {
                return Rewrite::Filled;
            }
        } else if is(0, &["MODIFY", "CHANGE", "CONVERT"]) || (is(0, &["RENAME"]) && is(1, &["COLUMN"])) {
            found = Rewrite::Retyped;
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(sql: &str) -> Effect {
        let ours = |t: &TableName| t.database == "loja" && (t.name == "pedidos" || t.name == "*");
        effect(sql, "loja", ours, |n| n == "pedidos")
    }

    fn lost(sql: &str) -> bool {
        matches!(read(sql), Effect::Lost(..))
    }

    #[test]
    fn mudanca_que_o_log_nao_conta_para_a_leitura() {
        for sql in [
            "TRUNCATE TABLE pedidos",
            "truncate `loja`.`pedidos`",
            "/* app */ TRUNCATE pedidos",
            "DROP TABLE IF EXISTS `outra`,`loja`.`pedidos` /* generated by server */",
            "DROP DATABASE loja",
            "RENAME TABLE pedidos TO velha, _nova TO pedidos",
            "RENAME TABLE _nova TO loja.pedidos",
            "ALTER TABLE pedidos DROP PARTITION p1",
            "ALTER TABLE pedidos TRUNCATE PARTITION ALL",
            "ALTER TABLE outra EXCHANGE PARTITION p1 WITH TABLE pedidos",
            "ALTER TABLE pedidos RENAME TO velha",
            "ALTER TABLE pedidos ADD c INT, RENAME velha",
            "ALTER TABLE nova RENAME AS pedidos",
            "ALTER TABLE pedidos DISCARD TABLESPACE",
            "/*!40000 ALTER TABLE pedidos DROP PARTITION p1 */",
        ] {
            assert!(lost(sql), "{sql}");
        }
    }

    #[test]
    fn comando_enorme_e_lido_ate_o_nome_da_nossa_tabela() {
        let many = (0..5_000).map(|n| format!("`t{n}`")).collect::<Vec<_>>().join(",");
        assert!(lost(&format!("DROP TABLE {many},`pedidos`")));
        assert!(lost(&format!("ALTER TABLE pedidos MODIFY e ENUM({}), RENAME TO x", many.replace('`', "'"))));
    }

    #[test]
    fn mudanca_de_outra_tabela_passa() {
        for sql in [
            "TRUNCATE TABLE outro.pedidos",
            "DROP TABLE pedidos_velhos",
            "DROP TEMPORARY TABLE IF EXISTS pedidos",
            "DROP DATABASE outro",
            "DROP VIEW pedidos",
            "RENAME TABLE a TO b",
            "CREATE TABLE pedidos_novos LIKE pedidos",
            "CREATE INDEX x ON pedidos (a)",
            "GRANT SELECT ON pedidos TO ana",
            "INSERT INTO outra VALUES ('pedidos')",
            "SAVEPOINT pedidos",
            "",
        ] {
            assert_eq!(read(sql), Effect::None, "{sql}");
        }
    }

    #[test]
    fn mudanca_de_coluna_so_relê_a_tabela() {
        let table = TableName::new("loja", "pedidos");
        for sql in [
            "ALTER TABLE pedidos ADD COLUMN total DECIMAL(10,2) COMMENT 'RENAME TO x'",
            "ALTER TABLE `pedidos` RENAME COLUMN a TO b",
            "alter table loja.pedidos rename index a to b, drop column c",
            "ALTER TABLE pedidos -- RENAME TO x\n ADD c INT # RENAME TO y",
        ] {
            assert!(matches!(read(sql), Effect::Altered(t, _) if t == table), "{sql}");
        }
    }

    #[test]
    fn mudanca_de_estrutura_que_muda_linhas_antigas() {
        for (sql, expected) in [
            ("ADD c INT", Rewrite::None),
            ("ADD COLUMN c DECIMAL(10,2) DEFAULT NULL, ADD INDEX (c)", Rewrite::None),
            ("ADD CONSTRAINT x CHECK (a IS NOT NULL)", Rewrite::None),
            ("ALTER COLUMN a SET DEFAULT 5", Rewrite::None),
            ("ENGINE = InnoDB, DEFAULT CHARSET = utf8mb4", Rewrite::None),
            ("ADD c INT DEFAULT 5", Rewrite::Filled),
            ("DROP b, ADD (c INT, d INT NOT NULL)", Rewrite::Filled),
            ("ADD c INT GENERATED ALWAYS AS (a + 1) STORED", Rewrite::Filled),
            ("ADD c INT, MODIFY a BIGINT NOT NULL", Rewrite::Retyped),
            ("RENAME COLUMN a TO b", Rewrite::Retyped),
        ] {
            assert!(
                matches!(read(&format!("ALTER TABLE pedidos {sql}")), Effect::Altered(_, r) if r == expected),
                "{sql}"
            );
        }
    }

    #[test]
    fn linha_em_texto_e_transacao() {
        assert!(matches!(read("UPDATE outra o JOIN pedidos p ON p.id = o.id SET o.a = 1"), Effect::Statement(_)));
        assert!(matches!(read("LOAD DATA INFILE 'x' INTO TABLE `pedidos`"), Effect::Statement(_)));
        assert_eq!(read("SELECT `loja`.`baixa`(7)"), Effect::Function);
        assert_eq!(read("BEGIN"), Effect::Begin);
        assert_eq!(read("COMMIT /* x */"), Effect::Commit);
        assert_eq!(read("ROLLBACK TO `sp`"), Effect::RollbackTo);
        assert_eq!(read("XA START X'31',X'',1"), Effect::XaStart);
    }

    #[test]
    fn texto_estranho_nao_derruba_a_leitura() {
        for sql in
            ["'", "`", "/*", "/*!", "ALTER TABLE", "RENAME TABLE", "DROP TABLE ,", "\\", "ALTER TABLE `a", "é'\\"]
        {
            _ = read(sql);
        }
    }
}
