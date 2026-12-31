//! A configuração de cada etapa, conferida antes de qualquer dado.

use std::time::Duration;

use pipedeck_core::{Error, Result, change::RESERVED_PREFIX, model::Step};
use regex::Regex;
use rust_decimal::Decimal;
use serde_json::{Map, Value};

use super::{convert::Kind, text::Cleanup};

#[derive(Debug, Clone)]
pub enum StepConfig {
    Dedup(Dedup),
    Normalize(Vec<(String, Cleanup)>),
    Default(Vec<(String, Value)>),
    Cast(Vec<(String, Kind)>),
    Rename(Vec<(String, String)>),
    Select { keep: bool, columns: Vec<String> },
    Flatten { columns: Vec<String>, separator: String },
    Compute { column: String, kind: Option<Kind>, expression: String, missing: Missing },
    Schema { columns: Vec<(String, Kind)>, extras: Extras },
    Mask { columns: Vec<String>, method: Method },
    Filter { expression: String, missing: Missing, emit_delete: bool },
    Validate(Vec<Rule>),
    Metadata { source: bool, time: bool, checksum: bool },
    Sql { query: String, missing: Missing, emit_delete: bool },
}

#[derive(Debug, Clone)]
pub struct Dedup {
    /// As colunas que identificam o evento. Vazio: compara por chave e conteúdo.
    pub event: Vec<String>,
    pub ignore: Vec<String>,
    pub window: Duration,
}

/// O que fazer quando a expressão usa uma coluna que o lote não tem.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Missing {
    Reject,
    Null,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Extras {
    Reject,
    Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    Hmac,
    Partial(usize),
    Redact,
}

#[derive(Debug, Clone)]
pub struct Rule {
    pub column: String,
    pub test: Test,
}

#[derive(Debug, Clone)]
pub enum Test {
    Required,
    Cpf,
    Cnpj,
    Email,
    Regex(Regex),
    Range(Option<Decimal>, Option<Decimal>),
    In(Vec<String>),
}

/// Lê os parâmetros e, no fim, recusa o que sobrou: um nome errado não pode virar uma etapa que não faz nada.
struct Reader(Map<String, Value>);

fn invalid(message: impl Into<String>, fix: &str) -> Error {
    Error::invalid(message).with_fix(fix)
}

impl Reader {
    fn text(&mut self, name: &str) -> Result<Option<String>> {
        match self.0.remove(name) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s)),
            Some(Value::Number(n)) => Ok(Some(n.to_string())),
            Some(_) => Err(invalid(format!("O parâmetro {name} precisa ser um texto."), "Preencha de novo o campo.")),
        }
    }

    fn required(&mut self, name: &str, label: &str) -> Result<String> {
        let value = self.text(name)?.filter(|v| !v.trim().is_empty());
        value.ok_or_else(|| invalid(format!("Falta preencher {label}."), "Preencha o campo."))
    }

    fn choice<T: Copy>(&mut self, name: &str, default: T, choices: &[(&str, T)]) -> Result<T> {
        let Some(value) = self.text(name)?.filter(|v| !v.is_empty()) else { return Ok(default) };
        choices.iter().find(|(c, _)| *c == value).map(|(_, t)| *t).ok_or_else(|| {
            let names: Vec<&str> = choices.iter().map(|(c, _)| *c).collect();
            invalid(format!("O parâmetro {name} não aceita {value}."), &format!("Use {}.", names.join(", ")))
        })
    }

    fn toggle(&mut self, name: &str, default: bool) -> Result<bool> {
        match self.0.remove(name) {
            None | Some(Value::Null) => Ok(default),
            Some(Value::Bool(b)) => Ok(b),
            Some(Value::String(s)) if s == "true" || s == "false" => Ok(s == "true"),
            Some(_) => Err(invalid(format!("O parâmetro {name} precisa ser sim ou não."), "Escolha de novo.")),
        }
    }

    fn columns(&mut self, name: &str) -> Result<Vec<String>> {
        let items = match self.0.remove(name) {
            None | Some(Value::Null) => return Ok(Vec::new()),
            Some(Value::Array(items)) => items,
            Some(_) => return Err(invalid(format!("O parâmetro {name} precisa ser uma lista de colunas."), FIX_LIST)),
        };
        let mut out: Vec<String> = Vec::with_capacity(items.len());
        for item in items {
            match item {
                Value::String(s) if s.is_empty() => {
                    return Err(invalid("Uma coluna da lista está sem nome.", FIX_LIST));
                }
                Value::String(s) if out.contains(&s) => {}
                Value::String(s) => out.push(s),
                _ => return Err(invalid("A lista de colunas só aceita nomes.", FIX_LIST)),
            }
        }
        Ok(out)
    }

    fn some_columns(&mut self, name: &str) -> Result<Vec<String>> {
        let columns = self.columns(name)?;
        if columns.is_empty() { Err(invalid("Nenhuma coluna foi escolhida.", FIX_LIST)) } else { Ok(columns) }
    }

    fn pairs(&mut self, name: &str) -> Result<Vec<(String, Value)>> {
        match self.0.remove(name) {
            Some(Value::Object(map)) if !map.is_empty() => {
                if map.keys().any(|k| k.trim().is_empty()) {
                    return Err(invalid("Uma coluna da lista está sem nome.", FIX_LIST));
                }
                Ok(map.into_iter().collect())
            }
            None | Some(Value::Null | Value::Object(_)) => Err(invalid("Nenhuma coluna foi escolhida.", FIX_LIST)),
            Some(_) => Err(invalid(format!("O parâmetro {name} precisa ligar cada coluna a um valor."), FIX_LIST)),
        }
    }

    fn parsed<T>(&mut self, name: &str, what: &str, parse: impl Fn(&str) -> Option<T>) -> Result<Vec<(String, T)>> {
        let pairs = self.pairs(name)?;
        let one = |(column, value): (String, Value)| match value.as_str().and_then(&parse) {
            Some(v) => Ok((column, v)),
            None => Err(invalid(format!("A coluna {column} usa {what} que não existe."), "Escolha um item da lista.")),
        };
        pairs.into_iter().map(one).collect()
    }

    fn missing(&mut self) -> Result<Missing> {
        self.choice("missing", Missing::Reject, &[("error", Missing::Reject), ("null", Missing::Null)])
    }

    fn finish<T>(self, value: T) -> Result<T> {
        match self.0.keys().next() {
            None => Ok(value),
            Some(name) => Err(invalid(
                format!("Esta etapa não tem o parâmetro {name}."),
                "Tire o parâmetro ou confira o nome dele no catálogo.",
            )),
        }
    }
}

const FIX_LIST: &str = "Escolha pelo menos uma coluna.";

/// Um nome que a pessoa cria não pode usar o prefixo do Pipedeck.
fn new_name(name: String) -> Result<String> {
    if name.trim().is_empty() {
        return Err(invalid("O nome da coluna nova está vazio.", "Escreva um nome."));
    }
    if name.starts_with(RESERVED_PREFIX) {
        return Err(invalid(
            format!("O nome {name} começa com {RESERVED_PREFIX}, que é reservado."),
            "Escolha outro nome.",
        ));
    }
    Ok(name)
}

/// `24h`, `30m`, `15s` ou `7d`.
pub fn duration(text: &str) -> Option<Duration> {
    let text = text.trim();
    let end = text.find(|c: char| !c.is_ascii_digit())?;
    let n: u64 = text[..end].parse().ok()?;
    let unit = match text[end..].trim() {
        "s" => 1,
        "m" | "min" => 60,
        "h" => 3600,
        "d" => 86_400,
        _ => return None,
    };
    n.checked_mul(unit).filter(|s| (1..=366 * 86_400).contains(s)).map(Duration::from_secs)
}

pub fn parse(step: &Step) -> Result<StepConfig> {
    let mut r = Reader(match &step.config {
        Value::Object(map) => map.clone(),
        Value::Null => Map::new(),
        _ => return Err(invalid("A configuração da etapa não é válida.", "Monte a etapa de novo.")),
    });
    let config = match step.kind.as_str() {
        "dedup" => {
            let event = r.choice("mode", false, &[("key", false), ("event", true)])?;
            let columns = r.columns("columns")?;
            let ignore = r.columns("ignore")?;
            let window = r.text("window")?.filter(|w| !w.is_empty()).unwrap_or_else(|| "24h".into());
            let window = duration(&window)
                .ok_or_else(|| invalid("A memória não é um prazo válido.", "Use um prazo como 30m, 24h ou 7d."))?;
            if event && columns.is_empty() {
                return Err(invalid(
                    "Comparar por identificador exige as colunas dele.",
                    "Escolha as colunas do identificador ou compare por chave.",
                ));
            }
            if !event && !columns.is_empty() {
                return Err(invalid(
                    "As colunas do identificador só valem na comparação por identificador.",
                    "Tire as colunas ou mude a comparação.",
                ));
            }
            StepConfig::Dedup(Dedup { event: columns, ignore, window })
        }
        "normalize" => StepConfig::Normalize(r.parsed("columns", "uma limpeza", Cleanup::parse)?),
        "default" => {
            let pairs = r.pairs("columns")?;
            for (column, value) in &pairs {
                if value.is_object() || value.is_array() || value.is_null() {
                    return Err(invalid(
                        format!("O valor padrão de {column} precisa ser um texto, um número ou sim e não."),
                        "Escreva um valor simples.",
                    ));
                }
            }
            StepConfig::Default(pairs)
        }
        "cast" => StepConfig::Cast(r.parsed("columns", "um tipo", Kind::parse)?),
        "rename" => {
            let mut out: Vec<(String, String)> = Vec::new();
            for (from, to) in r.pairs("columns")? {
                let to = new_name(to.as_str().unwrap_or_default().to_owned())?;
                if out.iter().any(|(_, t)| *t == to) {
                    return Err(invalid(format!("Duas colunas viram {to}."), "Escolha nomes diferentes."));
                }
                out.push((from, to));
            }
            StepConfig::Rename(out)
        }
        "select" => {
            let keep = r.choice("mode", true, &[("keep", true), ("drop", false)])?;
            StepConfig::Select { keep, columns: r.some_columns("columns")? }
        }
        "flatten" => StepConfig::Flatten {
            columns: r.columns("columns")?,
            separator: r.text("separator")?.unwrap_or_else(|| "_".into()),
        },
        "compute" => {
            let kind = r.text("type")?.filter(|t| !t.is_empty() && t != "auto");
            let kind = kind
                .map(|k| Kind::parse(&k).ok_or_else(|| invalid("Este tipo não existe.", "Escolha um tipo da lista.")));
            StepConfig::Compute {
                column: new_name(r.required("column", "o nome da coluna nova")?)?,
                kind: kind.transpose()?,
                expression: r.required("expression", "a expressão")?,
                missing: r.missing()?,
            }
        }
        "schema" => {
            let columns = r.parsed("columns", "um tipo", Kind::parse)?;
            for (name, _) in &columns {
                new_name(name.clone())?;
            }
            StepConfig::Schema {
                columns,
                extras: r.choice("extras", Extras::Reject, &[("reject", Extras::Reject), ("json", Extras::Json)])?,
            }
        }
        "mask" => {
            let columns = r.some_columns("columns")?;
            let method = r.text("method")?.filter(|m| !m.is_empty()).unwrap_or_else(|| "hmac".into());
            let keep = r.text("keep_last")?.filter(|k| !k.is_empty()).unwrap_or_else(|| "4".into());
            let keep = keep.parse::<usize>().map_err(|_| {
                invalid("O número de caracteres visíveis não é válido.", "Use um número inteiro, como 4.")
            })?;
            let method = match method.as_str() {
                "hmac" => Method::Hmac,
                "partial" => Method::Partial(keep),
                "redact" => Method::Redact,
                _ => return Err(invalid("Este método de máscara não existe.", "Use hmac, partial ou redact.")),
            };
            StepConfig::Mask { columns, method }
        }
        "filter" => StepConfig::Filter {
            expression: r.required("expression", "a condição")?,
            missing: r.missing()?,
            emit_delete: r.toggle("emit_delete", true)?,
        },
        "validate" => StepConfig::Validate(rules(r.0.remove("rules"))?),
        "metadata" => StepConfig::Metadata {
            source: r.toggle("source", true)?,
            time: r.toggle("time", true)?,
            checksum: r.toggle("checksum", true)?,
        },
        "sql" => StepConfig::Sql {
            query: r.required("sql", "a consulta")?,
            missing: r.missing()?,
            emit_delete: r.toggle("emit_delete", true)?,
        },
        other => {
            return Err(invalid(format!("A etapa {other} não existe."), "Escolha uma etapa do catálogo."));
        }
    };
    r.finish(config)
}

fn rules(value: Option<Value>) -> Result<Vec<Rule>> {
    const FIX: &str = "Confira a coluna, a regra e o valor.";
    let Some(Value::Array(items)) = value.filter(|v| v.as_array().is_some_and(|a| !a.is_empty())) else {
        return Err(invalid("Nenhuma regra foi escrita.", "Escreva pelo menos uma regra."));
    };
    let mut out = Vec::with_capacity(items.len());
    for (i, item) in items.into_iter().enumerate() {
        let n = i + 1;
        let Value::Object(map) = item else { return Err(invalid(format!("A regra {n} não é válida."), FIX)) };
        let mut r = Reader(map);
        let column = r.required("column", &format!("a coluna da regra {n}"))?;
        let kind = r.required("rule", &format!("o tipo da regra {n}"))?;
        let value = r.text("value")?.unwrap_or_default();
        let test = match kind.as_str() {
            "required" => Test::Required,
            "cpf" => Test::Cpf,
            "cnpj" => Test::Cnpj,
            "email" => Test::Email,
            "regex" => Test::Regex(
                Regex::new(&value)
                    .ok()
                    .filter(|_| !value.is_empty())
                    .ok_or_else(|| invalid(format!("O padrão da regra {n} não é uma expressão regular."), FIX))?,
            ),
            "range" => range(&value).ok_or_else(|| {
                invalid(format!("O intervalo da regra {n} não é válido."), "Escreva como 0..100, 0.. ou ..100.")
            })?,
            "in" => {
                let list: Vec<String> =
                    value.split(',').map(|v| v.trim().to_owned()).filter(|v| !v.is_empty()).collect();
                if list.is_empty() {
                    return Err(invalid(format!("A lista da regra {n} está vazia."), "Separe os valores com vírgula."));
                }
                Test::In(list)
            }
            _ => return Err(invalid(format!("A regra {n} usa um tipo que não existe."), FIX)),
        };
        out.push(r.finish(Rule { column, test })?);
    }
    Ok(out)
}

fn range(text: &str) -> Option<Test> {
    let (min, max) = text.split_once("..")?;
    let bound = |s: &str| if s.trim().is_empty() { Some(None) } else { s.trim().parse::<Decimal>().ok().map(Some) };
    let (min, max) = (bound(min)?, bound(max)?);
    let ordered = min.zip(max).is_none_or(|(a, b)| a <= b);
    ((min.is_some() || max.is_some()) && ordered).then_some(Test::Range(min, max))
}
