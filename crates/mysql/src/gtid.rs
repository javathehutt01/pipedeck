//! O conjunto de transações que já passaram, no formato do MySQL: `uuid:1-5:8,uuid:etiqueta:3`.

use std::{collections::BTreeMap, fmt, str::FromStr};

use mysql_async::{GnoInterval, Sid};
use mysql_common::packets::Tag;
use pipedeck_core::{Error, Result};
use uuid::Uuid;

/// Quem gerou a transação: o servidor, e a etiqueta que existe desde o MySQL 8.3.
type Origin = (Uuid, String);

/// Para cada origem, faixas `[começo, fim)`, em ordem e sem se tocar.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GtidSet(BTreeMap<Origin, Vec<(u64, u64)>>);

/// Uma transação.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gtid {
    pub server: Uuid,
    pub tag: String,
    pub number: u64,
}

impl fmt::Display for Gtid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}{}:{}", self.server, if self.tag.is_empty() { "" } else { ":" }, self.tag, self.number)
    }
}

impl GtidSet {
    pub fn add(&mut self, gtid: Gtid) {
        let ranges = self.0.entry((gtid.server, gtid.tag)).or_default();
        insert(ranges, gtid.number, gtid.number + 1);
    }

    /// Informa se todas as transações de `other` estão aqui.
    pub fn contains(&self, other: &Self) -> bool {
        other.0.iter().all(|(origin, ranges)| {
            let own = self.0.get(origin).map_or(&[][..], Vec::as_slice);
            ranges.iter().all(|(low, high)| own.iter().any(|(l, h)| l <= low && high <= h))
        })
    }

    /// Para o pedido de leitura.
    pub fn blocks(&self) -> Vec<Sid<'static>> {
        self.0
            .iter()
            .map(|((server, tag), ranges)| {
                let intervals = ranges.iter().map(|(low, high)| GnoInterval::new(*low, *high)).collect();
                let block = Sid::new(*server.as_bytes()).with_intervals(intervals);
                match Tag::new(tag.clone()) {
                    Ok(tag) => block.with_tag(tag),
                    // A etiqueta vazia é a de uma transação comum.
                    Err(_) => block,
                }
            })
            .collect()
    }
}

fn insert(ranges: &mut Vec<(u64, u64)>, mut low: u64, mut high: u64) {
    let start = ranges.partition_point(|r| r.1 < low);
    let mut end = start;
    while let Some(next) = ranges.get(end).filter(|r| r.0 <= high) {
        low = low.min(next.0);
        high = high.max(next.1);
        end += 1;
    }
    ranges.splice(start..end, [(low, high)]);
}

impl fmt::Display for GtidSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, ((server, tag), ranges)) in self.0.iter().enumerate() {
            write!(f, "{}{server}", if i > 0 { "," } else { "" })?;
            if !tag.is_empty() {
                write!(f, ":{tag}")?;
            }
            for (low, high) in ranges {
                if high - low == 1 { write!(f, ":{low}")? } else { write!(f, ":{low}-{}", high - 1)? }
            }
        }
        Ok(())
    }
}

impl FromStr for GtidSet {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self> {
        let odd = || Error::position_lost("O conjunto de transações gravado não é válido.").with_fix("Refaça a carga.");
        let mut set = Self::default();
        for block in text.split(',').map(str::trim).filter(|b| !b.is_empty()) {
            let mut parts = block.split(':').map(str::trim);
            let server: Uuid = parts.next().and_then(|u| u.parse().ok()).ok_or_else(odd)?;
            let mut tag = String::new();
            for part in parts {
                if part.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_') {
                    tag = part.to_ascii_lowercase();
                    continue;
                }
                let (low, high) = part.split_once('-').unwrap_or((part, part));
                let (low, high): (u64, u64) = (low.parse().map_err(|_| odd())?, high.parse().map_err(|_| odd())?);
                let high = high.checked_add(1).ok_or_else(odd)?;
                if low == 0 || low >= high {
                    return Err(odd());
                }
                insert(set.0.entry((server, tag.clone())).or_default(), low, high);
            }
        }
        Ok(set)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: &str = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
    const B: &str = "4e11fa47-71ca-11e1-9e33-c80aa9429562";

    fn set(text: &str) -> GtidSet {
        text.parse().expect("conjunto")
    }

    #[test]
    fn conjunto_vai_e_volta() {
        for text in [String::new(), format!("{A}:1-5:8"), format!("{A}:1,{B}:3-9"), format!("{A}:1-3,{A}:nota:7")] {
            assert_eq!(set(&text).to_string(), text);
        }
        assert_eq!(
            set(&format!("{}:1-5:nota:2,\n{B}:4", A.to_uppercase())).to_string(),
            format!("{A}:1-5,{A}:nota:2,{B}:4")
        );
        for bad in ["x", "3e11fa47:1", &format!("{A}:5-1"), &format!("{A}:0"), &format!("{A}:1-")] {
            assert!(bad.parse::<GtidSet>().is_err(), "{bad}");
        }
    }

    #[test]
    fn transacao_nova_junta_as_faixas() {
        let mut have = set(&format!("{A}:1-5:7-9"));
        let server: Uuid = A.parse().expect("uuid");
        for (tag, number) in [("", 6), ("", 6), ("", 20), ("nota", 1)] {
            have.add(Gtid { server, tag: tag.into(), number });
        }
        assert_eq!(have.to_string(), format!("{A}:1-9:20,{A}:nota:1"));
    }

    #[test]
    fn contem_so_quando_nada_falta() {
        let have = set(&format!("{A}:1-10"));
        assert!(have.contains(&set("")) && have.contains(&set(&format!("{A}:2-3:10"))));
        assert!(!have.contains(&set(&format!("{A}:9-11"))));
        assert!(!have.contains(&set(&format!("{B}:1"))));
        assert!(!have.contains(&set(&format!("{A}:nota:1"))));
    }
}
