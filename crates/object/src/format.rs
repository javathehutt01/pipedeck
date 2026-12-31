//! O formato de um arquivo, pelo nome dele.

use pipedeck_core::{Config, Error, Result};

pub const FORMATS: [(&str, &str); 4] =
    [("auto", "Pelo nome do arquivo"), ("parquet", "Parquet"), ("csv", "CSV"), ("jsonl", "JSON Lines")];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Parquet,
    Csv,
    Jsonl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Packing {
    None,
    Gzip,
    Zstd,
}

/// Como a pessoa pediu para ler os arquivos.
#[derive(Debug, Clone, Copy)]
pub struct Choice {
    pub format: Option<Format>,
    pub delimiter: u8,
}

impl Choice {
    pub fn new(options: &Config) -> Result<Self> {
        let format = match options.get_or("format", "auto") {
            "auto" => None,
            "parquet" => Some(Format::Parquet),
            "csv" => Some(Format::Csv),
            "jsonl" => Some(Format::Jsonl),
            _ => return Err(Error::invalid("O formato dos arquivos não é válido.")),
        };
        let delimiter = match options.get_or("delimiter", "comma") {
            "comma" => b',',
            "semicolon" => b';',
            "tab" => b'\t',
            "pipe" => b'|',
            _ => return Err(Error::invalid("O separador do CSV não é válido.")),
        };
        Ok(Self { format, delimiter })
    }

    /// A escolha para um arquivo que pode ser do próprio Pipedeck, como `000001-000000000042-000003-0007-00.csv.zst`. O
    /// nome dele diz a verdade: as opções são as de hoje, e a pasta pode ter arquivos de quando a saída usava outro
    /// formato. Na saída, `format` também não quer dizer como ler.
    pub fn unless_ours(self, name: &str) -> Self {
        let name = name.rsplit('/').next().unwrap_or(name);
        let parts: Vec<&str> = name.split('.').next().unwrap_or(name).split('-').collect();
        let ours = parts.len() >= 4
            && parts[1].len() == 12
            && parts.iter().all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()));
        if ours { Self { format: None, delimiter: b',' } } else { self }
    }

    /// `None`: o nome não diz o formato, e a pessoa também não.
    pub fn of(&self, name: &str) -> Option<(Format, Packing)> {
        let name = name.to_ascii_lowercase();
        let (stem, packing) = [(".gz", Packing::Gzip), (".zst", Packing::Zstd)]
            .into_iter()
            .find_map(|(end, packing)| Some((name.strip_suffix(end)?, packing)))
            .unwrap_or((&name, Packing::None));
        let format = self.format.or_else(|| match stem.rsplit_once('.')?.1 {
            "parquet" | "pq" => Some(Format::Parquet),
            "csv" | "tsv" => Some(Format::Csv),
            "jsonl" | "ndjson" | "json" => Some(Format::Jsonl),
            _ => None,
        })?;
        // Um Parquet se comprime por dentro, e o fim dele precisa ser lido primeiro.
        (format != Format::Parquet || packing == Packing::None).then_some((format, packing))
    }

    pub fn delimiter(&self, name: &str) -> u8 {
        let tsv = [".tsv", ".tsv.gz", ".tsv.zst"].iter().any(|end| name.to_ascii_lowercase().ends_with(end));
        if tsv { b'\t' } else { self.delimiter }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formato_sai_do_nome() {
        let auto = Choice::new(&Config::default()).expect("opções");
        for (name, expected) in [
            ("a/b.PARQUET", Some((Format::Parquet, Packing::None))),
            ("a.csv.gz", Some((Format::Csv, Packing::Gzip))),
            ("a.jsonl.zst", Some((Format::Jsonl, Packing::Zstd))),
            ("a.parquet.gz", None),
            ("a.csv/leia-me", None),
            ("leia-me.txt", None),
        ] {
            assert_eq!(auto.of(name), expected, "{name}");
        }
        let csv = Choice::new(&Config::from_values([("format", "csv")])).expect("opções");
        assert_eq!(csv.of("dados.txt.gz"), Some((Format::Csv, Packing::Gzip)));
        let ours = "loja/000001-000000000042-000003-0007-00.jsonl.zst";
        assert_eq!(csv.unless_ours(ours).of(ours), Some((Format::Jsonl, Packing::Zstd)));
        assert_eq!(csv.unless_ours("2026-03-01-10.txt").of("2026-03-01-10.txt"), Some((Format::Csv, Packing::None)));
    }
}
