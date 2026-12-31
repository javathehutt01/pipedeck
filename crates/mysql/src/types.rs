//! O tipo de cada coluna: do catálogo do MySQL para o Arrow.

use std::{collections::HashMap, sync::Arc};

use arrow::datatypes::{DataType, Field, TimeUnit};
use pipedeck_core::{
    Config, Error, Result,
    change::{LOGICAL_TYPE, NATIVE_TYPE},
};

pub const TINYINT1: &str = "tinyint1";
pub const ZERO_DATES: &str = "zero_dates";
pub const TIMES: &str = "times";

/// O que a pessoa escolheu para os valores que não têm um lugar óbvio no Arrow.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Reading {
    /// `TINYINT(1)` como número, e não como sim ou não.
    pub tinyint1_as_number: bool,
    /// `0000-00-00` como vazio. Sem isto, a linha é recusada.
    pub zero_as_null: bool,
    /// `TIME` como texto. O tipo do MySQL vai de -838 h a 838 h, e o do Arrow só guarda uma hora do dia.
    pub time_as_text: bool,
}

impl Reading {
    pub fn new(options: &Config) -> Self {
        Self {
            tinyint1_as_number: options.get(TINYINT1) == Some("integer"),
            zero_as_null: options.get(ZERO_DATES) == Some("null"),
            time_as_text: options.get(TIMES) == Some("text"),
        }
    }
}

/// Como ler um valor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    /// `TINYINT(1)`, que é como o MySQL escreve `BOOLEAN`.
    Bool,
    /// `true`: sem sinal.
    TinyInt(bool),
    SmallInt(bool),
    MediumInt(bool),
    Int(bool),
    BigInt(bool),
    Float,
    Double,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Date,
    DateTime,
    Timestamp,
    Time,
    /// `TIME` que a pessoa escolheu ler como texto.
    TimeText,
    Year,
    Text,
    Enum(Arc<[String]>),
    Set(Arc<[String]>),
    /// `BINARY(n)` completa com zeros até o tamanho, e o binlog tira esses zeros. `0`: tamanho livre.
    Binary(usize),
    Bit(u8),
    Json,
    /// O número do sistema de coordenadas em 4 bytes e o valor em WKB, como o MySQL guarda.
    Geometry,
    Vector,
}

impl Kind {
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::TinyInt(_) | Self::SmallInt(false) | Self::Year => DataType::Int16,
            Self::SmallInt(true) | Self::MediumInt(_) | Self::Int(false) => DataType::Int32,
            Self::Int(true) | Self::BigInt(false) => DataType::Int64,
            Self::BigInt(true) => DataType::UInt64,
            Self::Bit(bits) if *bits < 64 => DataType::Int64,
            Self::Bit(_) => DataType::UInt64,
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Decimal { precision, scale } => {
                let places = i8::try_from(*scale).unwrap_or(i8::MAX);
                if *precision <= 38 {
                    DataType::Decimal128(*precision, places)
                } else {
                    DataType::Decimal256(*precision, places)
                }
            }
            Self::Date => DataType::Date32,
            Self::DateTime => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::TimeText | Self::Text | Self::Enum(_) | Self::Set(_) | Self::Json => DataType::Utf8,
            Self::Binary(_) | Self::Geometry | Self::Vector => DataType::Binary,
        }
    }

    /// Lê o tipo como o catálogo escreve, como `int(10) unsigned zerofill` ou `enum('a','b')`.
    fn parse(native: &str, reading: Reading) -> Option<Self> {
        let end = native.find(|c: char| !c.is_ascii_alphabetic()).unwrap_or(native.len());
        let (base, rest) = native.split_at(end);
        let base = base.to_ascii_lowercase();
        if matches!(base.as_str(), "enum" | "set") {
            let names = quoted_list(rest)?.into();
            return Some(if base == "enum" { Self::Enum(names) } else { Self::Set(names) });
        }
        let (size, tail) = match rest.strip_prefix('(').and_then(|r| r.split_once(')')) {
            Some((size, tail)) => (size, tail),
            None => ("", rest),
        };
        let unsigned = tail.to_ascii_lowercase().contains("unsigned");
        let mut sizes = size.split(',').map(|n| n.trim().parse::<usize>().ok());
        let (first, second) = (sizes.next().flatten(), sizes.next().flatten());
        Some(match base.as_str() {
            "tinyint" if first == Some(1) && !unsigned && !reading.tinyint1_as_number => Self::Bool,
            "tinyint" => Self::TinyInt(unsigned),
            "smallint" => Self::SmallInt(unsigned),
            "mediumint" => Self::MediumInt(unsigned),
            "int" | "integer" => Self::Int(unsigned),
            "bigint" => Self::BigInt(unsigned),
            "float" => Self::Float,
            "double" | "real" => Self::Double,
            "decimal" | "numeric" => {
                Self::Decimal { precision: u8::try_from(first?).ok()?, scale: u8::try_from(second.unwrap_or(0)).ok()? }
            }
            "date" => Self::Date,
            "datetime" => Self::DateTime,
            "timestamp" => Self::Timestamp,
            "time" if reading.time_as_text => Self::TimeText,
            "time" => Self::Time,
            "year" => Self::Year,
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" => Self::Text,
            "binary" => Self::Binary(first.unwrap_or(1)),
            "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => Self::Binary(0),
            "bit" => Self::Bit(u8::try_from(first.unwrap_or(1)).ok()?),
            "json" => Self::Json,
            "geometry" | "point" | "linestring" | "polygon" | "multipoint" | "multilinestring" | "multipolygon"
            | "geometrycollection" | "geomcollection" => Self::Geometry,
            "vector" => Self::Vector,
            // Um tipo que não existe no MySQL, como o `uuid` do MariaDB: a cópia recebe o texto que o servidor escreve,
            // e o binlog para com um aviso, porque a forma não combina.
            _ => Self::Text,
        })
    }

    /// Informa se a ordem da chave é a mesma no comando e no índice, e se o texto do valor volta igual.
    pub fn sorts(&self) -> bool {
        !matches!(
            self,
            Self::Enum(_)
                | Self::Set(_)
                | Self::Bit(_)
                | Self::Float
                | Self::Double
                | Self::Json
                | Self::Geometry
                | Self::Vector
                | Self::TimeText
        )
    }
}

/// `('a','it''s')` como uma lista. O catálogo dobra o apóstrofo e não usa barra.
fn quoted_list(text: &str) -> Option<Vec<String>> {
    let mut rest = text.strip_prefix('(')?;
    let mut names = Vec::new();
    loop {
        rest = rest.strip_prefix('\'')?;
        let mut name = String::new();
        loop {
            let at = rest.find('\'')?;
            name.push_str(&rest[..at]);
            rest = &rest[at + 1..];
            match rest.strip_prefix('\'') {
                Some(more) => {
                    name.push('\'');
                    rest = more;
                }
                None => break,
            }
        }
        names.push(name);
        match rest.strip_prefix(',') {
            Some(more) => rest = more,
            None => return rest.starts_with(')').then_some(names),
        }
    }
}

/// Uma coluna da origem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
    /// O tipo como o MySQL escreve, como `int unsigned`.
    pub native: String,
    pub nullable: bool,
    /// O conjunto de caracteres. Vazio quando a coluna não é de texto.
    pub charset: String,
}

impl Column {
    pub fn new(name: &str, native: &str, nullable: bool, charset: &str, reading: Reading) -> Result<Self> {
        let kind = Kind::parse(native, reading).ok_or_else(|| {
            Error::invalid(format!("A coluna {name} é do tipo {native}, que o Pipedeck não entende."))
                .with_fix("Tire a tabela do pipeline, ou converta a coluna.")
        })?;
        Ok(Self { name: name.into(), kind, native: native.into(), nullable, charset: charset.into() })
    }

    /// Todo valor desta coluna continua igual na coluna `new`, com o mesmo nome. Na dúvida, não.
    pub fn keeps(&self, new: &Self) -> bool {
        const WHOLE: [&str; 5] = ["tinyint", "smallint", "mediumint", "int", "bigint"];
        let base = |c: &Self| {
            let native = c.native.to_ascii_lowercase();
            let end = native.find(|c: char| !c.is_ascii_alphabetic()).unwrap_or(native.len());
            let size = native[end..].strip_prefix('(').and_then(|r| r.split(')').next()?.parse::<usize>().ok());
            (native[..end].to_owned(), size, native.contains("unsigned"))
        };
        if self.name != new.name {
            return false;
        }
        if self.native == new.native {
            return true;
        }
        let ((old, old_size, old_sign), (new, new_size, new_sign)) = (base(self), base(new));
        let rank = |t: &str| WHOLE.iter().position(|w| *w == t);
        match (rank(&old), rank(&new)) {
            (Some(a), Some(b)) => a <= b && old_sign == new_sign,
            _ => old == new && matches!(old.as_str(), "varchar" | "varbinary") && old_size <= new_size,
        }
    }

    /// O campo do Arrow. Só a chave é obrigatória: uma exclusão chega sem o resto da linha.
    pub fn field(&self, key: bool) -> Field {
        let mut metadata = HashMap::from([(NATIVE_TYPE.to_owned(), format!("mysql:{}", self.native))]);
        if self.kind == Kind::Json {
            metadata.insert(LOGICAL_TYPE.to_owned(), "json".to_owned());
        }
        Field::new(&self.name, self.kind.data_type(), !(key && !self.nullable)).with_metadata(metadata)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kind(native: &str) -> Kind {
        Column::new("c", native, true, "", Reading::default()).expect("tipo").kind
    }

    #[test]
    fn tipo_do_catalogo_vira_o_tipo_que_guarda_tudo() {
        for (native, expected) in [
            ("tinyint(1)", DataType::Boolean),
            ("tinyint", DataType::Int16),
            ("tinyint(1) unsigned", DataType::Int16),
            ("smallint unsigned", DataType::Int32),
            ("mediumint(8) unsigned zerofill", DataType::Int32),
            ("int unsigned", DataType::Int64),
            ("bigint", DataType::Int64),
            ("bigint(20) unsigned", DataType::UInt64),
            ("decimal(10,2)", DataType::Decimal128(10, 2)),
            ("decimal(65,30) unsigned", DataType::Decimal256(65, 30)),
            ("datetime(6)", DataType::Timestamp(TimeUnit::Microsecond, None)),
            ("bit(63)", DataType::Int64),
            ("bit(64)", DataType::UInt64),
            ("geomcollection", DataType::Binary),
        ] {
            assert_eq!(kind(native).data_type(), expected, "{native}");
        }
        assert_eq!(kind("binary(16)"), Kind::Binary(16));
        let number = Reading { tinyint1_as_number: true, ..Reading::default() };
        assert_eq!(Column::new("c", "tinyint(1)", true, "", number).expect("tipo").kind, Kind::TinyInt(false));
        assert_eq!(kind("inet6"), Kind::Text);
        assert!(Column::new("c", "enum(", true, "", number).is_err());
    }

    #[test]
    fn nomes_de_enum_aceitam_apostrofo_e_virgula() {
        assert_eq!(
            kind("enum('a','it''s','x,y)','')"),
            Kind::Enum(["a".into(), "it's".into(), "x,y)".into(), String::new()].into())
        );
        assert_eq!(kind("set('a','b')"), Kind::Set(["a".into(), "b".into()].into()));
    }

    #[test]
    fn so_a_chave_e_obrigatoria() {
        let column = Column::new("id", "int", false, "", Reading::default()).expect("tipo");
        assert!(!column.field(true).is_nullable());
        assert!(column.field(false).is_nullable());
        assert_eq!(column.field(true).metadata()[NATIVE_TYPE], "mysql:int");
    }
}
