//! O tipo de cada coluna: do catálogo do Postgres para o Arrow.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, PoisonError},
};

use arrow::datatypes::{DataType, Field, TimeUnit};
use pipedeck_core::{
    Error, Result,
    change::{LOGICAL_TYPE, NATIVE_TYPE},
};

use crate::{conn::Session, names::ident, problem::explain};

/// Como ler um valor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int2,
    Int4,
    Int8,
    /// Inteiro de 32 bits sem sinal.
    Oid,
    Float4,
    Float8,
    /// `numeric(p, s)` que cabe em `Decimal128` ou `Decimal256`.
    Decimal {
        precision: u8,
        scale: u8,
    },
    /// `numeric` sem precisão, ou com uma que o Arrow não guarda.
    Numeric,
    Text,
    Bytes,
    Date,
    Time,
    Timestamp,
    Timestamptz,
    Json,
    Jsonb,
    Uuid,
    /// Vira uma lista em JSON.
    Array {
        element: Box<Kind>,
        delimiter: u8,
    },
    /// Enum, faixa, intervalo, endereço de rede e o que mais existir: o texto que o Postgres escreve.
    Other,
}

impl Kind {
    pub fn data_type(&self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::Int2 => DataType::Int16,
            Self::Int4 => DataType::Int32,
            Self::Int8 | Self::Oid => DataType::Int64,
            Self::Float4 => DataType::Float32,
            Self::Float8 => DataType::Float64,
            Self::Decimal { precision, scale } if *precision <= 38 => {
                DataType::Decimal128(*precision, i8::try_from(*scale).unwrap_or(i8::MAX))
            }
            Self::Decimal { precision, scale } => {
                DataType::Decimal256(*precision, i8::try_from(*scale).unwrap_or(i8::MAX))
            }
            Self::Bytes => DataType::Binary,
            Self::Date => DataType::Date32,
            Self::Time => DataType::Time64(TimeUnit::Microsecond),
            Self::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            Self::Timestamptz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            Self::Numeric | Self::Text | Self::Json | Self::Jsonb | Self::Uuid | Self::Array { .. } | Self::Other => {
                DataType::Utf8
            }
        }
    }

    fn logical(&self) -> Option<&'static str> {
        match self {
            Self::Numeric => Some("decimal"),
            Self::Json | Self::Jsonb | Self::Array { .. } => Some("json"),
            Self::Uuid => Some("uuid"),
            _ => None,
        }
    }

    /// Informa se a cópia lê a forma binária. O resto vem em texto, igual ao que a replicação manda, e por isso um
    /// valor tem a mesma forma na cópia e no seguimento.
    pub fn binary(&self) -> bool {
        !matches!(self, Self::Array { .. } | Self::Other)
    }
}

/// Uma coluna da origem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub kind: Kind,
    /// O tipo como o Postgres escreve, como `numeric(10,2)`.
    pub native: String,
    pub nullable: bool,
    /// O banco calcula o valor. A replicação não manda esta coluna.
    pub generated: bool,
}

impl Column {
    /// O campo do Arrow. Só a chave é obrigatória: uma exclusão chega sem o resto da linha.
    pub fn field(&self, key: bool) -> Field {
        let mut metadata = HashMap::from([(NATIVE_TYPE.to_owned(), format!("postgres:{}", self.native))]);
        if let Some(logical) = self.kind.logical() {
            metadata.insert(LOGICAL_TYPE.to_owned(), logical.to_owned());
        }
        Field::new(&self.name, self.kind.data_type(), !(key && !self.nullable)).with_metadata(metadata)
    }

    /// Como a cópia pede a coluna.
    pub fn select(&self, alias: &str) -> String {
        let name = ident(&self.name);
        if self.kind.binary() { format!("{alias}.{name}") } else { written(&format!("{alias}.{name}")) }
    }
}

/// O valor em texto pela função de saída do tipo, a mesma da replicação. `::text` passa por outra em alguns tipos:
/// um `inet` ganha a máscara e um `char(n)` perde os espaços.
///
/// `num_nulls` separa um registro com todos os campos nulos, que é um valor, de um nulo de verdade.
pub fn written(value: &str) -> String {
    format!("CASE WHEN num_nulls({value}) = 0 THEN format('%s', {value}) END")
}

#[derive(Debug, Clone)]
struct TypeRow {
    /// Domínio: o tipo por baixo e a precisão que o domínio fixa.
    base: Option<(u32, i32)>,
    element: Option<u32>,
    delimiter: u8,
}

/// Os tipos que já foram vistos. Um tipo pode mudar de nome, mas não muda o que ele é.
#[derive(Default)]
pub struct TypeCache {
    rows: Mutex<HashMap<u32, Arc<TypeRow>>>,
}

impl TypeCache {
    fn get(&self, oid: u32) -> Option<Arc<TypeRow>> {
        self.rows.lock().unwrap_or_else(PoisonError::into_inner).get(&oid).cloned()
    }

    /// Busca os tipos que faltam e os tipos de que eles dependem.
    pub async fn load(&self, session: &Session, oids: impl IntoIterator<Item = u32>) -> Result<()> {
        const WHAT: &str = "ler os tipos das colunas";
        let mut wanted: HashSet<u32> = oids.into_iter().filter(|o| scalar(*o, -1).is_none()).collect();
        loop {
            wanted.retain(|o| self.get(*o).is_none());
            if wanted.is_empty() {
                return Ok(());
            }
            let list: Vec<u32> = wanted.drain().collect();
            let rows = session
                .rows(
                    WHAT,
                    "SELECT oid, typtype = 'd', typbasetype, typtypmod, typcategory = 'A' AND typelem <> 0, typelem, \
                     ascii(typdelim::text) FROM pg_catalog.pg_type WHERE oid = ANY($1)",
                    &[&list],
                )
                .await?;
            let mut found = Vec::new();
            for row in &rows {
                let read = || -> Result<_, tokio_postgres::Error> {
                    let base = row.try_get::<_, bool>(1)?.then_some((row.try_get(2)?, row.try_get(3)?));
                    let element = row.try_get::<_, bool>(4)?.then_some(row.try_get(5)?);
                    let delimiter = u8::try_from(row.try_get::<_, i32>(6)?).unwrap_or(b',');
                    Ok((row.try_get::<_, u32>(0)?, TypeRow { base, element, delimiter }))
                };
                let (oid, row) = read().map_err(|e| explain(&e, WHAT))?;
                let next = row.base.map(|b| b.0).or(row.element);
                wanted.extend(next.filter(|o| scalar(*o, -1).is_none()));
                found.push((oid, Arc::new(row)));
            }
            if found.len() != list.len() {
                return Err(Error::unavailable("Um tipo de coluna mudou durante a leitura do catálogo."));
            }
            self.rows.lock().unwrap_or_else(PoisonError::into_inner).extend(found);
        }
    }

    /// O tipo de uma coluna. Chame [`TypeCache::load`] antes.
    pub fn kind(&self, oid: u32, modifier: i32) -> Kind {
        if let Some(kind) = scalar(oid, modifier) {
            return kind;
        }
        let Some(row) = self.get(oid) else { return Kind::Other };
        match (row.base, row.element) {
            // A coluna de um domínio não repete a precisão: ela está no domínio.
            (Some((base, own)), _) => self.kind(base, own),
            // `int2vector` e `oidvector` começam em zero e só existem no catálogo.
            (_, Some(_)) if matches!(oid, 22 | 30) => Kind::Other,
            (_, Some(element)) => {
                Kind::Array { element: Box::new(self.kind(element, modifier)), delimiter: row.delimiter }
            }
            _ => Kind::Other,
        }
    }
}

/// Os tipos que já vêm no Postgres. O número deles nunca muda.
fn scalar(oid: u32, modifier: i32) -> Option<Kind> {
    Some(match oid {
        16 => Kind::Bool,
        17 => Kind::Bytes,
        20 => Kind::Int8,
        21 => Kind::Int2,
        23 => Kind::Int4,
        26 => Kind::Oid,
        19 | 25 | 1042 | 1043 => Kind::Text,
        114 => Kind::Json,
        3802 => Kind::Jsonb,
        700 => Kind::Float4,
        701 => Kind::Float8,
        1082 => Kind::Date,
        1083 => Kind::Time,
        1114 => Kind::Timestamp,
        1184 => Kind::Timestamptz,
        2950 => Kind::Uuid,
        1700 => numeric(modifier),
        _ => return None,
    })
}

fn numeric(modifier: i32) -> Kind {
    if modifier < 4 {
        return Kind::Numeric;
    }
    let precision = (modifier - 4) >> 16;
    // A escala tem 11 bits com sinal desde o Postgres 15.
    let scale = (((modifier - 4) & 0x7ff) ^ 1024) - 1024;
    match (u8::try_from(precision), u8::try_from(scale)) {
        (Ok(precision), Ok(scale)) if precision <= 76 && scale <= precision => Kind::Decimal { precision, scale },
        _ => Kind::Numeric,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn modifier(precision: i32, scale: i32) -> i32 {
        ((precision << 16) | (scale & 0x7ff)) + 4
    }

    #[test]
    fn decimal_so_usa_o_tipo_que_guarda_tudo() {
        assert_eq!(numeric(-1), Kind::Numeric);
        assert_eq!(numeric(modifier(10, 2)), Kind::Decimal { precision: 10, scale: 2 });
        assert_eq!(numeric(modifier(38, 38)).data_type(), DataType::Decimal128(38, 38));
        assert_eq!(numeric(modifier(39, 0)).data_type(), DataType::Decimal256(39, 0));
        assert_eq!(numeric(modifier(77, 0)), Kind::Numeric);
        assert_eq!(numeric(modifier(5, -2)), Kind::Numeric);
        assert_eq!(numeric(modifier(2, 5)), Kind::Numeric);
    }

    #[test]
    fn dominio_e_vetor_seguem_o_tipo_de_baixo() {
        let cache = TypeCache::default();
        let row = |base, element| Arc::new(TypeRow { base, element, delimiter: b',' });
        cache.rows.lock().expect("trava").extend([
            (90_001, row(Some((1700, modifier(12, 3))), None)),
            (90_002, row(None, Some(90_001))),
            (90_003, row(Some((90_002, -1)), None)),
        ]);
        let price = Kind::Decimal { precision: 12, scale: 3 };
        assert_eq!(cache.kind(90_001, -1), price);
        assert_eq!(cache.kind(90_003, -1), Kind::Array { element: Box::new(price), delimiter: b',' });
        assert_eq!(cache.kind(90_009, -1), Kind::Other);
    }

    #[test]
    fn so_a_chave_e_obrigatoria() {
        let column =
            Column { name: "id".into(), kind: Kind::Int4, native: "integer".into(), nullable: false, generated: false };
        assert!(!column.field(true).is_nullable());
        assert!(column.field(false).is_nullable());
    }
}
