//! As coleções de um banco.

use futures::TryStreamExt;
use mongodb::{
    Collection, Database,
    bson::{Bson, Document, RawDocumentBuf, doc},
};
use pipedeck_core::{Error, Result, change::RESERVED_PREFIX};

use crate::problem::{QUICK, within};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Plain,
    View,
    TimeSeries,
}

#[derive(Debug, Clone)]
pub struct Found {
    pub name: String,
    pub kind: Kind,
    /// Muda quando alguém apaga e cria a coleção de novo.
    pub uuid: Option<String>,
    /// A coleção compara textos por uma regra própria, como ignorar maiúsculas.
    pub collation: bool,
    /// A coleção tem tamanho fixo, e o MongoDB apaga os documentos mais antigos para dar lugar aos novos.
    pub capped: bool,
    pub coll: Collection<RawDocumentBuf>,
}

impl Found {
    fn new(db: &Database, info: &Document) -> Option<Self> {
        let name = info.get_str("name").ok()?.to_owned();
        let kind = match info.get_str("type").unwrap_or("collection") {
            "view" => Kind::View,
            "timeseries" => Kind::TimeSeries,
            _ => Kind::Plain,
        };
        let uuid = match info.get_document("info").ok()?.get("uuid") {
            Some(Bson::Binary(b)) => b.to_uuid().ok().map(|u| u.to_string()),
            _ => None,
        };
        let options = info.get_document("options").ok();
        let collation = options.is_some_and(|o| o.contains_key("collation"));
        let capped = options.is_some_and(|o| o.get_bool("capped") == Ok(true));
        Some(Self { coll: db.collection(&name), name, kind, uuid, collation, capped })
    }

    /// A leitura segue a ordem do `_id`, então ela se divide em faixas e continua do meio.
    pub fn seekable(&self) -> bool {
        self.kind == Kind::Plain
    }

    /// Por que esta coleção não serve para o contínuo.
    pub fn continuous_problem(&self) -> Option<Error> {
        let what = match self.kind {
            Kind::Plain => return None,
            Kind::View => "é uma visão",
            Kind::TimeSeries => "é uma série temporal",
        };
        Some(
            Error::invalid(format!("{} {what}, e o MongoDB não avisa sobre as mudanças dela.", self.name))
                .with_fix("Use o modo batch para esta coleção."),
        )
    }

    /// Por que esta coleção não serve de destino. `keyed`: o pipeline grava nela por chave.
    pub fn target_problem(&self, keyed: bool) -> Option<Error> {
        let name = &self.name;
        let (message, fix) = if self.kind != Kind::Plain {
            (format!("{name} existe no destino e não é uma coleção comum."), "Use outro nome.")
        } else if self.capped {
            (
                format!("A coleção {name} tem tamanho fixo, e o MongoDB apagaria sozinho os documentos mais antigos."),
                "Use outra coleção, sem a opção capped.",
            )
        } else if self.collation && keyed {
            (
                format!(
                    "A coleção {name} compara textos por uma regra própria, e duas chaves diferentes seriam a mesma."
                ),
                "Use outra coleção, sem a opção collation.",
            )
        } else {
            return None;
        };
        Some(Error::invalid(message).with_fix(fix))
    }

    /// Uma conta barata, pelos metadados.
    pub async fn count(&self) -> Result<u64> {
        if self.kind == Kind::View {
            return Ok(0);
        }
        within(QUICK, &format!("contar {}", self.name), self.coll.estimated_document_count().into_future()).await
    }
}

async fn list(db: &Database, filter: Document) -> Result<Vec<Found>> {
    const WHAT: &str = "listar as coleções";
    let read =
        async { db.run_cursor_command(doc! { "listCollections": 1, "filter": filter }).await?.try_collect().await };
    let all: Vec<Document> = within(QUICK, WHAT, read).await?;
    Ok(all.iter().filter_map(|info| Found::new(db, info)).collect())
}

/// Todas, menos as do MongoDB e as do Pipedeck.
pub async fn discover(db: &Database) -> Result<Vec<Found>> {
    let mut found = list(db, Document::new()).await?;
    found.retain(|c| !c.name.starts_with("system.") && !c.name.starts_with(RESERVED_PREFIX));
    found.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(found)
}

/// As coleções com estes nomes. A que não existe fica de fora.
pub async fn search(db: &Database, names: &[&str]) -> Result<Vec<Found>> {
    list(db, doc! { "name": { "$in": names } }).await
}

pub async fn find(db: &Database, name: &str) -> Result<Found> {
    search(db, &[name]).await?.pop().ok_or_else(|| missing(db, name))
}

pub fn missing(db: &Database, name: &str) -> Error {
    Error::not_found(format!("A coleção {name} não existe no banco {}.", db.name()))
        .with_fix("Confira o nome. O MongoDB diferencia maiúsculas de minúsculas.")
}

/// Informa se o nome serve para uma coleção do destino.
pub fn check_name(name: &str) -> Result<()> {
    let problem = if name.is_empty() {
        "O nome da coleção está vazio."
    } else if name.contains(['$', '\0']) || name.starts_with('.') || name.ends_with('.') {
        "O nome da coleção tem $ ou um ponto na ponta, e o MongoDB não aceita."
    } else if name.starts_with("system.") {
        "O MongoDB reserva os nomes que começam com system."
    } else if name.starts_with(RESERVED_PREFIX) {
        "O Pipedeck reserva os nomes que começam com _pipedeck_."
    } else if name.len() > 180 {
        "O nome da coleção passa de 180 letras."
    } else {
        return Ok(());
    };
    Err(Error::invalid(problem).with_fix("Escolha outro nome no destino."))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nome_ruim_de_colecao_e_recusado_antes_de_gravar() {
        for good in ["pedidos", "fs.files", "Ação 1"] {
            assert!(check_name(good).is_ok(), "{good}");
        }
        for bad in ["", "a$b", ".a", "a.", "system.users", "_pipedeck_commits", &"x".repeat(181)] {
            assert!(check_name(bad).is_err(), "{bad}");
        }
    }
}
