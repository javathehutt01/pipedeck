//! Quais arquivos de uma pasta faltam ler, com uma posição que não cresce para sempre.
//!
//! A ordem é a da data de cada arquivo. A posição guarda uma data, até onde tudo já passou, e os arquivos mais novos que
//! ela que já passaram. Um envio grande pode aparecer depois com a data em que começou: por isso os arquivos das últimas
//! horas ficam na lista, e não só os do último instante.

use std::{
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    sync::Arc,
};

use futures::StreamExt;
use object_store::{ObjectMeta, path::Path};
use pipedeck_core::{Error, Position, Result, learn::Learner};
use serde::{Deserialize, Serialize};

use crate::{
    conn::{Place, Store},
    problem::{explain, late},
};

/// Um arquivo que aparece com a data até este tanto antes da mais nova ainda é lido.
pub const WINDOW: i64 = 2 * 60 * 60 * 1000;
/// Com mais arquivos que isto na janela, ela encolhe.
const REMEMBERED: usize = 5000;
/// Quantos arquivos cabem na memória em uma volta. O resto fica para a próxima.
const LISTED: usize = 50_000;
/// Nomes que começam assim são de controle: `_SUCCESS`, `_pipedeck`, `.crc`.
const HIDDEN: [char; 2] = ['_', '.'];

/// Um arquivo em uma versão.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct File {
    /// Milissegundos desde 1970.
    pub at: i64,
    pub path: Path,
    pub size: u64,
    pub etag: Option<String>,
    /// A data veio de uma resposta sobre o arquivo, e não da lista. O GCS e o MinIO mostram milissegundos na lista e só
    /// segundos na resposta: a mesma versão tem duas datas.
    pub coarse: bool,
}

impl From<ObjectMeta> for File {
    /// Um arquivo da lista.
    fn from(m: ObjectMeta) -> Self {
        Self { at: m.last_modified.timestamp_millis(), path: m.location, size: m.size, etag: m.e_tag, coarse: false }
    }
}

/// O último milissegundo do segundo de `at`.
fn end_of_second(at: i64) -> i64 {
    at - at.rem_euclid(1000) + 999
}

impl File {
    /// Um arquivo de uma resposta sobre ele.
    pub fn answered(m: ObjectMeta) -> Self {
        Self { coarse: true, ..m.into() }
    }

    /// O código da versão sem as aspas. O Azure as põe na resposta sobre um arquivo e não as põe na lista.
    pub fn version(&self) -> Option<&str> {
        self.etag.as_deref().map(|e| e.trim_start_matches("W/").trim_matches('"'))
    }

    /// Até que data a lista pode mostrar esta versão.
    fn until(&self) -> i64 {
        if self.coarse { end_of_second(self.at) } else { self.at }
    }

    /// Muda quando o conteúdo muda. O código precisa ser o mesmo em toda versão do Pipedeck, porque vai para a posição.
    pub fn id(&self) -> u64 {
        let etag = self.version().map_or_else(|| format!("{}/{}", self.at, self.size), str::to_owned);
        // FNV-1a de 64 bits.
        let bytes = self.path.as_ref().bytes().chain([0]).chain(etag.bytes());
        bytes.fold(0xcbf2_9ce4_8422_2325, |hash, b| (hash ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reached {
    /// De onde vieram os arquivos.
    #[serde(default)]
    place: Place,
    pub folders: BTreeMap<String, Folder>,
}

impl Reached {
    pub fn read(position: &Position) -> Result<Self> {
        position.decode()
    }
    pub fn write(&self) -> Result<Position> {
        Position::encode(self)
    }

    /// Confere se a posição é deste lugar. Em outro bucket, um arquivo com data anterior à posição ficaria de fora sem
    /// ninguém saber.
    ///
    /// O serviço, o bucket e a pasta precisam ser os mesmos. O endereço alternativo pode mudar sem o lugar mudar, como
    /// com um proxy ou um nome novo do servidor. Mas dois servidores podem ter um bucket com o mesmo nome. Nesse caso,
    /// os arquivos decidem: um só que a posição conhece, com a mesma data e a mesma versão, prova que o lugar é o mesmo.
    /// Uma cópia dos arquivos em outro servidor não passa, porque a data de cada um é a da cópia.
    pub async fn confirm(&mut self, store: &Store) -> Result<()> {
        let old = std::mem::replace(&mut self.place, store.place.clone());
        let started = |f: &Folder| f.floor.is_some() || !f.done.is_empty() || f.current.is_some();
        if old == store.place || !self.folders.values().any(started) {
            return Ok(());
        }
        if old.name == store.place.name {
            for (name, folder) in &self.folders {
                if folder.is_in(store, name).await? {
                    return Ok(());
                }
            }
        }
        Err(Error::position_lost("Este conector agora aponta para outro lugar, e a posição da leitura não vale nele.")
            .with_fix(
                "Refaça a carga para ler o lugar novo desde o começo, ou volte o conector para o lugar de antes.",
            ))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Folder {
    /// Tudo com data até aqui já passou.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    floor: Option<i64>,
    /// Os arquivos depois de `floor` que já passaram: a data e o código.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    done: BTreeSet<(i64, u64)>,
    /// O arquivo que ficou pela metade.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<Current>,
    /// Já leu uma vez tudo o que existia.
    #[serde(default)]
    pub copied: bool,
    /// As colunas dos arquivos JSON.
    #[serde(default)]
    pub learned: Learner,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Current {
    pub path: String,
    pub id: u64,
    /// Quantas linhas dele já passaram.
    pub lines: u64,
}

impl Folder {
    /// Informa se a pasta deste lugar ainda tem um dos arquivos que a posição conhece.
    async fn is_in(&self, store: &Store, name: &str) -> Result<bool> {
        let what = format!("listar a pasta {name}");
        let root = store.at(name)?;
        let mut stream = store.inner.list(root.as_ref());
        loop {
            let next = tokio::time::timeout(std::time::Duration::from_secs(60), stream.next()).await;
            let Some(meta) = next.map_err(|_| late(&what))? else { return Ok(false) };
            let file = File::from(meta.map_err(|e| explain(&e, &what))?);
            let half = self.current.as_ref().is_some_and(|c| c.id == file.id());
            if half || self.knows(&file) {
                return Ok(true);
            }
        }
    }

    pub fn unread(&self, file: &File) -> bool {
        self.floor.is_none_or(|floor| file.at > floor) && !self.knows(file)
    }

    /// Um arquivo da lista já passou, com a data dela ou com a de uma resposta.
    fn knows(&self, file: &File) -> bool {
        let id = file.id();
        self.done.contains(&(file.at, id)) || self.done.contains(&(end_of_second(file.at), id))
    }

    /// Conta um arquivo que terminou e esquece os que saíram da janela.
    pub fn finish(&mut self, file: &File) {
        self.current = None;
        self.done.insert((file.until(), file.id()));
        let newest = self.done.last().map_or(file.at, |d| d.0);
        while let Some((at, _)) = self.done.first().copied() {
            let full = self.done.len() > REMEMBERED;
            // Outro arquivo com a mesma data deste ainda pode estar na fila: esse instante continua na lista.
            if at >= file.at || !(full || at < newest - WINDOW) {
                break;
            }
            self.floor = Some(at);
            self.done.retain(|d| d.0 > at);
        }
    }
}

/// O que falta ler, do mais velho para o mais novo.
pub struct Listing {
    pub files: Vec<File>,
    /// Nem tudo coube: falta outra volta.
    pub more: bool,
    /// Quantos arquivos a pasta tem, lidos ou não.
    pub total: u64,
}

/// Um nome dentro da pasta que a pessoa quer ler.
fn visible(root: Option<&Path>, file: &File) -> bool {
    let depth = root.map_or(0, |r| r.parts().count());
    !file.path.parts().skip(depth).any(|p| p.as_ref().starts_with(HIDDEN)) && file.size > 0
}

pub async fn list(store: &Store, name: &str, folder: &Folder) -> Result<Listing> {
    list_up_to(store, name, folder, LISTED).await
}

pub async fn list_up_to(store: &Store, name: &str, folder: &Folder, limit: usize) -> Result<Listing> {
    let what = format!("listar a pasta {name}");
    let root = store.at(name)?;
    let mut stream = store.inner.list(root.as_ref());
    // Os mais velhos ficam: a raiz da pilha é o mais novo, e ele sai primeiro.
    let mut heap: BinaryHeap<File> = BinaryHeap::new();
    let (mut more, mut total) = (false, 0);
    loop {
        let next = tokio::time::timeout(std::time::Duration::from_secs(60), stream.next()).await;
        let Some(meta) = next.map_err(|_| late(&what))? else { break };
        let file = File::from(meta.map_err(|e| explain(&e, &what))?);
        if !visible(root.as_ref(), &file) {
            continue;
        }
        total += 1;
        if folder.unread(&file) {
            heap.push(file);
            if heap.len() > limit {
                heap.pop();
                more = true;
            }
        }
    }
    let mut files = heap.into_sorted_vec();
    // O arquivo que ficou pela metade vem antes de um que apareceu depois com uma data mais velha.
    if let Some(at) = folder.current.as_ref().and_then(|c| files.iter().position(|f| f.id() == c.id)) {
        files[..=at].rotate_right(1);
    }
    Ok(Listing { files, more, total })
}

/// O nome de um arquivo como a pessoa o vê.
pub fn label(path: &Path) -> Arc<str> {
    path.as_ref().into()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn file(at: i64, name: &str) -> File {
        File { at, path: Path::from(name), size: 1, etag: Some("e".into()), coarse: false }
    }

    #[test]
    fn codigo_do_arquivo_nao_muda_entre_versoes() {
        // Trocar a conta faria toda pasta entrar de novo.
        assert_eq!(file(1, "a").id(), 0xe5d2_9419_0426_5e33);
        assert_ne!(file(1, "a").id(), File { etag: Some("f".into()), ..file(1, "a") }.id());
        // O Azure mostra a mesma versão com aspas e sem aspas.
        assert_eq!(file(1, "a").id(), File { etag: Some("\"e\"".into()), ..file(1, "a") }.id());
    }

    #[test]
    fn arquivo_atrasado_ainda_entra() {
        let mut folder = Folder::default();
        folder.finish(&file(10 * WINDOW, "novo"));
        assert!(folder.unread(&file(10 * WINDOW - WINDOW / 2, "atrasado")));
        assert!(!folder.unread(&file(10 * WINDOW, "novo")));
        assert!(folder.unread(&File { etag: Some("outro".into()), ..file(10 * WINDOW, "novo") }));
    }

    #[test]
    fn versao_com_data_so_em_segundos_nao_volta_depois_da_janela() {
        let mut folder = Folder::default();
        folder.finish(&File { coarse: true, ..file(5000, "mudou") });
        assert!(!folder.unread(&file(5123, "mudou")));
        assert!(folder.unread(&file(5123, "outro")));
        // A lista esquece o arquivo, e a data até onde tudo passou precisa cobrir a data que a lista mostra.
        folder.finish(&file(6000 + 2 * WINDOW, "novo"));
        folder.finish(&file(7000 + 2 * WINDOW, "mais novo"));
        assert!(!folder.done.iter().any(|d| d.0 < 6000), "ainda na lista");
        assert!(!folder.unread(&file(5123, "mudou")));
    }

    #[test]
    fn mil_arquivos_no_mesmo_instante_nao_se_perdem() {
        let mut folder = Folder::default();
        let files: Vec<File> = (0..REMEMBERED + 500).map(|i| file(7, &format!("f{i:05}"))).collect();
        for f in &files {
            assert!(folder.unread(f), "{f:?}");
            folder.finish(f);
        }
        assert!(files.iter().all(|f| !folder.unread(f)));
    }

    proptest! {
        // Cada caso passa de cinco mil arquivos.
        #![proptest_config(ProptestConfig::with_cases(24))]
        /// Em ordem de data, nada entra duas vezes, nada fica de fora e a lista tem um limite.
        #[test]
        fn posicao_nao_cresce_nem_perde(steps in prop::collection::vec(0_i64..60_000, 1..12_000)) {
            let mut folder = Folder::default();
            let mut at = 0;
            let files: Vec<File> = steps.iter().enumerate().map(|(i, step)| {
                at += step;
                file(at, &i.to_string())
            }).collect();
            for f in &files {
                prop_assert!(folder.unread(f));
                folder.finish(f);
                prop_assert!(!folder.unread(f));
            }
            prop_assert!(files.iter().all(|f| !folder.unread(f)));
            prop_assert!(folder.done.len() <= REMEMBERED + 1);
        }
    }
}
