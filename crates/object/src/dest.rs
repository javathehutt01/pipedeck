//! A gravação. Cada entrega vira um arquivo por tabela, e o arquivo de controle diz quais entregas valem.
//!
//! 1. O controle recebe os nomes dos arquivos que vão chegar.
//! 2. Os arquivos chegam. Cada um aparece inteiro ou não aparece.
//! 3. O controle recebe a posição e esvazia a lista.
//!
//! Se o processo cai no meio, o próximo dono acha a lista e apaga os arquivos dela.

use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
    time::Duration,
};

use async_trait::async_trait;
use chrono::Utc;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStoreExt, PutPayload, WriteMultipart, path::Path};
use pipedeck_core::{
    Commit, Error, ErrorKind, Result,
    driver::{Delivery, Destination, DestinationPlan, Receipt, RejectSink, RowReject, Tuning},
};

use crate::{
    conn::Store,
    control::{Abandoned, Control, ControlFile},
    encode::{Encoded, encode},
    format::{Format, Packing},
    problem::{explain, late},
};

/// Acima disto, o arquivo vai em partes.
const PART: usize = 8 << 20;
/// O prazo para um arquivo inteiro chegar.
const UPLOAD: Duration = Duration::from_secs(600);
/// Por quanto tempo um envio perdido do worker velho ainda pode aparecer.
const HAUNTED: i64 = 60 * 60 * 1000;
const PARALLEL: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Partition {
    None,
    Day,
    Hour,
}

pub struct FileDestination {
    store: Store,
    plan: DestinationPlan,
    format: Format,
    packing: Packing,
    partition: Partition,
    /// Vazio antes do primeiro `recover`, durante uma gravação e depois de uma falha.
    control: Option<ControlFile>,
    /// A vez deste dono, em [`Control::tries`].
    tries: u64,
    seq: u64,
}

impl FileDestination {
    pub fn new(store: Store, plan: DestinationPlan) -> Result<Self> {
        let wrong = |label: &str| Error::invalid(format!("O campo {label} tem um valor que não existe."));
        let format = match plan.options.get_or("format", "parquet") {
            "parquet" => Format::Parquet,
            "jsonl" => Format::Jsonl,
            "csv" => Format::Csv,
            _ => return Err(wrong("Formato")),
        };
        let packing = match plan.options.get_or("compression", "zstd") {
            "zstd" => Packing::Zstd,
            "gzip" => Packing::Gzip,
            "none" => Packing::None,
            _ => return Err(wrong("Compressão")),
        };
        let partition = match plan.options.get_or("partition", "none") {
            "none" => Partition::None,
            "day" => Partition::Day,
            "hour" => Partition::Hour,
            _ => return Err(wrong("Pastas por data")),
        };
        let mut folders = HashSet::new();
        for stream in &plan.streams {
            // A leitura pula estes nomes, e o arquivo de controle mora em um deles.
            if stream.target.split('/').any(|p| p.starts_with(['_', '.'])) || store.at(&stream.target)?.is_none() {
                return Err(Error::invalid(format!("O nome {} não serve para uma pasta.", stream.target))
                    .with_fix("Use um nome que não começa com _ nem com ponto."));
            }
            // Com o mesmo caminho, um arquivo cairia em cima do outro na mesma entrega.
            if !folders.insert(store.at(&stream.target)?) {
                return Err(Error::invalid(format!("Dois objetos gravam na pasta {}.", stream.target))
                    .with_fix("Use uma pasta para cada objeto."));
            }
        }
        Ok(Self { store, plan, format, packing, partition, control: None, tries: 0, seq: 0 })
    }

    /// `loja/pedidos/date=2026-03-01/000001-000000000042-000003-0007-00.parquet`: carga, entrega, dono, vez dele e
    /// parte. A ordem dos nomes é a ordem das entregas.
    fn path(&self, target: &str, commit: &Commit, part: usize, suffix: &str) -> Result<Path> {
        let folder = match self.partition {
            Partition::None => String::new(),
            Partition::Day => commit.at.format("date=%Y-%m-%d/").to_string(),
            Partition::Hour => commit.at.format("date=%Y-%m-%d/hour=%H/").to_string(),
        };
        let Commit { load, seq, .. } = commit;
        let (epoch, tries) = (self.plan.epoch, self.tries);
        let name = format!("{target}/{folder}{load:06}-{seq:012}-{epoch:06}-{tries:04}-{part:02}{suffix}");
        self.store.at(&name)?.ok_or_else(|| Error::internal("um arquivo ficou sem nome"))
    }

    async fn upload(&self, path: &Path, bytes: Vec<u8>) -> Result<()> {
        let what = format!("gravar {path}");
        let send = async {
            if bytes.len() <= PART {
                self.store.inner.put(path, PutPayload::from(bytes)).await?;
                return Ok(());
            }
            let mut parts = WriteMultipart::new_with_chunk_size(self.store.inner.put_multipart(path).await?, PART);
            for chunk in bytes.chunks(PART) {
                // Uma falha aparece aqui ou no fim, e o serviço descarta as partes que chegaram.
                if let Err(e) = parts.wait_for_capacity(PARALLEL).await {
                    _ = parts.abort().await;
                    return Err(e);
                }
                parts.write(chunk);
            }
            parts.finish().await.map(|_| ())
        };
        match tokio::time::timeout(UPLOAD, send).await {
            Ok(done) => done.map_err(|e| explain(&e, &what)),
            Err(_) => Err(late(&what)),
        }
    }

    async fn delete(&self, paths: Vec<String>) -> Result<()> {
        stream::iter(paths)
            .map(async |path: String| {
                let path = Path::parse(path).map_err(|_| Error::internal("um arquivo ficou sem nome"))?;
                match self.store.ask(&format!("apagar {path}"), self.store.inner.delete(&path)).await {
                    Err(e) if e.kind == ErrorKind::NotFound => Ok(()),
                    done => done,
                }
            })
            .buffer_unordered(PARALLEL)
            .try_collect()
            .await
    }

    fn fenced(&self, control: &ControlFile) -> Error {
        if control.now.epoch > self.plan.epoch {
            return Error::fenced("Outro worker assumiu este pipeline. Nada mais foi gravado por este.");
        }
        Error::unavailable("O arquivo de controle mudou por fora do Pipedeck.")
            .with_fix("Confira se outro pipeline ou uma regra do bucket mexe na pasta _pipedeck.")
    }

    /// Troca o controle, ou descobre quem o trocou.
    async fn swap(&self, control: &mut ControlFile, new: Control) -> Result<()> {
        if control.swap(new).await? { Ok(()) } else { Err(self.fenced(control)) }
    }
}

#[async_trait]
impl Destination for FileDestination {
    fn tuning(&self) -> Tuning {
        // Arquivo pequeno é o que mais atrasa quem lê depois. Um minuto é o limite para os dados aparecerem.
        Tuning { rows: 1_000_000, bytes: 64 << 20, wait: Duration::from_secs(60) }
    }

    async fn recover(&mut self) -> Result<Option<Commit>> {
        self.control = None;
        let mut control = ControlFile::open(&self.store, &self.plan.pipeline).await?;
        for _ in 0..10 {
            if control.now.epoch > self.plan.epoch {
                return Err(self.fenced(&control));
            }
            // A regra da tabela que some vale aqui para o arquivo de controle: é ele que diz o que já foi gravado, e sem
            // ele esta carga seguiria como se começasse agora. Os arquivos de dados ficam de fora. Mover ou apagar os
            // antigos é uso normal de um bucket, e daqui não há como saber se foi isso ou um engano.
            if control.is_missing() && (!self.plan.written.is_empty() || self.seq > 0) {
                return Err(Error::position_lost(format!(
                    "O arquivo de controle {} sumiu do destino, e só ele diz o que já foi gravado.",
                    control.path
                ))
                .with_fix("Volte o arquivo para o lugar, ou refaça a carga para copiar tudo de novo."));
            }
            let now = Utc::now().timestamp_millis();
            let old = control.now.clone();
            // Um arquivo só sai da lista depois de apagado. O dono anterior pode ter caído antes de apagar, há muito
            // tempo. Ninguém confirma um abandonado, e por isso ele pode sumir antes da troca de dono.
            let (gone, mut abandoned): (Vec<_>, Vec<_>) =
                old.abandoned.into_iter().partition(|a| a.at <= now - HAUNTED);
            self.delete(gone.into_iter().map(|a| a.path).collect()).await?;
            abandoned.extend(old.pending.into_iter().map(|path| Abandoned { path, at: now }));
            let tries = old.tries + 1;
            let new = Control { epoch: self.plan.epoch, tries, commit: old.commit, pending: Vec::new(), abandoned };
            // Primeiro o dono muda, e só depois os arquivos somem: antes disso, o worker velho ainda poderia confirmar.
            if control.swap(new).await? {
                self.delete(control.now.abandoned.iter().map(|a| a.path.clone()).collect()).await?;
                let commit = control.now.commit.clone();
                self.seq = commit.as_ref().map_or(0, |c| c.seq);
                self.tries = tries;
                self.control = Some(control);
                return Ok(commit);
            }
        }
        Err(self.fenced(&control))
    }

    async fn write(&mut self, delivery: Delivery, rejects: &dyn RejectSink) -> Result<Receipt> {
        let Delivery { commit, tables } = delivery;
        if commit.seq <= self.seq {
            return Ok(Receipt::default());
        }
        let mut control = self
            .control
            .take()
            .ok_or_else(|| Error::unavailable("A gravação falhou antes, e precisa recomeçar da última entrega."))?;
        let (at, format, packing) = (commit.at, self.format, self.packing);
        let targets: Vec<Arc<str>> = tables.iter().map(|t| Arc::clone(&t.target)).collect();
        let encoded = pipedeck_core::blocking("a montagem dos arquivos", move || {
            tables.iter().map(|t| encode(t, at, format, packing)).collect::<Result<Vec<_>>>()
        });
        let encoded = encoded.await?;
        // Quem lê uma pasta segue a data dos arquivos: os de uma tabela vão um depois do outro.
        let (mut files, mut refused) = (BTreeMap::<usize, Vec<(Path, Vec<u8>)>>::new(), Vec::new());
        for (table, (parts, rows)) in encoded.into_iter().enumerate() {
            for (part, Encoded { bytes, suffix }) in parts.into_iter().enumerate() {
                files.entry(table).or_default().push((self.path(&targets[table], &commit, part, suffix)?, bytes));
            }
            refused.extend(rows.into_iter().map(|(batch, row, reason)| RowReject { table, batch, row, reason }));
        }
        let bytes = files.values().flatten().map(|f| f.1.len() as u64).sum();
        let seq = commit.seq;
        if !files.is_empty() {
            let pending = files.values().flatten().map(|f| f.0.to_string()).collect();
            let new = Control { pending, ..control.now.clone() };
            self.swap(&mut control, new).await?;
            stream::iter(files)
                .map(async |(_, files): (usize, Vec<(Path, Vec<u8>)>)| {
                    for (path, bytes) in files {
                        self.upload(&path, bytes).await?;
                    }
                    Ok::<_, Error>(())
                })
                .buffer_unordered(PARALLEL)
                .try_collect::<()>()
                .await?;
        }
        let commit = if refused.is_empty() { commit } else { rejects.reject(refused).await? };
        let sent = control.now.pending.clone();
        let horizon = Utc::now().timestamp_millis() - HAUNTED;
        if !control.now.abandoned.is_empty() {
            self.delete(control.now.abandoned.iter().map(|a| a.path.clone()).collect()).await?;
        }
        let abandoned = control.now.abandoned.iter().filter(|a| a.at > horizon).cloned().collect();
        let new = Control { commit: Some(commit), pending: Vec::new(), abandoned, ..control.now.clone() };
        if let Err(e) = self.swap(&mut control, new).await {
            if e.kind == ErrorKind::Fenced {
                // O dono novo já tem estes nomes na lista dele. Apagar aqui também encurta o tempo em que eles aparecem.
                _ = self.delete(sent).await;
            }
            return Err(e);
        }
        self.seq = seq;
        self.control = Some(control);
        Ok(Receipt { bytes })
    }

    /// Uma gravação que parou no meio deixa arquivos à vista de quem lê a pasta, e o pipeline pode ficar parado por
    /// semanas. Assumir de novo os apaga. Se não der tempo, a próxima execução faz o mesmo.
    async fn close(&mut self) -> Result<()> {
        if self.tries > 0 && self.control.is_none() {
            self.recover().await?;
        }
        Ok(())
    }
}
