//! A tabela de controle: quem é o dono do pipeline e qual foi a última entrega.
//!
//! Cada pipeline tem a sua. O BigQuery só deixa uma transação por vez alterar uma tabela, e uma tabela comum faria um
//! pipeline derrubar a entrega de outro.

use pipedeck_core::{Commit, Error, Position, Result, driver::PipelineKey};

use crate::{
    conn::{Client, Page, Param, unique_job},
    names::TableRef,
    problem::Failure,
    sql,
};

pub struct Control {
    pub table: TableRef,
    pub pipeline: String,
    pub epoch: i64,
}

/// O que a linha de controle diz.
struct Owner {
    pipeline: String,
    epoch: i64,
    commit: Option<Commit>,
}

pub fn fenced() -> Error {
    Error::fenced("Outro worker assumiu este pipeline. Nada mais foi gravado por este.")
}

impl Control {
    pub fn new(client: &Client, pipeline: &PipelineKey, epoch: i64) -> Result<Self> {
        let table = client.table(&format!("_pipedeck_commits_{}", pipeline.slug.replace('-', "_")))?;
        Ok(Self { table, pipeline: pipeline.id.clone(), epoch })
    }

    /// Assume o pipeline e devolve a última entrega.
    pub async fn take_over(&self, client: &Client) -> Result<Option<Commit>> {
        const WHAT: &str = "assumir o destino";
        let params = [Param::Text("pipeline", &self.pipeline), Param::Int("epoch", self.epoch)];
        let done = client.run(&unique_job(), &sql::take_over(&self.table), &params, 10, WHAT).await;
        let (_, page) = done.map_err(|e| e.explain(WHAT))?;
        let owner = self.owner(&page)?;
        self.owned(&owner)?;
        // Sem esta tabela, a próxima execução copiaria tudo de novo por cima do que já entrou.
        if client.demand(&self.table).await?.expiration_time.is_some() {
            client.keep(&self.table).await?;
        }
        Ok(owner.commit)
    }

    fn owned(&self, owner: &Owner) -> Result<()> {
        if owner.pipeline == self.pipeline && owner.epoch == self.epoch { Ok(()) } else { Err(fenced()) }
    }

    fn owner(&self, page: &Page) -> Result<Owner> {
        let [row] = page.rows.as_slice() else {
            return Err(Error::invalid(format!("A tabela de controle {} não tem uma linha só.", self.table))
                .with_fix("Se alguém mexeu nela, apague a tabela e refaça a carga."));
        };
        let broken = || Error::internal(format!("a última entrega gravada em {} não pôde ser lida", self.table));
        let text = |i: usize| row.get(i).and_then(|v| v.as_str());
        let number = |i: usize| text(i).map(|t| t.parse::<i64>().map_err(|_| broken())).transpose();
        let commit = match (number(3)?, text(4), text(5)) {
            (Some(seq), Some(position), Some(totals)) => Some(Commit {
                epoch: number(2)?.unwrap_or(0),
                seq: u64::try_from(seq).map_err(|_| broken())?,
                position: Position(serde_json::from_str(position).map_err(|_| broken())?),
                totals: serde_json::from_str(totals).map_err(|_| broken())?,
                load: number(6)?.unwrap_or(0),
                at: text(7).and_then(|t| t.parse().ok()).ok_or_else(broken)?,
            }),
            _ => None,
        };
        Ok(Owner { pipeline: text(0).unwrap_or("").into(), epoch: number(1)?.unwrap_or(0), commit })
    }

    /// Depois que uma transação disse que a linha não é nossa: a entrega já entrou antes, ou outro worker assumiu.
    ///
    /// Uma tentativa anterior com a mesma posse pode terminar atrasada e gravar uma entrega com o mesmo número e outras
    /// linhas. Tomar aquela por esta perderia as linhas desta, então só vale a entrega igual em tudo.
    async fn settled(&self, client: &Client, ours: &Commit) -> Result<()> {
        const WHAT: &str = "conferir o dono do destino";
        let sql = sql::read_control(&self.table);
        let done = client.run(&unique_job(), &sql, &[], 10, WHAT).await;
        let owner = self.owner(&done.map_err(|e| e.explain(WHAT))?.1)?;
        self.owned(&owner)?;
        match owner.commit {
            Some(commit) if commit == *ours => Ok(()),
            Some(commit) if commit.seq >= ours.seq => {
                Err(Error::unavailable("Uma tentativa anterior terminou depois e já gravou uma entrega.")
                    .with_fix("O Pipedeck continua sozinho a partir dela."))
            }
            _ => Err(Error::unavailable("O BigQuery desfez a entrega.").with_fix("O Pipedeck tenta de novo sozinho.")),
        }
    }

    /// Roda a transação de uma entrega. `name` é só desta tentativa.
    pub async fn confirm(&self, client: &Client, name: &str, sql: &str, commit: &Commit) -> Result<()> {
        const WHAT: &str = "confirmar a entrega";
        let json = |v: serde_json::Result<String>| v.map_err(|_| Error::internal("as contas não viraram JSON"));
        let (position, totals) =
            (json(serde_json::to_string(&commit.position))?, json(serde_json::to_string(&commit.totals))?);
        let seq = i64::try_from(commit.seq).map_err(|_| Error::internal("o número da entrega é grande demais"))?;
        let at = commit.at.to_rfc3339();
        let params = [
            Param::Text("pipeline", &self.pipeline),
            Param::Int("epoch", self.epoch),
            Param::Int("seq", seq),
            Param::Text("position", &position),
            Param::Text("totals", &totals),
            Param::Int("load", commit.load),
            Param::Text("at", &at),
        ];
        match client.run(name, sql, &params, 0, WHAT).await {
            Ok(_) => Ok(()),
            Err(Failure::Refused(r)) if r.raised(sql::NOT_OWNER) => self.settled(client, commit).await,
            Err(Failure::Refused(r)) if r.raised(sql::CHANGED) => {
                Err(Error::unavailable("O destino mudou durante a entrega.")
                    .with_fix("O Pipedeck tenta de novo sozinho."))
            }
            Err(e) => Err(e.explain(WHAT)),
        }
    }

    pub async fn sweep(&self, client: &Client, tables: &[TableRef], load: i64) -> Result<u64> {
        const WHAT: &str = "apagar as linhas antigas";
        let mut removed = 0;
        for tables in tables.chunks(sql::TABLES) {
            removed += self.sweep_some(client, tables, load, WHAT).await?;
        }
        Ok(removed)
    }

    async fn sweep_some(&self, client: &Client, tables: &[TableRef], load: i64, what: &str) -> Result<u64> {
        let params =
            [Param::Text("pipeline", &self.pipeline), Param::Int("epoch", self.epoch), Param::Int("load", load)];
        let done = client.run(&unique_job(), &sql::sweep(&self.table, tables), &params, 1, what).await;
        match done {
            Ok((_, page)) => numbers(&page).first().copied().ok_or_else(|| Error::internal("a limpeza não respondeu")),
            Err(Failure::Refused(r)) if r.raised(sql::NOT_OWNER) => Err(fenced()),
            Err(e) => Err(e.explain(what)),
        }
    }
}

/// Os números da primeira linha.
pub fn numbers(page: &Page) -> Vec<u64> {
    let cells = page.rows.first().into_iter().flatten();
    cells.map(|v| v.as_str().and_then(|t| t.parse().ok()).unwrap_or(0)).collect()
}
