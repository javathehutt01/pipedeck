//! O que um conector implementa.
//!
//! Um [`Driver`] é um tipo de sistema, como PostgreSQL. Ele abre uma [`Source`] ou uma [`Destination`] para um
//! pipeline. O motor liga as duas:
//!
//! ```text
//! Source ──SourceUnit──► etapas ──Delivery──► Destination
//!    ▲                                            │
//!    └────────── acked: posição gravada ◄─────────┘
//! ```
//!
//! # Regras
//!
//! 1. Um erro de rede nunca vira "não existe". Na dúvida, devolva `ErrorKind::Unavailable`.
//! 2. A origem não avança o log do outro lado antes de a posição aparecer em `acked`.
//! 3. O destino aplica a mesma entrega duas vezes e chega ao mesmo resultado.
//! 4. Erro e aviso nunca citam um segredo nem o valor de um registro.
//! 5. Todo laço observa `cancel` e termina em até 5 s.

use std::sync::Arc;

use arrow::array::RecordBatch;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use crate::{
    ChangeBatch, Commit, Config, Error, Position, Result,
    api::Leftover,
    catalog::DriverSpec,
    model::{Check, ObjectInfo, Op, Role, StreamSpec, SyncMode},
    text::thousands,
};

/// Quem é o pipeline, para dar nome ao que o conector cria do outro lado.
#[derive(Debug, Clone)]
pub struct PipelineKey {
    pub id: String,
    /// `[a-z0-9-]{1,40}`, único e imutável.
    pub slug: String,
}

impl PipelineKey {
    /// Nome para um slot, uma publicação ou uma tabela: `pipedeck_loja_incremental`.
    pub fn snake(&self) -> String {
        format!("pipedeck_{}", self.slug.replace('-', "_"))
    }
}

/// Para que o teste de conexão serve. O contínuo pede mais permissões que o lote.
#[derive(Debug, Clone, Default)]
pub struct CheckScope {
    /// Vazio: confere os dois modos e só avisa sobre o que falta para o contínuo.
    pub mode: Option<SyncMode>,
    /// Objetos que o pipeline usa. Vazio: confere só o acesso geral.
    pub objects: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct SourcePlan {
    pub pipeline: PipelineKey,
    pub streams: Vec<StreamSpec>,
    pub mode: SyncMode,
    pub options: Config,
    /// Número da carga. Uma carga nova começa com `SourceContext::from` vazio.
    pub load: i64,
    pub tuning: Tuning,
}

/// Tamanhos de um lote. O motor escolhe pelos pedidos do destino.
#[derive(Debug, Clone, Copy)]
pub struct Tuning {
    pub rows: usize,
    pub bytes: usize,
    /// O maior tempo que uma mudança espera para completar um lote.
    pub wait: std::time::Duration,
}

impl Default for Tuning {
    fn default() -> Self {
        Self { rows: 16_384, bytes: 8 << 20, wait: std::time::Duration::from_millis(200) }
    }
}

impl Tuning {
    /// Quem pede uma espera maior que esta paga caro por entrega: um arquivo novo, ou uma tabela inteira relida.
    const CHEAP: std::time::Duration = std::time::Duration::from_secs(1);

    /// A hora de entregar o que ainda não encheu um lote. `first` é a hora em que a primeira mudança chegou, e `last`, a
    /// hora em que a entrega anterior terminou.
    ///
    /// Depois de uma pausa, a mudança sai na hora. As que vêm logo atrás esperam o intervalo e saem juntas. O número de
    /// entregas por segundo tem o mesmo teto dos dois jeitos.
    pub fn due(&self, first: Instant, last: Instant) -> Instant {
        if self.wait > Self::CHEAP { first + self.wait } else { first.max(last + self.wait) }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    /// Copia o que já existe.
    Copy,
    /// Segue as mudanças.
    Follow,
}

/// Um passo da leitura. O motor confirma um passo inteiro ou nada dele.
#[derive(Debug, Clone)]
pub struct SourceUnit {
    /// Pode ser vazio: uma posição que andou sem linhas, ou um objeto cuja cópia terminou.
    pub batches: Vec<ChangeBatch>,
    /// Linhas que a origem não conseguiu ler. Contam como lidas e recusadas.
    pub rejects: Vec<SourceReject>,
    /// A posição depois deste passo. Cumulativa: ela substitui a anterior.
    pub position: Position,
    /// O tamanho do que saiu da origem.
    pub bytes: u64,
    pub reading: Reading,
    /// Objetos cuja cópia terminou neste passo.
    pub copied: Vec<Arc<str>>,
    pub lag: SourceLag,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct SourceLag {
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
    /// Hora da mudança mais nova deste passo na origem.
    pub at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct SourceReject {
    pub stream: Arc<str>,
    pub op: Op,
    pub record: serde_json::Value,
    pub reason: String,
    pub origin: String,
}

/// O que o motor dá a uma origem.
pub struct SourceContext {
    /// De onde continuar. Vazio: começa uma carga.
    pub from: Option<Position>,
    /// Canal com limite. Quando o destino é mais lento, `send` espera. Enquanto espera, a origem ainda precisa
    /// responder ao sinal de vida do outro lado: use `select!` com `out.reserve()`.
    pub out: mpsc::Sender<SourceUnit>,
    /// A última posição que o destino e o Pipedeck gravaram. Só ela pode liberar o log da origem.
    pub acked: watch::Receiver<Option<Position>>,
    pub cancel: CancellationToken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceEnd {
    /// O lote terminou e leu tudo.
    Finished,
    /// Alguém pediu para parar.
    Cancelled,
}

/// Algo que mudou na origem e que o pipeline não consegue refletir, como uma partição que saiu da tabela. A leitura
/// segue, o destino fica diferente, e uma pessoa precisa saber.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Notice {
    /// Qual acontecimento é este. O mesmo acontecimento tem sempre o mesmo código, também depois de uma queda, e aparece
    /// uma vez só. Outro igual, mais tarde, precisa de outro código: use o ponto do log ou a transação dele.
    pub id: String,
    /// O que houve, em português e sem o valor de um registro.
    pub message: String,
    /// O que a pessoa faz.
    pub fix: String,
}

/// Leva um aviso da origem até a Atividade do pipeline.
#[async_trait]
pub trait NoticeSink: Send + Sync {
    /// Volta quando o aviso está gravado, ou com erro em até 5 s. Só depois de `Ok` envie um passo cuja posição já passou
    /// pelo acontecimento. Assim, uma queda no meio repete a descoberta, e o aviso não some.
    async fn notice(&self, notice: Notice) -> Result<()>;
}

#[async_trait]
pub trait Source: Send {
    /// O motor chama antes de [`Source::run`]. Uma origem que tem o que avisar guarda `sink`. As outras não fazem nada.
    fn notices(&mut self, _sink: Arc<dyn NoticeSink>) {}

    /// Lê até o fim do lote, até alguém cancelar ou até falhar. `Err` com `PositionLost` pede uma carga nova.
    async fn run(self: Box<Self>, context: SourceContext) -> Result<SourceEnd>;
}

#[derive(Debug, Clone)]
pub struct DestinationPlan {
    pub pipeline: PipelineKey,
    pub epoch: i64,
    pub streams: Vec<StreamSpec>,
    pub options: Config,
    /// Grave o número da carga em `LOAD_COLUMN` em cada linha, para a limpeza saber o que ficou velho.
    pub track_load: bool,
    /// Os destinos que já receberam linhas nesta carga, como em `StreamSpec::target`. Uma carga nova começa sem nenhum.
    /// Ver a regra da tabela que some, em [`Destination`].
    pub written: Vec<String>,
}

/// O erro de uma tabela, de um tópico ou de uma coleção que sumiu do destino no meio de uma carga. Tentar de novo não o
/// resolve: só outra carga traz de volta as linhas que estavam lá.
pub fn vanished(target: &str) -> Error {
    Error::position_lost(format!("O destino não tem mais {target}, que já tinha dados desta carga."))
        .with_fix("Refaça a carga para copiar tudo de novo.")
}

/// As mudanças de uma tabela dentro de uma entrega, em ordem.
#[derive(Debug, Clone)]
pub struct TableChanges {
    pub target: Arc<str>,
    /// Vazio: só acrescenta. Uma exclusão sem chave é recusada pelo motor antes de chegar aqui.
    pub keys: Vec<String>,
    /// Todos têm as mesmas chaves. O esquema pode ganhar colunas de um para o outro.
    pub batches: Vec<ChangeBatch>,
}

/// O que o destino grava de uma vez, com a posição a que isso corresponde.
#[derive(Debug, Clone)]
pub struct Delivery {
    pub commit: Commit,
    pub tables: Vec<TableChanges>,
}

/// Uma linha que o destino recusou.
#[derive(Debug, Clone)]
pub struct RowReject {
    pub table: usize,
    pub batch: usize,
    pub row: usize,
    /// Em português, sem o valor da linha.
    pub reason: String,
}

/// Recebe as linhas que o destino recusou. O motor guarda antes de o destino confirmar a transação.
#[async_trait]
pub trait RejectSink: Send + Sync {
    /// Devolve o `Commit` com as contas corrigidas. O destino transacional grava este, e não o da entrega.
    async fn reject(&self, rows: Vec<RowReject>) -> Result<Commit>;
}

#[derive(Debug, Clone, Default)]
pub struct Receipt {
    /// Bytes que o destino recebeu.
    pub bytes: u64,
}

/// O resultado da limpeza depois de uma carga.
#[derive(Debug, Clone, Default)]
pub struct Sweep {
    pub removed: u64,
    /// Por que a limpeza não rodou. Vazio: rodou.
    pub held: Option<String>,
}

impl Sweep {
    /// Tabelas até este tamanho podem mudar inteiras de uma carga para a outra.
    const FLOOR: u64 = 100;

    /// Mais da metade de uma tabela com mais de 100 linhas é, quase sempre, uma origem esvaziada por engano. `old` conta
    /// as linhas que a limpeza apagaria, e `append` diz que a tabela não tem chave.
    pub fn too_many(total: u64, old: u64, append: bool) -> bool {
        let fresh = total.saturating_sub(old);
        // Sem chave, a carga nova entra ao lado da antiga: as linhas antigas são outra cópia, e não linhas a menos.
        let fresh = if append { fresh.saturating_mul(2) } else { fresh };
        total > Self::FLOOR && old > fresh
    }

    /// O texto de `held` quando [`Sweep::too_many`] segura a limpeza. `rows` é como o destino chama as linhas.
    pub fn loss(old: u64, total: u64, rows: &str, table: impl std::fmt::Display) -> String {
        let (old, total) = (thousands(old), thousands(total));
        format!("A limpeza apagaria {old} de {total} {rows} de {table}. Nada foi apagado.")
    }
}

/// Um lugar que recebe as entregas de um pipeline.
///
/// # A tabela que some
///
/// Uma tabela de [`DestinationPlan::written`], ou em que esta execução já gravou, **não pode ser criada de novo**. Alguém
/// a apagou, e criar outra deixaria no destino só as mudanças seguintes, sem ninguém saber. Devolva [`vanished`]. A regra
/// vale para o que guarda as linhas: uma tabela, uma coleção, um tópico.
#[async_trait]
pub trait Destination: Send {
    /// Os tamanhos que rendem mais neste destino. O motor junta passos até um destes limites.
    fn tuning(&self) -> Tuning {
        Tuning::default()
    }

    /// Assume o destino para este `epoch` e devolve a última entrega que ele mesmo gravou, quando grava. O motor usa
    /// a mais nova entre esta e a do Pipedeck. Depois desta chamada, um worker antigo não consegue mais gravar.
    async fn recover(&mut self) -> Result<Option<Commit>>;

    /// Este destino grava o [`Commit`] de cada entrega. Então, quando falta uma entrega que o Pipedeck conhece, o lugar
    /// não é mais o mesmo ou voltou no tempo, e o motor para.
    fn keeps_commits(&self) -> bool {
        true
    }

    /// Cria ou amplia as tabelas e grava a entrega. Só volta com `Ok` depois de tudo estar durável.
    ///
    /// Um dado que o destino recusa não derruba a entrega: separe a linha, mande para `rejects` e grave o resto.
    async fn write(&mut self, delivery: Delivery, rejects: &dyn RejectSink) -> Result<Receipt>;

    /// Informa se `target`, como em `StreamSpec::target`, já tem alguma linha. O motor pergunta antes de gravar nele pela
    /// primeira vez: essas linhas não são deste pipeline, e a marca delas não diz nada sobre as cargas dele. Quem tem
    /// [`Destination::sweep`] precisa responder.
    async fn occupied(&mut self, _target: &str) -> Result<bool> {
        Ok(false)
    }

    /// Apaga as linhas que a carga `load` não trouxe. Se uma tabela com mais de 100 linhas perderia mais da metade,
    /// devolva `held` e não apague nada, a menos que `confirmed`.
    async fn sweep(&mut self, _load: i64, _confirmed: bool) -> Result<Sweep> {
        Ok(Sweep { removed: 0, held: Some("Este destino não apaga linhas antigas.".into()) })
    }

    async fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Um tipo de sistema.
#[async_trait]
pub trait Driver: Send + Sync + 'static {
    fn spec(&self) -> DriverSpec;

    /// Confere os campos sem ir à rede. Devolve pares de campo e problema.
    fn validate(&self, role: Role, config: &Config) -> Vec<(String, String)> {
        validate_fields(&self.spec(), role, config)
    }

    /// Os campos que formam o endereço. Quando um deles muda, a pessoa digita os segredos de novo.
    fn address_fields(&self) -> &'static [&'static str];

    /// Os campos que dizem em que lugar os objetos moram. Dois conectores com os mesmos valores leem e gravam nos mesmos
    /// objetos. Difere do endereço: o banco entra, e o TLS não.
    fn place_fields(&self) -> &'static [&'static str] {
        self.address_fields()
    }

    /// Uma carga nova do contínuo copia de novo tudo o que a origem tem. Falso quando a pessoa escolheu só o que é novo:
    /// sem a cópia, uma linha que não veio não quer dizer uma linha que saiu, e a limpeza do destino não pode rodar.
    ///
    /// O padrão olha as duas opções que os conectores usam para isso. Um conector com outra opção responde por ela.
    fn copies(&self, source_options: &Config) -> bool {
        source_options.get("initial_copy") != Some("skip") && source_options.get("start") != Some("latest")
    }

    /// O que fazer quando esta origem apaga dados só pela idade, como um tópico com retenção. O que venceu não volta em
    /// uma cópia, e a limpeza do destino o tomaria por uma linha excluída. Vazio: aqui uma linha só some se alguém a apaga.
    fn expiry(&self) -> Option<&'static str> {
        None
    }

    /// O nome completo de um objeto neste conector. Dois nomes com o mesmo resultado são o mesmo objeto, como `orders` e
    /// `public.orders` no Postgres. Não vai à rede. Um nome que o conector não consegue ler volta como veio.
    fn object_id(&self, _config: &Config, name: &str) -> String {
        name.trim().to_owned()
    }

    /// Quem lê `outer` também lê o que está em `inner`, como uma pasta e outra dentro dela. Os dois nomes vêm de
    /// [`Driver::object_id`]. O padrão serve para tabelas: só o mesmo objeto.
    fn contains(&self, outer: &str, inner: &str) -> bool {
        outer == inner
    }

    /// Vai até o outro lado e confere cada requisito, na ordem em que a pessoa resolveria. Nunca devolve erro: uma
    /// falha é um item da lista, com o conserto.
    async fn check(&self, role: Role, config: &Config, scope: &CheckScope) -> Vec<Check>;

    /// Lista o que existe, até 5.000 objetos.
    async fn discover(&self, config: &Config) -> Result<Vec<ObjectInfo>>;

    /// Até `limit` linhas reais, para a prévia.
    async fn sample(&self, config: &Config, options: &Config, stream: &str, limit: usize) -> Result<ChangeBatch>;

    async fn source(&self, config: &Config, plan: SourcePlan) -> Result<Box<dyn Source>>;

    async fn destination(&self, config: &Config, plan: DestinationPlan) -> Result<Box<dyn Destination>>;

    /// Envia as chaves de um objeto em lotes, com as colunas na ordem de `keys`. A ordem das linhas não importa.
    ///
    /// `options` são as da entrada do pipeline, para ler a origem do mesmo jeito que ele leu. Em um destino elas vêm vazias:
    /// ali o conector lê o que ele mesmo grava.
    async fn scan_keys(
        &self,
        config: &Config,
        options: &Config,
        object: &str,
        keys: &[String],
        out: mpsc::Sender<RecordBatch>,
    ) -> Result<()>;

    /// Apaga o que o conector criou na origem para este pipeline, como o slot do Postgres. Pode ser chamado de novo.
    async fn teardown(&self, _config: &Config, _pipeline: &PipelineKey) -> Result<()> {
        Ok(())
    }

    /// O que [`Driver::teardown`] apagaria, com o comando para a pessoa apagar à mão. Não vai à rede: serve para apagar
    /// um pipeline cuja origem não volta. `config` vem sem os segredos.
    fn leftovers(&self, _config: &Config, _pipeline: &PipelineKey) -> Vec<Leftover> {
        Vec::new()
    }
}

/// A validação que vale para todo conector: obrigatórios, listas, números e campos desconhecidos.
pub fn validate_fields(spec: &DriverSpec, role: Role, config: &Config) -> Vec<(String, String)> {
    let mut problems = Vec::new();
    let applies = |f: &crate::catalog::Field| {
        f.role.is_none_or(|r| r == role)
            && f.when.as_ref().is_none_or(|w| {
                let default = spec.fields.iter().find(|o| o.name == w.field).map_or("", |o| o.default.as_str());
                w.values.iter().any(|v| v == config.get_or(&w.field, default))
            })
    };
    for field in &spec.fields {
        let value = if field.secret { config.secret(&field.name).map(|s| s.expose()) } else { config.get(&field.name) };
        let Some(value) = value else {
            if field.required && field.default.is_empty() && applies(field) {
                problems.push((field.name.clone(), format!("Preencha {}.", field.label)));
            }
            continue;
        };
        use crate::catalog::FieldKind;
        match field.kind {
            FieldKind::Select if !field.choices.iter().any(|c| c.value == value) => {
                problems.push((field.name.clone(), format!("{} não aceita este valor.", field.label)));
            }
            FieldKind::Number if value.parse::<u32>().is_err() => {
                problems.push((field.name.clone(), format!("{} precisa ser um número.", field.label)));
            }
            FieldKind::Multiline => {}
            _ if value.contains(['\r', '\n', '\0']) => {
                problems.push((field.name.clone(), format!("{} não pode ter quebra de linha.", field.label)));
            }
            _ => {}
        }
    }
    for name in config.values.keys().chain(config.secrets.keys()) {
        if !spec.fields.iter().any(|f| f.name == *name) {
            problems.push((name.clone(), format!("Este conector não tem o campo {name}.")));
        }
    }
    problems
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limpeza_para_quando_apagaria_mais_da_metade() {
        assert!(!Sweep::too_many(100, 100, false), "tabela pequena");
        assert!(!Sweep::too_many(200, 100, false), "a metade exata");
        assert!(Sweep::too_many(200, 101, false));
        assert!(!Sweep::too_many(200, 101, true), "sem chave, a cópia antiga conta em dobro");
        assert!(Sweep::too_many(200, 200, true), "a carga nova veio vazia");
        assert_eq!(
            Sweep::loss(2_707_751, 4_812_081, "linhas", "pedidos"),
            "A limpeza apagaria 2.707.751 de 4.812.081 linhas de pedidos. Nada foi apagado."
        );
    }

    #[test]
    fn a_mudanca_depois_de_uma_pausa_nao_espera_um_lote() {
        let ms = std::time::Duration::from_millis;
        let quick = Tuning::default();
        let last = Instant::now();
        assert_eq!(quick.due(last + ms(900), last), last + ms(900), "depois de uma pausa, sai na hora");
        assert_eq!(quick.due(last + ms(10), last), last + ms(200), "logo atrás de outra, espera o intervalo");
        let costly = Tuning { wait: ms(60_000), ..quick };
        assert_eq!(costly.due(last + ms(90_000), last), last + ms(150_000), "um arquivo por mudança sairia caro");
    }
}
