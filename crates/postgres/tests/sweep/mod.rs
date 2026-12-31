//! Refazer a carga de um contínuo, com o motor de verdade dos dois lados.

use std::{sync::Arc, time::Duration};

use pipedeck_core::{
    ErrorKind, Result, Secret,
    driver::Driver,
    model::{Limits, Phase, PipelineSpec, SyncSpec},
};
use pipedeck_engine::{Cleaned, RunEnd, RunReport, RunRequest, testkit::MemoryState};
use pipedeck_postgres::Postgres;
use tokio::{sync::watch, task::JoinHandle, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    CONTINUOUS,
    lab::{Lab, one, stream},
};

const PATIENCE: Duration = Duration::from_secs(60);

struct Live {
    work: JoinHandle<Result<RunEnd>>,
    cancel: CancellationToken,
    report: watch::Receiver<RunReport>,
}

impl Live {
    /// A cópia terminou, e a limpeza dela foi decidida.
    async fn copied(&mut self) -> RunReport {
        let report = self.report.clone();
        let mut seen = report;
        let running = seen.wait_for(|r| r.phase == Phase::Running);
        tokio::select! {
            seen = running => seen.expect("o motor parou").clone(),
            end = &mut self.work => panic!("a execução terminou: {end:?}"),
            () = tokio::time::sleep(PATIENCE) => panic!("a cópia não terminou"),
        }
    }

    async fn stop(self) {
        self.cancel.cancel();
        self.work.await.expect("tarefa").expect("sem erro");
    }
}

fn engine(lab: &Lab, state: &MemoryState, epoch: i64, load: i64, fresh: bool) -> Live {
    let spec = PipelineSpec {
        name: "Limpeza".into(),
        description: String::new(),
        source_id: String::new(),
        destination_id: String::new(),
        streams: lab.streams.clone(),
        steps: Vec::new(),
        sync: SyncSpec { mode: CONTINUOUS, mirror_deletes: true, ..SyncSpec::default() },
        source_options: Default::default(),
        destination_options: Default::default(),
        limits: Limits::default(),
        verify_every_hours: 0,
    };
    let request = RunRequest {
        pipeline: lab.key.clone(),
        spec,
        epoch,
        load,
        fresh,
        confirm_sweep: false,
        mixed: false,
        source: Arc::new(Postgres),
        source_config: lab.from.clone(),
        destination: Arc::new(Postgres),
        destination_config: lab.to.clone(),
        state: Arc::new(state.clone()),
        mask_key: Secret::new("teste"),
        limits: watch::channel(Limits::default()).1,
    };
    let (out, report) = watch::channel(RunReport::default());
    let cancel = CancellationToken::new();
    Live { work: tokio::spawn(pipedeck_engine::run(request, out, cancel.clone())), cancel, report }
}

#[tokio::test(flavor = "multi_thread")]
async fn refazer_a_carga_apaga_o_que_saiu_com_o_slot_perdido() {
    let sql =
        "CREATE TABLE t (id int PRIMARY KEY, v text); INSERT INTO t SELECT g, 'a' FROM generate_series(1, 3000) g;
        CREATE TABLE u (id int PRIMARY KEY); INSERT INTO u SELECT generate_series(1, 50)";
    let streams = [stream("public.t", "t", &["id"]), stream("public.u", "u", &["id"])];
    let Some(mut lab) = Lab::new("resweep", sql, &streams).await else { return };
    let state = MemoryState::new();
    let (t, u) = ("SELECT id, v FROM t WHERE v <> 'da pessoa' ORDER BY id", "SELECT id FROM u ORDER BY id");
    let mut live = engine(&lab, &state, 1, 1, true);
    live.copied().await;
    lab.source.batch_execute("INSERT INTO t VALUES (5000, 'log'); DELETE FROM t WHERE id = 3000").await.expect("muda");
    eventually(&lab, t).await;
    live.stop().await;

    // O slot se perde, e as mudanças seguintes nunca chegam pelo log.
    Postgres.teardown(&lab.from, &lab.key).await.expect("apaga o slot");
    lab.source
        .batch_execute("DELETE FROM t WHERE id <= 700 OR id = 5000; DELETE FROM u WHERE id = 7; UPDATE t SET v = 'b' WHERE id = 900; INSERT INTO t VALUES (6000, 'novo')")
        .await
        .expect("muda sem o slot");
    lab.target.batch_execute("INSERT INTO t (id, v) VALUES (9999, 'da pessoa')").await.expect("insere");
    let lost = engine(&lab, &state, 2, 1, false).work.await.expect("tarefa").expect_err("sem o slot");
    assert_eq!(lost.kind, ErrorKind::PositionLost);

    // A limpeza demora em uma linha, e o motor morre no meio dela. Uma trava não serviria: criar o slot espera toda
    // transação aberta no servidor, e os dois bancos moram no mesmo.
    lab.target
        .batch_execute(
            "CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN PERFORM pg_sleep(2); RETURN OLD; END';
             CREATE TRIGGER slow BEFORE DELETE ON t FOR EACH ROW WHEN (OLD.id = 5) EXECUTE FUNCTION slow()",
        )
        .await
        .expect("cria o gatilho");
    let live = engine(&lab, &state, 3, 2, true);
    let sleeping =
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event = 'PgSleep'";
    let until = Instant::now() + PATIENCE;
    while one::<i64>(&lab.target, sleeping).await == 0 {
        assert!(
            Instant::now() < until && !live.work.is_finished(),
            "a limpeza não começou: {:?}",
            live.report.borrow()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(live.report.borrow().phase, Phase::Copying, "a carga só termina depois da limpeza");
    live.work.abort();
    lab.source
        .batch_execute("INSERT INTO t VALUES (6001, 'depois da queda'); DELETE FROM t WHERE id = 901")
        .await
        .expect("muda");
    // Apagar o gatilho espera a sessão que ficou para trás.
    lab.target.batch_execute("DROP TRIGGER slow ON t").await.expect("apaga o gatilho");
    assert_eq!(one::<i64>(&lab.target, "SELECT count(*) FROM t WHERE id = 5").await, 1, "a limpeza se desfez inteira");

    // A carga continua de onde parou. O destino termina igual à origem, e a linha da pessoa fica.
    let mut live = engine(&lab, &state, 4, 2, false);
    let done = live.copied().await.sweep.expect("decidida");
    assert_eq!(done, Cleaned { removed: Some(702), ..Cleaned::default() });
    eventually(&lab, t).await;
    lab.assert_same(u, u).await;
    assert_eq!(one::<i64>(&lab.target, "SELECT count(*) FROM t WHERE id = 9999").await, 1);
    live.stop().await;
    let totals = state.commit(&lab.key.id).expect("entrega").totals;
    assert_eq!(totals.imbalance(), 0);

    // Um reinício não limpa de novo e segue as mudanças.
    let mut live = engine(&lab, &state, 5, 2, false);
    assert_eq!(live.copied().await.sweep, Some(done));
    lab.source.batch_execute("DELETE FROM t WHERE id = 902").await.expect("muda");
    eventually(&lab, t).await;
    live.stop().await;
    lab.streams.clear();
    lab.end().await;
}

async fn eventually(lab: &Lab, sql: &str) {
    let until = Instant::now() + PATIENCE;
    while !lab.same(sql, sql).await {
        assert!(Instant::now() < until, "o destino não alcançou a origem");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
