//! Mudanças e quedas ao acaso. O destino precisa terminar igual à origem.

use std::collections::{BTreeMap, BTreeSet};

use pipedeck_core::{
    Error,
    model::{DeadLetterState, SyncMode},
};
use proptest::{prelude::*, test_runner::Config as Cases};
use serde_json::{Value, json};

use super::{Lab, SLUG, by_id, order, step};
use crate::testkit::{Fault, Point, StoredRejection};

#[derive(Debug, Clone)]
enum Change {
    Put(i64, u8, i64),
    /// Muda só o total, e a origem não manda o status, como o Postgres faz com um valor grande que não mudou.
    PutTotal(i64, i64),
    Delete(i64),
    /// Deixa o pipeline trabalhar.
    Run,
    Crash(usize, u64, bool),
}

fn change() -> impl Strategy<Value = Change> {
    prop_oneof![
        8 => (0..6_i64, 0..4_u8, -2..12_i64).prop_map(|(id, status, total)| Change::Put(id, status, total)),
        3 => (0..6_i64, -2..12_i64).prop_map(|(id, total)| Change::PutTotal(id, total)),
        2 => (0..6_i64).prop_map(Change::Delete),
        2 => Just(Change::Run),
        2 => (0..Point::DELIVERY.len(), 1..4_u64, any::<bool>()).prop_map(|(p, n, panic)| Change::Crash(p, n, panic)),
    ]
}

/// O que o destino deve ter para uma versão da linha.
enum Fate {
    Row,
    /// O filtro tirou, e a linha sai do destino.
    Gone,
    Refused,
}

fn fate(row: &Value) -> Fate {
    match (row["total"].as_i64().unwrap(), row["status"].as_str().unwrap()) {
        (total, _) if total < 0 => Fate::Refused,
        (10, _) => Fate::Gone,
        (_, "ruim") => Fate::Refused,
        _ => Fate::Row,
    }
}

async fn settle(lab: &Lab) {
    for _ in 0..60 {
        if lab.follow().await.is_ok() {
            return;
        }
    }
    panic!("o pipeline não alcançou a origem");
}

/// A linha depois que a pessoa conserta o que as etapas e o destino recusam.
fn repaired(row: &Value) -> Value {
    let mut row = row.clone();
    if row["total"].as_i64().unwrap() < 0 {
        row["total"] = json!(5);
    }
    if row["status"] == "ruim" {
        row["status"] = json!("consertado");
    }
    row
}

async fn scenario(changes: Vec<Change>, deduplicate: bool, newest_first: bool) {
    let mut steps = vec![
        step("validate", json!({"rules": [{"column": "total", "rule": "range", "value": "0.."}]})),
        step("filter", json!({"expression": "total <> 10"})),
    ];
    if deduplicate {
        steps.insert(0, step("dedup", json!({})));
    }
    let lab = Lab::new(SyncMode::Continuous, steps);
    lab.destination.reject_when(|_, row| {
        (row.get("status")?.as_str()? == "ruim").then(|| "O destino não quer esta linha.".to_owned())
    });
    let mut current: BTreeMap<i64, Value> = BTreeMap::new();
    let mut versions: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
    let mut whole = true;
    for change in changes {
        match change {
            Change::Put(id, status, total) => {
                let row = order(id, ["novo", "pago", "novo", "ruim"][usize::from(status)], total);
                if current.insert(id, row.clone()).is_some() {
                    lab.source.update("orders", row.clone());
                } else {
                    lab.source.insert("orders", [row.clone()]);
                }
                versions.entry(id).or_default().push(row);
            }
            Change::PutTotal(id, total) => {
                let Some(row) = current.get_mut(&id) else { continue };
                row["total"] = json!(total);
                lab.source.update_without("orders", json!({"id": id, "total": total}), &["status"]);
                versions.entry(id).or_default().push(row.clone());
                whole = false;
            }
            Change::Delete(id) => {
                if current.remove(&id).is_some() {
                    lab.source.delete("orders", json!({"id": id}));
                }
            }
            Change::Run => _ = lab.follow().await,
            Change::Crash(point, nth, panic) => {
                for faults in [lab.source.faults(), lab.destination.faults(), lab.state.faults()] {
                    match panic {
                        true => faults.once(Point::DELIVERY[point], nth, Fault::Panic),
                        false => faults.fail_once(Point::DELIVERY[point], nth),
                    }
                }
            }
        }
    }
    settle(&lab).await;

    let arrived = by_id(lab.rows());
    let open = || lab.letters().into_iter().filter(|l| l.state == DeadLetterState::Waiting).collect::<Vec<_>>();
    let id_of = |l: &StoredRejection| l.rejection.record["id"].as_i64().unwrap();
    let waiting: Vec<i64> = open().iter().map(id_of).collect();
    // O destino não tem uma parte da linha, e uma mudança incompleta espera o que falta nela.
    let held: BTreeSet<i64> = open().iter().filter(|l| l.rejection.record.get("status").is_none()).map(id_of).collect();
    for id in 0..6 {
        let row = arrived.get(&id);
        if held.contains(&id) && current.contains_key(&id) {
            continue;
        }
        match current.get(&id).map(|r| (r, fate(r))) {
            None | Some((_, Fate::Gone)) => {
                assert_eq!(row, None, "a linha {id} saiu da origem e ficou no destino");
                assert!(!waiting.contains(&id), "a linha {id} saiu, e um recusado antigo ainda espera");
            }
            Some((wanted, Fate::Row)) => {
                assert_eq!(row, Some(wanted), "a linha {id}");
                assert!(!waiting.contains(&id), "a linha {id} chegou, e um recusado antigo ainda espera");
            }
            Some((_, Fate::Refused)) => {
                assert!(waiting.contains(&id), "a última versão da linha {id} foi recusada e não está na fila");
                // O destino já tinha recebido a mudança incompleta quando recusou a anterior.
                let real = !whole || row.is_none_or(|r| versions[&id].contains(r));
                assert!(real, "a linha {id} tem um valor que nunca existiu");
            }
        }
    }
    let totals = lab.totals();
    assert_eq!(totals.imbalance(), 0);
    assert_eq!(totals.rejected, lab.letters().len() as u64, "cada recusado está na fila uma vez");
    assert_eq!(lab.state.staged(SLUG), 0);

    // A pessoa conserta e reenvia a fila inteira. Sem mudança incompleta, a ordem em que ela faz isso não importa.
    let fix = |l: &StoredRejection| {
        let id = id_of(l);
        lab.state.resend(SLUG, &l.id, Some(repaired(&l.rejection.record)));
        id
    };
    let mut touched: BTreeSet<i64> = BTreeSet::new();
    if newest_first && whole {
        while let Some(letter) = open().last() {
            touched.insert(fix(letter));
            settle(&lab).await;
        }
    } else {
        touched.extend(open().iter().map(fix));
        settle(&lab).await;
    }
    let arrived = by_id(lab.rows());
    for id in touched {
        if !whole && open().iter().any(|l| id_of(l) == id) {
            // O filtro tirou a linha, e a mudança incompleta seguinte não tem como criá-la de novo. Ela espera na fila.
            assert_eq!(arrived.get(&id), None, "a linha {id} existe, e o reenvio dela ainda espera");
            continue;
        }
        let wanted = repaired(&current[&id]);
        let wanted = (wanted["total"] != 10).then_some(wanted);
        assert_eq!(arrived.get(&id), wanted.as_ref(), "a linha {id} depois do reenvio");
    }
    assert!(!whole || open().is_empty(), "ainda há recusados à espera: {:?}", open());
    assert_eq!(lab.totals().imbalance(), 0);
}

/// Uma carga refeita, com o que ela perdeu do log.
#[derive(Debug, Clone)]
enum Reload {
    Change(Change),
    /// A posição se perdeu: o pipeline nunca vê o que mudou desde a última leitura, e copia tudo de novo.
    Again,
    /// Uma queda na limpeza, antes de apagar ou com uma parte já apagada.
    CrashSweep(bool, bool),
}

fn reload() -> impl Strategy<Value = Reload> {
    prop_oneof![
        8 => change().prop_map(Reload::Change),
        1 => Just(Reload::Again),
        1 => (any::<bool>(), any::<bool>()).prop_map(|(after, panic)| Reload::CrashSweep(after, panic)),
    ]
}

/// Uma linha que existe na origem nunca sai do destino, e uma que saiu some, a não ser que a limpeza diga por que não.
async fn reloads(changes: Vec<Reload>, deduplicate: bool, emit_delete: bool, refuse: bool) {
    let mut steps = vec![step("filter", json!({"expression": "total <> 10", "emit_delete": emit_delete}))];
    if refuse {
        steps.push(step("validate", json!({"rules": [{"column": "total", "rule": "range", "value": "0.."}]})));
    }
    if deduplicate {
        steps.insert(0, step("dedup", json!({})));
    }
    let mut lab = Lab::new(SyncMode::Continuous, steps);
    lab.spec.sync.mirror_deletes = true;
    let mut current: BTreeMap<i64, Value> = BTreeMap::new();
    // As linhas que saíram sem o log contar, e as que o filtro tirou sem apagar.
    let mut stale: BTreeSet<i64> = BTreeSet::new();
    let settled = async |lab: &mut Lab| {
        for _ in 0..80 {
            lab.resume();
            if let Ok(report) = lab.follow().await {
                return report.sweep.expect("a limpeza não foi decidida");
            }
        }
        panic!("o pipeline não alcançou a origem");
    };
    // A última carga é sempre refeita com uma exclusão perdida.
    let changes = changes.into_iter().chain([Reload::Change(Change::Delete(0)), Reload::Again]);
    for change in changes {
        match change {
            Reload::Change(Change::Put(id, status, total)) => {
                let row = order(id, ["novo", "pago", "novo", "ruim"][usize::from(status)], total);
                match current.insert(id, row.clone()) {
                    Some(_) => lab.source.update("orders", row),
                    None => lab.source.insert("orders", [row]),
                }
            }
            Reload::Change(Change::PutTotal(id, total)) => {
                let Some(row) = current.get_mut(&id) else { continue };
                row["total"] = json!(total);
                lab.source.update("orders", row.clone());
            }
            Reload::Change(Change::Delete(id)) => {
                if current.remove(&id).is_some() {
                    lab.source.delete("orders", json!({"id": id}));
                }
            }
            Reload::Change(Change::Run) => {
                lab.resume();
                _ = lab.follow().await;
            }
            Reload::Change(Change::Crash(point, nth, panic)) => {
                let fault = if panic { Fault::Panic } else { Fault::Error(Error::unavailable("queda")) };
                for faults in [lab.source.faults(), lab.destination.faults(), lab.state.faults()] {
                    faults.once(Point::DELIVERY[point], nth, fault.clone());
                }
            }
            Reload::CrashSweep(after, panic) => {
                let fault = if panic { Fault::Panic } else { Fault::Error(Error::unavailable("queda")) };
                lab.destination.faults().once(if after { Point::AfterSweep } else { Point::Sweep }, 1, fault);
            }
            Reload::Again => {
                lab.reload();
                stale.extend(0..6);
            }
        }
    }
    let done = settled(&mut lab).await;
    if done.removed.is_some() {
        stale.clear();
    } else {
        let refused = refuse && done.message.contains("recusados");
        assert!(refused || !emit_delete, "a limpeza foi segurada sem motivo: {done:?}");
    }
    let arrived = by_id(lab.rows());
    for id in 0..6 {
        let row = arrived.get(&id);
        match current.get(&id) {
            Some(wanted) if refuse && wanted["total"].as_i64().unwrap() < 0 => {}
            Some(wanted) if wanted["total"] != 10 => assert_eq!(row, Some(wanted), "a linha {id} existe na origem"),
            Some(_) if !emit_delete => {}
            _ => assert!(row.is_none() || stale.contains(&id), "a linha {id} saiu e ficou no destino: {done:?}"),
        }
    }
    let totals = lab.totals();
    assert_eq!(totals.imbalance(), 0);
    assert_eq!(totals.rejected, lab.letters().len() as u64, "cada recusado está na fila uma vez");
    assert_eq!(lab.state.staged(SLUG), 0);
}

fn cases() -> Cases {
    Cases { failure_persistence: None, max_shrink_iters: 400, max_shrink_time: 60_000, ..Cases::default() }
}

proptest! {
    #![proptest_config(cases())]

    #[test]
    fn mudancas_e_quedas_ao_acaso_terminam_iguais_a_origem(
        changes in prop::collection::vec(change(), 1..60),
        deduplicate in any::<bool>(),
        newest_first in any::<bool>(),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(scenario(changes, deduplicate, newest_first));
    }

    #[test]
    fn refazer_a_carga_com_exclusoes_perdidas_termina_igual_a_origem(
        changes in prop::collection::vec(reload(), 1..60),
        deduplicate in any::<bool>(),
        emit_delete in prop::bool::weighted(0.7),
        refuse in prop::bool::weighted(0.3),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(reloads(changes, deduplicate, emit_delete, refuse));
    }
}
