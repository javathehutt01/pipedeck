//! Cada etapa, vista por quem usa: o que entra, o que sai e o que é recusado.

use std::sync::Arc;

use arrow::{
    array::UInt8Array,
    datatypes::{DataType, Field, Schema, TimeUnit},
};
use pipedeck_core::{
    ChangeBatch, Error, Op, Secret,
    json::{decode_rows, encode_rows},
    model::{CheckState, Outcome, Step},
};
use serde_json::{Value, json};

use super::step;
use crate::{
    check_steps, preview, source_keys,
    steps::{Applied, Program},
    testkit::Memory,
};

fn batch(columns: &[(&str, &str)], rows: Vec<Value>) -> ChangeBatch {
    let (rows, _, bad) = decode_rows(&rows, &Memory::schema(columns)).unwrap();
    assert!(bad.is_empty());
    ChangeBatch::inserts("t", rows, "teste")
}

fn with_ops(mut batch: ChangeBatch, ops: &[Op]) -> ChangeBatch {
    batch.ops = UInt8Array::from(ops.iter().map(|o| *o as u8).collect::<Vec<_>>());
    batch
}

fn program(steps: &[Step], keys: &[&str]) -> Program {
    let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
    Program::new("t", &keys, steps, &Secret::new("segredo"), true).unwrap()
}

fn apply(steps: &[Step], keys: &[&str], batch: ChangeBatch) -> Applied {
    program(steps, keys).apply(batch).unwrap()
}

fn out(applied: &Applied) -> Vec<Value> {
    encode_rows(&applied.batch.rows, 0..applied.batch.len()).unwrap()
}

/// Uma etapa sobre linhas novas.
fn one(kind: &str, config: Value, columns: &[(&str, &str)], rows: Vec<Value>) -> Applied {
    apply(&[step(kind, config)], &[], batch(columns, rows))
}

fn failure(steps: &[Step], keys: &[&str], batch: ChangeBatch) -> Error {
    match program(steps, keys).apply(batch) {
        Ok(_) => panic!("precisava falhar"),
        Err(e) => e,
    }
}

#[test]
fn normalizar_limpa_e_recusa_o_que_nao_da_para_limpar() {
    let done = one(
        "normalize",
        json!({"columns": {"nome": "trim", "cpf": "cpf"}}),
        &[("nome", "text"), ("cpf", "text")],
        vec![json!({"nome": "  Ana ", "cpf": "529.982.247-25"}), json!({"nome": null, "cpf": "123"})],
    );
    assert_eq!(out(&done), [json!({"nome": "Ana", "cpf": "52998224725"})]);
    assert_eq!((done.rejects.len(), done.rejects[0].row), (1, 1));
    assert!(!done.rejects[0].reason.contains("123"), "o motivo não cita o valor");
}

#[test]
fn valor_padrao_so_entra_onde_esta_vazio() {
    let done = one(
        "default",
        json!({"columns": {"a": "x", "b": "7"}}),
        &[("a", "text"), ("b", "int")],
        vec![json!({"a": null, "b": null}), json!({"a": "", "b": 1})],
    );
    assert_eq!(out(&done), [json!({"a": "x", "b": 7}), json!({"a": "", "b": 1})]);
}

#[test]
fn converter_recusa_o_valor_que_nao_cabe_e_mantem_os_outros() {
    let done = one(
        "cast",
        json!({"columns": {"v": "int32"}}),
        &[("v", "text")],
        vec![json!({"v": "12"}), json!({"v": "3000000000"}), json!({"v": "1.5"}), json!({"v": null})],
    );
    assert_eq!(out(&done), [json!({"v": 12}), json!({"v": null})]);
    assert_eq!(done.rejects.iter().map(|r| r.row).collect::<Vec<_>>(), [1, 2]);
}

#[test]
fn renomear_troca_duas_colunas_e_acompanha_a_chave() {
    let input = with_ops(
        batch(
            &[("id", "int"), ("a", "text"), ("b", "text")],
            vec![json!({"id": 1, "a": "x", "b": "y"}), json!({"id": 2, "a": null, "b": null})],
        ),
        &[Op::Insert, Op::Delete],
    );
    let done = apply(&[step("rename", json!({"columns": {"id": "codigo", "a": "b", "b": "a"}}))], &["codigo"], input);
    assert_eq!(out(&done), [json!({"codigo": 1, "b": "x", "a": "y"}), json!({"codigo": 2, "b": null, "a": null})]);
    assert_eq!(done.batch.op(1).unwrap(), Op::Delete);
}

#[test]
fn escolher_colunas_guarda_ou_tira_e_nunca_perde_a_chave() {
    let input = || batch(&[("id", "int"), ("a", "text"), ("b", "text")], vec![json!({"id": 1, "a": "x", "b": "y"})]);
    let keep = step("select", json!({"mode": "keep", "columns": ["id", "b"]}));
    assert_eq!(out(&apply(&[keep], &["id"], input())), [json!({"id": 1, "b": "y"})]);
    let drop = step("select", json!({"mode": "drop", "columns": ["b"]}));
    assert_eq!(out(&apply(&[drop], &["id"], input())), [json!({"id": 1, "a": "x"})]);
    let error = failure(&[step("select", json!({"mode": "drop", "columns": ["id"]}))], &["id"], input());
    assert!(error.message.contains("id") && error.fix.is_some());
}

#[test]
fn abrir_json_vira_colunas_sem_perder_digitos() {
    let done = one(
        "flatten",
        json!({"columns": ["doc"], "separator": "_"}),
        &[("id", "int"), ("doc", "json")],
        vec![
            json!({"id": 1, "doc": "{\"a\": 1.10, \"b\": {\"c\": 12345678901234567890123}}"}),
            json!({"id": 2, "doc": null}),
        ],
    );
    let rows = out(&done);
    assert_eq!(rows[0]["doc_a"], "1.10");
    assert_eq!(rows[0]["doc_b_c"], "12345678901234567890123");
    assert_eq!((rows[1]["id"].clone(), rows[1]["doc_a"].clone()), (json!(2), Value::Null));
}

#[test]
fn coluna_calculada_isola_a_linha_que_falha() {
    let done = one(
        "compute",
        json!({"column": "r", "expression": "100 / v"}),
        &[("v", "int")],
        vec![json!({"v": 4}), json!({"v": 0}), json!({"v": 5})],
    );
    assert_eq!(out(&done), [json!({"v": 4, "r": 25}), json!({"v": 5, "r": 20})]);
    assert_eq!(done.rejects.iter().map(|r| r.row).collect::<Vec<_>>(), [1]);
    let max = i64::MAX.to_string();
    let done = one("compute", json!({"column": "r", "expression": "v + 1"}), &[("v", "int")], vec![json!({"v": max})]);
    assert_eq!(done.rejects.len(), 1, "a soma passaria do limite e voltaria negativa");
}

#[test]
fn esquema_definido_recusa_ou_guarda_o_que_sobra() {
    let columns = [("id", "int"), ("a", "text"), ("novo", "text")];
    let rows = || vec![json!({"id": 1, "a": "1", "novo": null}), json!({"id": 2, "a": "2", "novo": "x"})];
    let done = one("schema", json!({"columns": {"id": "int64", "a": "int32"}, "extras": "reject"}), &columns, rows());
    assert_eq!(out(&done), [json!({"id": 1, "a": 1})]);
    assert_eq!(done.rejects[0].row, 1);
    let done = one("schema", json!({"columns": {"id": "int64", "a": "int32"}, "extras": "json"}), &columns, rows());
    assert_eq!(done.rejects.len(), 0);
    assert!(out(&done)[1]["_extras"].as_str().unwrap().contains("\"x\""));
}

#[test]
fn mascara_esconde_e_o_codigo_fixo_e_sempre_o_mesmo() {
    let mask = |method: &str| {
        let config = json!({"columns": ["cpf"], "method": method, "keep_last": 2});
        out(&one("mask", config, &[("cpf", "text")], vec![json!({"cpf": "52998224725"}), json!({"cpf": null})]))
    };
    let hmac = mask("hmac");
    assert_eq!(hmac, mask("hmac"));
    assert_eq!(hmac[0]["cpf"].as_str().unwrap().len(), 64);
    assert_eq!(hmac[1]["cpf"], Value::Null);
    let partial = mask("partial")[0]["cpf"].as_str().unwrap().to_owned();
    assert!(partial.ends_with("25") && !partial.contains("529"), "{partial}");
    assert!(!mask("redact")[0]["cpf"].as_str().unwrap().contains("25"));
    let input = batch(&[("cpf", "text")], vec![json!({"cpf": "52998224725"})]);
    let config = json!({"columns": ["cpf"], "method": "partial", "keep_last": 2});
    let error = failure(&[step("mask", config)], &["cpf"], input);
    assert!(error.message.contains("chave"), "duas pessoas virariam uma: {}", error.message);
}

#[test]
fn filtro_vira_exclusao_quando_ha_chave() {
    let input = || {
        batch(
            &[("id", "int"), ("v", "int")],
            vec![json!({"id": 1, "v": 1}), json!({"id": 2, "v": 9}), json!({"id": 3, "v": null})],
        )
    };
    let filter = |emit: bool| step("filter", json!({"expression": "v > 5", "emit_delete": emit}));
    let done = apply(&[filter(true)], &["id"], input());
    let ops: Vec<Op> = (0..3).map(|i| done.batch.op(i).unwrap()).collect();
    assert_eq!(ops, [Op::Delete, Op::Insert, Op::Delete]);
    assert_eq!(done.filtered.iter().filter(|f| f.is_some()).count(), 2);
    for done in [apply(&[filter(false)], &["id"], input()), apply(&[filter(true)], &[], input())] {
        assert_eq!(out(&done), [json!({"id": 2, "v": 9})]);
        assert_eq!(done.dropped.iter().map(|(r, _)| *r).collect::<Vec<_>>(), [0, 2]);
    }
}

#[test]
fn validar_confere_cada_regra() {
    let config = json!({"rules": [
        {"column": "cpf", "rule": "cpf", "value": ""},
        {"column": "v", "rule": "range", "value": "0..10"},
    ]});
    let done = one(
        "validate",
        config,
        &[("cpf", "text"), ("v", "int")],
        vec![
            json!({"cpf": "52998224725", "v": 10}),
            json!({"cpf": "52998224724", "v": 1}),
            json!({"cpf": "52998224725", "v": 11}),
        ],
    );
    assert_eq!(done.rejects.iter().map(|r| r.row).collect::<Vec<_>>(), [1, 2]);
    assert!(done.rejects.iter().all(|r| !r.reason.contains("529") && !r.reason.contains("11")));
}

#[test]
fn metadados_dizem_de_onde_a_linha_veio() {
    let done = one("metadata", json!({}), &[("id", "int")], vec![json!({"id": 1}), json!({"id": 1}), json!({"id": 2})]);
    let rows = out(&done);
    assert!(rows[0]["_pipedeck_source"].as_str().unwrap().contains('t'));
    assert!(!rows[0]["_pipedeck_ts"].is_null());
    assert_eq!(rows[0]["_pipedeck_checksum"], rows[1]["_pipedeck_checksum"]);
    assert_ne!(rows[0]["_pipedeck_checksum"], rows[2]["_pipedeck_checksum"]);
}

#[test]
fn consulta_escolhe_calcula_e_filtra() {
    let done = one(
        "sql",
        json!({"sql": "SELECT id, upper(nome) AS nome FROM input WHERE id > 1"}),
        &[("id", "int"), ("nome", "text")],
        vec![json!({"id": 1, "nome": "ana"}), json!({"id": 2, "nome": "bia"})],
    );
    assert_eq!(out(&done), [json!({"id": 2, "nome": "BIA"})]);
    for sql in [
        "SELECT count(*) AS n FROM input",
        "SELECT id FROM input ORDER BY id",
        "SELECT id FROM outra",
        "DELETE FROM input",
    ] {
        assert!(
            Program::new("t", &[], &[step("sql", json!({"sql": sql}))], &Secret::new("k"), true)
                .and_then(|p| p.apply(batch(&[("id", "int")], vec![])))
                .is_err(),
            "{sql}"
        );
    }
}

#[test]
fn a_exclusao_atravessa_todas_as_etapas_so_com_a_chave() {
    let steps = [
        step("dedup", json!({})),
        step("normalize", json!({"columns": {"cpf": "cpf"}})),
        step("default", json!({"columns": {"nome": "sem nome"}})),
        step("cast", json!({"columns": {"v": "int32"}})),
        step("compute", json!({"column": "r", "expression": "100 / v"})),
        step("mask", json!({"columns": ["cpf"], "method": "hmac"})),
        step("filter", json!({"expression": "v > 5"})),
        step("validate", json!({"rules": [{"column": "nome", "rule": "required", "value": ""}]})),
        step("metadata", json!({})),
    ];
    let input = with_ops(
        batch(
            &[("id", "int"), ("cpf", "text"), ("nome", "text"), ("v", "text")],
            vec![json!({"id": 1, "cpf": null, "nome": null, "v": null})],
        ),
        &[Op::Delete],
    );
    let done = apply(&steps, &["id"], input);
    assert!(done.rejects.is_empty() && done.dropped.is_empty(), "{:?}", done.rejects);
    let row = &out(&done)[0];
    assert_eq!(row["id"], 1);
    assert!(row.as_object().unwrap().iter().all(|(name, v)| name == "id" || v.is_null()), "{row}");
}

#[test]
fn uma_exclusao_sem_chave_e_recusada() {
    let deleted = |id: Value| with_ops(batch(&[("id", "int")], vec![json!({"id": id})]), &[Op::Delete]);
    assert_eq!(apply(&[], &["id"], deleted(json!(1))).rejects.len(), 0);
    assert_eq!(apply(&[], &["id"], deleted(Value::Null)).rejects.len(), 1);
    assert_eq!(apply(&[], &[], deleted(json!(1))).rejects.len(), 1);
}

#[test]
fn uma_etapa_que_le_uma_coluna_que_nao_veio_recusa_a_linha() {
    let input = || {
        let mut b = batch(&[("id", "int"), ("a", "text")], vec![json!({"id": 1, "a": "x"})]);
        b.unset = Arc::from(["grande".to_owned()]);
        b
    };
    let reads = step("compute", json!({"column": "n", "expression": "length(grande)"}));
    let done = apply(&[reads], &["id"], input());
    assert_eq!(done.batch.len(), 0);
    assert!(done.rejects[0].reason.contains("REPLICA IDENTITY FULL"));
    // Quem não lê a coluna deixa a ausência passar, e o destino mantém o valor dele.
    let other = step("rename", json!({"columns": {"grande": "texto"}}));
    let done = apply(&[other], &["id"], input());
    assert_eq!(done.batch.unset.to_vec(), ["texto"]);
    assert_eq!(out(&done), [json!({"id": 1, "a": "x"})]);
}

#[test]
fn a_linha_recusada_aponta_para_a_original_depois_de_varias_etapas() {
    let steps = [
        step("filter", json!({"expression": "v <> 0", "emit_delete": false})),
        step("validate", json!({"rules": [{"column": "v", "rule": "range", "value": "0..100"}]})),
        step("cast", json!({"columns": {"t": "int64"}})),
    ];
    let rows = vec![
        json!({"v": 0, "t": "1"}),
        json!({"v": -1, "t": "1"}),
        json!({"v": 1, "t": "x"}),
        json!({"v": 2, "t": "2"}),
    ];
    let done = apply(&steps, &[], batch(&[("v", "int"), ("t", "text")], rows));
    let rejects: Vec<_> = done.rejects.iter().map(|r| (r.row, r.step)).collect();
    assert_eq!(rejects, [(1, Some(1)), (2, Some(2))]);
    assert_eq!((done.index.clone(), done.dropped.clone()), (vec![3], vec![(0, Some(0))]));
}

#[test]
fn uma_coluna_com_nome_reservado_e_recusada() {
    let error = failure(&[], &[], batch(&[("_pipedeck_load", "int")], vec![json!({"_pipedeck_load": 1})]));
    assert!(error.message.contains("reservado"));
}

#[test]
fn uma_etapa_so_vale_para_os_objetos_dela_e_ligada() {
    let mut other = step("rename", json!({"columns": {"id": "x"}}));
    other.streams = vec!["outra".into()];
    let mut off = step("rename", json!({"columns": {"id": "y"}}));
    off.enabled = false;
    assert_eq!(
        out(&apply(&[other, off], &["id"], batch(&[("id", "int")], vec![json!({"id": 1})]))),
        [json!({"id": 1})]
    );
}

#[test]
fn as_colunas_da_origem_que_formam_a_chave() {
    let schema = Memory::schema(&[("id", "int"), ("loja", "text"), ("nome", "text")]);
    let of = |steps: &[Step], keys: &[&str]| {
        let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
        source_keys(steps, "t", &keys, &schema, &Secret::new("k"))
    };
    assert_eq!(of(&[], &["id"]).unwrap(), ["id"]);
    // O nome antigo da chave agora é de outra coluna.
    let swap = [step("rename", json!({"columns": {"id": "codigo", "nome": "id"}}))];
    assert_eq!(of(&swap, &["codigo"]).unwrap(), ["id"]);
    assert_eq!(of(&swap, &["id"]).unwrap(), ["nome"]);
    let compute = [step("compute", json!({"column": "chave", "expression": "concat(loja, '-', id)"}))];
    assert_eq!(of(&compute, &["chave"]).unwrap(), ["id", "loja"]);
    let sql = [step("sql", json!({"sql": "SELECT concat(loja, '-', id) AS chave, nome FROM input"}))];
    assert_eq!(of(&sql, &["chave"]).unwrap(), ["id", "loja"]);
    assert_eq!(of(&swap, &[]).unwrap(), [""; 0], "sem chave, nenhuma coluna é da chave");
    // Sem uma resposta certa, é um erro, e nunca uma lista pela metade.
    let fixed = [step("compute", json!({"column": "chave", "expression": "'fixa'"}))];
    let broken = [step("compute", json!({"column": "x", "expression": "nome +"}))];
    for (steps, keys) in
        [(&fixed[..], &["chave"][..]), (&fixed, &["id", "chave"]), (&swap, &["codigo", "nada"]), (&broken, &["id"])]
    {
        assert!(of(steps, keys).is_err(), "{keys:?}");
    }
}

#[test]
fn a_previa_mostra_o_fim_de_cada_linha() {
    let steps = [
        step("dedup", json!({"mode": "event", "columns": ["id"]})),
        step("filter", json!({"expression": "v < 50"})),
        step("cast", json!({"columns": {"t": "int32"}})),
    ];
    let sample = batch(
        &[("id", "int"), ("v", "int"), ("t", "text")],
        vec![
            json!({"id": 1, "v": 1, "t": "10"}),
            json!({"id": 1, "v": 1, "t": "10"}),
            json!({"id": 2, "v": 90, "t": "1"}),
            json!({"id": 3, "v": 3, "t": "abc"}),
        ],
    );
    let shown = preview(&steps, sample, &Secret::new("k")).unwrap();
    let ends: Vec<Outcome> = shown.records.iter().map(|r| r.outcome).collect();
    assert_eq!(ends, [Outcome::Delivered, Outcome::Duplicated, Outcome::Filtered, Outcome::Rejected]);
    assert_eq!(shown.records[0].after, Some(json!({"id": 1, "v": 1, "t": 10})));
    let counts: Vec<_> = shown.steps.iter().map(|s| (s.entered, s.filtered, s.duplicated, s.rejected)).collect();
    assert_eq!(counts, [(4, 0, 1, 0), (3, 1, 0, 0), (2, 0, 0, 1)]);
}

#[test]
fn a_previa_mostra_ate_a_etapa_com_erro() {
    let steps = [
        step("rename", json!({"columns": {"id": "codigo"}})),
        step("compute", json!({"column": "x", "expression": "soma_magica(codigo)"})),
        step("rename", json!({"columns": {"codigo": "outro"}})),
    ];
    let shown = preview(&steps, batch(&[("id", "int")], vec![json!({"id": 1})]), &Secret::new("k")).unwrap();
    assert_eq!(shown.steps.len(), 2);
    assert!(shown.steps[1].error.as_ref().unwrap().contains("etapa 2"));
    assert_eq!(shown.records[0].after, Some(json!({"codigo": 1})));
}

#[test]
fn a_conferencia_acha_o_erro_antes_de_rodar() {
    let schema = Memory::schema(&[("id", "int"), ("nome", "text")]);
    let keys = |k: &str| vec![k.to_owned()];
    let good =
        [step("rename", json!({"columns": {"id": "codigo"}})), step("normalize", json!({"columns": {"nome": "trim"}}))];
    let checks = check_steps(&good, "t", &schema, &keys("codigo"));
    assert!(checks.iter().all(|c| c.state == CheckState::Ok), "{checks:?}");
    let checks = check_steps(&good, "t", &schema, &keys("id"));
    assert_eq!(checks.last().unwrap().state, CheckState::Failed, "a chave mudou de nome: {checks:?}");
    let wrong = [step("compute", json!({"column": "x", "expression": "nome +"}))];
    assert_eq!(check_steps(&wrong, "t", &schema, &keys("id"))[0].state, CheckState::Failed);
    let missing = [step("normalize", json!({"columns": {"nomee": "trim"}}))];
    assert_eq!(check_steps(&missing, "t", &schema, &keys("id"))[0].state, CheckState::Warning);
    assert_eq!(check_steps(&[], "t", &schema, &keys("nada")).last().unwrap().state, CheckState::Failed);
}

#[test]
fn uma_data_sem_fuso_passa_pela_conversao_sem_ganhar_um() {
    let naive = |name: &str| Field::new(name, DataType::Timestamp(TimeUnit::Microsecond, None), true);
    let rows = [json!({"d": "2026-01-02T03:04:05.123456"})];
    let (rows, ..) = decode_rows(&rows, &Arc::new(Schema::new(vec![naive("d")]))).unwrap();
    for (kind, config, column) in [
        ("cast", json!({"columns": {"d": "timestamp"}}), "d"),
        ("schema", json!({"columns": {"d": "timestamp"}}), "d"),
        ("compute", json!({"column": "r", "type": "timestamp", "expression": "d"}), "r"),
    ] {
        let done = apply(&[step(kind, config)], &[], ChangeBatch::inserts("t", rows.clone(), "teste"));
        assert_eq!(out(&done)[0][column], "2026-01-02T03:04:05.123456", "{kind}");
    }
}

#[test]
fn uma_coluna_que_nao_veio_nao_some_de_extras() {
    let mut input = batch(&[("id", "int"), ("b", "int")], vec![json!({"id": 1, "b": 2})]);
    input.unset = Arc::from(["grande".to_owned()]);
    let schema = step("schema", json!({"columns": {"id": "int64"}, "extras": "json"}));
    let done = apply(&[schema], &["id"], input);
    assert_eq!(done.batch.len(), 0, "_extras sairia sem a coluna, e o destino a perderia: {:?}", out(&done));
    assert!(done.rejects[0].reason.contains("grande"));
}

#[test]
fn remover_uma_coluna_que_nao_existe_avisa() {
    let schema = Memory::schema(&[("id", "int"), ("senha", "text")]);
    let typo = [step("select", json!({"mode": "drop", "columns": ["senhaa"]}))];
    let checks = check_steps(&typo, "t", &schema, &["id".to_owned()]);
    assert!(checks[0].state != CheckState::Ok, "a senha iria para o destino, e a conferência diz que está certo");
}

#[test]
fn um_documento_fundo_demais_e_recusado_sem_derrubar_o_processo() {
    let deep = |n: usize| format!("{}1{}", "{\"a\":".repeat(n), "}".repeat(n));
    let rows = vec![json!({"d": deep(50_000)}), json!({"d": deep(3)})];
    let done = one("flatten", json!({}), &[("d", "json")], rows);
    assert_eq!(done.rejects.iter().map(|r| r.row).collect::<Vec<_>>(), [0]);
    assert!(done.rejects[0].reason.contains("níveis"), "{}", done.rejects[0].reason);
    assert_eq!(out(&done), [json!({"d_a_a_a": "1"})]);
}

#[test]
fn uma_soma_que_passa_das_casas_do_decimal_recusa_a_linha() {
    let field = Field::new("v", DataType::Decimal128(38, 0), true);
    let rows = [json!({"v": "9".repeat(38)}), json!({"v": "1"})];
    let (rows, ..) = decode_rows(&rows, &Arc::new(Schema::new(vec![field]))).unwrap();
    let sum = step("compute", json!({"column": "r", "expression": "v + 1"}));
    let done = apply(&[sum], &[], ChangeBatch::inserts("t", rows, "teste"));
    assert_eq!(done.rejects.iter().map(|r| r.row).collect::<Vec<_>>(), [0], "{:?}", out(&done));
}
