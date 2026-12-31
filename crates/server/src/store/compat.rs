//! O que outra versão do Pipedeck gravou e esta não entende.
//!
//! Depois de voltar de versão, o banco pode ter um campo ou um valor novo. Ignorar um campo mudaria o pipeline em
//! silêncio, e falhar na leitura derrubaria a lista, a agenda e os outros pipelines junto. Aqui, a leitura aproveita o que
//! dá e diz o que ficou de fora. Quem usa o resultado não executa o pipeline enquanto algo estiver de fora.

use pipedeck_core::{
    Error,
    model::{PipelineSpec, PipelineStatus, SyncMode},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value, json};

/// Quantos nomes a mensagem mostra.
const SHOWN: usize = 5;

/// O que as colunas da tabela já sabem, para um texto que não abre.
pub struct Columns {
    pub name: String,
    pub source_id: String,
    pub destination_id: String,
    pub mode: Option<SyncMode>,
}

/// Lê uma especificação. O erro diz o que esta versão não entende, com o nome dos campos e sem os valores.
pub fn read_spec(text: &str, columns: impl FnOnce() -> Columns) -> (PipelineSpec, Option<Error>) {
    let parsed = serde_json::from_str::<PipelineSpec>(text);
    if let Ok(spec) = &parsed
        && serde_json::to_string(spec).is_ok_and(|same| same == text)
    {
        return (spec.clone(), None);
    }
    let stored = serde_json::from_str::<Value>(text).unwrap_or_default();
    let (spec, strange) = match parsed {
        Ok(spec) => {
            let strange = unknown(&stored, &spec);
            (spec, strange)
        }
        Err(_) => {
            let c = columns();
            let base = PipelineSpec {
                name: c.name,
                description: String::new(),
                source_id: c.source_id,
                destination_id: c.destination_id,
                streams: Vec::new(),
                steps: Vec::new(),
                // Sem saber o modo, vale o que deixa algo na origem: apagar o pipeline ainda limpa o slot dele.
                sync: pipedeck_core::model::SyncSpec { mode: c.mode.unwrap_or_default(), ..Default::default() },
                source_options: Default::default(),
                destination_options: Default::default(),
                limits: Default::default(),
                verify_every_hours: 0,
            };
            let (spec, mut strange) = salvage(base, &stored);
            strange.extend(unknown(&stored, &spec));
            strange.sort();
            strange.dedup();
            (spec, strange)
        }
    };
    if strange.is_empty() {
        return (spec, None);
    }
    let more = strange.len().saturating_sub(SHOWN);
    let mut names = strange.into_iter().take(SHOWN).collect::<Vec<_>>().join(", ");
    if more > 0 {
        names.push_str(&format!(" e mais {more}"));
    }
    let error = Error::invalid(format!("Esta versão do Pipedeck não entende uma parte deste pipeline: {names}.")).with_fix(
        "Volte à versão do Pipedeck que salvou o pipeline: ele continua sozinho. Para ficar nesta versão, abra o \
         pipeline, confira os campos da mensagem e salve. O que esta versão não entende se perde, e a carga começa de novo.",
    );
    (spec, Some(error))
}

/// Lê uma situação. O que não abre some da tela até um worker gravar de novo.
pub fn read_status(text: &str) -> PipelineStatus {
    serde_json::from_str(text)
        .unwrap_or_else(|_| salvage(PipelineStatus::default(), &serde_json::from_str(text).unwrap_or_default()).0)
}

/// Põe em `base` cada parte de `stored` que cabe nela. Devolve também o caminho do que não coube.
fn salvage<T: Serialize + DeserializeOwned + Clone>(base: T, stored: &Value) -> (T, Vec<String>) {
    let mut whole = serde_json::to_value(&base).unwrap_or_default();
    let mut strange = Vec::new();
    let Value::Object(fields) = stored else { return (base, vec!["o texto inteiro".into()]) };
    for (name, value) in fields {
        place::<T>(&mut whole, &mut vec![name.clone()], value, &mut strange);
    }
    (serde_json::from_value(whole).unwrap_or(base), strange)
}

fn place<T: DeserializeOwned>(whole: &mut Value, path: &mut Vec<String>, value: &Value, strange: &mut Vec<String>) {
    let pointer: String = path.iter().map(|p| format!("/{}", p.replace('~', "~0").replace('/', "~1"))).collect();
    let before = whole.pointer(&pointer).cloned();
    let set = |whole: &mut Value, value: Value| {
        let (parent, last) = pointer.rsplit_once('/').unwrap_or_default();
        let last = last.replace("~1", "/").replace("~0", "~");
        if let Some(parent) = whole.pointer_mut(parent).and_then(Value::as_object_mut) {
            parent.insert(last, value);
        }
    };
    let fits = |whole: &Value| T::deserialize(whole).is_ok();
    set(whole, value.clone());
    if fits(whole) {
        return;
    }
    match (value, &before) {
        (Value::Object(fields), Some(Value::Object(_))) => {
            set(whole, before.unwrap_or_default());
            for (name, value) in fields {
                path.push(name.clone());
                place::<T>(whole, path, value, strange);
                path.pop();
            }
        }
        (Value::Array(items), Some(Value::Array(_))) => {
            let mut kept = Vec::new();
            for (i, item) in items.iter().enumerate() {
                kept.push(item.clone());
                set(whole, Value::Array(kept.clone()));
                if !fits(whole) {
                    kept.pop();
                    strange.push(format!("{}[{i}]", path.join(".")));
                }
            }
            set(whole, Value::Array(kept));
        }
        _ => {
            strange.push(path.join("."));
            match before {
                Some(before) => set(whole, before),
                None => drop(whole.as_object_mut().map(|o| o.remove(&path[0]))),
            }
        }
    }
}

/// Os campos de `stored` que `T` não tem. Um campo novo sem valor não muda nada, e não conta.
fn unknown<T: Serialize>(stored: &Value, known: &T) -> Vec<String> {
    fn empty(value: &Value) -> bool {
        match value {
            Value::Null | Value::Bool(false) => true,
            Value::Number(n) => n.as_f64() == Some(0.0),
            Value::String(s) => s.is_empty(),
            Value::Array(a) => a.is_empty(),
            Value::Object(o) => o.values().all(empty),
            Value::Bool(true) => false,
        }
    }
    fn walk(path: &str, stored: &Value, known: &Value, out: &mut Vec<String>) {
        match (stored, known) {
            (Value::Object(a), Value::Object(b)) => {
                for (name, value) in a {
                    let path = if path.is_empty() { name.clone() } else { format!("{path}.{name}") };
                    match b.get(name) {
                        Some(known) => walk(&path, value, known, out),
                        None if empty(value) => {}
                        None => out.push(path),
                    }
                }
            }
            (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
                for (i, (a, b)) in a.iter().zip(b).enumerate() {
                    walk(&format!("{path}[{i}]"), a, b, out);
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    let known = serde_json::to_value(known).unwrap_or(json!(Map::new()));
    walk("", stored, &known, &mut out);
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn stored() -> Value {
        json!({
            "name": "Pedidos", "source_id": "a", "destination_id": "b",
            "streams": [{"source": "orders", "target": "orders", "keys": ["id"]}],
            "sync": {"mode": "batch", "schedule": "0 2 * * *"},
            "source_options": {"a/b": "1"},
        })
    }

    fn read(value: &Value) -> (PipelineSpec, Option<String>) {
        let columns = || Columns {
            name: "Pedidos".into(),
            source_id: "a".into(),
            destination_id: "b".into(),
            mode: Some(SyncMode::Batch),
        };
        let (spec, error) = read_spec(&value.to_string(), columns);
        (spec, error.map(|e| e.message))
    }

    #[test]
    fn um_campo_que_falta_ou_um_novo_sem_valor_nao_atrapalha() {
        assert_eq!(read(&stored()).1, None);
        let mut spec = stored();
        spec["novo"] = json!({"ligado": false, "lista": []});
        spec["streams"][0]["novo"] = json!(null);
        assert_eq!(read(&spec).1, None);
    }

    #[test]
    fn um_campo_novo_com_valor_aparece_com_o_caminho_e_sem_o_valor() {
        let mut spec = stored();
        spec["streams"][0]["filtro"] = json!("cpf = '123'");
        let error = read(&spec).1.unwrap();
        assert!(error.contains("streams[0].filtro") && !error.contains("123"), "{error}");
    }

    #[test]
    fn o_que_nao_abre_sai_e_o_resto_fica() {
        let mut spec = stored();
        spec["sync"]["mode"] = json!("quantico");
        spec["steps"] = json!([{"kind": "do_futuro"}]);
        let (read, error) = read(&spec);
        let error = error.unwrap();
        assert!(error.contains("sync.mode") && error.contains("steps[0]"), "{error}");
        assert_eq!((read.streams.len(), read.sync.schedule.as_deref()), (1, Some("0 2 * * *")));
        assert_eq!((read.sync.mode, read.source_options["a/b"].as_str()), (SyncMode::Batch, "1"));
        assert!(read.steps.is_empty());
    }

    #[test]
    fn um_texto_estragado_ainda_mostra_o_pipeline() {
        for broken in ["", "nada", "[1]"] {
            let columns =
                || Columns { name: "Pedidos".into(), source_id: "a".into(), destination_id: "b".into(), mode: None };
            let (spec, error) = read_spec(broken, columns);
            assert!(error.unwrap().fix.unwrap().contains("versão"));
            assert_eq!((spec.name.as_str(), spec.sync.mode), ("Pedidos", SyncMode::Continuous));
        }
    }
}
