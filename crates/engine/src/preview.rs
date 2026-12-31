//! A prévia e a conferência das etapas, sem gravar nada.

use std::{collections::HashMap, time::Instant};

use arrow::datatypes::{DataType, SchemaRef};
use chrono::Utc;
use pipedeck_core::{
    ChangeBatch, Result, Secret,
    api::{Preview, StepReport},
    change::NATIVE_TYPE,
    json::{columns, encode_rows},
    model::{Check, Outcome, RecordPair, Step},
};
use serde_json::Value;

use crate::{
    dedup::{Memory, marks},
    steps::{
        Program,
        frame::{Frame, Paths},
        label,
    },
};

/// Aplica as etapas a uma amostra. Uma etapa com erro para a prévia nela, e o resultado mostra até a anterior.
pub fn preview(steps: &[Step], sample: ChangeBatch, mask_key: &Secret) -> Result<Preview> {
    let started = Instant::now();
    let run = |n: usize| attempt(&steps[..n], sample.clone(), mask_key);
    let mut out = match run(steps.len()) {
        Ok(preview) => preview,
        Err(_) => {
            // Procura a primeira etapa que falha. Sem nenhuma, a amostra é o problema.
            let mut good = run(0)?;
            for (n, step) in steps.iter().enumerate() {
                match run(n + 1) {
                    Ok(preview) => good = preview,
                    Err(e) => {
                        let message = e.fix.map_or(e.message.clone(), |fix| format!("{} {fix}", e.message));
                        good.steps.push(StepReport {
                            step_id: step.id.clone(),
                            error: Some(message),
                            ..StepReport::default()
                        });
                        break;
                    }
                }
            }
            good
        }
    };
    out.took_micros = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    Ok(out)
}

/// O que cada linha tem agora, pela posição na amostra.
fn values(frame: &Frame) -> Result<HashMap<u32, Value>> {
    let visible: Vec<usize> = (0..frame.shape.schema.fields().len())
        .filter(|i| frame.shape.schema.field(*i).data_type() != &DataType::Null)
        .collect();
    let rows = encode_rows(&frame.rows.project(&visible)?, 0..frame.len())?;
    Ok(frame.index.iter().copied().zip(rows).collect())
}

fn attempt(steps: &[Step], sample: ChangeBatch, mask_key: &Secret) -> Result<Preview> {
    let program = Program::new(&sample.stream.clone(), &[], steps, mask_key, false)?;
    let mut reports: Vec<StepReport> =
        program.steps().iter().map(|s| StepReport { step_id: s.id.clone(), ..StepReport::default() }).collect();
    let before = encode_rows(&sample.rows, 0..sample.len())?;
    let columns_before = columns(&sample.schema());
    let mut last: HashMap<u32, Value> = HashMap::new();
    let mut applied = program.apply_with(sample, &Paths::new(), |step, frame| {
        let now = values(frame)?;
        if let Some(step) = step {
            reports[step].entered = last.len() as u64;
            reports[step].changed = now.iter().filter(|(row, value)| last.get(row) != Some(value)).count() as u64;
        }
        last = now;
        Ok(())
    })?;
    let marks = marks(&program, &applied, 0)?;
    let repeated = Memory::new(crate::dedup::LIMIT).resolve(1, &mut applied, &marks, false)?;
    let mut outcomes: Vec<(Outcome, String, Option<Value>)> =
        before.iter().map(|_| (Outcome::Filtered, String::new(), None)).collect();
    let mut dedups = vec![0; reports.len()];
    for crate::dedup::Repeated { row, step, .. } in &repeated {
        dedups[*step] += 1;
        outcomes[*row as usize] = (Outcome::Duplicated, program.steps()[*step].label.clone(), None);
    }
    for reject in &applied.rejects {
        if let Some(step) = reject.step {
            reports[step].rejected += 1;
        }
        outcomes[reject.row as usize] = (Outcome::Rejected, reject.reason.clone(), None);
    }
    for (row, step) in &applied.dropped {
        if let Some(step) = step {
            reports[*step].filtered += 1;
            outcomes[*row as usize].1 = format!("Não atende à condição da {}.", program.steps()[*step].label);
        }
    }
    // A repetição só se resolve no fim. Aqui ela sai das contas das etapas seguintes.
    let mut gone = 0;
    for (report, repeated) in reports.iter_mut().zip(dedups) {
        report.entered = report.entered.saturating_sub(gone);
        report.duplicated = repeated;
        gone += repeated;
    }
    let after = encode_rows(&applied.batch.rows, 0..applied.batch.len())?;
    for (row, value) in applied.index.iter().zip(after) {
        outcomes[*row as usize] = (Outcome::Delivered, String::new(), Some(value));
    }
    let at = Utc::now();
    let mut records = Vec::with_capacity(before.len());
    for (row, (before, (outcome, reason, after))) in before.into_iter().zip(outcomes).enumerate() {
        let op = applied.source.op(row)?;
        records.push(RecordPair { stream: applied.source.stream.to_string(), op, before, after, outcome, reason, at });
    }
    Ok(Preview {
        records,
        columns_before,
        columns_after: columns(&applied.batch.schema()),
        steps: reports,
        took_micros: 0,
    })
}

/// Confere as etapas contra as colunas de um objeto. `keys` são as colunas da chave depois das etapas, como em
/// `StreamSpec::keys`.
pub fn check_steps(steps: &[Step], stream: &str, schema: &SchemaRef, keys: &[String]) -> Vec<Check> {
    // A chave de verdade fica com o servidor. Aqui ela só precisa existir.
    let key = Secret::new("conferência");
    let build = |n: usize| Program::new(stream, keys, &steps[..n], &key, true);
    // Um banco diz o tipo de cada coluna, e uma que falta é um nome errado. Um documento pode só não ter o campo ainda.
    let mut fixed = schema.fields().iter().all(|f| f.metadata().contains_key(NATIVE_TYPE));
    let mut out = Vec::new();
    for (i, step) in steps.iter().enumerate() {
        if !step.enabled || !(step.streams.is_empty() || step.streams.iter().any(|s| s == stream)) {
            continue;
        }
        let name = label(i, &step.kind);
        let name = format!("{}{} em {stream}", name[..1].to_uppercase(), &name[1..]);
        match build(i + 1).and_then(|p| p.check(schema)) {
            Ok(notes) if notes.is_empty() => out.push(Check::ok(name, "A configuração serve para esta tabela.")),
            Ok(notes) => {
                let text = notes.join(". ");
                let fix = "Confira o nome da coluna e a ordem das etapas.";
                out.push(if fixed { Check::failed(name, text, fix) } else { Check::warning(name, text, fix) });
            }
            Err(e) => {
                out.push(Check::failed(name, e.message, e.fix.unwrap_or_default()));
                return out;
            }
        }
        // Os campos de um documento só aparecem com os dados.
        fixed &= step.kind != "flatten";
    }
    if let Err(e) = build(steps.len()).and_then(|p| p.check_key(schema)) {
        out.push(Check::failed(format!("Chave de {stream}"), e.message, e.fix.unwrap_or_default()));
    }
    out
}
