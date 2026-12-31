//! Compara as chaves da origem com as do destino, com memória limitada.
//!
//! A primeira leitura dos dois lados soma os códigos das chaves em baldes. Um balde com a mesma conta e a mesma soma
//! está certo. A segunda leitura olha só os baldes diferentes, em rodadas que cabem na memória.

use std::{collections::HashMap, sync::Arc};

use ahash::RandomState;
use arrow::{
    array::{RecordBatch, StringArray},
    datatypes::Schema,
};
use pipedeck_core::{
    Config, Error, ErrorKind, Result,
    driver::Driver,
    model::{StreamSpec, StreamVerification},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    VerifyRequest,
    keys::{Hash, canonical, hash_rows},
    steps::Program,
};

const BUCKETS: usize = 1 << 16;
const EXAMPLES: usize = 20;
/// Quantas chaves uma rodada da segunda leitura guarda.
const ROUND: u64 = 4_000_000;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct Bucket {
    count: u64,
    sum: u128,
}

fn bucket_of(hash: &Hash) -> usize {
    usize::from(u16::from_le_bytes([hash[0], hash[1]]))
}

/// Um dos lados da comparação.
#[derive(Clone)]
struct Side {
    driver: Arc<dyn Driver>,
    config: Config,
    /// As opções da entrada. Vazias no destino.
    options: Config,
    object: String,
    /// As colunas a ler.
    columns: Vec<String>,
    /// As colunas da chave no destino.
    keys: Vec<String>,
    /// Na origem, as etapas que a chave atravessa.
    program: Option<Arc<Program>>,
}

/// As chaves de um lote, com o código e o texto para mostrar.
struct Keys {
    hashes: Vec<Option<Hash>>,
    texts: Vec<StringArray>,
    /// Linhas sem chave, que nenhum dos lados consegue comparar.
    lost: u64,
}

impl Side {
    fn keys(&self, batch: RecordBatch) -> Result<Keys> {
        if batch.num_columns() != self.columns.len() {
            return Err(Error::internal("o conector devolveu outro número de colunas da chave"));
        }
        let schema = batch.schema();
        let fields: Vec<_> =
            schema.fields().iter().zip(&self.columns).map(|(f, n)| f.as_ref().clone().with_name(n)).collect();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())?;
        let total = batch.num_rows();
        let rows = match &self.program {
            Some(program) => program.apply_keys(batch)?.batch.rows,
            None => batch,
        };
        let schema = rows.schema();
        let mut texts = Vec::with_capacity(self.keys.len());
        for key in &self.keys {
            let i = schema.index_of(key).map_err(|_| Error::internal(format!("a chave {key} sumiu na verificação")))?;
            texts.push(without_zone(canonical(rows.column(i), schema.field(i))?));
        }
        let hashes = hash_rows(b"verify", &texts, rows.num_rows());
        let lost = total - hashes.iter().flatten().count();
        Ok(Keys { hashes, texts, lost: lost as u64 })
    }

    fn text(&self, texts: &[StringArray], row: usize) -> String {
        if let [only] = texts {
            return only.value(row).to_owned();
        }
        let part = |(name, values): (&String, &StringArray)| format!("{name}={}", values.value(row));
        self.keys.iter().zip(texts).map(part).collect::<Vec<_>>().join(", ")
    }

    /// Lê todas as chaves e entrega cada lote a `f`, com o que já se acumulou. `f` devolve falso para parar antes.
    async fn scan<S: Send + 'static>(
        &self,
        cancel: &CancellationToken,
        mut state: S,
        f: impl Fn(&Self, &mut S, Keys) -> bool + Send + Sync + 'static,
    ) -> Result<S> {
        let (tx, mut rx) = mpsc::channel(4);
        let read = async {
            tokio::select! {
                () = cancel.cancelled() => Err(cancelled()),
                r = self.driver.scan_keys(&self.config, &self.options, &self.object, &self.columns, tx) => r,
            }
        };
        let f = Arc::new(f);
        let count = async {
            while let Some(batch) = rx.recv().await {
                let (side, f) = (self.clone(), f.clone());
                let work = tokio::task::spawn_blocking(move || {
                    let keys = side.keys(batch)?;
                    let more = f(&side, &mut state, keys);
                    Ok::<_, Error>((state, more))
                });
                let (next, more) = work.await.map_err(|_| Error::internal("a verificação falhou por um defeito"))??;
                state = next;
                if !more {
                    break;
                }
            }
            drop(rx); // quem lê para quando ninguém mais recebe
            Ok(state)
        };
        let (read, state) = tokio::join!(read, count);
        match read {
            // O destino ainda não tem a tabela: todas as linhas faltam.
            Err(e) if e.kind == ErrorKind::NotFound && self.program.is_none() => state,
            Err(e) => Err(e),
            Ok(()) => state,
        }
    }

    async fn totals(&self, cancel: &CancellationToken) -> Result<(Vec<Bucket>, u64)> {
        self.scan(cancel, (vec![Bucket::default(); BUCKETS], 0), |_, (buckets, lost), keys| {
            *lost += keys.lost;
            for hash in keys.hashes.iter().flatten() {
                let bucket = &mut buckets[bucket_of(hash)];
                bucket.count += 1;
                bucket.sum = bucket.sum.wrapping_add(u128::from_le_bytes(*hash));
            }
            true
        })
        .await
    }
}

fn cancelled() -> Error {
    Error::unavailable("A verificação foi cancelada.")
}

pub async fn verify(request: VerifyRequest, cancel: CancellationToken) -> Result<Vec<StreamVerification>> {
    let able = |driver: &Arc<dyn Driver>| driver.spec().capabilities.verify;
    let (source_able, destination_able) = (able(&request.source), able(&request.destination));
    let mut out = Vec::with_capacity(request.spec.streams.len());
    for stream in &request.spec.streams {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let skip = |why: &str| StreamVerification {
            stream: stream.source.clone(),
            target: stream.target.clone(),
            skipped: Some(why.to_owned()),
            ..StreamVerification::default()
        };
        out.push(if stream.keys.is_empty() {
            skip("A tabela não tem chave, e sem ela não dá para ligar as linhas dos dois lados.")
        } else if !source_able {
            skip("O conector de entrada não lista chaves.")
        } else if !destination_able {
            skip("O conector de saída não lista chaves.")
        } else {
            match one(&request, stream, &cancel).await? {
                Some(result) => result,
                None => skip("A chave não vem de uma coluna da origem que dê para listar."),
            }
        });
    }
    Ok(out)
}

async fn one(
    request: &VerifyRequest,
    stream: &StreamSpec,
    cancel: &CancellationToken,
) -> Result<Option<StreamVerification>> {
    let program = Program::new(&stream.source, &stream.keys, &request.spec.steps, &request.mask_key, true)?;
    let options = Config::from_values(request.spec.source_options.clone());
    let sample = tokio::select! {
        () = cancel.cancelled() => return Err(cancelled()),
        s = request.source.sample(&request.source_config, &options, &stream.source, 1) => s?,
    };
    let roots = program.roots_for(&sample.schema())?;
    if roots.is_empty() {
        return Ok(None);
    }
    let removes = program.removes_rows();
    let source = Side {
        driver: request.source.clone(),
        config: request.source_config.clone(),
        options,
        object: stream.source.clone(),
        columns: roots,
        keys: stream.keys.clone(),
        program: Some(Arc::new(program)),
    };
    let destination = Side {
        driver: request.destination.clone(),
        config: request.destination_config.clone(),
        options: Config::default(),
        object: stream.target.clone(),
        columns: stream.keys.clone(),
        keys: stream.keys.clone(),
        program: None,
    };
    let (left, right) = tokio::try_join!(source.totals(cancel), destination.totals(cancel))?;
    let ((left, lost), (right, _)) = (left, right);
    let count = |side: &[Bucket]| side.iter().map(|b| b.count).sum::<u64>();
    let mut result = StreamVerification {
        stream: stream.source.clone(),
        target: stream.target.clone(),
        source_rows: count(&left) + lost,
        destination_rows: count(&right),
        missing: lost,
        ..StreamVerification::default()
    };
    let different: Vec<usize> = (0..BUCKETS).filter(|i| left[*i] != right[*i]).collect();
    let mut start = 0;
    while start < different.len() {
        let mut size = 0;
        let mut end = start;
        while end < different.len() && (end == start || size + left[different[end]].count <= ROUND) {
            size += left[different[end]].count;
            end += 1;
        }
        let mut chosen = vec![false; BUCKETS];
        different[start..end].iter().for_each(|i| chosen[*i] = true);
        compare(&source, &destination, chosen.into(), &mut result, cancel).await?;
        start = end;
    }
    if removes && result.missing > 0 {
        result.note = Some(format!(
            "{} linhas da origem não estão no destino. Uma etapa tira linhas de propósito, e por isso elas não contam \
             como diferença.",
            result.missing
        ));
        result.missing = 0;
        result.missing_keys.clear();
    }
    Ok(Some(result))
}

type Counts = HashMap<Hash, u32, RandomState>;

/// Compara chave por chave os baldes escolhidos.
async fn compare(
    source: &Side,
    destination: &Side,
    chosen: Arc<[bool]>,
    result: &mut StreamVerification,
    cancel: &CancellationToken,
) -> Result<()> {
    let picked = chosen.clone();
    let wanted = source
        .scan(cancel, Counts::default(), move |_, counts, keys| {
            for hash in keys.hashes.iter().flatten().filter(|h| picked[bucket_of(h)]) {
                *counts.entry(*hash).or_default() += 1;
            }
            true
        })
        .await?;
    let room = EXAMPLES - result.extra_keys.len();
    let start = (wanted, 0_u64, Vec::new());
    let (left, extra, extra_keys) = destination
        .scan(cancel, start, move |side, (counts, extra, examples), keys| {
            for (row, hash) in keys.hashes.iter().enumerate() {
                let Some(hash) = hash.as_ref().filter(|h| chosen[bucket_of(h)]) else { continue };
                match counts.get_mut(hash) {
                    Some(n) if *n > 1 => *n -= 1,
                    Some(_) => _ = counts.remove(hash),
                    None => {
                        *extra += 1;
                        if examples.len() < room {
                            examples.push(side.text(&keys.texts, row));
                        }
                    }
                }
            }
            true
        })
        .await?;
    result.extra += extra;
    result.extra_keys.extend(extra_keys);
    result.missing += left.values().map(|n| u64::from(*n)).sum::<u64>();
    let room = (EXAMPLES - result.missing_keys.len()).min(left.len());
    if room > 0 {
        // Só o código ficou guardado. Outra leitura acha o texto dos exemplos e para assim que completa.
        let found = source
            .scan(cancel, (left, Vec::new()), move |side, (left, examples), keys| {
                for (row, hash) in keys.hashes.iter().enumerate() {
                    if examples.len() < room && hash.as_ref().is_some_and(|h| left.remove(h).is_some()) {
                        examples.push(side.text(&keys.texts, row));
                    }
                }
                examples.len() < room
            })
            .await?;
        result.missing_keys.extend(found.1);
    }
    Ok(())
}

/// Um destino pode guardar uma data com fuso como texto, e aí o `Z` do fim fica. `canonical` tira o `Z` só de uma data:
/// na entrega, dois textos que diferem nele são duas linhas.
fn without_zone(texts: StringArray) -> StringArray {
    // 2026-05-10T12:00:00.000000Z
    let zoned = |v: &str| v.len() == 27 && v.ends_with('Z') && v.as_bytes()[10] == b'T' && v.as_bytes()[19] == b'.';
    if !texts.iter().flatten().any(zoned) {
        return texts;
    }
    texts.iter().map(|v| v.map(|v| if zoned(v) { &v[..26] } else { v })).collect()
}
