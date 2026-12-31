//! Um arquivo em pedaços, a partir de uma linha. O texto é lido e descomprimido em uma thread própria, aos poucos.

use std::{
    cell::Cell as Counter,
    io::{self, BufRead, BufReader, Read},
    rc::Rc,
    sync::Arc,
    time::Duration,
};

use arrow::{
    array::{ArrayRef, RecordBatch, StringBuilder, UInt8Array},
    datatypes::{DataType, Field, Schema},
};
use bytes::Bytes;
use futures::{StreamExt, stream::BoxStream};
use object_store::{Error as StoreError, GetOptions, ObjectStoreExt};
use pipedeck_core::{
    Error, ErrorKind, Result,
    change::RESERVED_PREFIX,
    driver::Tuning,
    infer::Kind,
    learn::{self, Cells},
    model::Op,
};
use serde_json::{Value, json};
use tokio::{runtime::Handle, sync::mpsc};

use crate::{
    columns::{OP, op_of},
    conn::Store,
    folder::{File, label},
    format::{Choice, Format, Packing},
    parquet_file,
    problem::{explain, late},
};

/// Quanto tempo um arquivo pode ficar sem mandar nada.
pub const SILENCE: Duration = Duration::from_secs(60);
/// Uma linha maior que isto é uma aspa que não fechou ou um arquivo que não é de texto.
const LONGEST: usize = 64 << 20;
/// Quantas vezes seguidas um arquivo pode mudar antes de a leitura desistir. O motor espera e tenta de novo.
const CHANGES: usize = 10;
/// Quantos pedaços prontos esperam a vez, por arquivo.
const READY: usize = 2;

/// Uma linha que não serve.
#[derive(Debug, Clone)]
pub struct Broken {
    /// Contada a partir de 1, como em um editor de texto.
    pub line: u64,
    pub op: Op,
    pub record: Value,
    pub reason: String,
}

#[derive(Debug)]
pub enum Body {
    /// JSON: as colunas dependem do que os outros arquivos têm.
    Cells(Vec<(u64, Op, Cells)>),
    Columns(RecordBatch, UInt8Array),
}

#[derive(Debug)]
pub struct Piece {
    pub body: Body,
    pub broken: Vec<Broken>,
    /// Quantas linhas do arquivo já passaram, contando este pedaço.
    pub lines: u64,
    pub bytes: u64,
}

impl Piece {
    pub fn rows(&self) -> usize {
        self.broken.len()
            + match &self.body {
                Body::Cells(rows) => rows.len(),
                Body::Columns(rows, _) => rows.num_rows(),
            }
    }
}

#[derive(Debug)]
pub enum Event {
    Piece(Piece),
    /// O arquivo mudou depois da lista. O que vem agora é a versão nova, do começo.
    Changed(File),
    /// O arquivo sumiu depois da lista.
    Gone,
    End,
}

/// Por que a leitura de uma versão parou.
pub enum Stop {
    Changed,
    Gone,
    /// Quem lia desistiu.
    Dropped,
    Failed(Error),
}

impl From<Error> for Stop {
    fn from(e: Error) -> Self {
        Self::Failed(e)
    }
}

impl Stop {
    pub fn from_store(e: &StoreError, what: &str) -> Self {
        match e {
            StoreError::Precondition { .. } => Self::Changed,
            StoreError::NotFound { .. } => Self::Gone,
            e => Self::Failed(explain(e, what)),
        }
    }
}

pub type Pieces = mpsc::Sender<Result<Event>>;

/// Começa a ler um arquivo. A leitura para quando o outro lado some.
pub fn start(store: &Store, file: File, skip: u64, choice: Choice, tuning: Tuning) -> mpsc::Receiver<Result<Event>> {
    let (out, events) = mpsc::channel(READY);
    let store = store.clone();
    tokio::spawn(async move {
        if let Err(e) = follow(&store, file, skip, choice, tuning, &out).await {
            _ = out.send(Err(e)).await;
        }
    });
    events
}

async fn follow(
    store: &Store,
    mut file: File,
    mut skip: u64,
    choice: Choice,
    tuning: Tuning,
    out: &Pieces,
) -> Result<()> {
    let what = format!("ler {}", file.path);
    let mut changes = 0;
    loop {
        let end = match attempt(store, &file, skip, choice, tuning, out).await {
            Ok(()) => Event::End,
            Err(Stop::Dropped) => return Ok(()),
            Err(Stop::Failed(e)) => return Err(e),
            Err(Stop::Gone) => Event::Gone,
            Err(Stop::Changed) => match store.ask(&what, store.inner.head(&file.path)).await {
                Ok(meta) => {
                    let old = std::mem::replace(&mut file, File::answered(meta));
                    changes += 1;
                    // O serviço diz que a versão é outra e mostra a mesma, como atrás de um proxy que troca o código.
                    if file.version() == old.version() || changes > CHANGES {
                        return Err(Error::unavailable(format!("O arquivo {} não para de mudar.", file.path))
                            .with_fix(
                                "Espere o envio dele terminar. Se ele não muda, confira o proxy na frente do serviço.",
                            ));
                    }
                    skip = 0;
                    if out.send(Ok(Event::Changed(file.clone()))).await.is_err() {
                        return Ok(());
                    }
                    continue;
                }
                Err(e) if e.kind == ErrorKind::NotFound => Event::Gone,
                Err(e) => return Err(e),
            },
        };
        _ = out.send(Ok(end)).await;
        return Ok(());
    }
}

/// Lê uma versão do arquivo. Cada pedido leva o código da versão, e outra versão devolve `Changed`.
async fn attempt(
    store: &Store,
    file: &File,
    skip: u64,
    choice: Choice,
    tuning: Tuning,
    out: &Pieces,
) -> Result<(), Stop> {
    let what = format!("ler {}", file.path);
    let Some((format, packing)) = choice.of(file.path.as_ref()) else {
        // O arquivo aparece na fila de erros, e a pasta continua.
        let broken = Broken {
            line: 0,
            op: Op::Insert,
            record: json!({"_file": file.path.as_ref(), "_size": file.size}),
            reason: "O nome do arquivo não diz um formato que o Pipedeck lê. Escolha o formato nas opções da entrada."
                .into(),
        };
        if skip == 0 {
            let piece = Piece { body: Body::Cells(Vec::new()), broken: vec![broken], lines: 1, bytes: 0 };
            _ = out.send(Ok(Event::Piece(piece))).await;
        }
        return Ok(());
    };
    if format == Format::Parquet {
        return parquet_file::read(store, file, skip, tuning, out).await;
    }
    let options = GetOptions { if_match: file.etag.clone(), ..GetOptions::default() };
    let got = tokio::time::timeout(SILENCE, store.inner.get_opts(&file.path, options)).await;
    let got = got.map_err(|_| late(&what))?.map_err(|e| Stop::from_store(&e, &what))?;
    let wire =
        Wire { stream: got.into_stream(), rest: Bytes::new(), handle: Handle::current(), out: out.clone(), what };
    let (name, delimiter, out) = (label(&file.path), choice.delimiter(file.path.as_ref()), out.clone());
    let run = move || -> Result<(), Stop> {
        let unpacked: Box<dyn Read> = match packing {
            Packing::None => Box::new(wire),
            Packing::Gzip => Box::new(flate2::read::MultiGzDecoder::new(wire)),
            Packing::Zstd => Box::new(zstd::stream::read::Decoder::new(wire).map_err(|e| broken_file(&name, e))?),
        };
        let mut emit = Emit { out: &out, tuning, skip };
        let text = BufReader::with_capacity(256 << 10, unpacked);
        match format {
            Format::Csv => csv(text, delimiter, &name, &mut emit),
            _ => jsonl(text, &name, &mut emit),
        }
    };
    pipedeck_core::blocking("a leitura de um arquivo", run).await
}

/// O corpo da resposta como um arquivo comum.
struct Wire {
    stream: BoxStream<'static, object_store::Result<Bytes>>,
    rest: Bytes,
    handle: Handle,
    out: Pieces,
    what: String,
}

impl Read for Wire {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while self.rest.is_empty() {
            let next = self.handle.block_on(async {
                tokio::select! {
                    biased;
                    () = self.out.closed() => Err(io::Error::from(io::ErrorKind::BrokenPipe)),
                    next = tokio::time::timeout(SILENCE, self.stream.next()) => match next {
                        Ok(next) => next.transpose().map_err(|e| io::Error::other(explain(&e, &self.what))),
                        Err(_) => Err(io::Error::other(late(&self.what))),
                    },
                }
            })?;
            match next {
                Some(bytes) => self.rest = bytes,
                None => return Ok(0),
            }
        }
        let n = buf.len().min(self.rest.len());
        buf[..n].copy_from_slice(&self.rest.split_to(n));
        Ok(n)
    }
}

/// Um erro no meio do texto: da rede, de quem desistiu ou do próprio arquivo.
fn broken_file(name: &str, e: io::Error) -> Stop {
    if e.kind() == io::ErrorKind::BrokenPipe {
        return Stop::Dropped;
    }
    if let Some(e) = e.get_ref().and_then(|e| e.downcast_ref::<Error>()) {
        return Stop::Failed(e.clone());
    }
    Stop::Failed(
        Error::data(format!("O arquivo {name} está cortado ou corrompido."))
            .with_fix("Envie o arquivo de novo com o mesmo nome, ou tire-o da pasta."),
    )
}

/// Junta linhas em pedaços e pula as que já passaram.
struct Emit<'a> {
    out: &'a Pieces,
    tuning: Tuning,
    skip: u64,
}

impl Emit<'_> {
    fn full(&self, rows: usize, bytes: u64) -> bool {
        rows >= self.tuning.rows || bytes >= self.tuning.bytes as u64
    }
    fn send(&self, piece: Piece) -> Result<(), Stop> {
        self.out.blocking_send(Ok(Event::Piece(piece))).map_err(|_| Stop::Dropped)
    }
}

/// Lê até a quebra de linha. `Ok(None)`: o arquivo acabou. `Ok(Some(false))`: a linha passou do limite e foi pulada.
fn line(text: &mut impl BufRead, buf: &mut Vec<u8>) -> io::Result<Option<bool>> {
    buf.clear();
    let (mut any, mut long) = (false, false);
    loop {
        let chunk = text.fill_buf()?;
        if chunk.is_empty() {
            return Ok(any.then_some(!long));
        }
        any = true;
        let end = chunk.iter().position(|b| *b == b'\n');
        let take = end.unwrap_or(chunk.len());
        if long || buf.len() + take > LONGEST {
            long = true;
            buf.clear();
        } else {
            buf.extend_from_slice(&chunk[..take]);
        }
        text.consume(end.map_or(take, |e| e + 1));
        if end.is_some() {
            return Ok(Some(!long));
        }
    }
}

fn shorten(text: &[u8]) -> Value {
    String::from_utf8_lossy(&text[..text.len().min(64 << 10)]).into()
}

fn jsonl(mut text: impl BufRead, name: &str, emit: &mut Emit<'_>) -> Result<(), Stop> {
    let mut buf = Vec::new();
    let (mut rows, mut broken, mut bytes, mut number) = (Vec::new(), Vec::new(), 0_u64, 0_u64);
    loop {
        let read = line(&mut text, &mut buf).map_err(|e| broken_file(name, e))?;
        if let Some(whole) = read {
            number += 1;
            if number <= emit.skip {
                continue;
            }
            let row = buf.strip_prefix(b"\xef\xbb\xbf").filter(|_| number == 1).unwrap_or(&buf);
            bytes += buf.len() as u64 + 1;
            if !whole {
                let reason = format!("A linha {number} passa de {} MB.", LONGEST >> 20);
                broken.push(Broken { line: number, op: Op::Insert, record: json!({}), reason });
            } else if !row.trim_ascii().is_empty() {
                match learn::cells(row).and_then(operation) {
                    Ok((op, cells)) => rows.push((number, op, cells)),
                    Err(reason) => {
                        let reason = format!("Linha {number}: {reason}");
                        broken.push(Broken {
                            line: number,
                            op: Op::Insert,
                            record: json!({"_raw": shorten(row)}),
                            reason,
                        });
                    }
                }
            }
        }
        if emit.full(rows.len() + broken.len(), bytes) || (read.is_none() && number > emit.skip) {
            let body = Body::Cells(std::mem::take(&mut rows));
            emit.send(Piece { body, broken: std::mem::take(&mut broken), lines: number, bytes })?;
            bytes = 0;
        }
        if read.is_none() {
            return Ok(());
        }
    }
}

/// Separa as colunas de controle que o destino de arquivos grava.
fn operation(cells: Cells) -> Result<(Op, Cells), String> {
    let mut op = Op::Insert;
    let mut kept = Vec::with_capacity(cells.len());
    for (name, cell) in cells {
        if name == OP && cell.kind != Kind::Null {
            op = cell
                .value
                .as_str()
                .and_then(op_of)
                .ok_or_else(|| format!("A coluna {OP} tem uma operação que não existe."))?;
        }
        if !name.starts_with(RESERVED_PREFIX) {
            kept.push((name, cell));
        }
    }
    Ok((op, kept))
}

/// Conta os bytes de um registro e corta quando ele não acaba.
struct Fuse<R> {
    inner: R,
    left: Rc<Counter<usize>>,
}

impl<R: Read> Read for Fuse<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.left.set(self.left.get().checked_sub(n).ok_or(io::ErrorKind::FileTooLarge)?);
        Ok(n)
    }
}

/// Vai depois do fim do arquivo. Um registro que a contém é uma aspa que não fechou: o leitor de CSV aceita o arquivo
/// e entregaria todas as linhas seguintes dentro de um valor só.
const END: &[u8] = b"\x01fim do arquivo\x01";

/// O fim do arquivo, como um registro à parte.
fn is_end(record: &csv::ByteRecord) -> bool {
    record.len() == 1 && record.get(0) == Some(END)
}

/// O fim do arquivo caiu dentro de um valor.
fn swallows_end(record: &csv::ByteRecord) -> bool {
    let last = record.iter().next_back().unwrap_or_default();
    last.strip_suffix(b"\n").unwrap_or(last).ends_with(END)
}

/// Todas as colunas de um CSV são texto: `007` e `1.50` não viram outro valor. Um campo vazio é nulo.
fn csv(text: impl BufRead, delimiter: u8, name: &str, emit: &mut Emit<'_>) -> Result<(), Stop> {
    let left = Rc::new(Counter::new(LONGEST));
    let text = text.chain(&b"\n"[..]).chain(END).chain(&b"\n"[..]);
    // `flexible`: uma linha com campos a mais ou a menos é recusada com o número dela, e o resto continua.
    let mut reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .flexible(true)
        .has_headers(false)
        .from_reader(Fuse { inner: text, left: Rc::clone(&left) });
    let open = |near: u64| {
        let text = format!("O arquivo {name} tem uma aspa que não fecha, a partir da linha {near}.");
        Stop::Failed(Error::data(text).with_fix("Corrija o arquivo e envie de novo com o mesmo nome."))
    };
    let failed = |e: csv::Error, near: u64| match e.into_kind() {
        csv::ErrorKind::Io(e) if e.kind() == io::ErrorKind::FileTooLarge => open(near),
        csv::ErrorKind::Io(e) => broken_file(name, e),
        _ => Stop::Failed(Error::data(format!("O arquivo {name} não é um CSV, perto da linha {near}."))),
    };
    let mut record = csv::ByteRecord::new();
    if !reader.read_byte_record(&mut record).map_err(|e| failed(e, 1))? || is_end(&record) {
        return Ok(());
    }
    if swallows_end(&record) {
        return Err(open(1));
    }
    let mut names = Vec::with_capacity(record.len());
    for (at, field) in record.iter().enumerate() {
        let field = field.strip_prefix(b"\xef\xbb\xbf").filter(|_| at == 0).unwrap_or(field);
        let title = std::str::from_utf8(field).unwrap_or_default().trim().to_owned();
        if title.is_empty() || names.contains(&title) {
            return Err(Stop::Failed(
                Error::data(format!(
                    "O cabeçalho de {name} tem um nome vazio, repetido ou que não é texto, na coluna {}.",
                    at + 1
                ))
                .with_fix(
                    "A primeira linha precisa ter um nome diferente para cada coluna. Confira também o separador.",
                ),
            ));
        }
        names.push(title);
    }
    let op_at = names.iter().position(|n| n == OP);
    let visible: Vec<usize> = (0..names.len()).filter(|i| !names[*i].starts_with(RESERVED_PREFIX)).collect();
    let schema =
        Arc::new(Schema::new(visible.iter().map(|i| Field::new(&names[*i], DataType::Utf8, true)).collect::<Vec<_>>()));
    let builders = || visible.iter().map(|_| StringBuilder::new()).collect::<Vec<_>>();
    let mut columns = builders();
    let (mut ops, mut broken, mut bytes, mut number) = (Vec::new(), Vec::new(), 0_u64, 0_u64);
    let mut near = 1;
    loop {
        left.set(LONGEST);
        let more = reader.read_byte_record(&mut record).map_err(|e| failed(e, near))? && !is_end(&record);
        if more {
            number += 1;
            near = record.position().map_or(near, csv::Position::line);
            if swallows_end(&record) {
                return Err(open(near));
            }
            if number <= emit.skip {
                continue;
            }
            bytes += record.as_slice().len() as u64 + record.len() as u64;
            let op = match op_at.and_then(|i| record.get(i)).filter(|t| !t.is_empty()) {
                None => Some(Op::Insert),
                Some(text) => std::str::from_utf8(text).ok().and_then(op_of),
            };
            let mut refuse = |reason: &str| {
                let fields = record.iter().map(shorten).collect::<Vec<_>>();
                let reason = format!("Linha {near}: {reason}");
                let op = op.unwrap_or(Op::Insert);
                broken.push(Broken { line: near, op, record: json!({"_raw": fields}), reason });
            };
            if record.len() != names.len() {
                refuse(&format!("tem {} campos, e o cabeçalho tem {}.", record.len(), names.len()));
            } else if record.iter().any(|f| std::str::from_utf8(f).is_err()) {
                refuse("não é texto em UTF-8. Grave o arquivo em UTF-8.");
            } else if let Some(op) = op {
                ops.push(op as u8);
                for (builder, i) in columns.iter_mut().zip(&visible) {
                    // Já se sabe que o campo existe e é UTF-8.
                    builder.append_option(
                        record.get(*i).and_then(|f| std::str::from_utf8(f).ok()).filter(|t| !t.is_empty()),
                    );
                }
            } else {
                refuse(&format!("a coluna {OP} tem uma operação que não existe."));
            }
        }
        if emit.full(ops.len() + broken.len(), bytes) || (!more && number > emit.skip) {
            let done = std::mem::replace(&mut columns, builders());
            let arrays: Vec<ArrayRef> = done.into_iter().map(|mut b| -> ArrayRef { Arc::new(b.finish()) }).collect();
            let options = arrow::array::RecordBatchOptions::new().with_row_count(Some(ops.len()));
            let rows = RecordBatch::try_new_with_options(Arc::clone(&schema), arrays, &options).map_err(Error::from)?;
            let body = Body::Columns(rows, UInt8Array::from(std::mem::take(&mut ops)));
            emit.send(Piece { body, broken: std::mem::take(&mut broken), lines: number, bytes })?;
            bytes = 0;
        }
        if !more {
            return Ok(());
        }
    }
}
