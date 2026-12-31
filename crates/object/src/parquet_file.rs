//! Um Parquet, lido por partes. O cabeçalho fica no fim do arquivo, e só as colunas e os grupos da vez são baixados.

use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
};

use arrow::datatypes::Schema;
use bytes::Bytes;
use futures::{FutureExt, StreamExt, future::BoxFuture};
use object_store::{Error as StoreError, GetOptions, GetRange};
use parquet::{
    arrow::{
        ParquetRecordBatchStreamBuilder, ProjectionMask,
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions},
        async_reader::AsyncFileReader,
    },
    basic::Type as PhysicalType,
    errors::ParquetError,
    file::metadata::{ParquetMetaData, ParquetMetaDataReader},
};
use pipedeck_core::{Error, Result, driver::Tuning};
use tokio::runtime::Handle;

use crate::{
    columns::{micros, normalize},
    conn::Store,
    folder::File,
    problem::{explain, late},
    read::{Body, Broken, Event, Piece, Pieces, SILENCE, Stop},
};

const FINE: u8 = 0;
const CHANGED: u8 = 1;
const GONE: u8 = 2;

/// Pedaços de uma versão do arquivo. O Parquet faz vários pedidos, e cada um confere a versão.
#[derive(Clone)]
struct Pinned {
    store: Store,
    file: File,
    /// O leitor do Parquet embrulha os erros. O que interessa fica aqui.
    state: Arc<AtomicU8>,
    failure: Arc<std::sync::Mutex<Option<Error>>>,
}

impl Pinned {
    async fn fetch(&self, range: Range<u64>) -> parquet::errors::Result<Bytes> {
        let what = format!("ler {}", self.file.path);
        let options = GetOptions {
            if_match: self.file.etag.clone(),
            range: Some(GetRange::Bounded(range)),
            ..GetOptions::default()
        };
        let get = async { self.store.inner.get_opts(&self.file.path, options).await?.bytes().await };
        let error = match tokio::time::timeout(SILENCE * 5, get).await {
            Ok(Ok(bytes)) => return Ok(bytes),
            Ok(Err(StoreError::Precondition { .. })) => {
                self.state.store(CHANGED, Ordering::Relaxed);
                return Err(ParquetError::General("o arquivo mudou".into()));
            }
            Ok(Err(StoreError::NotFound { .. })) => {
                self.state.store(GONE, Ordering::Relaxed);
                return Err(ParquetError::General("o arquivo sumiu".into()));
            }
            Ok(Err(e)) => explain(&e, &what),
            Err(_) => late(&what),
        };
        *self.failure.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some(error.clone());
        Err(ParquetError::External(Box::new(error)))
    }
}

impl AsyncFileReader for Pinned {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        self.fetch(range).boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        _: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let size = self.file.size;
            // Quase todo cabeçalho cabe nos últimos 64 KB, e um pedido só basta.
            let reader = ParquetMetaDataReader::new().with_prefetch_hint(Some(64 << 10));
            Ok(Arc::new(reader.load_and_finish(&mut *self, size).await?))
        }
        .boxed()
    }
}

/// Descomprimir e montar colunas custa CPU: a leitura inteira fica em uma thread própria, como a dos textos.
pub async fn read(store: &Store, file: &File, skip: u64, tuning: Tuning, out: &Pieces) -> Result<(), Stop> {
    let (store, file, out, handle) = (store.clone(), file.clone(), out.clone(), Handle::current());
    let run = move || {
        handle.block_on(async {
            tokio::select! {
                biased;
                () = out.closed() => Err(Stop::Dropped),
                done = pieces(&store, &file, skip, tuning, &out) => done,
            }
        })
    };
    pipedeck_core::blocking("a leitura de um arquivo", run).await
}

async fn pieces(store: &Store, file: &File, skip: u64, tuning: Tuning, out: &Pieces) -> Result<(), Stop> {
    let (state, failure) = (Arc::new(AtomicU8::new(FINE)), Arc::default());
    let mut pinned =
        Pinned { store: store.clone(), file: file.clone(), state: Arc::clone(&state), failure: Arc::clone(&failure) };
    let explained = |_: ParquetError| {
        match state.load(Ordering::Relaxed) {
        CHANGED => Stop::Changed,
        GONE => Stop::Gone,
        _ => match failure.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take() {
            Some(e) => Stop::Failed(e),
            None => Stop::Failed(
                Error::data(format!("O arquivo {} não é um Parquet que o Pipedeck lê.", file.path)).with_fix(
                    "Confira se ele está inteiro e se a compressão é zstd, snappy, gzip ou nenhuma. Senão, tire-o da pasta.",
                ),
            ),
        },
    }
    };
    let options = ArrowReaderOptions::new();
    let nanos = ArrowReaderMetadata::load_async(&mut pinned, options.clone()).await.map_err(explained)?;
    let groups = nanos.metadata().row_groups();
    let total: i64 = groups.iter().map(|g| g.num_rows()).sum();
    let weight: i64 = groups.iter().map(|g| g.total_byte_size()).sum();
    let per_row = usize::try_from(weight / total.max(1)).unwrap_or(0).max(1);
    let rows = (tuning.bytes / per_row).clamp(1, tuning.rows);
    let offset = usize::try_from(skip).unwrap_or(usize::MAX);
    let open = |metadata: ArrowReaderMetadata| {
        ParquetRecordBatchStreamBuilder::new_with_metadata(pinned.clone(), metadata)
            .with_offset(offset)
            .with_batch_size(rows)
    };
    // O Spark grava datas em 96 bits. A leitura em microssegundos alcança todas elas. A segunda, em nanossegundos e só
    // destas colunas, diz quais perderam casas na primeira.
    let parquet = nanos.parquet_schema();
    let old: Vec<bool> = parquet.columns().iter().map(|c| c.physical_type() == PhysicalType::INT96).collect();
    let (mut stream, mut exact) = if old.contains(&true) {
        let mut leaves = old.iter().copied();
        let fields = nanos.schema().fields().iter();
        let fields = fields.map(|f| f.as_ref().clone().with_data_type(micros(f.data_type(), &mut leaves)));
        let schema = Schema::new_with_metadata(fields.collect::<Vec<_>>(), nanos.schema().metadata().clone());
        let options = options.with_schema(Arc::new(schema));
        let wide = ArrowReaderMetadata::try_new(Arc::clone(nanos.metadata()), options).map_err(explained)?;
        let roots = (0..old.len()).filter(|leaf| old[*leaf]).map(|leaf| parquet.get_column_root_idx(leaf));
        let mask = ProjectionMask::roots(parquet, roots);
        let exact = open(nanos.clone()).with_projection(mask).build().map_err(explained)?;
        (open(wide).build().map_err(explained)?, Some(exact))
    } else {
        (open(nanos).build().map_err(explained)?, None)
    };
    let mut lines = skip;
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(explained)?;
        let exact = match &mut exact {
            None => None,
            Some(exact) => match exact.next().await.transpose().map_err(explained)? {
                Some(same) if same.num_rows() == batch.num_rows() => Some(same),
                _ => return Err(Error::internal("as duas leituras de um Parquet andaram separadas").into()),
            },
        };
        let first = lines;
        lines += batch.num_rows() as u64;
        let (rows, ops, refused) = normalize(&batch, exact.as_ref())?;
        let broken = refused.into_iter().map(|r| Broken {
            line: first + r.row as u64 + 1,
            op: r.op,
            record: r.record,
            reason: r.reason,
        });
        let bytes = rows.get_array_memory_size() as u64;
        let piece = Piece { bytes, broken: broken.collect(), body: Body::Columns(rows, ops), lines };
        if out.send(Ok(Event::Piece(piece))).await.is_err() {
            return Err(Stop::Dropped);
        }
    }
    Ok(())
}
