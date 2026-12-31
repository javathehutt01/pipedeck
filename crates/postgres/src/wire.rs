//! A conexão de replicação. O `tokio-postgres` não fala o modo `CopyBoth`, então este cliente fala o protocolo direto,
//! com as mensagens do `postgres-protocol`.

use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use pipedeck_core::{Error, ErrorKind, Result};
use postgres_protocol::{
    authentication::{
        md5_hash,
        sasl::{ChannelBinding, SCRAM_SHA_256, ScramSha256},
    },
    message::frontend,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    time::timeout,
};
use tokio_util::task::task_tracker::TaskTrackerToken;

use crate::{
    conn::{CONNECT, NO_IDLE_LIMIT, Settings, Stream, TEXT_FORMAT, limited},
    names::Lsn,
    problem::{RAISE, Said, dropped, from_server},
};

/// Prazo para o servidor aceitar uma mensagem curta. Passar dele quer dizer que o outro lado parou de ler.
const WRITE: Duration = Duration::from_secs(30);
/// Microssegundos entre 1970 e 2000, onde o Postgres começa a contar.
pub const EPOCH_2000: i64 = 946_684_800_000_000;

pub struct Wire {
    stream: Stream,
    input: BytesMut,
    settings: Settings,
    /// O que o servidor pede para cancelar um comando desta conexão.
    cancel: Option<(i32, i32)>,
    /// Um comando espera resposta. A replicação em si não conta: ela percebe sozinha que a conexão fechou.
    busy: bool,
    // O último campo: quem espera por ele já vê o pedido de cancelamento.
    _open: TaskTrackerToken,
}

/// O que chega durante a replicação.
#[derive(Debug)]
pub enum Event {
    /// Uma mensagem do `pgoutput`.
    Change { data: Bytes },
    /// O servidor já leu o log até aqui e não tem mais nada para mandar antes disto.
    KeepAlive { end: Lsn, reply: bool },
}

impl Wire {
    pub async fn open(settings: &Settings) -> Result<Self> {
        limited(CONNECT, "abrir a conexão de replicação", async {
            let mut wire = Self {
                stream: settings.dial().await?,
                input: BytesMut::with_capacity(64 << 10),
                settings: settings.clone(),
                cancel: None,
                busy: false,
                _open: settings.opened(),
            };
            let mut out = BytesMut::new();
            let parameters = [
                ("user", settings.user.as_str()),
                ("database", settings.database.as_str()),
                ("replication", "database"),
                ("client_encoding", "UTF8"),
                ("application_name", settings.application.as_str()),
            ];
            frontend::startup_message(parameters, &mut out)
                .map_err(|_| Error::invalid("O usuário ou o banco tem um caractere que o Postgres não aceita."))?;
            wire.send(&out).await?;
            wire.login(settings).await?;
            // O servidor escreve os valores com estas configurações, e a cópia usa as mesmas.
            wire.query(TEXT_FORMAT, "preparar a replicação").await?;
            // Enquanto a cópia usa o snapshot do slot, esta conexão fica parada.
            wire.query(NO_IDLE_LIMIT, "preparar a replicação").await?;
            Ok(wire)
        })
        .await
    }

    async fn login(&mut self, settings: &Settings) -> Result<()> {
        const WHAT: &str = "entrar no banco para replicar";
        let odd = || Error::internal("a resposta de autenticação do Postgres não foi entendida");
        let mut scram: Option<ScramSha256> = None;
        loop {
            let (tag, mut body) = self.frame(WHAT).await?;
            match tag {
                b'E' => return Err(from_server(&said(&body), WHAT)),
                b'Z' => return Ok(()),
                b'K' if body.len() == 8 => self.cancel = Some((body.get_i32(), body.get_i32())),
                b'R' if body.len() >= 4 => {
                    let mut out = BytesMut::new();
                    match (body.get_i32(), &mut scram) {
                        (0, _) => continue,
                        (3, _) => frontend::password_message(settings.password().as_bytes(), &mut out),
                        (5, _) => {
                            let salt: [u8; 4] = body.as_ref().try_into().map_err(|_| odd())?;
                            let hash = md5_hash(settings.user.as_bytes(), settings.password().as_bytes(), salt);
                            frontend::password_message(hash.as_bytes(), &mut out)
                        }
                        (10, _) => {
                            if !body.split(|b| *b == 0).any(|m| m == SCRAM_SHA_256.as_bytes()) {
                                return Err(odd());
                            }
                            let state = ScramSha256::new(settings.password().as_bytes(), ChannelBinding::unsupported());
                            let sent = frontend::sasl_initial_response(SCRAM_SHA_256, state.message(), &mut out);
                            scram = Some(state);
                            sent
                        }
                        (11, Some(state)) => {
                            state.update(&body).map_err(|_| odd())?;
                            frontend::sasl_response(state.message(), &mut out)
                        }
                        (12, Some(state)) => {
                            state.finish(&body).map_err(|_| {
                                Error::denied("O servidor não provou que conhece a senha.")
                                    .with_fix("Confira se o endereço é mesmo o do seu banco.")
                            })?;
                            continue;
                        }
                        _ => {
                            return Err(Error::invalid("O Postgres pede um tipo de login que o Pipedeck não tem.")
                                .with_fix("Use senha com scram-sha-256 no pg_hba.conf."));
                        }
                    }
                    .map_err(|_| odd())?;
                    self.send(&out).await?;
                }
                _ => {}
            }
        }
    }

    /// Um comando simples. Devolve as linhas em texto.
    pub async fn query(&mut self, sql: &str, what: &str) -> Result<Vec<Vec<Option<String>>>> {
        self.ask(sql).await?;
        let mut rows = Vec::new();
        let mut failed = None;
        loop {
            let (tag, body) = self.frame(what).await?;
            match tag {
                b'D' => rows.push(row(body)?),
                b'E' => failed = Some(from_server(&said(&body), what)),
                b'Z' => {
                    self.busy = false;
                    return failed.map_or(Ok(rows), Err);
                }
                _ => {}
            }
        }
    }

    /// Começa a receber as mudanças a partir de um ponto.
    pub async fn start(&mut self, slot: &str, from: Lsn, publication: &str) -> Result<(), Said> {
        let lost = |e: Error| Said { code: "08006".into(), message: e.message, ..Said::default() };
        let publication = crate::names::literal(&crate::names::ident(publication));
        let sql = format!(
            "START_REPLICATION SLOT {} LOGICAL {from} (proto_version '1', publication_names {publication})",
            crate::names::ident(slot)
        );
        self.ask(&sql).await.map_err(lost)?;
        let mut failed: Option<Said> = None;
        loop {
            let (tag, body) = self.frame("começar a replicação").await.map_err(lost)?;
            match tag {
                b'W' => {
                    self.busy = false;
                    return Ok(());
                }
                b'E' => failed = Some(said(&body)),
                b'Z' => {
                    self.busy = false;
                    return Err(failed.unwrap_or_default());
                }
                _ => {}
            }
        }
    }

    /// A próxima mensagem. Pode ser cancelada no meio sem perder nada: o que já chegou fica em `input`.
    pub async fn event(&mut self) -> Result<Event> {
        const WHAT: &str = "seguir o log";
        loop {
            let (tag, mut body) = self.frame(WHAT).await?;
            match tag {
                b'd' if body.first() == Some(&b'w') && body.len() >= 25 => {
                    body.advance(25);
                    return Ok(Event::Change { data: body });
                }
                b'd' if body.first() == Some(&b'k') && body.len() >= 18 => {
                    body.advance(1);
                    let end = Lsn(body.get_u64());
                    body.advance(8);
                    return Ok(Event::KeepAlive { end, reply: body.get_u8() != 0 });
                }
                b'E' => return Err(replication_problem(&said(&body))),
                b'c' | b'C' | b'Z' => return Err(dropped(WHAT)),
                _ => {}
            }
        }
    }

    /// Conta ao servidor até onde está tudo gravado. Ele pode apagar o log antes de `flushed`.
    pub async fn confirm(&mut self, flushed: Lsn, reply: bool) -> Result<()> {
        let now = chrono::Utc::now().timestamp_micros() - EPOCH_2000;
        let mut out = BytesMut::with_capacity(39);
        out.extend_from_slice(&[b'd', 0, 0, 0, 38, b'r']);
        // Gravado, no disco e aplicado: um número só. Dizer que recebeu mais do que gravou faria o servidor parar de
        // avisar quando o log anda sem mudanças nas nossas tabelas.
        for _ in 0..3 {
            out.extend_from_slice(&flushed.0.to_be_bytes());
        }
        out.extend_from_slice(&now.to_be_bytes());
        out.extend_from_slice(&[u8::from(reply)]);
        self.send(&out).await
    }

    /// Encerra com educação. A conexão fecha de qualquer jeito, então uma falha aqui não importa.
    pub async fn close(mut self) {
        let mut out = BytesMut::new();
        frontend::copy_done(&mut out);
        frontend::terminate(&mut out);
        _ = timeout(Duration::from_secs(2), async {
            self.stream.write_all(&out).await?;
            self.stream.shutdown().await
        })
        .await;
    }

    async fn ask(&mut self, sql: &str) -> Result<()> {
        self.busy = true;
        let mut out = BytesMut::new();
        frontend::query(sql, &mut out).map_err(|_| Error::internal("um comando de replicação tem um byte nulo"))?;
        self.send(&out).await
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<()> {
        const WHAT: &str = "falar com o servidor";
        match timeout(WRITE, async {
            self.stream.write_all(bytes).await?;
            self.stream.flush().await
        })
        .await
        {
            Ok(Ok(())) => Ok(()),
            _ => Err(dropped(WHAT)),
        }
    }

    async fn frame(&mut self, what: &str) -> Result<(u8, Bytes)> {
        loop {
            if self.input.len() >= 5 {
                let size = i32::from_be_bytes([self.input[1], self.input[2], self.input[3], self.input[4]]);
                let size = usize::try_from(size)
                    .ok()
                    .filter(|s| *s >= 4)
                    .ok_or_else(|| Error::internal("uma mensagem do Postgres chegou com tamanho inválido"))?;
                if self.input.len() > size {
                    let mut frame = self.input.split_to(size + 1);
                    let tag = frame[0];
                    frame.advance(5);
                    return Ok((tag, frame.freeze()));
                }
                self.input.reserve(size + 1 - self.input.len());
            }
            match self.stream.read_buf(&mut self.input).await {
                Ok(n) if n > 0 => {}
                _ => return Err(dropped(what)),
            }
        }
    }
}

impl Drop for Wire {
    fn drop(&mut self) {
        // A criação do slot espera as transações abertas na origem, e continuaria a esperar sozinha.
        if let Some((process, key)) = self.cancel.filter(|_| self.busy) {
            let settings = self.settings.clone();
            self.settings.interrupt(async move {
                let Ok(mut stream) = settings.dial().await else { return };
                let mut out = BytesMut::new();
                frontend::cancel_request(process, key, &mut out);
                _ = stream.write_all(&out).await;
                _ = stream.shutdown().await;
            });
        }
    }
}

/// O slot existe, mas o servidor já apagou o log de que ele precisa.
pub fn replication_problem(said: &Said) -> Error {
    let message = said.message.as_str();
    let lost = message.contains("can no longer get changes from replication slot")
        || message.contains("can no longer access replication slot")
        || message.contains("has been invalidated")
        || message.contains("has already been removed");
    if lost {
        return Error::position_lost("O Postgres apagou o log de que este pipeline precisava.")
            .with_fix("Refaça a carga. Para não repetir, aumente max_slot_wal_keep_size no servidor.");
    }
    let mut error = from_server(said, "seguir o log");
    if error.kind == ErrorKind::Internal && message.contains("publication") {
        error = Error::position_lost(format!("A publicação não existia quando as mudanças aconteceram: {message}."))
            .with_fix("Refaça a carga. O Pipedeck cria a publicação e o slot de novo.");
    }
    error
}

fn said(body: &[u8]) -> Said {
    let mut out = Said::default();
    for field in body.split(|b| *b == 0) {
        let Some((kind, text)) = field.split_first() else { break };
        let text = String::from_utf8_lossy(text).into_owned();
        match kind {
            b'C' => out.code = text,
            b'M' => out.message = text,
            b'c' => out.column = Some(text),
            b'n' => out.constraint = Some(text),
            b'R' => out.raised = text == RAISE,
            _ => {}
        }
    }
    out
}

fn row(mut body: Bytes) -> Result<Vec<Option<String>>> {
    let odd = || Error::internal("uma linha do Postgres chegou incompleta");
    if body.len() < 2 {
        return Err(odd());
    }
    (0..body.get_u16())
        .map(|_| {
            if body.len() < 4 {
                return Err(odd());
            }
            let Ok(size) = usize::try_from(body.get_i32()) else { return Ok(None) };
            if body.len() < size {
                return Err(odd());
            }
            Ok(Some(String::from_utf8_lossy(&body.split_to(size)).into_owned()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn le_o_erro_do_servidor() {
        let said = said(b"SERROR\0C55000\0Mcan no longer get changes from replication slot \"x\"\0\0");
        assert_eq!(said.code, "55000");
        assert_eq!(replication_problem(&said).kind, ErrorKind::PositionLost);
    }

    #[test]
    fn linha_cortada_e_erro() {
        assert_eq!(
            row(Bytes::from_static(b"\0\x02\0\0\0\x01a\xff\xff\xff\xff")).expect("linha"),
            vec![Some("a".into()), None]
        );
        assert!(row(Bytes::from_static(b"\0\x01\0\0\0\x05a")).is_err());
    }
}
