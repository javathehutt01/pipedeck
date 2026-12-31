//! A porta HTTP: quantas conexões cabem e quanto tempo uma pode ficar calada.
//!
//! O `axum::serve` não tem prazo para o cabeçalho nem limite de conexões. Sem isto, qualquer um abriria conexões que não
//! pedem nada até acabarem os descritores de arquivo, e os pipelines do mesmo processo também precisam deles.

use std::{
    io,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
    time::Duration,
};

use axum::serve::{Listener, ListenerExt, TapIo};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, Sleep, sleep_until},
};

/// Conexões abertas em uma porta. Cabem as telas do canal ao vivo e ainda sobra lugar no limite comum de 1.024 arquivos.
const PLACES: usize = 800;
/// Da conexão até a primeira resposta. A rota mais lenta responde em 60 s.
const FIRST: Duration = Duration::from_secs(90);
/// Entre duas respostas. O balanceador do Google guarda uma conexão por 600 s e espera que o servidor guarde por mais.
const IDLE: Duration = Duration::from_secs(650);

pub struct Door {
    listener: TcpListener,
    places: Arc<Semaphore>,
    first: Duration,
    idle: Duration,
}

/// `TapIo` está aqui só porque o axum entrega o endereço de quem chama para ele, e não para um tipo de fora.
pub fn door(listener: TcpListener) -> TapIo<Door, fn(&mut Quiet)> {
    with(listener, PLACES, FIRST, IDLE)
}

fn with(listener: TcpListener, places: usize, first: Duration, idle: Duration) -> TapIo<Door, fn(&mut Quiet)> {
    Door { listener, places: Arc::new(Semaphore::new(places)), first, idle }.tap_io(|_| {})
}

impl Listener for Door {
    type Io = Quiet;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Quiet, SocketAddr) {
        let place = match self.places.clone().try_acquire_owned() {
            Ok(place) => Some(place),
            Err(_) => {
                tracing::warn!("a porta HTTP está cheia; as próximas conexões esperam");
                // Ninguém fecha este semáforo.
                self.places.clone().acquire_owned().await.ok()
            }
        };
        let (stream, address) = Listener::accept(&mut self.listener).await;
        let timer = Box::pin(sleep_until(Instant::now() + self.first));
        (Quiet { stream, timer, answered: false, first: self.first, idle: self.idle, _place: place }, address)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }
}

/// Uma conexão que se fecha quando fica calada.
pub struct Quiet {
    stream: TcpStream,
    timer: Pin<Box<Sleep>>,
    answered: bool,
    first: Duration,
    idle: Duration,
    _place: Option<OwnedSemaphorePermit>,
}

impl Quiet {
    fn wrote(&mut self) {
        self.answered = true;
        self.timer.as_mut().reset(Instant::now() + self.idle);
    }
}

impl AsyncRead for Quiet {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        if let Poll::Ready(done) = Pin::new(&mut self.stream).poll_read(cx, buf) {
            // Antes da primeira resposta, ler não estica o prazo: senão, um byte de vez em quando seguraria a conexão.
            let until = Instant::now() + self.first;
            if self.answered && buf.filled().len() > before && self.timer.deadline() < until {
                self.timer.as_mut().reset(until);
            }
            return Poll::Ready(done);
        }
        ready!(self.timer.as_mut().poll(cx));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl AsyncWrite for Quiet {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let done = ready!(Pin::new(&mut self.stream).poll_write(cx, buf));
        self.wrote();
        Poll::Ready(done)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let done = ready!(Pin::new(&mut self.stream).poll_write_vectored(cx, bufs));
        self.wrote();
        Poll::Ready(done)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use axum::{Router, extract::ConnectInfo, routing::get};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        time::timeout,
    };

    use super::*;

    const SHORT: Duration = Duration::from_millis(300);
    const LONG: Duration = Duration::from_secs(5);

    async fn serve(places: usize, first: Duration, idle: Duration) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("porta");
        let address = listener.local_addr().expect("endereço");
        let router = Router::new().route("/", get(async |ConnectInfo(a): ConnectInfo<SocketAddr>| a.ip().to_string()));
        let service = router.into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(with(listener, places, first, idle), service).await });
        address
    }

    /// Manda o texto e espera o servidor fechar. `None`: ele não fechou a tempo.
    async fn until_closed(address: SocketAddr, text: &str, patience: Duration) -> Option<String> {
        let mut stream = TcpStream::connect(address).await.expect("conecta");
        stream.write_all(text.as_bytes()).await.expect("manda");
        let mut answer = Vec::new();
        timeout(patience, stream.read_to_end(&mut answer)).await.ok()?.ok()?;
        Some(String::from_utf8_lossy(&answer).into_owned())
    }

    #[tokio::test]
    async fn uma_conexao_que_nao_pede_nada_se_fecha() {
        let address = serve(10, SHORT, LONG).await;
        for text in ["", "GET / HTTP/1.1\r\nHost: localhost\r\nX-A: 1"] {
            assert!(until_closed(address, text, LONG).await.is_some(), "{text:?} segurou a conexão");
        }
    }

    #[tokio::test]
    async fn quem_ja_teve_resposta_ganha_o_prazo_maior() {
        let address = serve(10, SHORT, SHORT * 4).await;
        let ask = "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        assert_eq!(until_closed(address, ask, SHORT * 2).await, None);
        let answer = until_closed(address, ask, LONG).await.expect("fecha depois");
        assert!(answer.starts_with("HTTP/1.1 200") && answer.ends_with("127.0.0.1"), "{answer}");
    }

    #[tokio::test]
    async fn a_porta_cheia_atende_de_novo_quando_um_lugar_volta() {
        let address = serve(2, LONG, LONG).await;
        let held = [TcpStream::connect(address).await.expect("1"), TcpStream::connect(address).await.expect("2")];
        let ask = "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        assert_eq!(until_closed(address, ask, SHORT).await, None, "o limite não valeu");
        drop(held);
        assert!(until_closed(address, ask, LONG).await.expect("responde").starts_with("HTTP/1.1 200"));
    }
}
