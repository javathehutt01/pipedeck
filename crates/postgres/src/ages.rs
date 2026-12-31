//! A idade de uma linha: `xmin` diz qual transação escreveu esta versão dela.
//!
//! `xmin` tem 32 bits e dá a volta, e o número de uma transação em [`horizon`] tem 64. A distância a partir de um ponto
//! conhecido vale enquanto menos de 2³² transações passaram dele. Uma linha congelada continua com o `xmin` que tinha,
//! então ela não some da conta. Uma linha bem mais velha pode cair dentro da janela por acaso, e isso só a relê.

use pipedeck_core::Result;

use crate::{conn::Session, problem::explain};

const TURN: u64 = 1 << 32;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Horizon {
    /// Toda transação antes desta já terminou, e o snapshot da sessão mostra o que ela fez.
    pub low: u64,
    /// O snapshot não mostra nada desta em diante.
    pub high: u64,
}

pub async fn horizon(session: &Session) -> Result<Horizon> {
    const WHAT: &str = "ler o snapshot";
    // O nome antigo destas funções existe em todas as versões, e elas funcionam em uma réplica.
    let sql = "SELECT txid_snapshot_xmin(s), txid_snapshot_xmax(s) FROM txid_current_snapshot() s";
    let rows = session.rows(WHAT, sql, &[]).await?;
    let read = |at| rows.first().map_or(Ok(0_i64), |r| r.try_get(at)).map_err(|e| explain(&e, WHAT));
    Ok(Horizon { low: read(0)?.unsigned_abs(), high: read(1)?.unsigned_abs() })
}

/// Um ponto que todo snapshot aberto depois desta chamada já mostra: o que é mais velho entrou nele, se ficou neste banco.
///
/// O `xmin` do snapshot serviria, mas conta as transações de todos os bancos do servidor. Uma transação antiga em outro
/// banco faria uma cópia retomada reler quase tudo.
pub async fn floor(session: &Session) -> Result<u64> {
    // Na dúvida sobre o dono de uma transação, ela conta. Uma transação de dentro tem um número maior que a de fora.
    let sql = "SELECT COALESCE((SELECT min(x) FROM txid_snapshot_xip(s) x WHERE NOT EXISTS ( \
                 SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid \
                   JOIN pg_database d ON d.oid = a.datid AND d.datname <> current_database() \
                 WHERE l.locktype = 'transactionid' AND l.mode = 'ExclusiveLock' AND l.granted \
                   AND l.transactionid::text::int8 = x % 4294967296)), txid_snapshot_xmax(s)) \
               FROM txid_current_snapshot() s";
    session.value::<i64>("ler as transações abertas", sql, &[]).await.map(i64::unsigned_abs)
}

/// Quantas transações depois de `since` a linha foi escrita.
pub fn distance(xmin: &str, since: u64) -> String {
    distance_from(xmin, since % TURN)
}

/// O mesmo, com o ponto em uma expressão de SQL.
pub fn distance_from(xmin: &str, low: impl std::fmt::Display) -> String {
    format!("(({xmin}::text::int8 - {low} + {TURN}) % {TURN})")
}

/// Quantas transações passaram desde `since`. `None`: a conta não vale mais, porque passaram demais ou porque o servidor
/// voltou no tempo.
pub fn span(since: u64, now: Horizon) -> Option<u64> {
    now.high.checked_sub(since).filter(|s| *s < TURN)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_conta_so_vale_por_uma_volta_e_para_a_frente() {
        let now = |high| Horizon { low: high, high };
        assert_eq!(span(TURN - 6, now(TURN + 10)), Some(16));
        assert_eq!(span(5, now(5)), Some(0));
        assert_eq!(span(5, now(TURN + 5)), None);
        assert_eq!(span(6, now(5)), None);
        assert_eq!(distance("t.xmin", TURN * 3 + 7), "((t.xmin::text::int8 - 7 + 4294967296) % 4294967296)");
    }
}
