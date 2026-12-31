//! Os limites de bytes por segundo, que mudam sem reiniciar o pipeline.

use std::num::NonZeroU32;

use governor::{DefaultDirectRateLimiter, Quota, RateLimiter};
use pipedeck_core::model::Limits;
use tokio::sync::watch;

pub struct Throttle {
    limits: watch::Receiver<Limits>,
    pick: fn(&Limits) -> u64,
    rate: Option<(NonZeroU32, DefaultDirectRateLimiter)>,
}

impl Throttle {
    pub fn new(limits: watch::Receiver<Limits>, pick: fn(&Limits) -> u64) -> Self {
        Self { limits, pick, rate: None }
    }

    /// Espera até caber `bytes` no limite. Um lote maior que um segundo de limite passa aos pedaços.
    pub async fn pay(&mut self, mut bytes: u64) {
        while bytes > 0 {
            let wanted = (self.pick)(&self.limits.borrow_and_update());
            // Acima de 4 GB/s o limite não faz diferença.
            let wanted = u32::try_from(wanted).ok().and_then(NonZeroU32::new);
            if self.rate.as_ref().map(|(rate, _)| *rate) != wanted {
                self.rate = wanted.map(|rate| (rate, RateLimiter::direct(Quota::per_second(rate))));
            }
            let Some((rate, limiter)) = &self.rate else { return };
            let part = u32::try_from(bytes).unwrap_or(u32::MAX).min(rate.get());
            let Some(cells) = NonZeroU32::new(part) else { return };
            tokio::select! {
                _ = limiter.until_n_ready(cells) => bytes -= u64::from(part),
                Ok(()) = self.limits.changed() => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;

    fn read(limit: u64) -> Limits {
        Limits { read_bytes_per_second: limit, ..Limits::default() }
    }

    #[tokio::test]
    async fn o_limite_segura_e_muda_no_meio_da_espera() {
        let (change, limits) = watch::channel(read(1000));
        let mut throttle = Throttle::new(limits, |l| l.read_bytes_per_second);
        let started = Instant::now();
        throttle.pay(1300).await; // o primeiro segundo passa direto, e o resto espera
        assert!(started.elapsed() >= Duration::from_millis(250), "{:?}", started.elapsed());
        let waiting = tokio::spawn(async move { throttle.pay(1_000_000).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!waiting.is_finished());
        change.send_replace(read(0));
        tokio::time::timeout(Duration::from_secs(1), waiting).await.unwrap().unwrap();
    }
}
