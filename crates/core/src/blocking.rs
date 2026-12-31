//! Trabalho pesado fora das threads que atendem a rede.

use crate::{Error, Result};

/// Roda `work` em uma thread própria. `what` diz o que era, como "a leitura de um arquivo".
///
/// Se `work` entra em pânico, o erro não leva o texto dele: esse texto pode citar o valor de um registro, e um erro vai
/// para a tela e para o log.
pub async fn blocking<T: Send + 'static, E: From<Error> + Send + 'static>(
    what: &str,
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, E> {
    let done = tokio::task::spawn_blocking(work).await;
    done.unwrap_or_else(|_| {
        Err(Error::internal(format!("Um defeito do Pipedeck interrompeu {what}."))
            .with_fix("O Pipedeck tenta de novo sozinho. Se acontecer sempre, avise quem cuida dele.")
            .into())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn o_texto_de_um_panico_nao_chega_ao_erro() {
        let error = blocking::<(), Error>("a leitura de um arquivo", || panic!("cpf 529.982.247-25"))
            .await
            .expect_err("pânico");
        assert_eq!(error.message, "Um defeito do Pipedeck interrompeu a leitura de um arquivo.");
        assert!(!format!("{error:?}").contains("529"));
        assert_eq!(blocking::<_, Error>("a conta", || Ok(7)).await.expect("conta"), 7);
    }
}
