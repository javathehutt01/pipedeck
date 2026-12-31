# Política de segurança

## Como avisar

Use o aviso privado do GitHub: aba **Security**, botão **Report a vulnerability**.
Descreva o passo a passo e a versão. Não publique a falha antes da correção.

## Versões com suporte

Só a última versão recebe correções.

## O que o Pipedeck protege

* As credenciais dos conectores ficam cifradas com AES-256-GCM, com uma chave que você guarda.
* A API não devolve segredos. Quem muda o endereço de um conector digita os segredos dele de novo.
* Segredo e valor de registro não aparecem em log, evento, métrica nem rastro.
* Cada pessoa tem um perfil: leitor, editor ou admin. Um token de API tem um perfil, e um admin pode revogar o token.
* Uma conta pedida na tela de entrada só funciona depois que um admin aprova.
* A auditoria guarda quem fez o quê, com o antes e o depois.
* A imagem roda sem root, sem shell e com o sistema de arquivos só de leitura.

## O que fica com você

* **HTTPS:** ponha um proxy com TLS na frente do servidor.
* **Chave mestra:** guarde uma cópia fora do servidor. Sem ela, ninguém abre as credenciais.
* **Banco de estado:** ele guarda a fila de erros, com o conteúdo dos registros recusados. Proteja o banco e as cópias dele.
* **Pedidos de conta:** se só a sua equipe usa o endereço, desligue os pedidos em Configurações.
* **Perfil editor:** quem edita pode apontar um conector para qualquer endereço que o Pipedeck alcança na rede.
  No Kubernetes, limite isso com `networkPolicy.egress`.
* **Métricas:** a porta de métricas não pede senha. Ela mostra nomes de pipelines. Não abra a porta para a internet.

## Confira uma imagem

O projeto ainda não publica imagens. Uma versão lançada pelo GitHub Actions sai com assinatura, SBOM e a prova de onde nasceu.
Confira assim:

```sh
cosign verify ghcr.io/javathehutt01/pipedeck:VERSAO \
  --certificate-identity-regexp '^https://github.com/javathehutt01/pipedeck/.github/workflows/release.yml@' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```
