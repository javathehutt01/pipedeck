---
name: release
description: Lança uma versão do Pipedeck, com verificação, notas, tag e verificação das imagens publicadas. Use só quando a pessoa pedir para lançar ou publicar uma versão.
argument-hint: <versão, como 2.1.0>
disable-model-invocation: true
---

# Lançar uma versão

Versão: $ARGUMENTS

1. Confira que o GitHub Actions está ligado nas configurações do repositório. Sem ele, a tag não publica nada.
2. Confira que o ramo é `main`, sem mudança pendente e com a CI verde: `gh run list --branch main --limit 3`.
3. Escolha o número. Mudança que quebra o uso atual sobe o primeiro número.
   Ponha o número em `Cargo.toml`. A publicação confere a tag, o `Cargo.toml` e o `CHANGELOG.md`, e dá o número ao chart.
4. Rode `make check audit chart terraform e2e`.
5. Escreva a seção da versão no `CHANGELOG.md`, do ponto de vista de quem usa. A página da versão usa esse texto.
6. Mostre à pessoa o resumo e peça a confirmação. Uma tag publicada não volta atrás.
7. Crie e envie a tag:

   ```sh
   git tag v<versão>
   git push origin main v<versão>
   ```

8. Acompanhe: `gh run watch`.
9. Prove o resultado:
   * abra a imagem: `docker run --rm ghcr.io/javathehutt01/pipedeck:<versão> --version`
   * confira a assinatura com o comando de `SECURITY.md`
   * renderize o chart: `helm template oci://ghcr.io/javathehutt01/charts/pipedeck --version <versão>`
10. Se a imagem pedir senha, o pacote está privado. A pessoa muda a visibilidade na página do pacote no GitHub.
