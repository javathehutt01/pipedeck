---
name: ste100-pt-br
description: Escreve e revisa documentação técnica em português simplificado, com regras inspiradas no ASD-STE100. Use ao criar, alterar ou revisar qualquer arquivo .md deste repositório, texto de interface, mensagem de erro ou nota de versão. Inclui um linter determinístico.
---

# Português técnico simplificado

Regras inspiradas no ASD-STE100, o inglês simplificado dos manuais de aviação.
Esta skill não é a norma oficial. O objetivo é um só: quem lê às três da manhã,
com o alerta tocando, entende na primeira leitura.

## Fluxo

1. Leia o texto inteiro. Anote os termos do domínio que ele usa.
2. Confira os termos no [vocabulário](../../../docs/design.md). Use o termo que está lá.
3. Reescreva com as regras abaixo.
4. Rode o linter: `python3 .claude/skills/ste100-pt-br/scripts/lint.py <arquivos>`.
5. Corrija os erros. Avalie os avisos um por um.
6. Confira se cada comando, caminho e nome de campo existe no código.

## Palavras

1. Uma palavra tem um sentido. Um sentido tem uma palavra.
2. Prefira a palavra curta: "usar", "fazer", "para".
3. Termo técnico fica na forma que o mercado usa: `offset`, `lag`, `sink`.
   Explique o termo na primeira vez.
4. Não empilhe substantivos. Escreva "o tempo máximo da conexão".
5. Corte advérbio e adjetivo que não mudam o fato.

## Frases

6. Instrução tem até 20 palavras. Explicação tem até 25.
7. Cada frase tem uma ideia. Cada instrução tem uma ação.
8. Use voz ativa e sujeito claro: "O motor grava o checkpoint".
9. Use o presente para o que o sistema faz. Use o imperativo para o que a pessoa faz.
10. Ponha a condição antes da ação: "Se o disco encher, aumente o volume."
11. Mantenha artigos e conectivos. Texto curto não é telegrama.

## Parágrafos

12. Um parágrafo tem um assunto e até 5 frases. O assunto vem na primeira.
13. Sequência vira lista numerada. Opções viram lista com marcador.
14. Comparação com dois critérios ou mais vira tabela.
15. O aviso vem antes do passo que ele protege.
16. Todo número tem unidade e contexto: "espera até 2 s por conexão".

## Estilo

- Use a acentuação completa.
- Trate a pessoa por "você".
- Não use travessão, emoji nem caixa alta para dar ênfase.
- Não diga que algo é "fácil", "óbvio" ou "simples".

## Limites da revisão

- Não mude em silêncio o que o texto afirma. Aponte a dúvida técnica a quem pediu.
- Não apague número, exemplo ou aviso.
- Não invente comando, campo ou resultado de teste.

## O que o linter confere

| Regra | Nível |
|---|---|
| Frase com mais de 25 palavras | erro |
| Travessão, meia-risca ou emoji | erro |
| Palavra da lista de termos proibidos | erro |
| Parágrafo com mais de 5 frases | aviso |
| Voz passiva provável | aviso |
| Gerúndio em cadeia | aviso |

O linter ignora blocos de código, código em linha, URLs e o cabeçalho YAML.
