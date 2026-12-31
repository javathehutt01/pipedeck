# Design

Regras da tela do Pipedeck. A identidade vem do cortisol.sh: a paleta roxa, as fontes e o Corti, o axolote.
Leia antes de criar ou mudar uma tela. Os valores moram em `web/src/styles/tokens.css`; componente nenhum escreve cor.

## A ideia

Quem abre o Pipedeck precisa responder a três perguntas sem clicar em nada:

1. Quais conectores existem e quais eu criei, de **entrada** e de **saída**?
2. Quais pipelines ligam uma entrada a uma saída, e o que cada um muda no caminho?
3. Está tudo bem? Se não está, o que eu faço agora?

O desenho **Entrada → Transformação → Saída** aparece sempre nesta ordem, da esquerda para a direita, com as mesmas
cores e palavras: na lista, na página do pipeline, no assistente e no mapa.

## Vocabulário

| Na tela | No código | O que é |
|---|---|---|
| Conector | `Connector` | um sistema seu, já configurado, com um lado: entrada ou saída |
| Entrada, Saída | `source`, `destination` | de onde os dados vêm e para onde vão |
| Catálogo | `DriverSpec` | os tipos de conector que existem |
| Pipeline | `Pipeline` | uma entrada, as etapas e uma saída |
| Etapa | `Step` | uma mudança nos dados, como mascarar um CPF |
| Contínuo, Batch | `continuous`, `batch` | segue as mudanças; ou copia, para e espera a hora |
| Carga | `Load` | uma leitura completa da entrada |
| Fila de erros | `DeadLetter` | os registros recusados, à espera de uma decisão |
| Atraso | `Lag` | há quanto tempo a mudança mais antiga espera |
| Verificação | `Verification` | a comparação das chaves dos dois lados |
| Admin, Editor, Leitor | `admin`, `editor`, `viewer` | os perfis |

Uma coisa tem um nome só. Não use sink, source, conexão, job, DLQ nem snapshot na tela.

## Cor

**Roxo é lugar. Quente é resposta.** O roxo diz em que parte do caminho você está. Verde, mostarda e vermelho só
aparecem quando algo mudou de estado, sempre com ícone e palavra.

| Papel | Matiz | De onde vem no cortisol |
|---|---|---|
| Entrada | índigo, 283 | serra |
| Transformação | roxo, 308 | represa |
| Saída | magenta, 333 | vila |

Cada papel tem seis tons, da mesma escada de claridade. Os três se parecem de propósito, e por isso o nome e o ícone
do lado sempre vão junto.

| Token | Claro | Escuro | Uso |
|---|---|---|---|
| `--paper` | `#ffffff` | `#271a3a` | cartão, tabela, campo |
| `--mist` | `#f6f3fb` | `#1e122e` | fundo da página |
| `--sky` | `#e9e2f6` | `#312344` | faixa de destaque, cabeçalho de tabela |
| `--ink` | `#27173b` | `#f6f3fb` | texto |
| `--ink-2` | `#5c4f70` | `#c7bbdb` | texto secundário |
| `--line` | `#d4cde1` | `#453956` | divisória |
| `--outline` | `#817595` | `#a79eb8` | contorno de controle, 3:1 |
| `--primary` | `#6d3ab6` | `#f497bd` | o botão principal, um por tela |
| `--ok` | `#2c7a58` | `#7fd1a8` | em execução, terminou bem |
| `--warn` | `#efcb5e` | `#efcb5e` | atenção; sempre campo com tinta em cima |
| `--bad` | `#b3283f` | `#ff9aa8` | com erro |
| `--mascot` | `#f497bd` | `#f497bd` | o Corti e a marca, e mais nada |

O menu lateral é `#1e122e` nos dois temas, com o item atual em roxo médio. Ele ancora a página.

Texto comum passa de 4,5:1 e contorno de controle passa de 3:1, nos dois temas.

## Forma e letra

* **Gabarito** (800) nos títulos e nos números grandes. **Atkinson Hyperlegible Next** no resto.
  **Atkinson Hyperlegible Mono** só em código, nome de coluna e valor de registro.
* Canto de 10 px em controle e 14 px em cartão. Sem sombra em cartão e sem gradiente. Quem separa é o fundo.
* Estado tem ícone, palavra e fundo. Nunca só uma bolinha.
* Número em tabela usa algarismos da mesma largura e fica à direita.

## O Corti

Ele comenta o estado da plataforma. Não é enfeite: cada pose quer dizer uma coisa.

| Pose | Arquivo | Quando |
|---|---|---|
| calmo | `calm.svg` | tudo em execução; tela de entrada |
| tenso | `tense.svg` | há algo para olhar, mas os dados seguem |
| plantão | `oncall.svg` | um pipeline parou com erro |
| lupa | `search.svg` | lista vazia, busca sem resultado, página que não existe |
| peso | `heavy.svg` | uma carga grande em andamento |

Ele aparece uma vez por tela, no máximo, na Visão geral, na entrada e em telas vazias.
Não entra em tabela, formulário, gráfico nem ao lado de um erro de campo.
A marca é a cabeça dele, com o nome ao lado. No hover, ele arregala o olho.

## Menu

```
 Visão geral
 Pipelines            (n com erro)
 Conectores
 Mapa
 Monitoramento
 ── Administração ──  (só admin)
 Pessoas e perfis     (n pedidos)
 Tokens de API
 Auditoria
 Workers
 Configurações
```

O botão **Criar pipeline** fica no topo do menu, em todas as telas, para editor e admin.
A busca (`⌘K`) acha pipeline, conector, página e ação.

## Telas

### Visão geral (`/`)

1. A faixa do topo: o Corti e uma frase, como "Tudo em dia. 3 pipelines levam dados agora." ou
   "1 pipeline parou e precisa de você.".
2. **Precisa de você:** cada pendência com o motivo e o botão que resolve. Some quando está vazia.
   O Leitor não pode resolver, e para ele o título é **Pede atenção**.
3. O caminho em números: Entradas → Pipelines → Saídas, com o total e quantos têm erro. Cada bloco abre a lista.
4. Os pipelines, em linhas `entrada → etapas → saída`, com estado, vazão e atraso.
5. A vazão de todos, com a escolha do período.

Sem nada cadastrado, a tela vira um passo a passo de três cartões: criar a entrada, criar a saída, ligar as duas.

### Conectores (`/connectors`)

Três abas com contagem: **Entradas**, **Saídas** e **Catálogo**. A aba fica no endereço.

* Entradas e Saídas são tabelas: conector, tipo, endereço, situação do último teste, pipelines que o usam.
* O catálogo é uma grade por categoria. Cada cartão diz o que o tipo lê e grava, em palavras, e tem dois botões:
  **Usar como entrada** e **Usar como saída**.
* Criar abre uma página (`/connectors/new?kind=postgres&role=source`), com o formulário à esquerda e, à direita, como
  preparar o sistema. **Testar conexão** mostra cada item conferido, com o conserto.
* A página de um conector (`/connectors/{id}`) mostra a situação, os campos, os objetos que ele oferece e os pipelines.

### Pipelines (`/pipelines`)

Uma lista com filtro por estado e busca. Cada linha desenha o caminho com os logos e os nomes dos dois lados e o número
de etapas no meio. Colunas: estado, vazão, atraso, na fila de erros.

### Criar pipeline (`/pipelines/new`)

Quatro passos, na ordem do desenho: **Entrada**, **Transformação**, **Saída**, **Revisar**. O caminho fica no topo e se
completa a cada escolha. Dá para voltar a qualquer passo sem perder nada.

1. **Entrada:** o conector, ou criar um ali mesmo; depois as tabelas, com busca e "marcar todas"; depois contínuo ou batch.
2. **Transformação:** a lista de etapas à esquerda e a prévia à direita, com registros reais antes e depois e o que
   mudou em destaque. Dá para pular: "Copiar sem mudar nada".
3. **Saída:** o conector; depois o nome de cada tabela no destino, já preenchido; depois as opções.
4. **Revisar:** o nome, já sugerido; o resumo em frases; cada conferência com o conserto; **Criar e iniciar**.

### Um pipeline (`/pipelines/{id}`)

O topo tem o nome, o estado, a frase do que está acontecendo e os botões que fazem sentido agora.
Embaixo, o caminho com as três partes, a vazão entre elas e o estado de cada uma. Clicar em uma parte leva a ela.

| Aba | O que mostra |
|---|---|
| Visão geral | contas, vazão, atraso, tabelas com progresso, cargas |
| Registros | os últimos, antes e depois |
| Fila de erros | motivo, registro, conserto, reenviar e descartar |
| Verificação | o que falta e o que sobra |
| Atividade | eventos e log |
| Configuração | tudo o que a pessoa escolheu, e **Editar** |

### Mapa (`/map`)

Três colunas: entradas, pipelines, saídas, ligadas por linhas. Passar o mouse ou focar acende o caminho inteiro.
No celular, vira uma lista agrupada por entrada.

### Administração

* **Pessoas e perfis:** pedidos de conta no topo, com aprovar e recusar. Embaixo, as pessoas, com o perfil em uma lista.
  Uma tabela diz o que cada perfil pode. Dar o perfil Admin pede uma confirmação.
* **Auditoria:** quem fez o quê, com o antes e o depois, com filtro por pessoa e por ação.
* **Workers:** cada processo, com o uso, os pipelines e o último sinal.

Quem não pode uma ação não vê o botão. Quem abre um endereço sem permissão lê qual perfil precisa e quem pode dar.

## Texto

* Frase curta, com verbo, em português do Brasil. Diga o que houve e o que fazer.
* Botão diz a ação: **Criar conector**, **Reenviar 3 registros**. Nunca "OK" nem "Enviar".
* Sem dois-pontos e sem travessão no meio de uma frase da tela. Divida em duas.
* Ação que apaga diz o que some e o que fica, e pede o nome quando não tem volta.
* Um diálogo com texto digitado, ou com um valor que só aparece uma vez, fecha só pelo botão.
* Uma decisão sobre "todos" vale para os que a pessoa viu, e não para os que chegam depois.
* Hora relativa ("há 2 min") com a hora exata no `title`. Número grande abreviado, com o exato no `title`.

## Toda tela

1. Carregando, vazia, com erro e com dado: as quatro situações existem.
2. Funciona só com teclado, com foco visível, e passa no axe.
3. Cabe em 390 px sem rolagem lateral. Tabela vira cartão.
4. Atualiza sozinha pelo canal `/stream`. Se o canal cai, a tela avisa e volta a perguntar.
5. Movimento abaixo de 300 ms, só em opacidade e transformação. Com movimento reduzido, só opacidade.
