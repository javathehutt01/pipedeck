# Pipelines

Um pipeline liga uma entrada a uma saída e aplica etapas no caminho.

## Criar

1. Crie os dois conectores em **Conectores**, ou crie durante o assistente.
2. Escolha **Criar pipeline**.
3. **Entrada:** escolha o conector, as tabelas e o modo, contínuo ou batch.
4. **Saída:** escolha o conector e o nome de cada tabela no destino.
5. **Transformação:** monte as etapas e olhe a prévia, com registros reais. Você pode pular este passo.
6. **Revisar:** leia as conferências e escolha **Criar e iniciar**.

Um item vermelho na conferência impede o início e diz como resolver. Um item amarelo não impede.

A **chave** identifica cada linha no destino. Ela vem da chave primária da origem.
Sem chave, o destino só acrescenta linhas: uma alteração vira outra linha.

## Contínuo ou batch

| | Contínuo | Batch |
|---|---|---|
| O que faz | copia o que existe e depois segue cada mudança | copia tudo, para e espera |
| Quando uma mudança chega | em menos de um segundo, entre bancos | na próxima carga |
| Exclusões | chegam pelo log, quando a origem tem um; as perdidas saem com **Refletir exclusões** | saem com **Refletir exclusões** |
| O que a entrada precisa | o log de replicação | só leitura |

No contínuo, uma mudança depois de uma pausa sai na hora. Com muitas mudanças, elas saem juntas a cada 0,2 segundo.
Arquivos e BigQuery juntam por até um minuto, porque cada entrega deles custa caro.

Escolha contínuo quando o destino precisa estar em dia.
Escolha batch quando uma cópia por dia basta ou quando o banco não aceita o contínuo.

### Agendar um batch

A agenda é uma expressão cron de cinco campos, com um fuso. A tela escreve a expressão em português e mostra os próximos horários.

* Duas cargas precisam de pelo menos 5 minutos entre elas.
* Um horário que passa durante outra carga, ou com o servidor fora do ar, vira uma carga só.
* A primeira carga começa quando você inicia. Para mudar isso, ligue a opção de esperar o horário.
* Sem agenda, a carga só começa quando você pede.

### Refletir exclusões

Uma cópia não conta o que alguém apagou na origem.
Com esta opção, o Pipedeck apaga do destino, no fim da carga, as linhas que ela não trouxe.
Ela vale para bancos e BigQuery como saída.

No contínuo, as exclusões chegam pelo log. A opção vale quando você refaz a carga, e apaga o que saiu da origem enquanto
a posição estava perdida. Ela já começa ligada quando a entrada é um banco com log.

* O destino ganha a coluna `_pipedeck_load`, com o número da carga. Não mude essa coluna.
* Se a carga teve recusados, a limpeza não roda. Uma linha recusada não é uma linha apagada.
* Se uma tabela com mais de 100 linhas perderia mais da metade, a limpeza não roda, e a tela avisa.
* Se você liga a opção ou muda as etapas no meio de uma carga, a limpeza espera a próxima.
* A limpeza só acha as linhas gravadas com a opção ligada. Em um pipeline antigo, a primeira carga avisa que as outras
  podem continuar no destino. A verificação mostra quais são.
* A tabela já pode ter linhas antes de o pipeline gravar nela, como quando você apaga um pipeline e cria outro igual. A
  primeira carga avisa que essas linhas podem continuar no destino. Se você muda um pipeline para uma tabela assim, a
  limpeza espera a sua confirmação.
* Dois pipelines não podem gravar na mesma tabela quando um deles tem a opção ligada. A limpeza de um apagaria as linhas
  do outro. O Pipedeck não deixa criar, salvar nem iniciar.
* Uma etapa pode ter **Apagar no destino o que deixou de atender** desligado. Se ela tirou linhas da carga, a limpeza
  espera a sua confirmação.
* A deduplicação por identificador pode tirar uma linha porque outra chave trouxe o mesmo evento. Nesse caso, a limpeza
  também espera a sua confirmação.
* No contínuo, a opção precisa da cópia do que já existe. Ela não vale quando a entrada só lê o que é novo.
* O Kafka e uma pasta de arquivos podem apagar dados pela idade. A cópia não traz o que venceu, e a limpeza apaga essas
  linhas do destino. A conferência avisa.

## Acompanhar

| Aba | O que mostra |
|---|---|
| Visão geral | contas, vazão, atraso, progresso de cada tabela e cargas |
| Registros | os últimos, antes e depois das etapas |
| Fila de erros | motivo, registro, conserto, reenvio e descarte |
| Verificação | o que falta e o que sobra no destino |
| Atividade | eventos e log |
| Configuração | tudo o que você escolheu, e **Editar** |

| Situação | O que quer dizer |
|---|---|
| parado | alguém parou; a posição fica guardada |
| na fila | espera um worker com vaga |
| copiando | faz a cópia inicial ou uma carga |
| em execução | segue as mudanças |
| em espera | terminou a carga e espera a próxima |
| tentando de novo | uma falha passageira; ele volta sozinho |
| com erro | parou e precisa de você |

O **atraso** diz há quanto tempo a mudança mais antiga espera.

## Ações

| Ação | O que acontece |
|---|---|
| Parar | entrega o que está em andamento e para |
| Iniciar | segue da posição guardada |
| Executar agora | começa uma carga batch sem esperar o horário |
| Refazer a carga | copia tudo de novo, com as mesmas chaves |
| Verificar | compara as chaves dos dois lados |
| Editar | muda o pipeline; só o que mudou reinicia |
| Remover | para, apaga o que criou na origem, como o slot do Postgres, e some; as tabelas do destino ficam |

**Atenção:** no contínuo, um pipeline parado segura o log da origem. Se ele não volta mais, remova.

## Fila de erros

Um registro recusado fica guardado como saiu da origem, com o motivo e quem recusou: a entrada, uma etapa ou a saída.
Os outros registros seguem.

1. Abra a aba **Fila de erros** e leia os motivos mais comuns.
2. Se o motivo é de um registro só, corrija o valor e reenvie.
3. Se o motivo é o mesmo em muitos, corrija a etapa ou o destino e reenvie todos.
4. Se o registro não serve, descarte.

Se a mesma chave chega depois com um valor mais novo, o registro antigo vira **superado**. Ele não pode mais voltar por cima do novo.

O pipeline para quando a fila passa do limite, que começa em 10.000 registros. Mude o limite na configuração.

## Verificar

A verificação lê as chaves dos dois lados e mostra o que falta e o que sobra. Peça quando quiser ou escolha um intervalo.
Ela não compara os valores, porque as etapas mudam os valores.

Uma diferença pode ser esperada:

* um registro na fila de erros falta no destino
* um filtro tira linhas
* uma mudança que ainda está a caminho aparece como diferença

## Limitar a vazão

Na configuração, limite os bytes por segundo da leitura e da gravação. A mudança vale na hora, sem reiniciar.
Use o limite de leitura para proteger a origem durante a primeira cópia.
