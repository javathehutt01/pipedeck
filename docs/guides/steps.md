# Etapas e SQL

Uma etapa muda os dados no caminho. As etapas rodam na ordem em que você as põe.
A prévia aplica todas a registros reais da entrada, sem gravar nada, e destaca o que mudou.

## As etapas

| Grupo | Etapa | O que faz |
|---|---|---|
| Limpar | Remover duplicados | descarta um registro igual ao último da mesma chave |
| Limpar | Limpar texto | tira espaços, muda a caixa e padroniza CPF, CNPJ, CEP, telefone e número brasileiro |
| Limpar | Preencher vazios | põe um valor padrão na coluna vazia |
| Formatar | Converter tipo | muda o tipo de uma coluna |
| Formatar | Renomear colunas, Selecionar colunas | muda nomes e tira colunas |
| Formatar | Desaninhar documento | transforma os campos de um JSON em colunas de texto |
| Formatar | Calcular coluna | cria uma coluna com uma expressão |
| Formatar | Definir esquema | dá um tipo fixo a cada coluna, em origens sem tipos |
| Formatar | Consulta SQL | escolhe, calcula e filtra com um `SELECT` |
| Proteger | Mascarar dado pessoal | esconde o valor antes do destino |
| Conferir | Filtrar registros | deixa passar só o que atende a uma condição |
| Conferir | Validar regras | manda para a fila de erros o que quebra uma regra |
| Conferir | Adicionar metadados | grava de onde o registro veio, a hora e uma soma de verificação |

O catálogo, dentro do assistente, mostra um exemplo e os campos de cada uma.

Cada etapa aceita uma lista de tabelas. Vazia, ela vale para todas.

## Quando uma etapa falha

Só o registro culpado sai do caminho. Ele vai para a fila de erros como saiu da origem, com o motivo.
Você também pode escolher que a etapa pare o pipeline no primeiro erro.

* Um valor que não converte é um erro. Ele nunca vira zero, vazio nem texto cortado.
* Uma data sem separadores, como `20260131`, vira 31 de janeiro de 2026. Uma data que não existe é um erro. Para tratar o número como uma contagem
  desde 1970, escolha o tipo **de número em ms**.
* Um JSON com mais de 100 níveis vai para a fila de erros.
* Uma exclusão atravessa todas as etapas, porque só a chave dela tem valor.
* Se você renomeia ou converte a chave, a chave do destino muda junto.

## Expressões

As expressões são SQL. Um texto vai entre aspas simples. Um nome de coluna com espaço vai entre aspas duplas.
Maiúsculas e minúsculas contam no nome da coluna.

```sql
situacao = 'pago' AND valor > 100
```

```sql
CASE WHEN valor > 1000 THEN 'alto' ELSE 'normal' END
```

Além das funções de SQL, existem estas:

| Função | O que faz |
|---|---|
| `cpf_valido(texto)`, `cnpj_valido(texto)`, `email_valido(texto)` | dizem se o valor é válido |
| `formata_cpf(texto)`, `formata_cnpj(texto)` | põem a pontuação; um valor inválido vira vazio |
| `so_digitos(texto)` | tira tudo o que não é dígito |
| `sem_acentos(texto)` | tira os acentos |
| `numero_br(texto)` | troca `1.234,56` por `1234.56` |
| `campo_json(json, caminho)` | pega um valor de dentro de um JSON, como `'endereco.cidade'` |

A tela sugere as funções enquanto você escreve.

Uma expressão aceita até 1.000 operações. Um texto que ela cria pode ter até 10.000 vezes o tamanho da entrada. Os dois
limites impedem que uma expressão tome a memória dos outros pipelines.

## A etapa Consulta SQL

A tabela se chama `input` e tem as colunas que chegam nesta etapa:

```sql
SELECT id, upper(uf) AS uf, valor * quantidade AS total
FROM input
WHERE situacao <> 'rascunho'
```

A consulta olha um registro por vez. Por isso ela aceita colunas, expressões e `WHERE`, e recusa o resto:
junção, agregação, janela, ordenação, limite e subconsulta. Para isso, faça uma consulta no destino.

Traga a chave no `SELECT`. Sem ela, o destino não sabe qual linha atualizar.

## Filtros e exclusões

Um registro pode passar no filtro hoje e deixar de passar amanhã. A etapa de filtro tem a opção de apagar do destino
o que deixou de atender, e ela vem ligada. Desligada, a versão antiga fica no destino.

## Proteger dados pessoais

| Método | Resultado | Quando usar |
|---|---|---|
| Código fixo | o mesmo valor dá sempre o mesmo código | cruzar tabelas sem ver o valor |
| Mostrar só o fim | `*******7735` | conferir com a pessoa |
| Trocar por `***` | o valor some | ninguém precisa dele |

O código fixo usa uma chave derivada da chave mestra. Com outra chave mestra, os códigos mudam e deixam de cruzar com os antigos.

**Atenção:** a máscara protege o destino. A fila de erros guarda o registro como saiu da origem, sem máscara.
Para esconder dos editores, desligue **Editores veem registros** em Configurações.
