---
name: new-connector
description: Acrescenta um tipo de conector ao Pipedeck, como entrada, saída ou os dois. Use quando a pessoa pedir suporte a um banco, fila, bucket ou serviço novo.
argument-hint: <sistema> [entrada|saída]
---

# Novo tipo de conector

Pedido: $ARGUMENTS

## Decidir

1. Leia `crates/core/src/driver.rs`. É o contrato inteiro, com as regras no topo.
2. Escolha a biblioteca. Ela precisa ser assíncrona, mantida e com licença da lista de `deny.toml`.
3. Escreva a garantia em uma frase: onde a posição fica, e por que uma entrega repetida dá o mesmo resultado.
4. Se a decisão é difícil de desfazer, registre em `docs/adr/`.

## Implementar

1. Crie `crates/<sistema>` e copie a forma do conector mais parecido. `crates/postgres` cobre entrada e saída com chave.
2. Descreva o tipo em `DriverSpec`: campos, textos, limites e o que ele sabe fazer. A tela monta o formulário sozinha.
3. No teste de conexão, confira cada permissão em um item. Cada falha diz como consertar.
4. Converta cada tipo por valor exato. O que não cabe é recusado, com o nome da coluna e sem o valor.
5. Registre o conector em `crates/server/src/drivers.rs`.
6. Desenhe a marca em `web/src/art/BrandLogo.tsx`.

## Provar

1. Teste contra o sistema de verdade, em contêiner. Leia o endereço de `PIPEDECK_TEST_<SISTEMA>`.
   Ponha o serviço em `scripts/test-services.sh`, para a CI rodar o teste também.
2. Cubra os casos que perdem dados:
   * todos os tipos, ida e volta
   * mudança durante a cópia, e queda no meio da cópia e do seguimento
   * chave que muda, linha recusada e coluna nova
   * limpeza depois da carga, e worker que perdeu a posse
3. Descreva permissões e limites em `docs/guides/connectors.md`.
4. Siga a skill `prove`.
