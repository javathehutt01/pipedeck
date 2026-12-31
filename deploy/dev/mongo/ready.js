// O healthcheck do contêiner. Na primeira vez, cria o replica set e os dados de exemplo.
try {
  rs.status();
} catch (e) {
  if (e.codeName !== "NotYetInitialized") throw e;
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongo:27017" }] });
}
if (!db.hello().isWritablePrimary) quit(1);

const shop = db.getSiblingDB("loja");
// O último passo é o marcador: uma queda no meio refaz a carga com os mesmos _id.
if (!shop.preparo.findOne({ _id: "avaliacoes" })) {
  const texts = ["Chegou antes do prazo", "Produto igual ao da foto", "A caixa veio amassada", "Comprei de novo", "Demorou, mas veio certo"];
  const reviews = Array.from({ length: 500 }, (_, i) => ({
    updateOne: {
      filter: { _id: i + 1 },
      update: { $set: {
        pedido_id: NumberLong(i * 7 + 1),
        nota: 1 + ((i * 3) % 5),
        texto: texts[i % texts.length],
        autor: { nome: `Cliente ${i + 1}`, cidade: ["Recife", "Curitiba", "Belém"][i % 3] },
        marcas: i % 2 ? ["entrega"] : ["produto", "preço"],
        criado_em: new Date(Date.UTC(2026, 8, 1) + i * 3600_000),
      } },
      upsert: true,
    },
  }));
  shop.avaliacoes.bulkWrite(reviews);
  shop.preparo.insertOne({ _id: "avaliacoes" });
}
