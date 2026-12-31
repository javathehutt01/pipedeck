import type { SourceLeftovers } from "../lib/api-types";
import { Card, Code, PageHeader } from "./base";

/** Leftovers mostra o que o Pipedeck não pôde limpar na entrada e o comando de cada coisa. */
export function Leftovers({ name, back, leftovers }: { name: string; back: [string, string]; leftovers: SourceLeftovers[] }) {
  return (
    <>
      <PageHeader back={back} title={`${name} foi apagado`} text="A entrada não respondeu, e isto pode ter ficado nela. Rode cada comando lá quando ela voltar." />
      {leftovers.map(({ connector, items }) => (
        <Card key={connector.id} title={connector.name}>
          {items.map((item) => (
            <div key={item.what + item.name} className="stack">
              <p>{item.what} <code className="break">{item.name}</code></p>
              <Code text={item.command} />
            </div>
          ))}
        </Card>
      ))}
      <p className="muted small">Estes comandos também ficam na Auditoria.</p>
    </>
  );
}
