import type { ReactNode } from "react";
import { Link } from "wouter";
import { useAccess, useCatalog, useConnectors } from "../../lib/api";
import type { Field, Pipeline } from "../../lib/api-types";
import { bytes, day, formatNumber, plural } from "../../lib/format";
import { appliesTo, fromSaved } from "../../lib/spec";
import { Card, Facts, LinkButton, Loading } from "../../ui/base";
import { Summary } from "../wizard/Review";

/** ConfigTab mostra tudo o que a pessoa escolheu, nas mesmas palavras do assistente. */
export function ConfigTab({ p }: { p: Pipeline }) {
  const catalog = useCatalog().data;
  const connectors = useConnectors().data;
  const { canEdit } = useAccess();
  if (!catalog || !connectors) return <Loading rows={5} />;
  const source = connectors.find((c) => c.id === p.source.id);
  const destination = connectors.find((c) => c.id === p.destination.id);
  const options = (fields: Field[], role: "source" | "destination", values: Record<string, string>): [string, ReactNode][] =>
    fields.filter((f) => appliesTo(f, role, values, fields)).map((f) => {
      const v = values[f.name] ?? f.default;
      return [f.label, f.kind === "toggle" ? (v === "true" ? "Sim" : "Não") : (f.choices.find((c) => c.value === v)?.label ?? v)];
    });
  const sourceDriver = catalog.drivers.find((d) => d.kind === p.source.kind);
  const destinationDriver = catalog.drivers.find((d) => d.kind === p.destination.kind);
  const { limits } = p.spec;
  return (
    <div className="split">
      <div className="stack">
        <Card title="O que ele faz" text={p.spec.description} actions={canEdit && <LinkButton to={`/pipelines/${p.id}/edit`} icon="edit">Editar</LinkButton>}>
          <Summary spec={fromSaved(p.spec)} catalog={catalog} source={source} destination={destination} />
        </Card>
        <Card title="De onde e para onde" flush>
          <table className="table">
            <thead><tr><th>Na entrada</th><th>Na saída</th><th>Chave na saída</th></tr></thead>
            <tbody>{p.spec.streams.map((s) => (
              <tr key={s.source}>
                <td className="main-cell"><code className="break strong">{s.source}</code></td>
                <td data-label="Na saída"><code className="break">{s.target}</code></td>
                <td data-label="Chave na saída">{s.keys.length ? <code className="break">{s.keys.join(" + ")}</code> : <span className="muted">Sem chave, só acrescenta</span>}</td>
              </tr>
            ))}</tbody>
          </table>
        </Card>
      </div>
      <aside className="stack">
        <Card title="Opções">
          <Facts
            items={[
              ["Entrada", <Link key="s" href={`/connectors/${p.source.id}`}>{p.source.name}</Link>],
              ...options(sourceDriver?.source_options ?? [], "source", p.spec.source_options),
              ["Saída", <Link key="d" href={`/connectors/${p.destination.id}`}>{p.destination.name}</Link>],
              ...options(destinationDriver?.destination_options ?? [], "destination", p.spec.destination_options),
            ]}
          />
        </Card>
        <Card title="Limites">
          <Facts
            items={[
              ["Leitura", limits.read_bytes_per_second ? `${bytes(limits.read_bytes_per_second)} por segundo` : "Sem limite"],
              ["Gravação", limits.write_bytes_per_second ? `${bytes(limits.write_bytes_per_second)} por segundo` : "Sem limite"],
              ["Fila de erros", `Para em ${formatNumber(limits.max_dead_letters)}`],
              ["Verificação", p.spec.verify_every_hours ? `A cada ${plural(p.spec.verify_every_hours, "hora", "horas")}` : "Só a pedido"],
            ]}
          />
        </Card>
        <Card title="Identificação">
          <Facts items={[["Nome curto", <code key="c" className="break">{p.slug}</code>], ["Revisão", p.revision], ["Criado", `${day(p.created_at)} por ${p.created_by}`], ["Worker", p.status.worker]]} />
        </Card>
      </aside>
    </div>
  );
}
