import { type ReactNode, useState } from "react";
import { BrandLogo } from "../art/BrandLogo";
import type { Category, DriverSpec, Role } from "../lib/api-types";
import { plain, plural } from "../lib/format";
import { Empty, SearchBox } from "./base";
import { PlaceName } from "./Flow";

const categories: [Category, string][] = [
  ["database", "Bancos de dados"],
  ["streaming", "Filas e eventos"],
  ["files", "Arquivos"],
  ["warehouse", "Análise de dados"],
];

/** DriverGrid mostra o que existe para conectar, por categoria. Cada cartão diz em palavras o que o tipo lê e grava. */
export function DriverGrid({ drivers, used, actions, role }: { drivers: DriverSpec[]; used?: (d: DriverSpec) => number; actions: (d: DriverSpec) => ReactNode; role?: Role }) {
  const [text, setText] = useState("");
  const list = drivers.filter((d) => (!role || d.roles.includes(role)) && plain(`${d.label} ${d.kind} ${d.reads} ${d.writes}`).includes(plain(text)));
  return (
    <div className="stack">
      <SearchBox label="Buscar no catálogo" placeholder="PostgreSQL, Kafka, S3…" value={text} change={setText} />
      {list.length === 0 && <Empty pose="search" title="Este sistema não está no catálogo">Procure por outro nome. O catálogo cresce a cada versão.</Empty>}
      {categories.map(([category, name]) => {
        const some = list.filter((d) => d.category === category);
        if (some.length === 0) return null;
        return (
          <section key={category} className="catalog">
            <h2>{name}</h2>
            <ul>
              {some.map((d) => {
                const n = used?.(d) ?? 0;
                return (
                  <li key={d.kind} className="card driver">
                    <div className="with-logo">
                      <BrandLogo kind={d.kind} size={44} />
                      <div>
                        <h3>{d.label}</h3>
                        {n > 0 && <p className="small muted">{plural(n, "conector criado", "conectores criados")}</p>}
                      </div>
                    </div>
                    <dl>
                      {d.roles.includes("source") && (!role || role === "source") && <div><dt><PlaceName place="source" /></dt><dd>{d.reads}</dd></div>}
                      {d.roles.includes("destination") && (!role || role === "destination") && <div><dt><PlaceName place="destination" /></dt><dd>{d.writes}</dd></div>}
                    </dl>
                    <div className="actions">{actions(d)}</div>
                  </li>
                );
              })}
            </ul>
          </section>
        );
      })}
    </div>
  );
}
