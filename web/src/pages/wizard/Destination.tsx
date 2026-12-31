import { useEffect, useState } from "react";
import { Icon } from "../../art/Icon";
import { bytes, parseBytes } from "../../lib/format";
import { cannotMirror, suggestTargets } from "../../lib/spec";
import { Button, Card, Note } from "../../ui/base";
import { CatalogFields, SelectField, TextField, Toggle } from "../../ui/form";
import { PickConnector } from "./PickConnector";
import type { StepProps } from "./Wizard";

/** DestinationStep escolhe a saída, o nome de cada item nela e as opções da gravação. */
export function DestinationStep({ spec, change, catalog, source, destination, saved }: StepProps) {
  const driver = catalog.drivers.find((d) => d.kind === destination?.kind);
  const sourceDriver = catalog.drivers.find((d) => d.kind === source?.kind);
  const batch = spec.sync.mode === "batch";
  const [prefix, setPrefix] = useState("");
  const names = spec.streams.map((s) => s.target.trim());
  const blocked = cannotMirror(spec, driver);
  return (
    <div className="stack">
      <PickConnector role="destination" value={destination} locked={saved !== undefined} catalog={catalog} choose={(c) => c.id !== spec.destination_id && change({ destination_id: c.id, destination_options: {} })} />
      {destination && driver && (
        <Card title="Com que nome gravar?" text={`O nome de cada ${driver.object_name} no destino. Se não existir, o Pipedeck cria.`}>
          {spec.streams.length > 2 && (
            <form className="prefix" onSubmit={(e) => { e.preventDefault(); const names = suggestTargets(spec.streams.map((s) => s.source)); change({ streams: spec.streams.map((s) => ({ ...s, target: prefix.trim() + names.get(s.source)! })) }); }}>
              <TextField label="Pôr um começo igual em todos" optional value={prefix} change={setPrefix} placeholder="loja_" />
              <Button type="submit">Aplicar em todos</Button>
            </form>
          )}
          <ul className="targets">
            {spec.streams.map((s) => {
              const target = s.target.trim();
              const problem = !target ? "Dê um nome." : names.filter((n) => n === target).length > 1 ? "Este nome está repetido." : undefined;
              return (
                <li key={s.source}>
                  <code className="break">{s.source}</code>
                  <Icon name="arrow" size={18} />
                  <div>
                    <input className="code" aria-label={`Nome de ${s.source} no destino`} aria-invalid={problem ? true : undefined} value={s.target} spellCheck={false} onChange={(e) => change({ streams: spec.streams.map((x) => (x.source === s.source ? { ...x, target: e.target.value } : x)) })} />
                    {problem && <p className="field-error"><Icon name="warning" size={16} />{problem}</p>}
                  </div>
                </li>
              );
            })}
          </ul>
        </Card>
      )}
      {destination && driver && (
        <Card title="Opções da gravação">
          <div className="fields">
            <CatalogFields fields={driver.destination_options} role="destination" values={spec.destination_options} change={(k, v) => change({ destination_options: { ...spec.destination_options, [k]: v } })} />
            {driver.capabilities.mirror_deletes && (
              <Toggle
                label="Refletir exclusões"
                help={blocked ? `Apaga do destino o que saiu da entrada. ${blocked}` : (batch ? "Depois de uma carga completa, apaga do destino as linhas que não vieram. Se a carga teve recusados, nada é apagado."
                  : `${sourceDriver?.capabilities.reads_deletes ? "Cada exclusão já chega sozinha. A opção vale" : "Vale"} quando você copia tudo de novo: no fim, apaga do destino as linhas que não vieram. O destino ganha a coluna _pipedeck_load.`)}
                disabled={blocked !== null}
                checked={spec.sync.mirror_deletes && blocked === null}
                change={(v) => change({ sync: { ...spec.sync, mirror_deletes: v } })}
              />
            )}
            {!batch && sourceDriver?.capabilities.reads_deletes && !driver.capabilities.writes_deletes && <Note tone="warn">O {driver.label} não apaga linhas. O que for apagado na entrada continua no destino.</Note>}
            <Limits spec={spec} change={change} canVerify={driver.capabilities.verify && sourceDriver?.capabilities.verify !== false} />
          </div>
        </Card>
      )}
    </div>
  );
}

function Limits({ spec, change, canVerify }: Pick<StepProps, "spec" | "change"> & { canVerify: boolean }) {
  const set = (patch: Partial<typeof spec.limits>) => change({ limits: { ...spec.limits, ...patch } });
  return (
    <details className="advanced">
      <summary><Icon name="chevron" size={16} />Limites e verificação</summary>
      <div className="fields">
        <div className="inline-fields">
          <ByteField label="Ler no máximo, por segundo" value={spec.limits.read_bytes_per_second} change={(n) => set({ read_bytes_per_second: n })} />
          <ByteField label="Gravar no máximo, por segundo" value={spec.limits.write_bytes_per_second} change={(n) => set({ write_bytes_per_second: n })} />
        </div>
        <TextField label="Parar quando a fila de erros tiver" inputMode="numeric" value={String(spec.limits.max_dead_letters)} change={(v) => set({ max_dead_letters: Number(v.replace(/\D/g, "").slice(0, 9)) })} help="Número de registros recusados à espera. Muitos de uma vez costumam ter a mesma causa." />
        {canVerify && <SelectField label="Comparar a entrada com a saída" value={String(spec.verify_every_hours)} change={(v) => change({ verify_every_hours: Number(v) })} choices={[{ value: "0", label: "Só quando alguém pedir" }, { value: "6", label: "A cada 6 horas" }, { value: "24", label: "Uma vez por dia" }, { value: "168", label: "Uma vez por semana" }, ...([0, 6, 24, 168].includes(spec.verify_every_hours) ? [] : [{ value: String(spec.verify_every_hours), label: `A cada ${spec.verify_every_hours} horas` }])]} help="A verificação lê as chaves dos dois lados e diz o que falta e o que sobra." />}
      </div>
    </details>
  );
}

function ByteField({ label, value, change }: { label: string; value: number; change: (n: number) => void }) {
  const [text, setText] = useState(value > 0 ? bytes(value) : "");
  const bad = parseBytes(text) === null;
  // Quem saiu do passo com um texto ilegível volta a um campo em branco.
  // oxlint-disable-next-line react-hooks/exhaustive-deps
  useEffect(() => { if (value < 0) change(0); }, []);
  return (
    <TextField
      label={label}
      optional
      value={text}
      placeholder="Sem limite"
      error={bad ? "Escreva um tamanho, como 10 MB." : undefined}
      help={bad ? undefined : "Como 10 MB. Em branco, sem limite."}
      change={(v) => {
        setText(v);
        // Um limite que a tela não entendeu não pode virar "sem limite". O valor negativo segura o passo.
        change(parseBytes(v) ?? -1);
      }}
    />
  );
}
