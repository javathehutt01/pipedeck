import { useState } from "react";
import { Link } from "wouter";
import { Icon } from "../art/Icon";
import { Mascot, type Pose } from "../art/Mascot";
import { FlowChart, ranges } from "../charts/Throughput";
import { type Range, useAccess, useOverview, usePipelines, useSamples } from "../lib/api";
import type { Attention, ConnectorCounts, Overview as Data, Pipeline } from "../lib/api-types";
import { plural } from "../lib/format";
import { groupOf, isMoving } from "../lib/phase";
import { Card, Choices, Count, Failure, Fix, LinkButton, Loading, Note, usePageTitle } from "../ui/base";
import { Events } from "../ui/Events";
import { type Place, places } from "../ui/Flow";
import { PipelineList } from "../ui/PipelineList";

/** Overview responde às três perguntas de quem abre: o que existe, o que está ligado e se está tudo bem. */
export default function Overview() {
  const overview = useOverview();
  const pipelines = usePipelines();
  const { canEdit } = useAccess();
  usePageTitle("Visão geral");
  if (overview.isPending || pipelines.isPending) return <><h1 className="sr-only">Visão geral</h1><Loading rows={6} /></>;
  if (!overview.data || !pipelines.data) return <><h1>Visão geral</h1><Failure error={overview.error ?? pipelines.error} retry={() => { void overview.refetch(); void pipelines.refetch(); }} /></>;
  const o = overview.data;
  if (o.pipelines.total === 0) return <FirstSteps o={o} />;
  return (
    <>
      <Banner o={o} pipelines={pipelines.data} canEdit={canEdit} />
      {o.attention.length > 0 && <Needs list={o.attention} canEdit={canEdit} />}
      <PathInNumbers o={o} pipelines={pipelines.data} />
      <Card title="Pipelines" flush actions={<LinkButton to="/pipelines" tone="quiet" small>Ver a lista completa</LinkButton>}>
        <PipelineList pipelines={worstFirst(pipelines.data).slice(0, 8)} />
      </Card>
      <Traffic />
      {o.recent.length > 0 && (
        <Card title="O que aconteceu" actions={<LinkButton to="/monitoring" tone="quiet" small>Ver toda a atividade</LinkButton>}>
          <Events events={o.recent.slice(0, 6)} link />
        </Card>
      )}
    </>
  );
}

const order = { failed: 0, running: 1, idle: 2, stopped: 3 };
const worstFirst = (list: Pipeline[]) => list.toSorted((a, b) => order[groupOf(a.status.phase)] - order[groupOf(b.status.phase)] || a.spec.name.localeCompare(b.spec.name));

/** mood escolhe a pose e a frase. O pior estado fala primeiro. Quem só lê não pode agir, e a frase não pede isso. */
function mood(o: Data, pipelines: Pipeline[], canEdit: boolean): { pose: Pose; title: string; text: string } {
  const failed = pipelines.filter((p) => p.status.phase === "failed").length;
  const moving = pipelines.filter((p) => isMoving(p.status.phase)).length;
  const copying = pipelines.filter((p) => p.status.phase === "copying").length;
  const flowing = moving === 0 ? "Nenhum pipeline leva dados agora." : `${plural(moving, "pipeline leva", "pipelines levam")} dados agora.`;
  if (failed > 0) return { pose: "oncall", title: `${plural(failed, "pipeline parou", "pipelines pararam")} com erro${canEdit ? ` e ${failed === 1 ? "precisa" : "precisam"} de você` : ""}.`, text: flowing };
  if (o.attention.some((a) => a.level === "error" || a.level === "warning")) return { pose: "tense", title: `${plural(o.attention.length, "coisa pede", "coisas pedem")} ${canEdit ? "a sua atenção" : "atenção"}.`, text: `Os dados seguem. ${flowing}` };
  if (copying > 0) return { pose: "heavy", title: copying === 1 ? "Uma carga grande está em andamento." : `${copying} cargas estão em andamento.`, text: flowing };
  return { pose: "calm", title: "Tudo em dia.", text: flowing };
}

function Banner({ o, pipelines, canEdit }: { o: Data; pipelines: Pipeline[]; canEdit: boolean }) {
  const m = mood(o, pipelines, canEdit);
  return (
    <header className="banner">
      <Mascot pose={m.pose} height={m.pose === "oncall" ? 168 : 148} />
      <div className="grow">
        <p className="banner-page">Visão geral</p>
        <h1>{m.title}</h1>
        <p>{m.text}</p>
      </div>
      <dl className="banner-number">
        <dt>Registros entregues hoje</dt>
        <dd><Count n={o.delivered_today} /></dd>
      </dl>
    </header>
  );
}

function Needs({ list, canEdit }: { list: Attention[]; canEdit: boolean }) {
  return (
    <section className="needs" aria-labelledby="needs">
      <h2 id="needs">{canEdit ? "Precisa de você" : "Pede atenção"}</h2>
      <ul>
        {list.map((a) => (
          <li key={`${a.link}${a.title}`}>
            <Note tone={a.level === "error" ? "bad" : "warn"} title={a.title} actions={<LinkButton to={a.link} small>{actionFor(a.link)}</LinkButton>}>
              <p className="break">{a.message}</p>
              {a.fix && <Fix text={a.fix} />}
            </Note>
          </li>
        ))}
      </ul>
    </section>
  );
}

/** actionFor dá nome ao botão pelo lugar aonde ele leva. */
function actionFor(link: string): string {
  if (link.endsWith("/errors")) return "Ver a fila de erros";
  if (link.endsWith("/verification")) return "Ver a verificação";
  if (link.startsWith("/pipelines/")) return "Abrir o pipeline";
  if (link.startsWith("/connectors/")) return "Abrir o conector";
  if (link.startsWith("/users")) return "Ver os pedidos";
  if (link.startsWith("/workers")) return "Ver os workers";
  return "Resolver";
}

function PathInNumbers({ o, pipelines }: { o: Data; pipelines: Pipeline[] }) {
  const failed = pipelines.filter((p) => groupOf(p.status.phase) === "failed").length;
  const ends = (c: ConnectorCounts) => [
    c.failing > 0 && { bad: true, text: `${c.failing} sem conexão` },
    c.unused > 0 && { bad: false, text: `${c.unused} sem uso` },
  ].filter((x) => x !== false);
  const blocks: { place: Place; to: string; n: number; name: string; notes: { bad: boolean; text: string }[]; calm: string }[] = [
    { place: "source", to: "/connectors", n: o.sources.total, name: o.sources.total === 1 ? "Entrada" : "Entradas", notes: ends(o.sources), calm: "Todas em uso" },
    { place: "transform", to: "/pipelines", n: o.pipelines.total, name: o.pipelines.total === 1 ? "Pipeline" : "Pipelines", notes: failed > 0 ? [{ bad: true, text: `${failed} com erro` }] : [], calm: "Nenhum com erro" },
    { place: "destination", to: "/connectors?tab=destination", n: o.destinations.total, name: o.destinations.total === 1 ? "Saída" : "Saídas", notes: ends(o.destinations), calm: "Todas em uso" },
  ];
  return (
    <nav className="path" aria-label="O caminho em números">
      {blocks.map((b, i) => (
        <div key={b.place} className="path-item">
          {i > 0 && <Icon name="arrow" size={26} />}
          <Link href={b.to} className="path-block weave" data-role={b.place}>
            <span className="path-name"><Icon name={i === 1 ? "pipelines" : places[b.place].icon} size={20} />{b.name}</span>
            <strong>{b.n}</strong>
            <span className="path-notes">
              {b.notes.length === 0 ? b.calm : b.notes.map((n) => <span key={n.text} className={n.bad ? "path-bad" : undefined}>{n.bad && <Icon name="warning" size={14} />}{n.text}</span>)}
            </span>
          </Link>
        </div>
      ))}
    </nav>
  );
}

function Traffic() {
  const [range, setRange] = useState<Range>("1h");
  const samples = useSamples(range);
  return (
    <Card title="Vazão de todos os pipelines" actions={<Choices label="Período" value={range} change={setRange} options={ranges} />}>
      {samples.error && !samples.data ? <Failure error={samples.error} retry={() => void samples.refetch()} /> : !samples.data ? <Loading rows={4} /> : <FlowChart samples={samples.data} stale={samples.isPlaceholderData} />}
    </Card>
  );
}

/** FirstSteps ensina o caminho para quem ainda não ligou nada. O passo da vez tem o botão principal. */
function FirstSteps({ o }: { o: Data }) {
  const { canEdit } = useAccess();
  const hasSource = o.sources.total > 0;
  const hasDestination = o.destinations.total > 0;
  const steps: { place: Place; title: string; text: string; done: boolean; to: string; action: string; ready: boolean }[] = [
    { place: "source", title: "Crie a entrada", text: "De onde os dados vêm. Pode ser um banco, um tópico do Kafka ou uma pasta de arquivos.", done: hasSource, to: "/connectors/new?role=source", action: "Criar entrada", ready: true },
    { place: "destination", title: "Crie a saída", text: "Para onde os dados vão. O teste de conexão diz o que falta antes de você salvar.", done: hasDestination, to: "/connectors/new?role=destination", action: "Criar saída", ready: true },
    { place: "transform", title: "Ligue as duas", text: "Escolha as tabelas, veja uma prévia com dados reais e inicie o pipeline.", done: false, to: "/pipelines/new", action: "Criar pipeline", ready: hasSource && hasDestination },
  ];
  const now = steps.findIndex((s) => !s.done);
  return (
    <>
      <header className="banner">
        <Mascot pose="search" height={148} />
        <div className="grow">
          <p className="banner-page">Visão geral</p>
          <h1>Vamos ligar o primeiro caminho.</h1>
          <p>{canEdit ? "São três passos. Dá para parar no meio e voltar depois." : "Ainda não há pipelines. Uma pessoa com o perfil Editor pode criar o primeiro."}</p>
        </div>
      </header>
      <ol className="first-steps">
        {steps.map((s, i) => (
          <li key={s.place} className="card" data-role={s.place} aria-current={i === now ? "step" : undefined}>
            <span className="first-number">{s.done ? <Icon name="check" size={20} /> : i + 1}</span>
            <h2>{s.title}</h2>
            <p className="muted">{s.text}</p>
            {s.done ? <p className="strong">Pronto</p> : canEdit && s.ready && <LinkButton to={s.to} tone={i === now ? "primary" : "normal"}>{s.action}</LinkButton>}
            {!s.done && !s.ready && canEdit && <p className="small muted">Libera quando houver uma entrada e uma saída.</p>}
          </li>
        ))}
      </ol>
    </>
  );
}
