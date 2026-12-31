import { useQueryClient } from "@tanstack/react-query";
import { Component, lazy, type ReactNode, Suspense, useEffect, useState } from "react";
import { Route, Switch, useLocation } from "wouter";
import { ApiError, forget, refused, signedOut, useAccess, useMe, useSetup } from "./lib/api";
import type { AccessRole } from "./lib/api-types";
import { keepFocus } from "./lib/focus";
import { LiveProvider } from "./lib/live";
import { Shell } from "./Shell";
import { Denied, NotFound } from "./ui/NotFound";
import { Button, Empty, Failure, Loading } from "./ui/base";

const SignIn = lazy(() => import("./pages/SignIn"));
const Overview = lazy(() => import("./pages/Overview"));
const Connectors = lazy(() => import("./pages/Connectors"));
const ConnectorEdit = lazy(() => import("./pages/ConnectorEdit"));
const Connector = lazy(() => import("./pages/Connector"));
const Pipelines = lazy(() => import("./pages/Pipelines"));
const Wizard = lazy(() => import("./pages/wizard/Wizard"));
const Pipeline = lazy(() => import("./pages/pipeline/Pipeline"));
const FlowMap = lazy(() => import("./pages/FlowMap"));
const Monitoring = lazy(() => import("./pages/Monitoring"));
const Users = lazy(() => import("./pages/Users"));
const Tokens = lazy(() => import("./pages/Tokens"));
const Audit = lazy(() => import("./pages/Audit"));
const Workers = lazy(() => import("./pages/Workers"));
const Settings = lazy(() => import("./pages/Settings"));
const Account = lazy(() => import("./pages/Account"));

/** App decide entre a entrada e a plataforma. */
export function App() {
  const client = useQueryClient();
  const me = useMe();
  const setup = useSetup();

  const [ended, setEnded] = useState(false);

  useEffect(() => {
    // A sessão acabou no meio do uso. Nada do que estava na tela pode continuar à vista.
    const leave = () => {
      setEnded(true);
      forget(client);
    };
    // Um admin pode ter mudado o perfil. A tela pergunta de novo e tira as ações que não valem mais.
    const recheck = () => void client.invalidateQueries({ queryKey: ["me"] });
    window.addEventListener(signedOut, leave);
    window.addEventListener(refused, recheck);
    return () => {
      window.removeEventListener(signedOut, leave);
      window.removeEventListener(refused, recheck);
    };
  }, [client]);
  useEffect(() => keepFocus(), []);
  const inside = me.data !== undefined;
  useEffect(() => {
    if (inside) setEnded(false);
  }, [inside]);

  if (me.data) {
    return (
      <LiveProvider>
        <Shell>
          <Suspense fallback={<Loading rows={5} />}>
            <Pages />
          </Suspense>
        </Shell>
      </LiveProvider>
    );
  }
  if (me.isPending || setup.isPending) return <main className="splash"><Loading rows={3} /></main>;
  const denied = me.error instanceof ApiError && me.error.status === 401;
  if (!denied || !setup.data) {
    return (
      <main className="splash">
        <Empty whole pose="tense" title="O Pipedeck não respondeu">Os pipelines podem continuar em execução. Só a tela perdeu o contato com o servidor.</Empty>
        <Failure error={setup.error ?? me.error} retry={() => { void me.refetch(); void setup.refetch(); }} />
      </main>
    );
  }
  return <Suspense fallback={null}><SignIn setup={setup.data} ended={ended} /></Suspense>;
}

function Pages() {
  // Trocar de aba dentro de um pipeline não é trocar de página.
  const page = useLocation()[0].split("/").slice(0, 3).join("/");
  // As chaves importam: em um navegador novo `scrollTo` devolve uma promessa, e o React a usaria como limpeza.
  useEffect(() => {
    window.scrollTo(0, 0);
  }, [page]);
  return (
    <Broken key={page}>
      <Switch>
        <Route path="/" component={Overview} />
        <Route path="/connectors" component={Connectors} />
        <Route path="/connectors/new"><Only role="editor"><ConnectorEdit /></Only></Route>
        <Route path="/connectors/:id/edit">{({ id }) => <Only role="editor"><ConnectorEdit id={id} /></Only>}</Route>
        <Route path="/connectors/:id">{({ id }) => <Connector id={id} />}</Route>
        <Route path="/pipelines" component={Pipelines} />
        <Route path="/pipelines/new"><Only role="editor"><Wizard /></Only></Route>
        <Route path="/pipelines/:id/edit">{({ id }) => <Only role="editor"><Wizard id={id} /></Only>}</Route>
        <Route path="/pipelines/:id/:tab?">{({ id, tab }) => <Pipeline id={id} tab={tab} />}</Route>
        <Route path="/map" component={FlowMap} />
        <Route path="/monitoring" component={Monitoring} />
        <Route path="/users"><Only role="admin"><Users /></Only></Route>
        <Route path="/tokens"><Only role="admin"><Tokens /></Only></Route>
        <Route path="/audit"><Only role="admin"><Audit /></Only></Route>
        <Route path="/workers"><Only role="admin"><Workers /></Only></Route>
        <Route path="/settings"><Only role="admin"><Settings /></Only></Route>
        <Route path="/account" component={Account} />
        <Route><NotFound /></Route>
      </Switch>
    </Broken>
  );
}

function Only({ role, children }: { role: AccessRole; children: ReactNode }) {
  const { canEdit, isAdmin } = useAccess();
  return (role === "admin" ? isAdmin : canEdit) ? children : <Denied role={role} />;
}

/** Broken segura um defeito de uma página, para o menu continuar em pé. */
class Broken extends Component<{ children: ReactNode }, { failed: boolean }> {
  state = { failed: false };
  static getDerivedStateFromError() {
    return { failed: true };
  }
  render() {
    if (!this.state.failed) return this.props.children;
    return (
      <Empty whole pose="tense" title="Esta página quebrou" actions={<Button tone="primary" icon="redo" onClick={() => location.reload()}>Recarregar</Button>}>
        O defeito é da tela. Os seus dados e pipelines não foram afetados. Se o Pipedeck acabou de ser atualizado, recarregar resolve.
      </Empty>
    );
  }
}
