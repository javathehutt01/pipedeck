import { useQueryClient } from "@tanstack/react-query";
import { type FormEvent, type ReactNode, useRef, useState } from "react";
import { Brand } from "../art/Brand";
import { Mascot } from "../art/Mascot";
import { ApiError, fieldErrors, request } from "../lib/api";
import type { Me, SetupState } from "../lib/api-types";
import { Button, Failure, Note, usePageTitle } from "../ui/base";
import { AreaField, SecretField, TextField } from "../ui/form";
import { PlaceName } from "../ui/Flow";

/** SignIn cuida de quem ainda não entrou: a primeira conta, entrar e pedir uma conta. */
export default function SignIn({ setup, ended }: { setup: SetupState; ended: boolean }) {
  const [asking, setAsking] = useState(false);
  return (
    <div className="sign-in">
      <aside data-role="transform">
        <p className="brand"><Brand width={64} />Pipedeck</p>
        <div className="sign-in-pitch">
          <Mascot pose="calm" height={210} />
          <p className="pitch">Os seus dados saem de um sistema, mudam no caminho e chegam em outro.</p>
          <p className="pitch-flow"><PlaceName place="source" /><span aria-hidden="true">→</span><PlaceName place="transform" /><span aria-hidden="true">→</span><PlaceName place="destination" /></p>
        </div>
        <p className="small">Versão {setup.version}</p>
      </aside>
      <main>
        {setup.needed ? <FirstAccount setup={setup} /> : asking ? <AskAccount back={() => setAsking(false)} /> : <Login setup={setup} ended={ended} ask={() => setAsking(true)} />}
      </main>
    </div>
  );
}

/** Um campo com erro mostra o motivo nele. O aviso geral só aparece para o que não é de um campo. */
const general = (error: unknown) => (error && Object.keys(fieldErrors(error)).length === 0 ? <Failure error={error} /> : null);

function useSubmit<T>(send: () => Promise<T>, done: (result: T) => void) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      done(await send());
    } catch (problem) {
      setError(problem);
    } finally {
      setBusy(false);
    }
  };
  return { busy, error, submit };
}

function useEnter() {
  const client = useQueryClient();
  return (me: Me) => {
    client.setQueryData(["me"], me);
    void client.invalidateQueries({ queryKey: ["setup"] });
  };
}

function Form({ title, text, submit, children }: { title: string; text: ReactNode; submit: (e: FormEvent) => void; children: ReactNode }) {
  const heading = useRef<HTMLHeadingElement>(null);
  usePageTitle(heading);
  return (
    <form className="fields" onSubmit={submit}>
      <div>
        <h1 ref={heading}>{title}</h1>
        <p className="muted">{text}</p>
      </div>
      {children}
    </form>
  );
}

function Login({ setup, ended, ask }: { setup: SetupState; ended: boolean; ask: () => void }) {
  const [login, setLogin] = useState("");
  const [password, setPassword] = useState("");
  const enter = useEnter();
  const { busy, error, submit } = useSubmit(() => request<Me>("POST", "/login", { login: login.trim(), password }), enter);
  return (
    <Form title="Entrar" text="Use a sua conta do Pipedeck." submit={submit}>
      {ended && <Note live tone="warn" title="A sua sessão acabou.">Entre de novo e você volta para a mesma página.</Note>}
      <TextField label="Usuário" name="username" autoComplete="username" autoCapitalize="none" autoFocus required value={login} change={setLogin} error={fieldErrors(error).login} />
      <SecretField label="Senha" autoComplete="current-password" value={password} change={setPassword} error={fieldErrors(error).password} />
      {general(error)}
      <Button type="submit" tone="primary" busy={busy} disabled={!login.trim() || !password}>Entrar</Button>
      {setup.signup_open ? (
        <p>Não tem conta? <button type="button" className="link" onClick={ask}>Pedir uma conta</button></p>
      ) : (
        <p className="muted small">Não tem conta? Peça a quem administra o Pipedeck.</p>
      )}
    </Form>
  );
}

const minimum = 10;
const passwordHelp = `Pelo menos ${minimum} caracteres. Uma frase comprida é fácil de lembrar.`;

function FirstAccount({ setup }: { setup: SetupState }) {
  const [form, setForm] = useState({ name: "", login: "", password: "", again: "", code: "" });
  const set = (key: keyof typeof form) => (value: string) => setForm((f) => ({ ...f, [key]: value }));
  const enter = useEnter();
  const { busy, error, submit } = useSubmit(async () => {
    if (form.password !== form.again) throw new ApiError(400, { message: "As senhas são diferentes.", fields: { again: "As senhas são diferentes." } });
    return request<Me>("POST", "/setup", { name: form.name.trim(), login: form.login.trim(), password: form.password, code: setup.code_required ? form.code.trim() : null });
  }, enter);
  const errors = fieldErrors(error);
  return (
    <Form title="Crie a primeira conta" text="Ela terá o perfil Admin e poderá criar as outras." submit={submit}>
      {setup.code_required && (
        <>
          <Note title="Confirme que o servidor é seu"><p>Quando iniciou, o Pipedeck escreveu um código no log do servidor. Ache a linha que fala em primeira conta e copie o valor de <code>code</code>.</p></Note>
          <TextField label="Código do log" required code value={form.code} change={set("code")} error={errors.code} />
        </>
      )}
      <TextField label="Nome" autoComplete="name" autoFocus={!setup.code_required} required value={form.name} change={set("name")} error={errors.name} />
      <TextField label="Usuário" autoComplete="username" autoCapitalize="none" required value={form.login} change={set("login")} error={errors.login} help="Letras minúsculas, números e ponto. É com ele que você entra." />
      <SecretField label="Senha" required value={form.password} change={set("password")} error={errors.password} help={passwordHelp} />
      <SecretField label="Repita a senha" required value={form.again} change={set("again")} error={errors.again} />
      {general(error)}
      <Button type="submit" tone="primary" busy={busy}>Criar conta</Button>
    </Form>
  );
}

function AskAccount({ back }: { back: () => void }) {
  const [form, setForm] = useState({ name: "", login: "", password: "", note: "" });
  const [sent, setSent] = useState(false);
  const set = (key: keyof typeof form) => (value: string) => setForm((f) => ({ ...f, [key]: value }));
  const { busy, error, submit } = useSubmit(() => request("POST", "/signup", { ...form, name: form.name.trim(), login: form.login.trim() }), () => setSent(true));
  const errors = fieldErrors(error);
  if (sent) {
    return (
      <div className="fields" role="status">
        <div>
          <h1>Pedido enviado</h1>
          <p className="muted">Uma pessoa com o perfil Admin vai ler o pedido. Quando ela aprovar, entre com o usuário <strong>{form.login}</strong> e a senha que você escolheu.</p>
        </div>
        <Button onClick={back}>Voltar</Button>
      </div>
    );
  }
  return (
    <Form title="Pedir uma conta" text="Um admin aprova o pedido e escolhe o seu perfil." submit={submit}>
      <TextField label="Nome" autoComplete="name" autoFocus required value={form.name} change={set("name")} error={errors.name} />
      <TextField label="Usuário" autoComplete="username" autoCapitalize="none" required value={form.login} change={set("login")} error={errors.login} />
      <SecretField label="Senha" required value={form.password} change={set("password")} error={errors.password} help={passwordHelp} />
      <AreaField label="Por que você precisa de acesso" optional value={form.note} change={set("note")} error={errors.note} help="O admin lê isto antes de aprovar." />
      {general(error)}
      <div className="actions">
        <Button type="submit" tone="primary" busy={busy}>Pedir conta</Button>
        <Button tone="quiet" onClick={back}>Voltar</Button>
      </div>
    </Form>
  );
}
