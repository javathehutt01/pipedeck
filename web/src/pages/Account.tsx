import { useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useState } from "react";
import { ApiError, fieldErrors, forget, request, useAccess } from "../lib/api";
import type { Me, UpdateMe } from "../lib/api-types";
import { dropDrafts } from "../lib/draft";
import { useNotices } from "../lib/notice";
import { abilities, roleNames, roleTexts } from "../lib/roles";
import { Button, Card, Failure, PageHeader } from "../ui/base";
import { SecretField, TextField } from "../ui/form";
import { Icon } from "../art/Icon";

export default function Account() {
  const { me } = useAccess();
  const client = useQueryClient();
  const [error, setError] = useState<unknown>(null);
  if (!me) return null;
  const leave = async () => {
    try {
      await request("POST", "/logout");
    } catch (problem) {
      // Uma sessão que já acabou também é sair.
      if (!(problem instanceof ApiError && problem.status === 401)) return setError(problem);
    }
    dropDrafts();
    forget(client);
  };
  return (
    <>
      <PageHeader title="Minha conta" text={`Você entra como ${me.login}.`} actions={<Button icon="exit" onClick={() => void leave()}>Sair</Button>} />
      <Failure error={error} />
      <div className="split">
        <div className="stack">
          <Name me={me} />
          <Password />
        </div>
        <Card title={`O seu perfil é ${roleNames[me.role]}`} text={roleTexts[me.role]}>
          <ul className="can">
            {abilities.filter((a) => a.roles.includes(me.role)).map((a) => <li key={a.text}><Icon name="check" size={18} />{a.text}</li>)}
          </ul>
          {me.role !== "admin" && <p className="muted small">Uma pessoa com o perfil Admin pode mudar o seu, em Pessoas e perfis.</p>}
        </Card>
      </div>
    </>
  );
}

const update = (patch: Partial<UpdateMe>) => request<Me>("PUT", "/me", { name: null, current_password: null, new_password: null, ...patch });

function Name({ me }: { me: Me }) {
  const { notify } = useNotices();
  const [name, setName] = useState(me.name);
  const save = useChangeMe();
  const submit = (e: FormEvent) => { e.preventDefault(); void save.run({ name: name.trim() }, () => notify("O seu nome mudou.")); };
  return (
    <Card title="Nome">
      <form className="fields" onSubmit={submit}>
        <TextField label="Como aparecer para as outras pessoas" autoComplete="name" value={name} change={setName} error={fieldErrors(save.error).name} />
        {!fieldErrors(save.error).name && <Failure error={save.error} />}
        <div><Button type="submit" busy={save.busy} disabled={!name.trim() || name.trim() === me.name}>Salvar nome</Button></div>
      </form>
    </Card>
  );
}

function Password() {
  const { notify } = useNotices();
  const [form, setForm] = useState({ current: "", next: "", again: "" });
  const save = useChangeMe();
  const different = form.again !== "" && form.next !== form.again;
  const errors = fieldErrors(save.error);
  const submit = (e: FormEvent) => {
    e.preventDefault();
    void save.run({ current_password: form.current, new_password: form.next }, () => { setForm({ current: "", next: "", again: "" }); notify("A sua senha mudou. As outras sessões caíram."); });
  };
  return (
    <Card title="Senha">
      <form className="fields" onSubmit={submit}>
        <SecretField label="Senha atual" autoComplete="current-password" value={form.current} change={(v) => setForm({ ...form, current: v })} error={errors.current_password} />
        <SecretField label="Senha nova" value={form.next} change={(v) => setForm({ ...form, next: v })} error={errors.new_password} help="Pelo menos 10 caracteres. Uma frase comprida é fácil de lembrar." />
        <SecretField label="Repita a senha nova" value={form.again} change={(v) => setForm({ ...form, again: v })} error={different ? "As senhas são diferentes." : undefined} />
        {Object.keys(errors).length === 0 && <Failure error={save.error} />}
        <div><Button type="submit" busy={save.busy} disabled={!form.current || !form.next || form.next !== form.again}>Trocar senha</Button></div>
      </form>
    </Card>
  );
}

function useChangeMe() {
  const client = useQueryClient();
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const run = async (patch: Partial<UpdateMe>, done: () => void) => {
    setBusy(true);
    setError(null);
    try {
      client.setQueryData(["me"], await update(patch));
      done();
    } catch (problem) {
      setError(problem);
    } finally {
      setBusy(false);
    }
  };
  return { run, busy, error };
}
