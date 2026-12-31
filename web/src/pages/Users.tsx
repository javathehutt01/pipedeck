import { useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useState } from "react";
import { Icon } from "../art/Icon";
import { fieldErrors, request, useAccess, useChange, useUsers } from "../lib/api";
import type { AccessRole, CreateUser, UpdateUser, User } from "../lib/api-types";
import { plural } from "../lib/format";
import { useNotices } from "../lib/notice";
import { abilities, roleNames, roleOrder, roleTexts } from "../lib/roles";
import { Ago, Button, Card, Failure, Loading, PageHeader, Tag } from "../ui/base";
import { Confirm, Dialog } from "../ui/Dialog";
import { SecretField, SelectField, TextField, Toggle } from "../ui/form";

const roleChoices = roleOrder.map((r) => ({ value: r, label: roleNames[r], help: roleTexts[r] }));
const change = (id: string, patch: Partial<UpdateUser>) => request<User>("PUT", `/users/${id}`, { name: null, role: null, state: null, password: null, revoke_tokens: null, ...patch });

export default function Users() {
  const users = useUsers();
  const [creating, setCreating] = useState(false);
  const list = users.data ?? [];
  const pending = list.filter((u) => u.state === "pending");
  const people = list.filter((u) => u.state !== "pending").toSorted((a, b) => a.name.localeCompare(b.name));
  return (
    <>
      <PageHeader title="Pessoas e perfis" text="Quem entra no Pipedeck e o que cada pessoa pode fazer." actions={<Button tone="primary" icon="plus" onClick={() => setCreating(true)}>Criar conta</Button>} />
      {users.error && !users.data ? <Failure error={users.error} retry={() => void users.refetch()} /> : users.isPending ? <Loading rows={5} /> : (
        <div className="stack wide">
          {pending.length > 0 && (
            <Card title="Pedidos de conta" text="Escolha o perfil e aprove. A pessoa entra com a senha que ela criou." className="requests">
              <ul>{pending.map((u) => <Pending key={u.id} u={u} />)}</ul>
            </Card>
          )}
          <Card title="Pessoas" flush>
            <table className="table">
              <thead><tr><th>Pessoa</th><th>Perfil</th><th>Acesso</th><th>Vista por último</th><th><span className="sr-only">Ações</span></th></tr></thead>
              <tbody>{people.map((u) => <Person key={u.id} u={u} lastAdmin={u.role === "admin" && u.state === "active" && people.filter((x) => x.role === "admin" && x.state === "active").length === 1} />)}</tbody>
            </table>
          </Card>
          <Abilities />
        </div>
      )}
      <Create open={creating} close={() => setCreating(false)} />
    </>
  );
}

function Pending({ u }: { u: User }) {
  const { notify } = useNotices();
  const [role, setRole] = useState<AccessRole>("viewer");
  const [refusing, setRefusing] = useState(false);
  const approve = useChange(() => change(u.id, { role, state: "active" }), "users");
  const refuse = useChange(() => request("DELETE", `/users/${u.id}`), "users");
  return (
    <li>
      <div className="grow">
        <p><strong>{u.name}</strong> <span className="muted">{u.login}</span></p>
        {u.note ? <p className="break">{u.note}</p> : <p className="muted">Não disse o motivo.</p>}
        <p className="muted small">Pediu <Ago at={u.created_at} /></p>
        <Failure error={approve.error} />
      </div>
      <div className="request-end">
        <SelectField label={`Perfil de ${u.name}`} value={role} choices={roleChoices} change={(v) => setRole(v as AccessRole)} />
        <div className="actions">
          <Button tone="primary" icon="check" busy={approve.isPending || approve.isSuccess} onClick={() => approve.mutate(undefined, { onSuccess: () => notify(`${u.name} já pode entrar como ${roleNames[role]}.`) })}>Aprovar</Button>
          <Button icon="close" onClick={() => setRefusing(true)}>Recusar</Button>
        </div>
      </div>
      <Confirm title={`Recusar o pedido de ${u.name}?`} action="Recusar pedido" danger open={refusing} close={() => setRefusing(false)} run={async () => { await refuse.mutateAsync(undefined); notify(`O pedido de ${u.name} foi recusado.`); }}>
        <p>O pedido some da lista. A pessoa pode pedir de novo.</p>
      </Confirm>
    </li>
  );
}

function Person({ u, lastAdmin }: { u: User; lastAdmin: boolean }) {
  const { me } = useAccess();
  const { notify } = useNotices();
  const [asking, setAsking] = useState<"block" | "remove" | AccessRole | null>(null);
  const [revoke, setRevoke] = useState(true);
  const [reset, setReset] = useState(false);
  const client = useQueryClient();
  const update = useChange(async (patch: Partial<UpdateUser>) => {
    const saved = await change(u.id, patch);
    // A lista leva um instante para voltar. Até lá, a linha não pode mostrar o perfil antigo.
    client.setQueryData<User[]>(["users"], (old) => old?.map((x) => (x.id === saved.id ? { ...x, role: saved.role, state: saved.state } : x)));
    return saved;
  }, "users", "tokens");
  const remove = useChange(() => request("DELETE", `/users/${u.id}?revoke_tokens=${revoke}`), "users", "tokens");
  const ask = (what: "block" | "remove" | AccessRole) => {
    setRevoke(true);
    setAsking(what);
  };
  const next = asking !== null && asking !== "block" && asking !== "remove" ? asking : null;
  const changed = (r: User) => notify(`${u.name} agora é ${roleNames[r.role]}.`);
  const blocked = `${u.name} não entra mais. As sessões dessa conta caíram.`;
  const theirs = u.tokens > 0 && (
    <Toggle label={`Apagar também ${plural(u.tokens, "token de API que essa pessoa criou", "tokens de API que essa pessoa criou")}`} help={u.tokens === 1 ? (revoke ? "Quem usa esse token perde o acesso agora." : "Quem tem o valor dele continua entrando.") : revoke ? "Quem usa um deles perde o acesso agora." : "Quem tem o valor de um deles continua entrando."} checked={revoke} change={setRevoke} />
  );
  const self = me?.id === u.id;
  const why = self ? "Ninguém muda o próprio perfil" : lastAdmin ? "É o último admin ativo" : null;
  return (
    <tr>
      <td className="main-cell">
        <strong>{u.name}</strong>{self && <span className="muted"> (você)</span>}
        <span className="muted small block">{u.login}</span>
        <Failure error={update.error} />
      </td>
      <td data-label="Perfil">
        {why ? <><strong>{roleNames[u.role]}</strong><span className="muted small block">{why}</span></> : (
          <select aria-label={`Perfil de ${u.name}`} value={u.role} disabled={update.isPending} onChange={(e) => {
            const role = e.target.value as AccessRole;
            // O perfil Admin pode tudo. Uma seta do teclado em cima da lista não pode bastar para dar.
            if (role === "admin" || (u.tokens > 0 && roleOrder.indexOf(role) < roleOrder.indexOf(u.role))) return ask(role);
            update.mutate({ role }, { onSuccess: changed });
          }}>
            {roleOrder.map((r) => <option key={r} value={r}>{roleNames[r]}</option>)}
          </select>
        )}
      </td>
      <td data-label="Acesso"><Tag state={u.state === "active" ? { label: "Ativo", tone: "ok", icon: "check" } : { label: "Bloqueado", tone: "quiet", icon: "close" }} /></td>
      <td data-label="Vista por último">{u.last_seen_at ? <Ago at={u.last_seen_at} /> : <span className="muted">Nunca entrou</span>}</td>
      <td className="row-actions">
        {!why && (
          <div className="actions">
            <Button small tone="quiet" busy={update.isPending} onClick={() => {
              if (u.state === "active" && u.tokens > 0) return ask("block");
              update.mutate({ state: u.state === "active" ? "blocked" : "active" }, { onSuccess: (r) => notify(r.state === "active" ? `${u.name} pode entrar de novo.` : blocked) });
            }}>{u.state === "active" ? "Bloquear" : "Liberar"}</Button>
            <Button small tone="quiet" onClick={() => setReset(true)}>Nova senha</Button>
            <Button small tone="quiet" onClick={() => ask("remove")}>Apagar</Button>
          </div>
        )}
        <NewPassword u={u} open={reset} close={() => setReset(false)} />
        <Confirm title={`Apagar a conta de ${u.name}?`} action="Apagar conta" danger open={asking === "remove"} close={() => setAsking(null)} run={async () => { await remove.mutateAsync(undefined); notify(`A conta de ${u.name} foi apagada.`); }}>
          <p>A pessoa perde o acesso agora. Os conectores e os pipelines que ela criou continuam, e a auditoria guarda o nome dela.</p>
          {theirs}
        </Confirm>
        <Confirm title={`Bloquear ${u.name}?`} action="Bloquear" danger open={asking === "block"} close={() => setAsking(null)} run={async () => { await update.mutateAsync({ state: "blocked", revoke_tokens: revoke }); notify(blocked); }}>
          <p>A pessoa perde o acesso agora. Você pode liberar a conta depois.</p>
          {theirs}
        </Confirm>
        <Confirm title={`Mudar ${u.name} para ${next ? roleNames[next] : ""}?`} action="Mudar perfil" open={next !== null} close={() => setAsking(null)} run={async () => changed(await update.mutateAsync(next === "admin" ? { role: next } : { role: next, revoke_tokens: revoke }))}>
          {next === "admin" ? <p>{u.name} vai poder criar e apagar contas, mudar perfis, criar tokens e mudar as configurações.</p> : <p>Um token continua com o perfil que tinha quando foi criado. Se ele ficar, quem usa o token pode mais do que {u.name}.</p>}
          {next !== "admin" && theirs}
        </Confirm>
      </td>
    </tr>
  );
}

function NewPassword({ u, open, close }: { u: User; open: boolean; close: () => void }) {
  const { notify } = useNotices();
  const [password, setPassword] = useState("");
  const save = useChange(() => change(u.id, { password }), "users");
  const finish = () => { setPassword(""); save.reset(); close(); };
  const submit = (e: FormEvent) => {
    e.preventDefault();
    save.mutate(undefined, { onSuccess: () => { notify(`A senha de ${u.name} mudou. Entregue a nova por um meio seguro.`); finish(); } });
  };
  return (
    <Dialog title={`Nova senha para ${u.name}`} open={open} close={finish} busy={save.isPending}>
      <form className="dialog-body fields" onSubmit={submit}>
        <SecretField label="Senha nova" value={password} change={setPassword} error={fieldErrors(save.error).password} help="Pelo menos 10 caracteres. As sessões abertas dessa pessoa caem." />
        {!fieldErrors(save.error).password && <Failure error={save.error} />}
        <footer><Button disabled={save.isPending} onClick={finish}>Voltar</Button><Button type="submit" tone="primary" busy={save.isPending} disabled={!password}>Trocar senha</Button></footer>
      </form>
    </Dialog>
  );
}

function Create({ open, close }: { open: boolean; close: () => void }) {
  const { notify } = useNotices();
  const blank: CreateUser = { name: "", login: "", password: "", role: "viewer" };
  const [form, setForm] = useState(blank);
  const set = (key: keyof CreateUser) => (v: string) => setForm((f) => ({ ...f, [key]: v }));
  const create = useChange((body: CreateUser) => request<User>("POST", "/users", body), "users");
  const errors = fieldErrors(create.error);
  const finish = () => { setForm(blank); create.reset(); close(); };
  const submit = (e: FormEvent) => {
    e.preventDefault();
    create.mutate({ ...form, name: form.name.trim(), login: form.login.trim() }, { onSuccess: (u) => { notify(`A conta de ${u.name} foi criada.`); finish(); } });
  };
  return (
    <Dialog title="Criar conta" open={open} close={finish} busy={create.isPending}>
      <form className="dialog-body fields" onSubmit={submit}>
        <TextField label="Nome" required value={form.name} change={set("name")} error={errors.name} />
        <TextField label="Usuário" required autoCapitalize="none" value={form.login} change={set("login")} error={errors.login} />
        <SecretField label="Senha inicial" required value={form.password} change={set("password")} error={errors.password} help="Pelo menos 10 caracteres. A pessoa pode trocar depois, em Minha conta." />
        <SelectField label="Perfil" value={form.role} choices={roleChoices} change={set("role")} />
        {Object.keys(errors).length === 0 && <Failure error={create.error} />}
        <footer><Button disabled={create.isPending} onClick={finish}>Voltar</Button><Button type="submit" tone="primary" busy={create.isPending}>Criar conta</Button></footer>
      </form>
    </Dialog>
  );
}

function Abilities() {
  return (
    <Card title="O que cada perfil pode" flush>
      <div className="abilities" tabIndex={0} role="region" aria-label="O que cada perfil pode">
        <table>
          <thead><tr><th><span className="sr-only">Ação</span></th>{roleOrder.map((r) => <th key={r} scope="col">{roleNames[r]}</th>)}</tr></thead>
          <tbody>
            {abilities.map((a) => (
              <tr key={a.text}>
                <th scope="row">{a.text}</th>
                {roleOrder.map((r) => <td key={r}>{a.roles.includes(r) ? <span className="yes"><Icon name="check" size={18} /><span className="sr-only">Sim</span></span> : <span className="no"><Icon name="minus" size={18} /><span className="sr-only">Não</span></span>}</td>)}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </Card>
  );
}
