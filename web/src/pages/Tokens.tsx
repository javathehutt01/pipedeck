import { type FormEvent, useState } from "react";
import { fieldErrors, request, useChange, useTokens } from "../lib/api";
import type { AccessRole, CreatedToken, CreateToken, Token } from "../lib/api-types";
import { day } from "../lib/format";
import { useNotices } from "../lib/notice";
import { roleNames, roleOrder, roleTexts } from "../lib/roles";
import { Ago, Button, Card, Code, Empty, Failure, Loading, Note, PageHeader } from "../ui/base";
import { Confirm, Dialog } from "../ui/Dialog";
import { SelectField, TextField } from "../ui/form";

const lifetimes = [{ value: "30", label: "30 dias" }, { value: "90", label: "90 dias" }, { value: "365", label: "1 ano" }, { value: "", label: "Não vence" }];

export default function Tokens() {
  const tokens = useTokens();
  const [creating, setCreating] = useState(false);
  const create = <Button tone="primary" icon="plus" onClick={() => setCreating(true)}>Criar token</Button>;
  return (
    <>
      <PageHeader title="Tokens de API" text="Um token deixa um script ou outra ferramenta usar o Pipedeck sem a senha de ninguém." actions={!!tokens.data?.length && create} />
      {tokens.error && !tokens.data ? <Failure error={tokens.error} retry={() => void tokens.refetch()} /> : tokens.isPending ? <Loading rows={4} /> : tokens.data?.length === 0 ? (
        <Empty pose="search" title="Nenhum token ainda" actions={create}>Crie um para iniciar uma carga pelo seu orquestrador, por exemplo.</Empty>
      ) : (
        <Card flush>
          <table className="table">
            <thead><tr><th>Token</th><th>Perfil</th><th>Vence</th><th>Último uso</th><th><span className="sr-only">Ações</span></th></tr></thead>
            <tbody>{tokens.data?.map((t) => <Row key={t.id} t={t} />)}</tbody>
          </table>
        </Card>
      )}
      <Create open={creating} close={() => setCreating(false)} />
    </>
  );
}

function Row({ t }: { t: Token }) {
  const { notify } = useNotices();
  const [removing, setRemoving] = useState(false);
  const remove = useChange(() => request("DELETE", `/tokens/${t.id}`), "tokens");
  const expired = t.expires_at !== null && Date.parse(t.expires_at) < Date.now();
  return (
    <tr>
      <td className="main-cell"><strong className="break">{t.name}</strong><span className="muted small block"><code>{t.prefix}…</code> criado por {t.created_by}</span></td>
      <td data-label="Perfil">{roleNames[t.role]}</td>
      <td data-label="Vence">{t.expires_at === null ? "Não vence" : expired ? <strong>Venceu em {day(t.expires_at)}</strong> : day(t.expires_at)}</td>
      <td data-label="Último uso">{t.last_used_at ? <Ago at={t.last_used_at} /> : <span className="muted">Nunca</span>}</td>
      <td className="row-actions">
        <Button small tone="quiet" icon="trash" onClick={() => setRemoving(true)}>Apagar</Button>
        <Confirm title={`Apagar o token ${t.name}?`} action="Apagar token" danger open={removing} close={() => setRemoving(false)} run={async () => { await remove.mutateAsync(undefined); notify(`O token ${t.name} foi apagado.`); }}>
          <p>Quem usa este token para de funcionar agora. Os pipelines continuam.</p>
        </Confirm>
      </td>
    </tr>
  );
}

function Create({ open, close }: { open: boolean; close: () => void }) {
  const [name, setName] = useState("");
  const [role, setRole] = useState<AccessRole>("viewer");
  const [days, setDays] = useState("90");
  const [made, setMade] = useState<CreatedToken | null>(null);
  const create = useChange((body: CreateToken) => request<CreatedToken>("POST", "/tokens", body), "tokens");
  const finish = () => { setMade(null); setName(""); setRole("viewer"); setDays("90"); create.reset(); close(); };
  const submit = (e: FormEvent) => {
    e.preventDefault();
    create.mutate({ name: name.trim(), role, expires_in_days: days ? Number(days) : null }, { onSuccess: setMade });
  };
  if (made) {
    return (
      <Dialog title={`O token ${made.token.name} está pronto`} open={open} close={finish} firm>
        <div className="dialog-body">
          <Note tone="warn" title="Copie agora.">Ele não aparece de novo. Se perder, apague e crie outro.</Note>
          <Code text={made.secret} />
          <p className="muted">Envie em cada pedido, no cabeçalho <code>Authorization: Bearer</code>.</p>
          <footer><Button tone="primary" onClick={finish}>Já copiei</Button></footer>
        </div>
      </Dialog>
    );
  }
  return (
    <Dialog title="Criar token" open={open} close={finish} busy={create.isPending}>
      <form className="dialog-body fields" onSubmit={submit}>
        <TextField label="Nome" required value={name} change={setName} error={fieldErrors(create.error).name} help="Onde ele vai ser usado, como Airflow." />
        <SelectField label="Perfil" value={role} choices={roleOrder.map((r) => ({ value: r, label: roleNames[r], help: roleTexts[r] }))} change={(v) => setRole(v as AccessRole)} />
        <SelectField label="Validade" value={days} choices={lifetimes} change={setDays} />
        <Note>Nenhum token cria pessoas nem outros tokens, nem com o perfil Admin.</Note>
        {!fieldErrors(create.error).name && <Failure error={create.error} />}
        <footer><Button disabled={create.isPending} onClick={finish}>Voltar</Button><Button type="submit" tone="primary" busy={create.isPending} disabled={!name.trim()}>Criar token</Button></footer>
      </form>
    </Dialog>
  );
}
