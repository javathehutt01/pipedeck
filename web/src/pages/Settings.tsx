import { useQueryClient } from "@tanstack/react-query";
import { type FormEvent, useState } from "react";
import { fieldErrors, request, useChange, useSettings } from "../lib/api";
import type { Settings as Data, UpdateSettings } from "../lib/api-types";
import { useNotices } from "../lib/notice";
import { Button, Card, Failure, Loading, PageHeader } from "../ui/base";
import { TextField, Toggle } from "../ui/form";

export default function Settings() {
  const settings = useSettings();
  return (
    <>
      <PageHeader title="Configurações" text="Valem para todas as pessoas." />
      {settings.error && !settings.data ? <Failure error={settings.error} retry={() => void settings.refetch()} /> : settings.data ? <Form saved={settings.data} /> : <Loading rows={4} />}
    </>
  );
}

function Form({ saved }: { saved: Data }) {
  const { notify } = useNotices();
  const client = useQueryClient();
  // Só o que a pessoa mexeu fica aqui. O resto segue o servidor, que outro admin pode ter mudado.
  const [mine, setMine] = useState<Partial<Record<keyof Data, string | boolean>>>({});
  const form = { ...saved, ...mine };
  const text = (key: "session_hours" | "retention_days" | "audit_days") => ({ inputMode: "numeric" as const, value: String(form[key]), change: (v: string) => setMine({ ...mine, [key]: v.replace(/\D/g, "").slice(0, 5) }), error: errors[key] });
  const save = useChange(async () => {
    const changed = Object.fromEntries(Object.entries(mine).map(([k, v]) => [k, typeof v === "string" ? Number(v) : v]));
    const done = await request<Data>("PUT", "/settings", changed satisfies Partial<UpdateSettings>);
    client.setQueryData(["settings"], done);
  }, "settings", "setup");
  const errors = fieldErrors(save.error);
  const touched = Object.entries(mine).some(([k, v]) => String(saved[k as keyof Data]) !== String(v));
  const submit = (e: FormEvent) => {
    e.preventDefault();
    save.mutate(undefined, { onSuccess: () => { setMine({}); notify("As configurações foram salvas."); } });
  };
  return (
    <form className="stack narrow" onSubmit={submit}>
      <Card title="Acesso">
        <div className="fields">
          <Toggle label="Qualquer pessoa pode pedir uma conta" help="O pedido espera a aprovação de um admin. Desligado, só um admin cria contas." checked={form.signup_open === true} change={(v) => setMine({ ...mine, signup_open: v })} />
          <TextField label="Horas até pedir a senha de novo" {...text("session_hours")} help="Contadas desde que a pessoa entrou. De 1 a 720 horas." />
        </div>
      </Card>
      <Card title="Dados">
        <div className="fields">
          <Toggle label="Editores veem o conteúdo dos registros" help="Desligado, só um admin vê os valores na aba Registros e na fila de erros. O perfil Leitor nunca vê." checked={form.editors_see_records === true} change={(v) => setMine({ ...mine, editors_see_records: v })} />
          <TextField label="Dias de histórico" {...text("retention_days")} help="Vale para vazão, atividade e log. O que ainda espera na fila de erros não some. De 1 a 3.650 dias." />
          <TextField label="Dias de auditoria" {...text("audit_days")} help="Quem fez o quê. De 30 a 3.650 dias." />
        </div>
      </Card>
      {Object.keys(errors).length === 0 && <Failure error={save.error} />}
      <div className="actions"><Button type="submit" tone="primary" busy={save.isPending} disabled={!touched || Object.values(mine).includes("")}>Salvar configurações</Button></div>
    </form>
  );
}
