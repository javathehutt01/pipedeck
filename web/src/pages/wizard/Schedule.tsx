import { useState } from "react";
import { useSchedule } from "../../lib/api";
import type { SyncSpec } from "../../lib/api-types";
import { type Every, readCron, weekdays, writeCron } from "../../lib/cron";
import { useSettled } from "../../lib/draft";
import { capital, dayAndTimeIn, words } from "../../lib/format";
import { browserTimezone } from "../../lib/spec";
import { Failure } from "../../ui/base";
import { SelectField, TextField, Toggle } from "../../ui/form";

const options: { value: Every; label: string }[] = [
  { value: "never", label: "Só quando alguém pedir" },
  { value: "minutes", label: "A cada poucos minutos" },
  { value: "hour", label: "A cada hora" },
  { value: "day", label: "Todo dia" },
  { value: "week", label: "Toda semana" },
  { value: "month", label: "Todo mês" },
  { value: "custom", label: "Expressão cron" },
];

const near = ["America/Sao_Paulo", "America/Manaus", "America/Rio_Branco", "America/Noronha", "UTC"];

/** ScheduleFields monta o horário em palavras. A frase e as próximas cargas vêm do servidor, que é quem vai rodar. */
export function ScheduleFields({ sync, change }: { sync: SyncSpec; change: (patch: Partial<SyncSpec>) => void }) {
  const [plan, setPlan] = useState(() => readCron(sync.schedule));
  const timezone = sync.timezone ?? browserTimezone();
  const cron = useSettled(sync.schedule ?? "", 400);
  const preview = useSchedule(cron, timezone);
  const update = (patch: Partial<typeof plan>) => {
    const next = { ...plan, ...patch };
    setPlan(next);
    change({ schedule: writeCron(next), timezone });
  };
  const zones = [...new Set([browserTimezone(), timezone, ...near])];
  const timed = plan.every === "day" || plan.every === "week" || plan.every === "month";
  return (
    <div className="fields schedule">
      <div className="inline-fields">
        <SelectField label="Repetir" value={plan.every} choices={options} change={(v) => update({ every: v as Every })} />
        {plan.every === "minutes" && <SelectField label="Intervalo" value={String(plan.minutes)} choices={[5, 10, 15, 20, 30].map((n) => ({ value: String(n), label: `${n} minutos` }))} change={(v) => update({ minutes: Number(v) })} />}
        {plan.every === "week" && <SelectField label="Dia da semana" value={String(plan.weekday)} choices={weekdays.map((w, i) => ({ value: String(i), label: capital(w) }))} change={(v) => update({ weekday: Number(v) })} />}
        {plan.every === "month" && <SelectField label="Dia do mês" value={String(plan.monthday)} choices={Array.from({ length: 28 }, (_, i) => ({ value: String(i + 1), label: String(i + 1) }))} change={(v) => update({ monthday: Number(v) })} />}
        {timed && <TextField label="Hora" type="time" value={plan.time} change={(v) => v && update({ time: v })} />}
        {plan.every === "custom" && <TextField label="Expressão" code value={plan.custom} placeholder="0 6 * * 1-5" change={(v) => update({ custom: v })} help="Minuto, hora, dia do mês, mês e dia da semana." />}
        {plan.every !== "never" && <SelectField label="Fuso" value={timezone} choices={zones.map((z) => ({ value: z, label: z.split("/").at(-1)!.replaceAll("_", " ") }))} change={(v) => change({ timezone: v })} />}
      </div>
      {sync.schedule && (preview.error ? <Failure error={preview.error} /> : preview.data && (
        <p role="status"><strong>{preview.data.text}.</strong> <span className="muted">As próximas cargas são {words(preview.data.next.slice(0, 3).map((at) => dayAndTimeIn(at, timezone).replace(", ", " às ")))}.</span></p>
      ))}
      {sync.schedule && <Toggle label="A primeira carga também espera o horário" help="Desligado, a primeira carga começa assim que o pipeline inicia." checked={sync.wait_first} change={(v) => change({ wait_first: v })} />}
    </div>
  );
}
