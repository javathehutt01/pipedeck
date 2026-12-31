/** Os jeitos comuns de repetir uma carga. O que não cabe aqui é escrito como expressão cron. */
export type Every = "never" | "minutes" | "hour" | "day" | "week" | "month" | "custom";
export interface Plan {
  every: Every;
  minutes: number;
  time: string;
  weekday: number;
  monthday: number;
  custom: string;
}

export const defaultPlan: Plan = { every: "never", minutes: 15, time: "02:00", weekday: 1, monthday: 1, custom: "" };
export const weekdays = ["domingo", "segunda-feira", "terça-feira", "quarta-feira", "quinta-feira", "sexta-feira", "sábado"];

const number = (text: string, max: number) => (/^\d+$/.test(text) && Number(text) <= max ? Number(text) : null);
const pad = (n: number) => String(n).padStart(2, "0");

/** readCron acha o plano de uma expressão. A que não é comum volta como está, em `custom`. */
export function readCron(cron: string | null): Plan {
  if (!cron) return defaultPlan;
  const custom: Plan = { ...defaultPlan, every: "custom", custom: cron };
  const parts = cron.trim().split(/\s+/);
  if (parts.length !== 5) return custom;
  const [minute, hour, monthday, month, weekday] = parts as [string, string, string, string, string];
  if (month !== "*") return custom;
  const step = /^\*\/(\d+)$/.exec(minute);
  if (step && hour === "*" && monthday === "*" && weekday === "*" && [5, 10, 15, 20, 30].includes(Number(step[1]))) return { ...defaultPlan, every: "minutes", minutes: Number(step[1]) };
  const m = number(minute, 59);
  if (m === null) return custom;
  if (hour === "*" && monthday === "*" && weekday === "*") return m === 0 ? { ...defaultPlan, every: "hour" } : custom;
  const h = number(hour, 23);
  if (h === null) return custom;
  const time = `${pad(h)}:${pad(m)}`;
  if (monthday === "*" && weekday === "*") return { ...defaultPlan, every: "day", time };
  const w = number(weekday, 6);
  if (monthday === "*" && w !== null) return { ...defaultPlan, every: "week", time, weekday: w };
  const d = number(monthday, 28);
  if (weekday === "*" && d) return { ...defaultPlan, every: "month", time, monthday: d };
  return custom;
}

export function writeCron(plan: Plan): string | null {
  const [h, m] = plan.time.split(":").map(Number) as [number, number];
  const at = `${m || 0} ${h || 0}`;
  switch (plan.every) {
    case "never": return null;
    case "minutes": return `*/${plan.minutes} * * * *`;
    case "hour": return "0 * * * *";
    case "day": return `${at} * * *`;
    case "week": return `${at} * * ${plan.weekday}`;
    case "month": return `${at} ${plan.monthday} * *`;
    default: return plan.custom.trim() || null;
  }
}
