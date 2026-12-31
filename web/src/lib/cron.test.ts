import { expect, test } from "vitest";
import { defaultPlan, readCron, writeCron } from "./cron";

test.each([
  ["*/15 * * * *", "minutes"], ["0 * * * *", "hour"], ["30 2 * * *", "day"], ["0 6 * * 1", "week"], ["0 6 5 * *", "month"],
])("lê e escreve %s sem mudar nada", (cron, every) => {
  expect(readCron(cron).every).toBe(every);
  expect(writeCron(readCron(cron))).toBe(cron);
});

test.each(["*/7 * * * *", "0 9-18 * * 1-5", "0 6 31 * *", "0 0 1 1 *", "texto solto"])("%s fica como a pessoa escreveu", (cron) => {
  expect(readCron(cron)).toMatchObject({ every: "custom", custom: cron });
  expect(writeCron(readCron(cron))).toBe(cron);
});

test("sem agenda não há expressão", () => {
  expect(readCron(null)).toBe(defaultPlan);
  expect(writeCron(defaultPlan)).toBeNull();
});
