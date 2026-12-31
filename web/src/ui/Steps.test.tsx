// @vitest-environment jsdom
import "../setup-tests";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useState } from "react";
import { expect, test } from "vitest";
import { catalog } from "../../mock/catalog";
import type { Step } from "../lib/api-types";
import { Steps } from "./Steps";

let last: Step[] = [];
function Page({ first = [] }: { first?: Step[] }) {
  const [steps, setSteps] = useState(first);
  last = steps;
  return <Steps steps={steps} change={setSteps} catalog={catalog} objects={[]} streams={["pedidos"]} />;
}

test("uma regra só pede um valor quando precisa dele", async () => {
  const user = userEvent.setup();
  render(<Page />);
  await user.click(screen.getByRole("button", { name: "Adicionar etapa" }));
  await user.click(screen.getByRole("button", { name: /Validar regras/ }));
  await user.type(screen.getByRole("combobox", { name: "Coluna" }), "valor");
  expect(screen.queryByLabelText("Valor da regra de valor")).toBeNull();
  await user.selectOptions(screen.getByLabelText("Regra de valor"), "Fica no intervalo");
  await user.type(screen.getByLabelText("Valor da regra de valor"), "0..100");
  expect(last[0]!.config.rules).toEqual([{ column: "valor", rule: "range", value: "0..100" }]);
  await user.selectOptions(screen.getByLabelText("Regra de valor"), "É um CPF válido");
  expect(last[0]!.config.rules).toEqual([{ column: "valor", rule: "cpf", value: "" }]);
});

test("a etapa sem o obrigatório diz o que falta, e a ordem muda pelo botão", async () => {
  const user = userEvent.setup();
  const step = (id: string, kind: string, config: Step["config"]): Step => ({ id, kind, config, streams: [], on_error: "reject", enabled: true });
  render(<Page first={[step("a", "filter", {}), step("b", "metadata", { source: true })]} />);
  expect(screen.getByText("Falta preencher condição.")).toBeTruthy();
  await user.click(screen.getByRole("button", { name: "Descer Filtrar registros" }));
  expect(last.map((s) => s.id)).toEqual(["b", "a"]);
});

test("remover duplicados só pede as colunas do identificador na comparação por evento", async () => {
  const user = userEvent.setup();
  const step: Step = { id: "a", kind: "dedup", config: { mode: "key" }, streams: [], on_error: "reject", enabled: true };
  render(<Page first={[step]} />);
  await user.click(screen.getByRole("button", { name: /^Remover duplicados/ }));
  expect(screen.queryByText("Colunas do identificador")).toBeNull();
  expect(screen.getByText("Colunas a ignorar")).toBeTruthy();
  await user.selectOptions(screen.getByLabelText("Comparar por"), "Identificador do evento");
  expect(screen.getByText("Colunas do identificador")).toBeTruthy();
  expect(screen.queryByText("Colunas a ignorar")).toBeNull();
  expect(screen.getByText("Falta preencher colunas do identificador.")).toBeTruthy();
});

test("a mesma coluna em duas linhas não some sem aviso", async () => {
  const user = userEvent.setup();
  render(<Page first={[{ id: "a", kind: "rename", config: {}, streams: [], on_error: "reject", enabled: true }]} />);
  await user.click(screen.getByRole("button", { name: /^Renomear/ }));
  await user.click(screen.getByRole("button", { name: "Mais uma coluna" }));
  for (const field of screen.getAllByRole("combobox", { name: "Coluna" })) await user.type(field, "valor");
  expect(screen.getByRole("alert").textContent).toContain("A coluna valor está em duas linhas.");
});
