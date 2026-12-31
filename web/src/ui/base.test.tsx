// @vitest-environment jsdom
import "../setup-tests";
import { render, screen } from "@testing-library/react";
import { expect, test } from "vitest";
import { Tag } from "./base";
import { TextField } from "./form";

test("um estado que esta tela não conhece aparece como desconhecido", () => {
  render(<Tag state={undefined} />);
  expect(screen.getByText("Desconhecido")).toBeTruthy();
});

test("o leitor de tela separa o nome do campo da palavra opcional", () => {
  render(<TextField label="Porta" optional value="" change={() => undefined} />);
  expect(screen.getByLabelText("Porta opcional")).toBeTruthy();
});
