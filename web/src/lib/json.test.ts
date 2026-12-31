import { expect, test } from "vitest";
import { editText, Exact, parseEdited, readJson, same, show } from "./json";

test("um identificador grande não é arredondado", () => {
  const { id } = readJson('{"id": 9007199254740993}') as { id: unknown };
  expect(id).toBeInstanceOf(Exact);
  expect(show(id)).toBe("9007199254740993");
});

test("um registro mostra o número como a origem escreveu", () => {
  expect(show((readJson('{"valor": 10.50}', true) as { valor: unknown }).valor)).toBe("10.50");
  expect((readJson('{"valor": 10.5}', true) as { valor: unknown }).valor).toBe(10.5);
});

test("o vazio, o texto vazio e o espaço são coisas diferentes na tela", () => {
  expect(show(null)).toBe("vazio");
  expect(show("")).toBe("texto vazio");
  expect(show(" Ana ")).toBe("␣Ana␣");
  expect(show(false)).toBe("não");
});

test("dois valores iguais por dentro são iguais", () => {
  expect(same({ a: [1] }, { a: [1] })).toBe(true);
  expect(same(null, undefined)).toBe(true);
  expect(same("1", 1)).toBe(false);
});

test("o conserto devolve o tipo que o valor tinha", () => {
  expect(String(parseEdited("12.30", 5))).toBe("12.30");
  expect(parseEdited("doze", 5)).toBe("doze");
  expect(parseEdited("true", false)).toBe(true);
  expect(parseEdited("007", "abc")).toBe("007");
  expect(parseEdited('{"uf":"PE"}', { uf: "SP" })).toEqual({ uf: "PE" });
  expect(editText({ uf: "SP" })).toContain('"uf": "SP"');
});

test("um sim ou não se conserta com a palavra que a tela mostra", () => {
  expect(parseEdited("não", true)).toBe(false);
  expect(parseEdited("Sim", false)).toBe(true);
  expect(parseEdited("talvez", true)).toBe("talvez");
});
