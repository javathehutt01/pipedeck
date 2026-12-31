import { describe, expect, test } from "vitest";
import { ago, bytes, compact, dateTime, day, dayAndTime, duration, parseBytes, percent, plain, plural, rate, until, words } from "./format";

describe("números", () => {
  test("encurta só a partir de dez mil", () => {
    expect(compact(9_999)).toBe("9.999");
    expect(compact(12_345)).toBe("12,3 mil");
    expect(compact(4_800_000)).toBe("4,8 mi");
  });

  test("uma taxa pequena mostra uma casa", () => {
    expect(rate(0)).toBe("0/s");
    expect(rate(0.4)).toBe("0,4/s");
    expect(rate(1_284)).toBe("1.284/s");
  });

  test("uma porcentagem só chega a 100 quando acabou", () => {
    expect(percent(999, 1000)).toBe("99%");
    expect(percent(1000, 1000)).toBe("100%");
    expect(percent(0, 0)).toBe("0%");
  });

  test("escreve e lê tamanhos", () => {
    expect(bytes(0)).toBe("0 B");
    expect(bytes(1536)).toBe("1,5 KB");
    expect(parseBytes("10 MB")).toBe(10 * 1024 ** 2);
    expect(parseBytes("1,5 GB/s")).toBe(1.5 * 1024 ** 3);
    expect(parseBytes("")).toBe(0);
    expect(parseBytes("dez megas")).toBeNull();
  });

  test("lê o ponto como o separador de milhares que a própria tela escreve", () => {
    expect(parseBytes("1.500 MB")).toBe(1_500 * 1024 ** 2);
    expect(parseBytes(bytes(1_023.5 * 1024 ** 2))).toBe(1_023.5 * 1024 ** 2);
    expect(parseBytes("1.5 GB")).toBe(1.5 * 1024 ** 3);
  });
});

describe("tempo", () => {
  test("diz a duração em palavras", () => {
    expect(duration(0)).toBe("0 s");
    expect(duration(0.4)).toBe("menos de 1 s");
    expect(duration(59)).toBe("59 s");
    expect(duration(120)).toContain("2 min");
  });

  test("diz há quanto tempo e em quanto tempo", () => {
    const now = Date.parse("2026-05-10T12:00:00Z");
    expect(ago("2026-05-10T11:59:58Z", now)).toBe("agora");
    expect(ago("2026-05-10T11:59:20Z", now)).toBe("há 40 s");
    expect(until("2026-05-10T12:00:30Z", now)).toBe("em 30 s");
    expect(until("2026-05-10T11:00:00Z", now)).toBe("agora");
  });
});

describe("palavras", () => {
  test("o plural segue o número", () => {
    expect(plural(1, "registro", "registros")).toBe("1 registro");
    expect(plural(0, "registro", "registros")).toBe("0 registros");
    expect(plural(1_500, "registro", "registros")).toBe("1.500 registros");
  });

  test("uma lista termina com e", () => expect(words(["cpf", "nome", "email"])).toBe("cpf, nome e email"));
  test("a busca ignora acento e maiúscula", () => expect(plain(" Produção ")).toBe("producao"));
});

test("uma data que não existe não quebra a página", () => {
  for (const write of [dateTime, day, dayAndTime, ago, until]) expect(write("isto não é uma data")).toBe("data desconhecida");
});
