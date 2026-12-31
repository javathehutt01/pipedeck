import { expect, test } from "vitest";
import type { Pipeline } from "./api-types";
import { phaseSentence } from "./phase";

const running = (delivered: number) => ({ status: { phase: "running", message: "", rates: { delivered } } }) as Pipeline;

test("a frase do topo não chama de zero o que ainda anda", () => {
  expect(phaseSentence(running(0.3))).toBe("Entregando 0,3 registro por segundo.");
  expect(phaseSentence(running(0.01))).toBe("Entregando menos de 0,1 registro por segundo.");
  expect(phaseSentence(running(1))).toBe("Entregando 1 registro por segundo.");
  expect(phaseSentence(running(1_284))).toBe("Entregando 1.284 registros por segundo.");
  expect(phaseSentence(running(0))).toBe("Em dia, à espera da próxima mudança.");
});
