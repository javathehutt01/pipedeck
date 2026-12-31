import { type InfiniteData, QueryClient } from "@tanstack/react-query";
import { expect, test, vi } from "vitest";
import { createWorld } from "../../mock/world";
import type { Event, LiveStatus, Page, Pipeline } from "./api-types";
import { applyEvent, applyGone, applyStatus } from "./live";

const pipelines = () => createWorld("normal").pipelines as unknown as Pipeline[];
const status = (p: Pipeline, patch: Partial<LiveStatus> = {}) => ({ id: p.id, revision: p.revision, want: p.want, phase: p.status.phase, message: p.status.message, rates: p.status.rates, lag: p.status.lag, dead_letters: p.status.dead_letters, delivered: 0, ...patch }) as LiveStatus;
const event = (id: number, patch: Partial<Event> = {}) => ({ id, at: "2026-05-10T12:00:00Z", level: "info", message: `evento ${id}`, pipeline: null, connector: null, ...patch }) as Event;
const pages = (...ids: number[]): InfiniteData<Page<Event>> => ({ pages: [{ items: ids.map((id) => event(id)), next: null }], pageParams: [null] });
const all = { pipeline: "", connector: "", level: "" };

test("a situação nova entra na lista e na página sem outro pedido", () => {
  const client = new QueryClient();
  const invalidate = vi.spyOn(client, "invalidateQueries");
  const list = pipelines();
  const first = list[0]!;
  client.setQueryData(["pipelines"], list);
  client.setQueryData(["pipelines", first.id], first);
  applyStatus(client, list.map((p) => status(p, p === first ? { dead_letters: 99 } : {})));
  expect(client.getQueryData<Pipeline[]>(["pipelines"])![0]!.status.dead_letters).toBe(99);
  expect(client.getQueryData<Pipeline>(["pipelines", first.id])!.status.dead_letters).toBe(99);
  expect(invalidate).not.toHaveBeenCalled();
});

test("um pipeline apagado sai da lista de quem está com a tela aberta", () => {
  const client = new QueryClient();
  const invalidate = vi.spyOn(client, "invalidateQueries");
  const list = pipelines();
  client.setQueryData(["pipelines"], list);
  applyGone(client, [list[1]!.id]);
  expect(client.getQueryData<Pipeline[]>(["pipelines"])!.map((p) => p.id)).toEqual(list.filter((_, i) => i !== 1).map((p) => p.id));
  expect(invalidate).toHaveBeenCalledWith({ queryKey: ["connectors"] });
});

test("os totais do canal não entram pela metade", () => {
  const client = new QueryClient();
  const list = pipelines();
  client.setQueryData(["pipelines"], list);
  applyStatus(client, [status(list[0]!, { delivered: 999_999_999 } as Partial<LiveStatus>)]);
  expect(client.getQueryData<Pipeline[]>(["pipelines"])![0]!.status.totals).toEqual(list[0]!.status.totals);
});

test("quando o estado muda, a tela busca a explicação", () => {
  const client = new QueryClient();
  const invalidate = vi.spyOn(client, "invalidateQueries");
  const list = pipelines();
  client.setQueryData(["pipelines"], list);
  applyStatus(client, [status(list[0]!, { phase: "failed" })]);
  expect(invalidate).toHaveBeenCalledWith({ queryKey: ["pipelines"] });
});

test("um evento atrasado entra no lugar dele", () => {
  const client = new QueryClient();
  client.setQueryData(["events", all], pages(7, 5));
  applyEvent(client, event(6));
  applyEvent(client, event(6));
  expect(client.getQueryData<InfiniteData<Page<Event>>>(["events", all])!.pages[0]!.items.map((e) => e.id)).toEqual([7, 6, 5]);
});

test("um evento só entra na lista cujo filtro ele atende", () => {
  const client = new QueryClient();
  const errors = { ...all, level: "error" };
  client.setQueryData(["events", errors], pages(1));
  applyEvent(client, event(2));
  applyEvent(client, event(3, { level: "error" }));
  expect(client.getQueryData<InfiniteData<Page<Event>>>(["events", errors])!.pages[0]!.items.map((e) => e.id)).toEqual([3, 1]);
});
