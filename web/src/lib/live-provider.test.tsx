// @vitest-environment jsdom
import "../setup-tests";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render } from "@testing-library/react";
import { afterEach, beforeEach, expect, test, vi } from "vitest";
import { LiveProvider } from "./live";

const opened: Channel[] = [];

class Channel extends EventTarget {
  static readonly CLOSED = 2;
  readyState = 1;
  onopen?: () => void;
  onerror?: () => void;
  constructor() {
    super();
    opened.push(this);
  }
  close() {
    this.readyState = Channel.CLOSED;
  }
}

beforeEach(() => {
  opened.length = 0;
  vi.useFakeTimers();
  vi.stubGlobal("EventSource", Channel);
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

test("um canal que morreu sem avisar é aberto de novo, e um quieto não", () => {
  render(<QueryClientProvider client={new QueryClient()}><LiveProvider>{null}</LiveProvider></QueryClientProvider>);
  const wait = (seconds: number) => act(() => { vi.advanceTimersByTime(seconds * 1_000); });
  for (let i = 0; i < 6; i++) {
    wait(15);
    opened[0]!.dispatchEvent(new MessageEvent("ping", { data: "vivo" }));
  }
  expect(opened).toHaveLength(1);
  wait(46);
  expect(opened).toHaveLength(2);
  expect(opened[0]!.readyState).toBe(Channel.CLOSED);
});
