import { useSyncExternalStore } from "react";

// Um relógio só para a página inteira. Cada "há 2 min" lê o mesmo valor, e nenhum deles cria um timer.
let now = Date.now();
let timer = 0;
const listeners = new Set<() => void>();

function tick() {
  if (document.hidden) return;
  now = Date.now();
  for (const listener of listeners) listener();
}

function subscribe(listener: () => void) {
  if (listeners.size === 0) {
    now = Date.now();
    timer = window.setInterval(tick, 5_000);
    document.addEventListener("visibilitychange", tick);
  }
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
    if (listeners.size === 0) {
      clearInterval(timer);
      document.removeEventListener("visibilitychange", tick);
    }
  };
}

export const useNow = () => useSyncExternalStore(subscribe, () => now);
