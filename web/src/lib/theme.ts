import { useSyncExternalStore } from "react";

export type ThemeChoice = "system" | "light" | "dark";

const key = "pipedeck:theme";
const listeners = new Set<() => void>();
const system = () => window.matchMedia("(prefers-color-scheme: dark)");

// Sem armazenamento, a escolha vale até recarregar.
let chosen: ThemeChoice | null = null;

function read(): ThemeChoice {
  if (chosen) return chosen;
  try {
    const saved = localStorage.getItem(key);
    return saved === "light" || saved === "dark" ? saved : "system";
  } catch {
    return "system";
  }
}

function apply() {
  const choice = read();
  const dark = choice === "dark" || (choice === "system" && system().matches);
  document.documentElement.dataset.theme = dark ? "dark" : "light";
  for (const listener of listeners) listener();
}

/** watchTheme acompanha o sistema e as outras abas. A primeira pintura é do `theme.js`. */
export function watchTheme() {
  system().addEventListener("change", apply);
  window.addEventListener("storage", (e) => {
    if (e.key !== key) return;
    chosen = null;
    apply();
  });
}

export function setTheme(choice: ThemeChoice) {
  chosen = choice;
  try {
    if (choice === "system") localStorage.removeItem(key);
    else localStorage.setItem(key, choice);
  } catch {
    // `chosen` já guarda a escolha desta aba.
  }
  apply();
}

export function useTheme(): ThemeChoice {
  return useSyncExternalStore((listener) => {
    listeners.add(listener);
    return () => listeners.delete(listener);
  }, read);
}
