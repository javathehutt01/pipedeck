import { useCallback, useEffect, useRef, useState } from "react";

const prefix = "pipedeck:draft:";

export function readDraft<T>(key: string): T | null {
  try {
    const text = localStorage.getItem(prefix + key);
    return text ? (JSON.parse(text) as T) : null;
  } catch {
    return null;
  }
}

export function dropDraft(key: string) {
  try {
    localStorage.removeItem(prefix + key);
  } catch {
    // Sem armazenamento não há rascunho para apagar.
  }
}

/** dropDrafts apaga tudo ao sair da conta: o computador pode ser de mais gente. */
export function dropDrafts() {
  try {
    for (const key of Object.keys(localStorage)) if (key.startsWith(prefix)) localStorage.removeItem(key);
  } catch {
    // Sem armazenamento não há rascunho para apagar.
  }
}

export function writeDraft(key: string, value: unknown) {
  try {
    localStorage.setItem(prefix + key, JSON.stringify(value));
  } catch {
    // Sem espaço ou sem permissão, o rascunho vale só nesta página.
  }
}

/** useDraft é um `useState` que sobrevive a recarregar a página. `mend` completa um rascunho que uma versão antiga da tela guardou. */
export function useDraft<T>(key: string, initial: () => T, mend: (old: T) => T = (old) => old) {
  const [saved] = useState(() => {
    const old = readDraft<T>(key);
    return old && mend(old);
  });
  const [restored, setRestored] = useState(saved !== null);
  const [value, setValue] = useState<T>(() => saved ?? initial());
  const touched = useRef(false);
  const dropped = useRef(false);

  useEffect(() => {
    if (!touched.current || dropped.current) return;
    writeDraft(key, value);
  }, [key, value]);

  const change = useCallback((next: T | ((old: T) => T)) => {
    touched.current = true;
    setValue(next);
  }, []);
  const drop = useCallback(() => {
    dropped.current = true;
    dropDraft(key);
  }, [key]);
  const reset = useCallback((next: T) => {
    dropDraft(key);
    touched.current = false;
    setRestored(false);
    setValue(next);
  }, [key]);
  return { value, change, drop, reset, restored };
}

/** useSettled devolve o valor depois que ele para de mudar. A prévia espera a pessoa terminar de digitar. */
export function useSettled<T>(value: T, ms = 500): T {
  const [settled, setSettled] = useState(value);
  useEffect(() => {
    const timer = setTimeout(() => setSettled(value), ms);
    return () => clearTimeout(timer);
  }, [value, ms]);
  return settled;
}
