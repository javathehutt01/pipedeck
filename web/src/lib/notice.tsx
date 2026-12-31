import { createContext, type ReactNode, useCallback, useContext, useMemo, useRef, useState } from "react";

export interface Notice {
  id: number;
  tone: "ok" | "bad";
  text: string;
}

interface Notices {
  list: Notice[];
  notify: (text: string, tone?: Notice["tone"]) => void;
  dismiss: (id: number) => void;
}

const NoticeContext = createContext<Notices>({ list: [], notify: () => {}, dismiss: () => {} });
export const useNotices = () => useContext(NoticeContext);

/** NoticeProvider mostra o resultado de uma ação quando a tela onde ela começou já mudou. */
export function NoticeProvider({ children }: { children: ReactNode }) {
  const [list, setList] = useState<Notice[]>([]);
  const counter = useRef(0);
  const dismiss = useCallback((id: number) => setList((old) => old.filter((n) => n.id !== id)), []);
  const notify = useCallback<Notices["notify"]>(
    (text, tone = "ok") => {
      const id = ++counter.current;
      setList((old) => [...old.slice(-2), { id, tone, text }]);
      window.setTimeout(() => dismiss(id), tone === "bad" ? 10_000 : 5_000);
    },
    [dismiss],
  );
  const value = useMemo(() => ({ list, notify, dismiss }), [list, notify, dismiss]);
  return <NoticeContext value={value}>{children}</NoticeContext>;
}
