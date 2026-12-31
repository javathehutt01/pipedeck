import { type ReactNode, useEffect, useId, useRef, useState } from "react";
import { useModal } from "../lib/modal";
import { Button, Failure, IconButton } from "./base";

interface DialogProps {
  title: ReactNode;
  open: boolean;
  close: () => void;
  children: ReactNode;
  wide?: boolean;
  /** Um pedido está em andamento. Fechar agora esconderia a resposta. */
  busy?: boolean;
  /** O conteúdo se perde ao fechar. Só um botão fecha, nunca o Esc nem um clique fora. */
  firm?: boolean;
}

export function Dialog({ title, open, close, children, wide, busy, firm }: DialogProps) {
  const ref = useRef<HTMLDialogElement>(null);
  const pressed = useRef<EventTarget | null>(null);
  const id = useId();
  useModal(ref, open);
  // Em um formulário, a pessoa abre para digitar. O navegador poria o foco no botão de fechar.
  useEffect(() => {
    if (open) ref.current?.querySelector<HTMLElement>(".dialog-body.fields :is(input, select, textarea)")?.focus();
  }, [open]);
  const held = busy || firm;
  return (
    <dialog
      ref={ref}
      className={wide ? "dialog wide" : "dialog"}
      aria-labelledby={id}
      onKeyDown={(e) => { if (held && e.key === "Escape") e.preventDefault(); }}
      onCancel={(e) => { if (held) e.preventDefault(); }}
      onClose={() => {
        if (!open || ref.current?.open) return;
        // O navegador fecha no segundo Esc sem perguntar. O que está aqui ainda não pode sumir.
        if (held) ref.current?.showModal();
        else close();
      }}
      // Quem marca um texto e solta o botão fora do diálogo não pediu para fechar.
      onPointerDown={(e) => { pressed.current = e.target; }}
      onClick={(e) => { if (!held && e.target === ref.current && pressed.current === ref.current) close(); }}
    >
      {open && (
        <div className="dialog-inner">
          <header>
            <h2 id={id}>{title}</h2>
            <IconButton icon="close" label="Fechar" disabled={busy} onClick={close} />
          </header>
          {children}
        </div>
      )}
    </dialog>
  );
}

interface ConfirmProps {
  title: string;
  /** O botão diz o que vai acontecer. */
  action: string;
  open: boolean;
  close: () => void;
  run: () => Promise<unknown>;
  danger?: boolean;
  /** Quando não tem volta, a pessoa digita este nome. */
  typed?: string;
  children: ReactNode;
}

/** Confirm pede uma decisão antes de algo difícil de desfazer. */
export function Confirm({ title, action, open, close, run, danger, typed, children }: ConfirmProps) {
  const [text, setText] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<unknown>(null);
  useEffect(() => {
    if (!open) return;
    setText("");
    setError(null);
  }, [open]);
  const id = useId();
  const submit = async () => {
    setBusy(true);
    setError(null);
    try {
      await run();
      close();
    } catch (e) {
      setError(e);
    } finally {
      setBusy(false);
    }
  };
  return (
    <Dialog title={title} open={open} close={close} busy={busy}>
      <form className="dialog-body" onSubmit={(e) => { e.preventDefault(); void submit(); }}>
        <div className="prose">{children}</div>
        {typed !== undefined && (
          <div className="control">
            <label htmlFor={id}>Digite <strong className="break">{typed}</strong> para confirmar</label>
            <input id={id} value={text} onChange={(e) => setText(e.target.value)} autoComplete="off" spellCheck={false} />
          </div>
        )}
        <Failure error={error} />
        <footer>
          <Button disabled={busy} onClick={close}>Voltar</Button>
          <Button type="submit" tone={danger ? "danger" : "primary"} busy={busy} disabled={typed !== undefined && text.trim() !== typed.trim()}>{action}</Button>
        </footer>
      </form>
    </Dialog>
  );
}
