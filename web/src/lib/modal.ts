import { type RefObject, useLayoutEffect } from "react";

/**
 * useModal abre e fecha um `<dialog>`. A limpeza fecha antes de o elemento sair da página: só assim o navegador
 * devolve o foco ao botão que o abriu.
 */
export function useModal(ref: RefObject<HTMLDialogElement | null>, open: boolean) {
  useLayoutEffect(() => {
    const dialog = ref.current;
    if (!open || !dialog) return;
    if (!dialog.open) dialog.showModal();
    return () => dialog.close();
  }, [ref, open]);
}
