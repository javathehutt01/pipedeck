/**
 * keepFocus cuida de quem usa o teclado ou um leitor de tela. Quando o botão com o foco some ou se desliga, o navegador
 * manda o foco para o começo da página. Aqui ele volta para o botão, ou para o lugar mais perto que continua na tela.
 */
export function keepFocus(doc: Document = document): () => void {
  let path: HTMLElement[] = [];
  const lost = () => doc.activeElement === null || doc.activeElement === doc.body;
  const off = (e: HTMLElement) => "disabled" in e && e.disabled === true;

  const remember = (e: FocusEvent) => {
    path = [];
    for (let at = e.target as HTMLElement | null; at && at !== doc.body; at = at.parentElement) path.push(at);
  };
  // Quem clica em um lugar vazio quis tirar o foco. O botão continua ali, e nada deve trazer o foco de volta.
  const leave = () => queueMicrotask(() => {
    if (lost() && path[0]?.isConnected && !off(path[0])) path = [];
  });
  const rescue = () => {
    const last = path[0];
    if (!last || !lost()) return;
    if (last.isConnected) {
      // Um botão que espera a resposta volta logo. Levar o foco para outro lugar faria a pessoa se perder.
      if (!off(last)) last.focus({ preventScroll: true });
      return;
    }
    const modal = [...doc.querySelectorAll<HTMLDialogElement>("dialog[open]")].at(-1);
    const near = path.find((e) => e.isConnected && e.matches("dialog, section, form, li, tr, main") && (!modal || modal.contains(e))) ?? modal ?? doc.querySelector<HTMLElement>("main");
    if (!near) return;
    if (!near.hasAttribute("tabindex")) near.tabIndex = -1;
    near.focus({ preventScroll: true });
  };

  const watcher = new MutationObserver(rescue);
  watcher.observe(doc.body, { subtree: true, childList: true, attributes: true, attributeFilter: ["disabled"] });
  doc.addEventListener("focusin", remember);
  doc.addEventListener("focusout", leave);
  return () => {
    watcher.disconnect();
    doc.removeEventListener("focusin", remember);
    doc.removeEventListener("focusout", leave);
  };
}
