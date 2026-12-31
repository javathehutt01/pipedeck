import { cleanup } from "@testing-library/react";
import { afterEach } from "vitest";

// O jsdom não abre `<dialog>`. A tela só precisa que o conteúdo apareça e suma.
HTMLDialogElement.prototype.showModal ??= function showModal(this: HTMLDialogElement) {
  this.open = true;
};
HTMLDialogElement.prototype.close ??= function close(this: HTMLDialogElement) {
  this.open = false;
};

afterEach(() => {
  cleanup();
  localStorage.clear();
});
