// Aplica o tema escolhido antes da primeira pintura. Fica em um arquivo próprio porque o CSP não deixa script em linha.
(function () {
  var theme = null;
  try {
    theme = localStorage.getItem("pipedeck:theme");
  } catch {
    /* sem armazenamento, vale o do sistema */
  }
  var dark = theme === "dark" || (theme !== "light" && matchMedia("(prefers-color-scheme: dark)").matches);
  document.documentElement.dataset.theme = dark ? "dark" : "light";
})();
