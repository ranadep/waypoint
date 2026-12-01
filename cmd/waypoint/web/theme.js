// Loaded in <head> so the saved theme is set before first paint. No saved choice follows the system, dark by default.
(() => {
  const root = document.documentElement, key = "waypoint-theme";
  const saved = localStorage.getItem(key);
  const set = (t) => { root.dataset.theme = t; };
  set(saved || (matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark"));
  addEventListener("DOMContentLoaded", () => {
    document.querySelectorAll("[data-theme-toggle]").forEach((b) => {
      const sync = () => { const to = root.dataset.theme === "light" ? "dark" : "light"; b.textContent = to; b.setAttribute("aria-label", `Switch to ${to} mode`); };
      b.addEventListener("click", () => { const to = root.dataset.theme === "light" ? "dark" : "light"; set(to); localStorage.setItem(key, to); sync(); });
      sync();
    });
  });
})();
