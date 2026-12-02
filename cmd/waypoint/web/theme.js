// Loaded in <head> so the saved theme is set before first paint. No saved choice follows the system, dark by default.
// Switching plays a reveal: light spreads out of the button, and on the way back drains into it.
(() => {
  const root = document.documentElement, key = "waypoint-theme";
  const FEATHER = 160, MS = 700;
  const set = (t) => { root.dataset.theme = t; };
  set(localStorage.getItem(key) || (matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark"));

  const sync = () => document.querySelectorAll("[data-theme-toggle]").forEach((b) => {
    const to = root.dataset.theme === "light" ? "dark" : "light";
    b.textContent = to; b.setAttribute("aria-label", `Switch to ${to} mode`);
  });

  const flip = (b) => {
    const to = root.dataset.theme === "light" ? "dark" : "light", light = to === "light";
    const apply = () => { set(to); localStorage.setItem(key, to); sync(); };
    if (!document.startViewTransition || matchMedia("(prefers-reduced-motion: reduce)").matches) return apply();

    const r = b.getBoundingClientRect(), x = r.left + r.width / 2, y = r.top + r.height / 2;
    const R = Math.hypot(Math.max(x, innerWidth - x), Math.max(y, innerHeight - y)) + FEATHER;
    root.style.setProperty("--lx", `${x}px`); root.style.setProperty("--ly", `${y}px`);
    root.style.setProperty("--lr", light ? "0px" : `${R}px`);
    root.classList.add(light ? "vt-in" : "vt-out");

    const vt = document.startViewTransition(apply);
    vt.ready.then(() => root.animate(
      [{ "--lr": light ? "0px" : `${R}px` }, { "--lr": light ? `${R}px` : "0px" }],
      { duration: MS, easing: "cubic-bezier(0.65, 0, 0.35, 1)", fill: "both", pseudoElement: light ? "::view-transition-new(root)" : "::view-transition-old(root)" },
    ));
    vt.finished.finally(() => { root.classList.remove("vt-in", "vt-out"); ["--lx", "--ly", "--lr"].forEach((p) => root.style.removeProperty(p)); });
  };

  addEventListener("DOMContentLoaded", () => {
    document.querySelectorAll("[data-theme-toggle]").forEach((b) => b.addEventListener("click", () => flip(b)));
    sync();
  });
})();
