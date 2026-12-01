// A four-point star in place of the arrow, with a short fading trail.
if (matchMedia("(hover: hover) and (pointer: fine)").matches) {
  const still = matchMedia("(prefers-reduced-motion: reduce)").matches;
  const HOVER = 'a, button, [role="button"], label, summary', GAP = 14;
  const star = document.createElement("div");
  star.className = "star-cursor"; star.setAttribute("aria-hidden", "true"); star.append(document.createElement("i"));
  document.body.append(star);
  document.documentElement.classList.add("has-star-cursor");
  let lx = -100, ly = -100;

  const trail = (x, y) => {
    const s = document.createElement("span");
    s.className = "star-trail"; document.body.append(s);
    s.animate([
      { transform: `translate(${x}px, ${y}px) scale(1)`, opacity: 0.6 },
      { transform: `translate(${x}px, ${y + 10}px) scale(0.3)`, opacity: 0 },
    ], { duration: 700, easing: "cubic-bezier(0.22, 1, 0.36, 1)" }).onfinish = () => s.remove();
  };

  addEventListener("mousemove", (e) => {
    star.style.transform = `translate(${e.clientX}px, ${e.clientY}px)`;
    star.classList.add("is-on");
    star.classList.toggle("hovering", !!e.target.closest?.(HOVER));
    if (!still && Math.hypot(e.clientX - lx, e.clientY - ly) > GAP) { trail(e.clientX, e.clientY); lx = e.clientX; ly = e.clientY; }
  }, { passive: true });
  addEventListener("mousedown", () => star.classList.add("clicking"));
  addEventListener("mouseup", () => star.classList.remove("clicking"));
  document.addEventListener("mouseout", (e) => { if (!e.relatedTarget) star.classList.remove("is-on"); });
}
