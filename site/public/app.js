(() => {
  // Recorded runs of one command against a demo service.
  const SCENES = {
    complete: { tab: "All intact", coverage: "complete", exit: 0,
      sources: [["disk", "read in full", true]],
      verdict: "34 errors. Nothing is known to be missing." },
    fallback: { tab: "Primary missing", coverage: "complete", exit: 0,
      sources: [["archive", "path unavailable", false], ["disk", "read in full", true]],
      verdict: "34 errors. The local copy answered in full." },
    partial: { tab: "Damaged file", coverage: "partial", exit: 3,
      sources: [["disk", "1 unreadable or damaged file", false]],
      verdict: "At least 34 errors. One file could not be read." },
    unverified: { tab: "Journal only", coverage: "unverified", exit: 3,
      sources: [["journald", "cannot prove completeness", false]],
      verdict: "3 errors reported. There may be more." },
    unavailable: { tab: "Nothing reachable", coverage: "unavailable", exit: 1,
      sources: [["disk", "directory unavailable", false]],
      verdict: "No answer. That does not mean no errors." },
  };
  const term = document.querySelector("[data-evidence]");
  if (term) {
    const tabs = Object.entries(SCENES)
      .map(([name, scene]) => `<button type="button" data-scene="${name}">${scene.tab}</button>`).join("");
    term.innerHTML = `<div class="term-tabs" role="group" aria-label="What happened to the evidence">${tabs}</div>
      <p class="command"><span>$</span> vela query --service checkout --level error</p>
      <div class="result" aria-live="polite"></div>`;
    const show = (name) => {
      const { sources, verdict, coverage, exit } = SCENES[name];
      term.dataset.coverage = coverage;
      term.querySelectorAll("button").forEach((button) => {
        button.setAttribute("aria-pressed", String(button.dataset.scene === name));
      });
      const rows = sources.map(([source, state, ok]) =>
        `<li class="${ok ? "ok" : "bad"}"><b>${source}</b><span>${state}</span></li>`).join("");
      term.querySelector(".result").innerHTML = `<ul>${rows}</ul><p class="verdict">${verdict}</p>
        <p class="meta"><span class="value">coverage: ${coverage}</span><span>exit ${exit}</span></p>`;
    };
    term.addEventListener("click", (event) => {
      const button = event.target.closest("[data-scene]");
      if (button) show(button.dataset.scene);
    });
    show("fallback");
  }

  document.querySelectorAll("[data-tabs]").forEach((group) => {
    const tabs = [...group.querySelectorAll("[role=tab]")];
    const select = (tab) => tabs.forEach((other) => {
      const on = other === tab;
      other.setAttribute("aria-selected", String(on));
      other.tabIndex = on ? 0 : -1;
      document.getElementById(other.getAttribute("aria-controls")).hidden = !on;
    });
    tabs.forEach((tab, index) => {
      tab.addEventListener("click", () => select(tab));
      tab.addEventListener("keydown", (event) => {
        const step = { ArrowDown: 1, ArrowRight: 1, ArrowUp: -1, ArrowLeft: -1 }[event.key];
        if (!step) return;
        event.preventDefault();
        const next = tabs[(index + step + tabs.length) % tabs.length];
        select(next);
        next.focus();
      });
    });
  });

  document.querySelectorAll("[data-copy]").forEach((button) => {
    button.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(button.parentElement.querySelector("pre").textContent.trim());
        button.textContent = "Copied";
      } catch {
        button.textContent = "Copy failed";
      }
      window.setTimeout(() => { button.textContent = "Copy"; }, 1600);
    });
  });
})();
