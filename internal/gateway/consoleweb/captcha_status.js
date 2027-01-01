(() => {
  const bar = document.getElementById("captchaStatusBar");
  const modeEl = document.getElementById("captchaStrategyBadge");
  const listEl = document.getElementById("captchaProviderList");
  const metaEl = document.getElementById("captchaStatusMeta");
  if (!bar || !modeEl || !listEl || !metaEl) {
    return;
  }

  function formatRemaining(seconds) {
    const s = Number(seconds || 0);
    if (!Number.isFinite(s) || s <= 0) return "";
    if (s < 60) return `${Math.ceil(s)}s`;
    const m = Math.floor(s / 60);
    const rem = Math.ceil(s % 60);
    return rem > 0 ? `${m}m ${rem}s` : `${m}m`;
  }

  function renderStatus(payload) {
    const strategy = payload && payload.strategy === "failover" ? "failover" : "balanced";
    const providers = Array.isArray(payload?.providers) ? payload.providers : [];

    modeEl.textContent = strategy === "failover" ? "Failover" : "Balanced";
    modeEl.dataset.strategy = strategy;
    listEl.textContent = "";

    if (providers.length === 0) {
      const empty = document.createElement("span");
      empty.className = "captcha-empty";
      empty.textContent = "No captcha providers configured (read-only · managed via config.json + Vault)";
      listEl.appendChild(empty);
      metaEl.textContent = "0 providers";
      return;
    }

    let activeCount = 0;
    let cooldownCount = 0;
    for (const p of providers) {
      const state = p.status === "cooldown" ? "cooldown" : p.status === "disabled" ? "disabled" : "active";
      if (state === "active") activeCount++;
      if (state === "cooldown") cooldownCount++;

      const chip = document.createElement("div");
      chip.className = `captcha-chip captcha-state-${state}`;

      const dot = document.createElement("span");
      dot.className = `captcha-dot captcha-dot-${state}`;
      dot.setAttribute("aria-hidden", "true");
      chip.appendChild(dot);

      const label = document.createElement("span");
      label.className = "captcha-chip-name";
      label.textContent = p.name || p.id || p.provider || "provider";
      chip.appendChild(label);

      const stateText = document.createElement("span");
      stateText.className = "captcha-chip-state";
      if (state === "cooldown") {
        const rem = formatRemaining(p.cooldown_remaining_seconds);
        stateText.textContent = rem ? `cooldown · ${rem}` : "cooldown";
      } else {
        stateText.textContent = state;
      }
      chip.appendChild(stateText);

      if (state === "cooldown" && p.cooldown_reason) {
        const reason = document.createElement("span");
        reason.className = "captcha-chip-reason";
        reason.textContent = p.cooldown_reason;
        reason.title = p.cooldown_reason;
        chip.appendChild(reason);
      }

      listEl.appendChild(chip);
    }

    const parts = [`${activeCount} active`];
    if (cooldownCount > 0) parts.push(`${cooldownCount} cooldown`);
    metaEl.textContent = `${parts.join(" · ")} · read-only`;
  }

  async function loadCaptchaStatus() {
    if (!window.diffloConsole || typeof window.diffloConsole.apiFetch !== "function") {
      return;
    }
    try {
      const resp = await window.diffloConsole.apiFetch("/console/api/flow/captcha-status");
      if (!resp.ok) {
        metaEl.textContent = `status HTTP ${resp.status}`;
        return;
      }
      const data = await resp.json();
      renderStatus(data);
    } catch (_) {
      metaEl.textContent = "status unavailable";
    }
  }

  const refreshBtn = document.getElementById("refreshBtn");
  if (refreshBtn) {
    refreshBtn.addEventListener("click", () => loadCaptchaStatus());
  }
  const tokenForm = document.getElementById("tokenForm");
  if (tokenForm) {
    tokenForm.addEventListener("submit", () => {
      setTimeout(() => loadCaptchaStatus(), 50);
    });
  }
  window.addEventListener("load", () => loadCaptchaStatus());
  loadCaptchaStatus();
})();
