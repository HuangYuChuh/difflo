(() => {
  const api = window.DiffloConsole;
  if (!api || typeof api.apiFetch !== "function") {
    return;
  }

  const bar = document.getElementById("captchaStatusBar");
  const modeEl = document.getElementById("captchaStrategyBadge");
  const listEl = document.getElementById("captchaProviderList");
  const metaEl = document.getElementById("captchaStatusMeta");
  if (!bar || !modeEl || !listEl || !metaEl) {
    return;
  }

  let reqSeq = 0;

  function formatRemaining(seconds) {
    const s = Number(seconds || 0);
    if (!Number.isFinite(s) || s <= 0) return "";
    if (s < 60) return `${Math.ceil(s)}s`;
    const m = Math.floor(s / 60);
    const rem = Math.ceil(s % 60);
    return rem > 0 ? `${m}m ${rem}s` : `${m}m`;
  }

  function renderMessage(message, metaText, hideBadge = false) {
    modeEl.hidden = hideBadge;
    listEl.replaceChildren();
    const empty = document.createElement("span");
    empty.className = "captcha-empty";
    empty.textContent = message;
    listEl.appendChild(empty);
    metaEl.textContent = metaText;
  }

  function renderUnauthorized() {
    const hasToken = typeof api.getStoredToken === "function" && Boolean(api.getStoredToken());
    if (!hasToken) {
      renderMessage(
        "Enter your API Bearer token above and click Apply Token to view captcha pool status.",
        "auth required · read-only",
        true
      );
      return;
    }
    renderMessage(
      "Invalid API Bearer token. Enter a valid Bearer token above to view captcha pool status.",
      "unauthorized · read-only",
      true
    );
  }

  function renderStatus(payload) {
    const strategy = payload && payload.strategy === "failover" ? "failover" : "balanced";
    const providers = Array.isArray(payload?.providers) ? payload.providers : [];

    modeEl.hidden = false;
    modeEl.textContent = strategy === "failover" ? "Failover" : "Balanced";
    modeEl.dataset.strategy = strategy;

    if (providers.length === 0) {
      renderMessage(
        "No captcha providers configured (read-only · managed via config.json + Vault)",
        "0 providers"
      );
      return;
    }

    listEl.replaceChildren();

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
    const seq = ++reqSeq;
    try {
      const resp = await api.apiFetch("/console/api/flow/captcha-status");
      if (seq !== reqSeq) {
        return;
      }
      if (resp.status === 401) {
        renderUnauthorized();
        return;
      }
      if (!resp.ok) {
        renderMessage("Captcha pool status unavailable.", `status HTTP ${resp.status}`, true);
        return;
      }
      const data = await resp.json();
      if (seq !== reqSeq) {
        return;
      }
      renderStatus(data);
    } catch (err) {
      if (seq !== reqSeq) {
        return;
      }
      const msg = String(err?.message || err || "");
      if (/\b401\b|unauthorized/i.test(msg)) {
        renderUnauthorized();
        return;
      }
      renderMessage("Captcha pool status unavailable.", "status unavailable", true);
    }
  }

  const refreshBtn = document.getElementById("refreshBtn");
  if (refreshBtn) {
    refreshBtn.addEventListener("click", () => loadCaptchaStatus());
  }
  const tokenForm = document.getElementById("tokenForm");
  if (tokenForm) {
    tokenForm.addEventListener("submit", () => loadCaptchaStatus());
  }
  const clearTokenBtn = document.getElementById("clearTokenBtn");
  if (clearTokenBtn) {
    clearTokenBtn.addEventListener("click", () => loadCaptchaStatus());
  }
  if (typeof api.onSectionChange === "function") {
    api.onSectionChange((section) => {
      if (section === "accounts") {
        loadCaptchaStatus();
      }
    });
  }

  loadCaptchaStatus();
})();
