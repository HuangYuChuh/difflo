(() => {
  const TOKEN_STORAGE_KEY = "difflo_console_api_token";

  const state = {
    accounts: [],
    editingId: null,
    editingAccount: null,
  };

  const els = {
    serverMeta: document.getElementById("serverMeta"),
    tokenForm: document.getElementById("tokenForm"),
    apiTokenInput: document.getElementById("apiTokenInput"),
    clearTokenBtn: document.getElementById("clearTokenBtn"),
    statTotal: document.getElementById("statTotal"),
    statActive: document.getElementById("statActive"),
    statDisabled: document.getElementById("statDisabled"),
    statAttention: document.getElementById("statAttention"),
    openImportBtn: document.getElementById("openImportBtn"),
    openBatchBtn: document.getElementById("openBatchBtn"),
    exportBtn: document.getElementById("exportBtn"),
    exportCredsCheck: document.getElementById("exportCredsCheck"),
    refreshBtn: document.getElementById("refreshBtn"),
    noticeBanner: document.getElementById("noticeBanner"),
    accountsTbody: document.getElementById("accountsTbody"),
    accountDialog: document.getElementById("accountDialog"),
    accountForm: document.getElementById("accountForm"),
    accountDialogTitle: document.getElementById("accountDialogTitle"),
    accountFormError: document.getElementById("accountFormError"),
    editingIdentityRow: document.getElementById("editingIdentityRow"),
    editingIdentityText: document.getElementById("editingIdentityText"),
    cookiesLabel: document.getElementById("cookiesLabel"),
    cookiesInput: document.getElementById("cookiesInput"),
    cookiesHint: document.getElementById("cookiesHint"),
    aliasInput: document.getElementById("aliasInput"),
    tierSelect: document.getElementById("tierSelect"),
    proxyInput: document.getElementById("proxyInput"),
    proxyCurrentHint: document.getElementById("proxyCurrentHint"),
    clearProxyRow: document.getElementById("clearProxyRow"),
    clearProxyCheck: document.getElementById("clearProxyCheck"),
    imageConcInput: document.getElementById("imageConcInput"),
    videoConcInput: document.getElementById("videoConcInput"),
    priorityInput: document.getElementById("priorityInput"),
    enabledCheck: document.getElementById("enabledCheck"),
    accountSubmitBtn: document.getElementById("accountSubmitBtn"),
    batchDialog: document.getElementById("batchDialog"),
    batchForm: document.getElementById("batchForm"),
    batchFormError: document.getElementById("batchFormError"),
    batchFileInput: document.getElementById("batchFileInput"),
    batchJsonInput: document.getElementById("batchJsonInput"),
    batchResultBox: document.getElementById("batchResultBox"),
    batchSubmitBtn: document.getElementById("batchSubmitBtn"),
  };

  function getStoredToken() {
    try {
      return (sessionStorage.getItem(TOKEN_STORAGE_KEY) || "").trim();
    } catch (_) {
      return "";
    }
  }

  function setStoredToken(token) {
    const clean = (token || "").trim();
    try {
      if (clean) {
        sessionStorage.setItem(TOKEN_STORAGE_KEY, clean);
      } else {
        sessionStorage.removeItem(TOKEN_STORAGE_KEY);
      }
    } catch (_) {}
    els.apiTokenInput.value = clean;
  }

  function showNotice(message, isError = false) {
    if (!message) {
      els.noticeBanner.hidden = true;
      els.noticeBanner.textContent = "";
      return;
    }
    els.noticeBanner.hidden = false;
    els.noticeBanner.className = isError ? "notice notice-error" : "notice";
    els.noticeBanner.textContent = message;
  }

  function showBoxError(el, message) {
    if (!message) {
      el.hidden = true;
      el.textContent = "";
      return;
    }
    el.hidden = false;
    el.textContent = message;
  }

  async function apiFetch(path, options = {}) {
    const headers = new Headers(options.headers || {});
    const token = getStoredToken();
    if (token && !headers.has("Authorization")) {
      headers.set("Authorization", `Bearer ${token}`);
    }
    if (options.body && !headers.has("Content-Type")) {
      headers.set("Content-Type", "application/json");
    }

    const resp = await fetch(path, { ...options, headers });
    if (resp.status === 401) {
      els.apiTokenInput.focus();
      throw new Error("Unauthorized (401): enter a valid API Bearer token in the top bar.");
    }
    return resp;
  }

  async function apiJSON(path, options = {}) {
    const resp = await apiFetch(path, options);
    const text = await resp.text();
    let data = {};
    if (text) {
      try {
        data = JSON.parse(text);
      } catch (_) {
        data = { message: text };
      }
    }
    if (!resp.ok) {
      throw new Error(data.message || data.error || `HTTP ${resp.status}`);
    }
    return data;
  }

  async function loadMeta() {
    try {
      const meta = await apiJSON("/console/api/meta");
      const parts = ["Local Gateway", "Flow Channel"];
      if (meta.version) {
        parts.push(`v${meta.version}`);
      }
      if (meta.auth_enabled) {
        parts.push("Bearer Auth Enabled");
      }
      els.serverMeta.textContent = parts.join(" · ");
    } catch (_) {}
  }

  async function loadAccounts(quiet = false) {
    if (!quiet) {
      showNotice("");
    }
    try {
      const payload = await apiJSON("/console/api/flow/accounts");
      state.accounts = Array.isArray(payload.accounts) ? payload.accounts : [];
      renderSummary(state.accounts);
      renderAccountsTable(state.accounts);
    } catch (err) {
      renderEmptyRow(err.message || "Failed to load Flow accounts.");
      showNotice(err.message || "Failed to load Flow accounts.", true);
    }
  }

  function renderSummary(accounts) {
    let active = 0;
    let disabled = 0;
    let attention = 0;
    for (const acc of accounts) {
      if (acc.status === "disabled" || !acc.enabled) {
        disabled += 1;
      } else if (acc.status === "active" && acc.rotation_status !== "backing_off") {
        active += 1;
      } else {
        attention += 1;
      }
    }
    els.statTotal.textContent = String(accounts.length);
    els.statActive.textContent = String(active);
    els.statDisabled.textContent = String(disabled);
    els.statAttention.textContent = String(attention);
  }

  function renderEmptyRow(text) {
    els.accountsTbody.replaceChildren();
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 8;
    td.className = "empty-cell";
    td.textContent = text;
    tr.appendChild(td);
    els.accountsTbody.appendChild(tr);
  }

  function makePill(text, variant) {
    const span = document.createElement("span");
    span.className = `pill ${variant}`;
    span.textContent = text;
    return span;
  }

  function formatTimestamp(raw) {
    if (!raw) {
      return "";
    }
    const d = new Date(raw);
    if (Number.isNaN(d.getTime())) {
      return "";
    }
    return d.toISOString().replace("T", " ").slice(0, 19) + " UTC";
  }

  function renderAccountsTable(accounts) {
    if (!accounts.length) {
      renderEmptyRow("No Flow accounts configured yet. Click \"+ Import Account\" or \"Batch Import JSON\" to add one.");
      return;
    }

    els.accountsTbody.replaceChildren();
    for (const acc of accounts) {
      const tr = document.createElement("tr");

      const tdEmail = document.createElement("td");
      const primary = document.createElement("div");
      primary.className = "cell-primary";
      primary.textContent = acc.email || acc.id;
      tdEmail.appendChild(primary);
      if (acc.alias && acc.alias !== acc.email) {
        const sub = document.createElement("div");
        sub.className = "cell-sub";
        sub.textContent = acc.alias;
        tdEmail.appendChild(sub);
      }
      tr.appendChild(tdEmail);

      const tdTier = document.createElement("td");
      tdTier.appendChild(makePill(acc.tier || "unknown", "pill-tier"));
      tr.appendChild(tdTier);

      const tdCredits = document.createElement("td");
      tdCredits.className = "mono";
      tdCredits.textContent = acc.credits_known && acc.credits !== null && acc.credits !== undefined
        ? String(acc.credits)
        : (acc.credits_display || "unknown");
      tr.appendChild(tdCredits);

      const tdStatus = document.createElement("td");
      const statusVal = acc.status || (acc.enabled ? "active" : "disabled");
      const degradedRotation = statusVal === "active" && acc.rotation_status === "backing_off";
      const pillClass = degradedRotation
        ? "pill-cooldown"
        : ({
            active: "pill-active",
            disabled: "pill-disabled",
            expired: "pill-expired",
            cooldown: "pill-cooldown",
          }[statusVal] || "pill-disabled");
      tdStatus.appendChild(makePill(degradedRotation ? "active · retry" : statusVal, pillClass));
      const reason = acc.disabled_reason || acc.status_reason || "";
      if (reason) {
        const reasonEl = document.createElement("div");
        reasonEl.className = "cell-sub";
        reasonEl.textContent = reason;
        tdStatus.appendChild(reasonEl);
      }
      tr.appendChild(tdStatus);

      const tdRotation = document.createElement("td");
      const rotStatus = acc.rotation_status || "";
      if (rotStatus) {
        const rotClass = {
          healthy: "pill-active",
          backing_off: "pill-cooldown",
          expired: "pill-expired",
        }[rotStatus] || "pill-disabled";
        tdRotation.appendChild(makePill(rotStatus, rotClass));
      } else {
        tdRotation.appendChild(makePill("not rotated", "pill-disabled"));
      }
      const lastRotatedText = formatTimestamp(acc.last_rotated_at);
      if (lastRotatedText) {
        const lastEl = document.createElement("div");
        lastEl.className = "cell-sub mono";
        lastEl.textContent = `Last: ${lastRotatedText}`;
        tdRotation.appendChild(lastEl);
      }
      const nextRotText = formatTimestamp(acc.next_rotation_at);
      if (nextRotText && rotStatus === "backing_off") {
        const nextEl = document.createElement("div");
        nextEl.className = "cell-sub mono";
        nextEl.textContent = `Retry: ${nextRotText}`;
        tdRotation.appendChild(nextEl);
      }
      if (acc.last_rotation_error) {
        const rotErrEl = document.createElement("div");
        rotErrEl.className = "cell-sub rotation-err";
        rotErrEl.textContent = acc.last_rotation_error;
        tdRotation.appendChild(rotErrEl);
      }
      tr.appendChild(tdRotation);

      const tdProxy = document.createElement("td");
      tdProxy.className = "mono";
      tdProxy.textContent = acc.proxy || "direct";
      tr.appendChild(tdProxy);

      const tdConc = document.createElement("td");
      const concMain = document.createElement("div");
      concMain.className = "mono";
      const maxConc = acc.max_concurrency ?? 0;
      const imgConc = acc.image_concurrency ?? 0;
      const vidConc = acc.video_concurrency ?? 0;
      concMain.textContent = maxConc > 0
        ? `img:${imgConc} / vid:${vidConc} · max:${maxConc}`
        : `img:${imgConc} / vid:${vidConc}`;
      const concSub = document.createElement("div");
      concSub.className = "cell-sub";
      const slotBreakdown = (imgConc > 0 || vidConc > 0)
        ? ` (img ${acc.active_image_slots ?? 0}/${imgConc}, vid ${acc.active_video_slots ?? 0}/${vidConc})`
        : "";
      concSub.textContent = maxConc > 0
        ? `priority ${acc.priority ?? 0} · active ${acc.active_slots ?? 0}/${maxConc}${slotBreakdown}`
        : `priority ${acc.priority ?? 0} · active ${acc.active_slots ?? 0}${slotBreakdown}`;
      tdConc.append(concMain, concSub);
      tr.appendChild(tdConc);

      const tdActions = document.createElement("td");
      tdActions.className = "col-actions";
      const actionWrap = document.createElement("div");
      actionWrap.className = "row-actions";

      const editBtn = document.createElement("button");
      editBtn.type = "button";
      editBtn.className = "btn btn-ghost btn-sm";
      editBtn.textContent = "Edit";
      editBtn.addEventListener("click", () => openEditModal(acc));

      const toggleBtn = document.createElement("button");
      toggleBtn.type = "button";
      toggleBtn.className = "btn btn-secondary btn-sm";
      toggleBtn.textContent = acc.enabled ? "Disable" : "Enable";
      toggleBtn.addEventListener("click", () => toggleAccount(acc));

      const delBtn = document.createElement("button");
      delBtn.type = "button";
      delBtn.className = "btn btn-danger btn-sm";
      delBtn.textContent = "Delete";
      delBtn.addEventListener("click", () => deleteAccount(acc));

      actionWrap.append(editBtn, toggleBtn, delBtn);
      tdActions.appendChild(actionWrap);
      tr.appendChild(tdActions);

      els.accountsTbody.appendChild(tr);
    }
  }

  function openImportModal() {
    state.editingId = null;
    state.editingAccount = null;
    els.accountForm.reset();
    showBoxError(els.accountFormError, "");
    els.accountDialogTitle.textContent = "Import Flow Account";
    els.editingIdentityRow.hidden = true;
    els.cookiesLabel.textContent = "Flow Cookies (JSON array or Cookie header)";
    els.cookiesHint.textContent = "Validated against Flow before encrypted storage; account email is extracted automatically.";
    els.proxyCurrentHint.textContent = "";
    els.clearProxyRow.hidden = true;
    els.clearProxyCheck.checked = false;
    els.proxyInput.disabled = false;
    els.tierSelect.value = "unknown";
    els.imageConcInput.value = "2";
    els.videoConcInput.value = "1";
    els.priorityInput.value = "0";
    els.enabledCheck.checked = true;
    els.accountSubmitBtn.textContent = "Validate & Import";
    els.accountDialog.showModal();
  }

  function openEditModal(acc) {
    state.editingId = acc.id;
    state.editingAccount = acc;
    els.accountForm.reset();
    showBoxError(els.accountFormError, "");
    els.accountDialogTitle.textContent = "Edit Flow Account";
    els.editingIdentityRow.hidden = false;
    els.editingIdentityText.textContent = acc.email ? `${acc.email} (id: ${acc.id})` : acc.id;
    els.cookiesLabel.textContent = "Replace Flow Cookies (optional)";
    els.cookiesHint.textContent = "Leave empty to keep the existing encrypted session.";
    els.aliasInput.value = acc.alias || "";
    els.tierSelect.value = ["Free", "Plus", "Ult", "Ultra"].includes(acc.tier) ? acc.tier : "unknown";
    els.proxyInput.value = "";
    els.proxyInput.disabled = false;
    if (acc.proxy) {
      els.proxyCurrentHint.textContent = `Current proxy: ${acc.proxy} (leave blank to retain existing proxy & password).`;
      els.clearProxyRow.hidden = false;
    } else {
      els.proxyCurrentHint.textContent = "No proxy configured (direct connection).";
      els.clearProxyRow.hidden = true;
    }
    els.clearProxyCheck.checked = false;
    els.imageConcInput.value = String(acc.image_concurrency ?? 0);
    els.videoConcInput.value = String(acc.video_concurrency ?? 0);
    els.priorityInput.value = String(acc.priority ?? 0);
    els.enabledCheck.checked = Boolean(acc.enabled);
    els.accountSubmitBtn.textContent = "Save Changes";
    els.accountDialog.showModal();
  }

  async function handleAccountSubmit(ev) {
    ev.preventDefault();
    showBoxError(els.accountFormError, "");

    const rawCookies = els.cookiesInput.value.trim();
    const alias = els.aliasInput.value.trim();
    const tier = els.tierSelect.value;
    const proxyVal = els.proxyInput.value.trim();
    const imageConcurrency = Number.parseInt(els.imageConcInput.value || "0", 10);
    const videoConcurrency = Number.parseInt(els.videoConcInput.value || "0", 10);
    const priority = Number.parseInt(els.priorityInput.value || "0", 10);
    const enabled = els.enabledCheck.checked;

    els.accountSubmitBtn.disabled = true;
    try {
      if (!state.editingId) {
        if (!rawCookies) {
          throw new Error("Cookies are required when importing a Flow account.");
        }
        const res = await apiJSON("/console/api/flow/accounts", {
          method: "POST",
          body: JSON.stringify({
            cookies: rawCookies,
            alias,
            tier,
            proxy_url: proxyVal,
            image_concurrency: imageConcurrency,
            video_concurrency: videoConcurrency,
            priority,
            enabled,
          }),
        });
        els.accountDialog.close();
        showNotice(`Account ${res.account?.email || res.account?.id || ""} ${res.updated ? "updated" : "imported"}.`);
      } else {
        const patch = {
          alias,
          tier,
          image_concurrency: imageConcurrency,
          video_concurrency: videoConcurrency,
          priority,
          enabled,
        };
        if (els.clearProxyCheck.checked) {
          patch.clear_proxy = true;
        } else if (proxyVal !== "") {
          patch.proxy_url = proxyVal;
        }
        if (rawCookies !== "") {
          patch.cookies = rawCookies;
        }
        const res = await apiJSON(`/console/api/flow/accounts/${encodeURIComponent(state.editingId)}`, {
          method: "PATCH",
          body: JSON.stringify(patch),
        });
        els.accountDialog.close();
        showNotice(`Saved changes for ${res.account?.email || state.editingId}.`);
      }
      await loadAccounts(true);
    } catch (err) {
      showBoxError(els.accountFormError, err.message || "Failed to save Flow account.");
    } finally {
      els.accountSubmitBtn.disabled = false;
    }
  }

  async function toggleAccount(acc) {
    const action = acc.enabled ? "disable" : "enable";
    try {
      await apiJSON(`/console/api/flow/accounts/${encodeURIComponent(acc.id)}/${action}`, {
        method: "POST",
        body: action === "disable" ? JSON.stringify({ reason: "disabled via web console" }) : "{}",
      });
      showNotice(`Account ${acc.email || acc.id} ${acc.enabled ? "disabled" : "enabled"}.`);
      await loadAccounts(true);
    } catch (err) {
      showNotice(err.message || `Failed to ${action} account.`, true);
    }
  }

  async function deleteAccount(acc) {
    const label = acc.email || acc.id;
    if (!window.confirm(`Delete Flow account "${label}" and remove its encrypted session from the vault?`)) {
      return;
    }
    try {
      await apiJSON(`/console/api/flow/accounts/${encodeURIComponent(acc.id)}`, {
        method: "DELETE",
      });
      showNotice(`Deleted Flow account ${label}.`);
      await loadAccounts(true);
    } catch (err) {
      showNotice(err.message || "Failed to delete account.", true);
    }
  }

  function renderBatchReport(report) {
    els.batchResultBox.hidden = false;
    els.batchResultBox.replaceChildren();
    const heading = document.createElement("strong");
    heading.textContent = `Processed ${report.total}: ${report.succeeded} succeeded (${report.created} created, ${report.updated} updated), ${report.failed} failed.`;
    els.batchResultBox.appendChild(heading);

    if (Array.isArray(report.results) && report.results.length) {
      const ul = document.createElement("ul");
      for (const item of report.results) {
        const li = document.createElement("li");
        const who = item.email || item.id || `#${item.index + 1}`;
        li.textContent = item.error
          ? `[${item.status}] ${who} - ${item.error}`
          : `[${item.status}] ${who}`;
        ul.appendChild(li);
      }
      els.batchResultBox.appendChild(ul);
    }
  }

  async function handleBatchSubmit(ev) {
    ev.preventDefault();
    showBoxError(els.batchFormError, "");
    const raw = els.batchJsonInput.value.trim();
    if (!raw) {
      showBoxError(els.batchFormError, "Select a JSON file or paste a JSON payload first.");
      return;
    }
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch (_) {
      showBoxError(els.batchFormError, "Invalid JSON syntax.");
      return;
    }

    els.batchSubmitBtn.disabled = true;
    try {
      const report = await apiJSON("/console/api/flow/accounts/batch-import", {
        method: "POST",
        body: JSON.stringify(parsed),
      });
      renderBatchReport(report);
      await loadAccounts(true);
    } catch (err) {
      showBoxError(els.batchFormError, err.message || "Batch import failed.");
    } finally {
      els.batchSubmitBtn.disabled = false;
    }
  }

  async function handleExport() {
    const includeCreds = els.exportCredsCheck.checked ? "true" : "false";
    try {
      const resp = await apiFetch(`/console/api/flow/accounts/export?include_credentials=${includeCreds}`);
      const bodyText = await resp.text();
      if (!resp.ok) {
        let msg = `HTTP ${resp.status}`;
        try {
          const parsed = JSON.parse(bodyText);
          msg = parsed.message || parsed.error || msg;
        } catch (_) {}
        throw new Error(msg);
      }
      const blob = new Blob([bodyText], { type: "application/json;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = includeCreds === "true" ? "difflo-flow-accounts.json" : "difflo-flow-accounts-redacted.json";
      document.body.appendChild(a);
      a.click();
      a.remove();
      window.setTimeout(() => URL.revokeObjectURL(url), 1000);
      showNotice(`Exported Flow accounts JSON (${includeCreds === "true" ? "with credentials" : "redacted"}).`);
    } catch (err) {
      showNotice(err.message || "Failed to export Flow accounts.", true);
    }
  }

  function bindEvents() {
    els.apiTokenInput.value = getStoredToken();
    els.tokenForm.addEventListener("submit", async (ev) => {
      ev.preventDefault();
      setStoredToken(els.apiTokenInput.value);
      await loadMeta();
      await loadAccounts();
    });
    els.clearTokenBtn.addEventListener("click", async () => {
      setStoredToken("");
      await loadMeta();
      await loadAccounts();
    });

    els.openImportBtn.addEventListener("click", openImportModal);
    els.openBatchBtn.addEventListener("click", () => {
      els.batchForm.reset();
      showBoxError(els.batchFormError, "");
      els.batchResultBox.hidden = true;
      els.batchDialog.showModal();
    });
    els.exportBtn.addEventListener("click", handleExport);
    els.refreshBtn.addEventListener("click", () => loadAccounts());
    els.accountForm.addEventListener("submit", handleAccountSubmit);
    els.batchForm.addEventListener("submit", handleBatchSubmit);

    els.clearProxyCheck.addEventListener("change", () => {
      els.proxyInput.disabled = els.clearProxyCheck.checked;
      if (els.clearProxyCheck.checked) {
        els.proxyInput.value = "";
      }
    });

    els.batchFileInput.addEventListener("change", async () => {
      const file = els.batchFileInput.files && els.batchFileInput.files[0];
      if (!file) {
        return;
      }
      els.batchJsonInput.value = await file.text();
    });

    for (const btn of document.querySelectorAll("[data-close]")) {
      btn.addEventListener("click", () => {
        const dlg = document.getElementById(btn.getAttribute("data-close"));
        if (dlg) {
          dlg.close();
        }
      });
    }
  }

  const sectionListeners = [];

  function switchSection(sectionId) {
    for (const sec of document.querySelectorAll("[data-section]")) {
      sec.hidden = sec.getAttribute("data-section") !== sectionId;
    }
    for (const tab of document.querySelectorAll("[data-nav]")) {
      const active = tab.getAttribute("data-nav") === sectionId;
      tab.classList.toggle("is-active", active);
      if (active) {
        tab.setAttribute("aria-current", "page");
      } else {
        tab.removeAttribute("aria-current");
      }
    }
    for (const fn of sectionListeners) {
      fn(sectionId);
    }
  }

  for (const tab of document.querySelectorAll("[data-nav]")) {
    tab.addEventListener("click", () => {
      if (tab.disabled) {
        return;
      }
      const target = tab.getAttribute("data-nav");
      if (target) {
        switchSection(target);
      }
    });
  }

  window.DiffloConsole = {
    apiFetch,
    apiJSON,
    getStoredToken,
    makePill,
    showNotice,
    switchSection,
    onSectionChange(fn) {
      if (typeof fn === "function") {
        sectionListeners.push(fn);
      }
    },
    getAccounts() {
      return state.accounts.slice();
    },
  };

  bindEvents();
  loadMeta();
  loadAccounts();
})();
