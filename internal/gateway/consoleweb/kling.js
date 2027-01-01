(() => {
  const api = window.DiffloConsole;
  if (!api) {
    return;
  }

  const els = {
    statTotal: document.getElementById("klingStatTotal"),
    statAuthorized: document.getElementById("klingStatAuthorized"),
    statGenReady: document.getElementById("klingStatGenReady"),
    statDisabled: document.getElementById("klingStatDisabled"),
    openAddBtn: document.getElementById("klingOpenAddBtn"),
    refreshBtn: document.getElementById("klingRefreshBtn"),
    notice: document.getElementById("klingNotice"),
    tbody: document.getElementById("klingAccountsTbody"),
    dialog: document.getElementById("klingAccountDialog"),
    dialogTitle: document.getElementById("klingAccountDialogTitle"),
    form: document.getElementById("klingAccountForm"),
    formError: document.getElementById("klingAccountFormError"),
    idInput: document.getElementById("klingIdInput"),
    aliasInput: document.getElementById("klingAliasInput"),
    regionSelect: document.getElementById("klingRegionSelect"),
    watermarkCheck: document.getElementById("klingWatermarkCheck"),
    priorityInput: document.getElementById("klingPriorityInput"),
    maxConcInput: document.getElementById("klingMaxConcInput"),
    imageConcInput: document.getElementById("klingImageConcInput"),
    videoConcInput: document.getElementById("klingVideoConcInput"),
    enabledCheck: document.getElementById("klingEnabledCheck"),
    submitBtn: document.getElementById("klingAccountSubmitBtn"),
    oauthDialog: document.getElementById("klingOAuthDialog"),
    oauthTitle: document.getElementById("klingOAuthTitle"),
    oauthError: document.getElementById("klingOAuthError"),
    oauthAllowGen: document.getElementById("klingOAuthAllowGen"),
    oauthStartBtn: document.getElementById("klingOAuthStartBtn"),
    oauthSessionBox: document.getElementById("klingOAuthSessionBox"),
    oauthStatusBadge: document.getElementById("klingOAuthStatusBadge"),
    oauthStageText: document.getElementById("klingOAuthStageText"),
    oauthOpenLink: document.getElementById("klingOAuthOpenLink"),
    oauthCallbackInput: document.getElementById("klingOAuthCallbackInput"),
    oauthCallbackBtn: document.getElementById("klingOAuthCallbackBtn"),
    oauthCancelBtn: document.getElementById("klingOAuthCancelBtn"),
  };

  if (!els.tbody) {
    return;
  }

  const state = {
    accounts: [],
    editingId: null,
    oauthAccountId: null,
    oauthPollTimer: null,
  };

  function showNotice(msg, isError = false) {
    if (!msg) {
      els.notice.hidden = true;
      els.notice.textContent = "";
      return;
    }
    els.notice.hidden = false;
    els.notice.className = isError ? "notice notice-error" : "notice";
    els.notice.textContent = msg;
  }

  function showBoxError(el, msg) {
    if (!msg) {
      el.hidden = true;
      el.textContent = "";
      return;
    }
    el.hidden = false;
    el.textContent = msg;
  }

  function stopOAuthPolling() {
    if (state.oauthPollTimer) {
      window.clearTimeout(state.oauthPollTimer);
      state.oauthPollTimer = null;
    }
  }

  function updateSummary(accounts) {
    let authorized = 0;
    let genReady = 0;
    let disabled = 0;
    for (const acc of accounts) {
      if (acc.auth_status === "authorized") authorized += 1;
      if (acc.can_generate) genReady += 1;
      if (!acc.enabled) disabled += 1;
    }
    els.statTotal.textContent = String(accounts.length);
    els.statAuthorized.textContent = String(authorized);
    els.statGenReady.textContent = String(genReady);
    els.statDisabled.textContent = String(disabled);
  }

  function makeRegionBadge(region) {
    const r = String(region || "").toLowerCase();
    const label = r === "global" ? "Global" : "CN";
    return api.makePill(label, r === "global" ? "pill-tier-pro" : "pill-active");
  }

  function makeScopeBadge(acc) {
    if (acc.auth_status !== "authorized") {
      return api.makePill("unbound", "pill-disabled");
    }
    if (acc.can_generate || acc.auth_scope === "generation") {
      return api.makePill("generation", "pill-active");
    }
    return api.makePill("read_only", "pill-cooldown");
  }

  function renderTable(accounts) {
    els.tbody.replaceChildren();
    if (!accounts.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 6;
      td.className = "empty-cell";
      td.textContent = "No Kling accounts configured. Click + Add Kling Account to add one.";
      tr.appendChild(td);
      els.tbody.appendChild(tr);
      return;
    }

    for (const acc of accounts) {
      const tr = document.createElement("tr");

      const tdId = document.createElement("td");
      const primary = document.createElement("div");
      primary.className = "cell-primary mono";
      primary.textContent = acc.id;
      const sub = document.createElement("div");
      sub.className = "cell-sub";
      sub.textContent = [acc.alias && acc.alias !== acc.id ? acc.alias : "", acc.source ? `src:${acc.source}` : ""].filter(Boolean).join(" · ") || "Kling Remote MCP";
      tdId.append(primary, sub);

      const tdRegion = document.createElement("td");
      tdRegion.appendChild(makeRegionBadge(acc.region));

      const tdAuth = document.createElement("td");
      tdAuth.appendChild(makeScopeBadge(acc));
      if (!acc.enabled) {
        const dis = document.createElement("div");
        dis.className = "cell-sub";
        dis.textContent = "disabled";
        tdAuth.appendChild(dis);
      }

      const tdCredits = document.createElement("td");
      const credMain = document.createElement("div");
      credMain.className = "cell-primary mono";
      credMain.textContent = acc.available_credits !== undefined && acc.available_credits !== null ? String(acc.available_credits) : "-";
      const credSub = document.createElement("div");
      credSub.className = "cell-sub";
      const summary = acc.models_summary ? `${acc.models_summary.model_count} models` : "";
      credSub.textContent = [acc.membership_type || "", summary].filter(Boolean).join(" · ") || "-";
      tdCredits.append(credMain, credSub);

      const tdConc = document.createElement("td");
      tdConc.className = "mono";
      tdConc.textContent = `${acc.active_slots || 0}/${acc.max_concurrency || 1}`;

      const tdActions = document.createElement("td");
      tdActions.className = "col-actions";
      const wrap = document.createElement("div");
      wrap.className = "row-actions";

      const authBtn = makeActionBtn("Authorize OAuth", "btn btn-primary btn-sm", () => openOAuthModal(acc));
      const refreshBtn = makeActionBtn("Refresh", "btn btn-secondary btn-sm", () => refreshAccount(acc.id));
      const editBtn = makeActionBtn("Edit", "btn btn-ghost btn-sm", () => openEditModal(acc));
      const toggleBtn = makeActionBtn(
        acc.enabled ? "Disable" : "Enable",
        "btn btn-ghost btn-sm",
        () => toggleAccount(acc)
      );
      const delBtn = makeActionBtn("Delete", "btn btn-danger btn-sm", () => deleteAccount(acc));

      wrap.append(authBtn, refreshBtn, editBtn, toggleBtn, delBtn);
      tdActions.appendChild(wrap);

      tr.append(tdId, tdRegion, tdAuth, tdCredits, tdConc, tdActions);
      els.tbody.appendChild(tr);
    }
  }

  function makeActionBtn(label, className, onClick) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = className;
    btn.textContent = label;
    btn.addEventListener("click", onClick);
    return btn;
  }

  async function loadAccounts() {
    showNotice("");
    try {
      const payload = await api.apiJSON("/console/api/kling/accounts");
      state.accounts = Array.isArray(payload.accounts) ? payload.accounts : [];
      updateSummary(state.accounts);
      renderTable(state.accounts);
    } catch (err) {
      updateSummary([]);
      renderTable([]);
      showNotice(err.message || "Failed to load Kling accounts.", true);
    }
  }

  function openAddModal() {
    state.editingId = null;
    els.dialogTitle.textContent = "Add Kling Account";
    els.form.reset();
    showBoxError(els.formError, "");
    els.idInput.disabled = false;
    els.regionSelect.value = "cn";
    els.watermarkCheck.checked = true;
    els.enabledCheck.checked = true;
    els.maxConcInput.value = "1";
    els.imageConcInput.value = "0";
    els.videoConcInput.value = "0";
    els.priorityInput.value = "0";
    els.submitBtn.textContent = "Add Account";
    els.dialog.showModal();
  }

  function openEditModal(acc) {
    state.editingId = acc.id;
    els.dialogTitle.textContent = `Edit Kling Account · ${acc.id}`;
    showBoxError(els.formError, "");
    els.idInput.value = acc.id;
    els.idInput.disabled = true;
    els.aliasInput.value = acc.alias || "";
    els.regionSelect.value = acc.region || "cn";
    els.watermarkCheck.checked = acc.prefer_watermark_free !== false;
    els.priorityInput.value = String(acc.priority ?? 0);
    els.maxConcInput.value = String(acc.max_concurrency ?? 1);
    els.imageConcInput.value = String(acc.image_concurrency ?? 0);
    els.videoConcInput.value = String(acc.video_concurrency ?? 0);
    els.enabledCheck.checked = Boolean(acc.enabled);
    els.submitBtn.textContent = "Save Changes";
    els.dialog.showModal();
  }

  async function handleAccountSubmit(ev) {
    ev.preventDefault();
    showBoxError(els.formError, "");
    const payload = {
      alias: els.aliasInput.value.trim(),
      region: els.regionSelect.value,
      prefer_watermark_free: els.watermarkCheck.checked,
      priority: Number.parseInt(els.priorityInput.value || "0", 10),
      max_concurrency: Number.parseInt(els.maxConcInput.value || "1", 10),
      image_concurrency: Number.parseInt(els.imageConcInput.value || "0", 10),
      video_concurrency: Number.parseInt(els.videoConcInput.value || "0", 10),
      enabled: els.enabledCheck.checked,
    };

    els.submitBtn.disabled = true;
    try {
      if (state.editingId) {
        await api.apiJSON(`/console/api/kling/accounts/${encodeURIComponent(state.editingId)}`, {
          method: "PATCH",
          body: JSON.stringify(payload),
        });
        showNotice(`Updated Kling account ${state.editingId}.`);
      } else {
        payload.id = els.idInput.value.trim();
        if (!payload.id) {
          throw new Error("Account ID is required.");
        }
        await api.apiJSON("/console/api/kling/accounts", {
          method: "POST",
          body: JSON.stringify(payload),
        });
        showNotice(`Added Kling account ${payload.id}.`);
      }
      els.dialog.close();
      await loadAccounts();
    } catch (err) {
      showBoxError(els.formError, err.message || "Failed to save Kling account.");
    } finally {
      els.submitBtn.disabled = false;
    }
  }

  async function refreshAccount(id) {
    showNotice("");
    try {
      await api.apiJSON(`/console/api/kling/accounts/${encodeURIComponent(id)}/refresh`, { method: "POST" });
      showNotice(`Refreshed Kling account ${id}.`);
      await loadAccounts();
    } catch (err) {
      showNotice(err.message || `Failed to refresh Kling account ${id}.`, true);
    }
  }

  async function toggleAccount(acc) {
    const action = acc.enabled ? "disable" : "enable";
    try {
      await api.apiJSON(`/console/api/kling/accounts/${encodeURIComponent(acc.id)}/${action}`, { method: "POST" });
      showNotice(`${acc.enabled ? "Disabled" : "Enabled"} Kling account ${acc.id}.`);
      await loadAccounts();
    } catch (err) {
      showNotice(err.message || `Failed to ${action} ${acc.id}.`, true);
    }
  }

  async function deleteAccount(acc) {
    if (!window.confirm(`Delete Kling account "${acc.id}"?`)) {
      return;
    }
    try {
      await api.apiJSON(`/console/api/kling/accounts/${encodeURIComponent(acc.id)}`, { method: "DELETE" });
      showNotice(`Deleted Kling account ${acc.id}.`);
      await loadAccounts();
    } catch (err) {
      showNotice(err.message || `Failed to delete ${acc.id}.`, true);
    }
  }

  function oauthPillVariant(status) {
    switch (status) {
      case "verified":
        return "pill-active";
      case "waiting":
      case "callback_received":
        return "pill-cooldown";
      case "denied":
      case "failed":
      case "expired":
        return "pill-expired";
      default:
        return "pill-disabled";
    }
  }

  function openOAuthModal(acc) {
    stopOAuthPolling();
    state.oauthAccountId = acc.id;
    els.oauthTitle.textContent = `Authorize Kling OAuth · ${acc.id} (${String(acc.region).toUpperCase()})`;
    showBoxError(els.oauthError, "");
    els.oauthAllowGen.checked = true;
    els.oauthSessionBox.hidden = true;
    els.oauthCallbackInput.value = "";
    els.oauthStatusBadge.className = "pill pill-disabled";
    els.oauthStatusBadge.textContent = "idle";
    els.oauthStageText.textContent = "";
    els.oauthDialog.showModal();
  }

  async function startOAuth() {
    if (!state.oauthAccountId) return;
    showBoxError(els.oauthError, "");
    els.oauthStartBtn.disabled = true;
    try {
      const res = await api.apiJSON(`/console/api/kling/accounts/${encodeURIComponent(state.oauthAccountId)}/oauth/start`, {
        method: "POST",
        body: JSON.stringify({ allow_generation: els.oauthAllowGen.checked }),
      });
      els.oauthSessionBox.hidden = false;
      try {
        const parsedAuth = new URL(res.authorize_url);
        if (parsedAuth.protocol !== "https:" && parsedAuth.protocol !== "http:") {
          throw new Error("Unexpected authorization URL protocol.");
        }
        els.oauthOpenLink.href = parsedAuth.toString();
      } catch (_) {
        els.oauthOpenLink.removeAttribute("href");
        throw new Error("Invalid authorization URL returned by server.");
      }
      els.oauthStatusBadge.className = "pill pill-cooldown";
      els.oauthStatusBadge.textContent = "waiting";
      els.oauthStageText.textContent = `Listening on ${res.callback_origin} until ${new Date(res.expires_at).toLocaleTimeString()}`;
      pollOAuthStatus();
    } catch (err) {
      showBoxError(els.oauthError, err.message || "Failed to start Kling OAuth session.");
    } finally {
      els.oauthStartBtn.disabled = false;
    }
  }

  async function pollOAuthStatus() {
    stopOAuthPolling();
    if (!state.oauthAccountId || !els.oauthDialog.open) return;
    try {
      const st = await api.apiJSON(`/console/api/kling/accounts/${encodeURIComponent(state.oauthAccountId)}/oauth/status`);
      els.oauthStatusBadge.className = `pill ${oauthPillVariant(st.status)}`;
      els.oauthStatusBadge.textContent = st.status || "idle";
      if (st.stage && st.stage !== st.status) {
        els.oauthStageText.textContent = `Stage: ${st.stage}`;
      }
      if (st.error) {
        showBoxError(els.oauthError, st.error);
      }
      if (st.status === "verified") {
        showNotice(`Kling account ${state.oauthAccountId} authorized and hot-reloaded.`);
        await loadAccounts();
        return;
      }
      if (st.status === "waiting" || st.status === "callback_received") {
        state.oauthPollTimer = window.setTimeout(pollOAuthStatus, 1500);
      }
    } catch (err) {
      showBoxError(els.oauthError, err.message || "Failed to poll OAuth status.");
    }
  }

  async function submitManualCallback() {
    const raw = els.oauthCallbackInput.value.trim();
    if (!raw || !state.oauthAccountId) return;
    showBoxError(els.oauthError, "");
    els.oauthCallbackBtn.disabled = true;
    try {
      const st = await api.apiJSON(`/console/api/kling/accounts/${encodeURIComponent(state.oauthAccountId)}/oauth/callback`, {
        method: "POST",
        body: JSON.stringify({ callback_url: raw }),
      });
      els.oauthCallbackInput.value = "";
      els.oauthStatusBadge.className = `pill ${oauthPillVariant(st.status)}`;
      els.oauthStatusBadge.textContent = st.status || "unknown";
      if (st.error) {
        showBoxError(els.oauthError, st.error);
      }
      if (st.status === "verified") {
        stopOAuthPolling();
        showNotice(`Kling account ${state.oauthAccountId} authorized and hot-reloaded.`);
        await loadAccounts();
      }
    } catch (err) {
      showBoxError(els.oauthError, err.message || "Manual callback validation failed.");
    } finally {
      els.oauthCallbackBtn.disabled = false;
    }
  }

  async function cancelOAuth() {
    stopOAuthPolling();
    if (!state.oauthAccountId) return;
    try {
      await api.apiJSON(`/console/api/kling/accounts/${encodeURIComponent(state.oauthAccountId)}/oauth/cancel`, {
        method: "POST",
      });
    } catch (_) {}
    els.oauthDialog.close();
  }

  els.openAddBtn.addEventListener("click", openAddModal);
  els.refreshBtn.addEventListener("click", loadAccounts);
  els.form.addEventListener("submit", handleAccountSubmit);
  els.oauthStartBtn.addEventListener("click", startOAuth);
  els.oauthCallbackBtn.addEventListener("click", submitManualCallback);
  els.oauthCancelBtn.addEventListener("click", cancelOAuth);
  els.oauthDialog.addEventListener("close", stopOAuthPolling);

  api.onSectionChange((section) => {
    if (section === "kling") {
      loadAccounts();
    }
  });
})();
