(() => {
  const api = window.DiffloConsole;
  if (!api) {
    return;
  }

  const els = {
    filterForm: document.getElementById("logsFilterForm"),
    providerFilter: document.getElementById("logsProviderFilter"),
    accountFilter: document.getElementById("logsAccountFilter"),
    modelFilter: document.getElementById("logsModelFilter"),
    statusFilter: document.getElementById("logsStatusFilter"),
    refreshBtn: document.getElementById("logsRefreshBtn"),
    clearBtn: document.getElementById("logsClearFilterBtn"),
    summaryLabel: document.getElementById("logsSummaryLabel"),
    notice: document.getElementById("logsNotice"),
    tbody: document.getElementById("logsTbody"),
  };

  if (!els.tbody) {
    return;
  }

  function showLogsNotice(message, isError = false) {
    if (!message) {
      els.notice.hidden = true;
      els.notice.textContent = "";
      return;
    }
    els.notice.hidden = false;
    els.notice.className = isError ? "notice notice-error" : "notice";
    els.notice.textContent = message;
  }

  function renderEmptyRow(text) {
    els.tbody.replaceChildren();
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = 8;
    td.className = "empty-cell";
    td.textContent = text;
    tr.appendChild(td);
    els.tbody.appendChild(tr);
  }

  function statusPillVariant(status) {
    switch (String(status || "").toLowerCase()) {
      case "succeeded":
        return "pill-active";
      case "failed":
        return "pill-expired";
      case "uncertain":
        return "pill-cooldown";
      default:
        return "pill-disabled";
    }
  }

  function providerPillVariant(provider) {
    return String(provider || "").toLowerCase() === "kling" ? "pill-tier-pro" : "pill-active";
  }

  function formatTimestamp(iso) {
    if (!iso) {
      return "";
    }
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) {
      return String(iso);
    }
    return d.toISOString().replace("T", " ").replace(/\.\d+Z$/, "Z");
  }

  function renderLogsTable(logs) {
    if (!logs.length) {
      renderEmptyRow("No request logs match the current filter.");
      return;
    }
    els.tbody.replaceChildren();
    for (const entry of logs) {
      const tr = document.createElement("tr");

      const tdTime = document.createElement("td");
      tdTime.className = "mono";
      tdTime.textContent = formatTimestamp(entry.created_at);

      const tdProvider = document.createElement("td");
      const prov = (entry.provider || "flow").toLowerCase();
      tdProvider.appendChild(api.makePill(prov, providerPillVariant(prov)));
      if (entry.region) {
        const reg = document.createElement("div");
        reg.className = "cell-sub mono";
        reg.textContent = entry.region.toUpperCase();
        tdProvider.appendChild(reg);
      }

      const tdModel = document.createElement("td");
      const modelMain = document.createElement("div");
      modelMain.className = "cell-primary mono";
      modelMain.textContent = entry.model || "-";
      tdModel.appendChild(modelMain);
      if (entry.source || entry.kind) {
        const sub = document.createElement("div");
        sub.className = "cell-sub";
        sub.textContent = [entry.kind, entry.source].filter(Boolean).join(" · ");
        tdModel.appendChild(sub);
      }

      const tdAccount = document.createElement("td");
      tdAccount.className = "mono";
      tdAccount.textContent = entry.account || "-";

      const tdStatus = document.createElement("td");
      tdStatus.appendChild(api.makePill(entry.status || "unknown", statusPillVariant(entry.status)));

      const tdDuration = document.createElement("td");
      tdDuration.className = "mono";
      tdDuration.textContent = `${entry.duration_ms ?? 0} ms`;

      const tdRetries = document.createElement("td");
      tdRetries.className = "mono";
      const retries = Number.isFinite(Number(entry.captcha_retries)) && Number(entry.captcha_retries) > 0
        ? Math.floor(Number(entry.captcha_retries))
        : 0;
      if (retries > 0) {
        tdRetries.appendChild(api.makePill(String(retries), "pill-cooldown"));
      } else {
        tdRetries.textContent = "0";
      }

      const tdError = document.createElement("td");
      tdError.className = entry.error ? "cell-sub test-error-text mono" : "cell-sub";
      tdError.textContent = entry.error || "-";

      tr.append(tdTime, tdProvider, tdModel, tdAccount, tdStatus, tdDuration, tdRetries, tdError);
      els.tbody.appendChild(tr);
    }
  }

  async function loadLogs() {
    showLogsNotice("");
    const params = new URLSearchParams();
    const provider = els.providerFilter ? els.providerFilter.value.trim() : "all";
    const account = els.accountFilter.value.trim();
    const model = els.modelFilter.value.trim();
    const status = els.statusFilter.value.trim();
    if (provider) {
      params.set("provider", provider);
    }
    if (account) {
      params.set("account", account);
    }
    if (model) {
      params.set("model", model);
    }
    if (status) {
      params.set("status", status);
    }
    params.set("limit", "200");

    try {
      const payload = await api.apiJSON(`/console/api/request-logs?${params.toString()}`);
      const logs = Array.isArray(payload.logs) ? payload.logs : [];
      const total = Number(payload.total ?? logs.length);
      const maxEntries = Number(payload.max_entries ?? 1000);
      els.summaryLabel.textContent = `Showing ${logs.length} of ${total} stored entries (rolling cap: ${maxEntries})`;
      renderLogsTable(logs);
    } catch (err) {
      renderEmptyRow(err.message || "Failed to load request logs.");
      showLogsNotice(err.message || "Failed to load request logs.", true);
    }
  }

  els.filterForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    loadLogs();
  });
  els.refreshBtn.addEventListener("click", loadLogs);
  if (els.providerFilter) {
    els.providerFilter.addEventListener("change", loadLogs);
  }
  els.clearBtn.addEventListener("click", () => {
    if (els.providerFilter) els.providerFilter.value = "all";
    els.accountFilter.value = "";
    els.modelFilter.value = "";
    els.statusFilter.value = "";
    loadLogs();
  });

  api.onSectionChange((section) => {
    if (section === "logs") {
      loadLogs();
    }
  });
})();
