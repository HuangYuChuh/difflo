(() => {
  const api = window.DiffloConsole;
  if (!api) {
    return;
  }

  const els = {
    form: document.getElementById("testGenForm"),
    providerSelect: document.getElementById("testProviderSelect"),
    accountSelect: document.getElementById("testAccountSelect"),
    kindSelect: document.getElementById("testKindSelect"),
    audioKindOption: document.getElementById("testAudioKindOption"),
    modelSelect: document.getElementById("testModelSelect"),
    aspectSelect: document.getElementById("testAspectSelect"),
    resolutionSelect: document.getElementById("testResolutionSelect"),
    durationField: document.getElementById("testDurationField"),
    durationSelect: document.getElementById("testDurationSelect"),
    audioModeField: document.getElementById("testAudioModeField"),
    audioModeSelect: document.getElementById("testAudioModeSelect"),
    refUploadField: document.getElementById("testRefUploadField"),
    refFileInput: document.getElementById("testRefFileInput"),
    refStatus: document.getElementById("testRefStatus"),
    promptInput: document.getElementById("testPromptInput"),
    submitBtn: document.getElementById("testSubmitBtn"),
    refreshAccountsBtn: document.getElementById("testRefreshAccountsBtn"),
    notice: document.getElementById("testNotice"),
    statusCard: document.getElementById("testStatusCard"),
    statusBadge: document.getElementById("testStatusBadge"),
    statusMeta: document.getElementById("testStatusMeta"),
    statusMsg: document.getElementById("testStatusMsg"),
    progressBar: document.getElementById("testProgressBar"),
    accountingBadge: document.getElementById("testAccountingBadge"),
    finalizeWrap: document.getElementById("testFinalizeWrap"),
    finalizeBtn: document.getElementById("testFinalizeBtn"),
    previewArea: document.getElementById("testPreviewArea"),
    jobsList: document.getElementById("testJobsList"),
  };

  if (!els.form) {
    return;
  }

  const state = {
    provider: "flow",
    catalog: null,
    pollTimer: null,
    activeJobId: null,
    activeJob: null,
    uploadedRefId: "",
    objectURLs: [],
  };

  function currentProvider() {
    return els.providerSelect ? els.providerSelect.value : "flow";
  }

  function revokeObjectURLs() {
    while (state.objectURLs.length) {
      const url = state.objectURLs.pop();
      try {
        URL.revokeObjectURL(url);
      } catch (_) {}
    }
  }

  function showTestNotice(message, isError = false) {
    if (!message) {
      els.notice.hidden = true;
      els.notice.textContent = "";
      return;
    }
    els.notice.hidden = false;
    els.notice.className = isError ? "notice notice-error" : "notice";
    els.notice.textContent = message;
  }

  function setSelectOptions(selectEl, values, preferred) {
    const prev = preferred !== undefined ? preferred : selectEl.value;
    selectEl.replaceChildren();
    for (const val of values) {
      const opt = document.createElement("option");
      opt.value = String(val);
      opt.textContent = String(val);
      selectEl.appendChild(opt);
    }
    if (prev && values.map(String).includes(String(prev))) {
      selectEl.value = String(prev);
    }
  }

  function syncAccountSelect(accounts) {
    const list = Array.isArray(accounts) ? accounts : [];
    const prov = currentProvider();
    const prev = els.accountSelect.value;
    els.accountSelect.replaceChildren();
    if (!list.length) {
      const opt = document.createElement("option");
      opt.value = "";
      opt.textContent = `No ${prov === "kling" ? "Kling" : "Flow"} accounts available`;
      els.accountSelect.appendChild(opt);
      els.submitBtn.disabled = true;
      return;
    }
    els.submitBtn.disabled = false;
    for (const acc of list) {
      const opt = document.createElement("option");
      opt.value = acc.id;
      if (prov === "kling") {
        const reg = acc.region ? acc.region.toUpperCase() : "";
        const scope = acc.can_generate ? "gen" : acc.auth_status === "authorized" ? "read" : "unbound";
        opt.textContent = `${acc.id} [${reg} · ${scope}]`;
      } else {
        const label = acc.alias && acc.alias !== acc.email
          ? `${acc.email || acc.id} (${acc.alias})`
          : (acc.email || acc.id);
        const statusSuffix = acc.status && acc.status !== "active" ? ` [${acc.status}]` : "";
        opt.textContent = `${label}${statusSuffix}`;
      }
      els.accountSelect.appendChild(opt);
    }
    if (prev && list.some((a) => a.id === prev)) {
      els.accountSelect.value = prev;
    }
  }

  function syncProviderUI() {
    const isKling = currentProvider() === "kling";
    if (els.audioKindOption) {
      els.audioKindOption.hidden = !isKling;
      if (!isKling && els.kindSelect.value === "audio") {
        els.kindSelect.value = "image";
      }
    }
    if (els.refUploadField) {
      els.refUploadField.hidden = !isKling;
    }
    syncKindOptions();
  }

  function syncKindOptions() {
    if (!state.catalog) {
      return;
    }
    const kind = els.kindSelect.value;
    const isKling = currentProvider() === "kling";
    if (els.audioModeField) {
      els.audioModeField.hidden = !(isKling && kind === "audio");
    }
    if (kind === "video") {
      setSelectOptions(els.modelSelect, state.catalog.video_models || []);
      setSelectOptions(els.aspectSelect, state.catalog.video_aspect_ratios || ["16:9", "9:16"]);
      setSelectOptions(els.resolutionSelect, state.catalog.video_resolutions || ["720p", "360p"]);
      setSelectOptions(els.durationSelect, state.catalog.video_durations_sec || [4, 5, 6, 8, 10], isKling ? "5" : "4");
      els.durationField.hidden = false;
      els.aspectSelect.parentElement.hidden = false;
      els.resolutionSelect.parentElement.hidden = false;
    } else if (kind === "audio") {
      setSelectOptions(els.modelSelect, state.catalog.audio_models || []);
      setSelectOptions(els.audioModeSelect, state.catalog.audio_modes || ["fast", "pro"], "fast");
      els.durationField.hidden = true;
      els.aspectSelect.parentElement.hidden = true;
      els.resolutionSelect.parentElement.hidden = true;
    } else {
      setSelectOptions(els.modelSelect, state.catalog.image_models || []);
      setSelectOptions(els.aspectSelect, state.catalog.image_aspect_ratios || ["16:9", "1:1", "9:16"]);
      setSelectOptions(els.resolutionSelect, state.catalog.image_resolutions || ["1k", "2k", "4k"]);
      els.durationField.hidden = true;
      els.aspectSelect.parentElement.hidden = false;
      els.resolutionSelect.parentElement.hidden = false;
    }
  }

  async function loadCatalog() {
    const prov = currentProvider();
    try {
      if (prov === "kling") {
        const acc = encodeURIComponent(els.accountSelect.value || "");
        state.catalog = await api.apiJSON(`/console/api/kling/test-models?account_id=${acc}`);
      } else {
        state.catalog = await api.apiJSON("/console/api/flow/test-models");
      }
      syncProviderUI();
    } catch (err) {
      showTestNotice(err.message || "Failed to load model catalog.", true);
    }
  }

  async function refreshAccounts() {
    const prov = currentProvider();
    try {
      const path = prov === "kling" ? "/console/api/kling/accounts" : "/console/api/flow/accounts";
      const payload = await api.apiJSON(path);
      syncAccountSelect(payload.accounts || []);
      await loadCatalog();
    } catch (err) {
      showTestNotice(err.message || `Failed to load ${prov} accounts.`, true);
    }
  }

  async function loadRecentJobs() {
    const prov = currentProvider();
    try {
      const path = prov === "kling" ? "/console/api/kling/test-jobs" : "/console/api/flow/test-jobs";
      const payload = await api.apiJSON(path);
      renderRecentJobs(Array.isArray(payload.jobs) ? payload.jobs : []);
    } catch (_) {}
  }

  function statusPillVariant(status) {
    switch (status) {
      case "succeeded":
        return "pill-active";
      case "failed":
        return "pill-expired";
      case "running":
        return "pill-cooldown";
      default:
        return "pill-disabled";
    }
  }

  function renderRecentJobs(jobs) {
    els.jobsList.replaceChildren();
    if (!jobs.length) {
      const empty = document.createElement("div");
      empty.className = "cell-sub";
      empty.textContent = "No recent test jobs yet.";
      els.jobsList.appendChild(empty);
      return;
    }
    for (const job of jobs) {
      const row = document.createElement("button");
      row.type = "button";
      row.className = "recent-job-item";
      row.addEventListener("click", () => {
        state.activeJobId = job.job_id;
        renderJobStatus(job);
      });

      const left = document.createElement("div");
      const title = document.createElement("div");
      title.className = "cell-primary mono";
      title.textContent = `${job.kind} · ${job.model}`;
      const sub = document.createElement("div");
      sub.className = "cell-sub mono";
      sub.textContent = `${job.account_id} · ${job.duration_ms ?? 0} ms`;
      left.append(title, sub);

      const badge = api.makePill(job.status || "queued", statusPillVariant(job.status));
      row.append(left, badge);
      els.jobsList.appendChild(row);
    }
  }

  function isSameOriginAssetURL(rawURL) {
    try {
      const parsed = new URL(rawURL, window.location.origin);
      return parsed.origin === window.location.origin;
    } catch (_) {
      return false;
    }
  }

  async function resolveAssetURLs(rawURL) {
    const token = api.getStoredToken();
    if (!token || !isSameOriginAssetURL(rawURL)) {
      return { previewSrc: rawURL, openHref: rawURL, downloadHref: rawURL };
    }
    const resp = await api.apiFetch(rawURL);
    if (!resp.ok) {
      throw new Error(`Asset fetch failed (${resp.status}).`);
    }
    const blob = await resp.blob();
    const objURL = URL.createObjectURL(blob);
    state.objectURLs.push(objURL);
    return { previewSrc: objURL, openHref: objURL, downloadHref: objURL };
  }

  async function renderJobStatus(job) {
    state.activeJob = job;
    els.statusCard.hidden = false;
    els.statusBadge.className = `pill ${statusPillVariant(job.status)}`;
    els.statusBadge.textContent = job.status || "queued";
    els.statusMeta.textContent = ` ${job.job_id} · ${job.account_id} · ${job.model} · ${job.duration_ms ?? 0} ms`;
    els.statusMsg.textContent = job.error || job.message || "";
    els.progressBar.style.width = `${Math.max(0, Math.min(100, Number(job.progress) || 0))}%`;

    if (els.accountingBadge) {
      if (job.accounting && job.accounting.status) {
        const amt = job.accounting.amount !== undefined && job.accounting.amount !== null ? ` (${job.accounting.amount} credits)` : "";
        els.accountingBadge.hidden = false;
        els.accountingBadge.textContent = `Accounting: ${job.accounting.status}${amt}`;
      } else {
        els.accountingBadge.hidden = true;
        els.accountingBadge.textContent = "";
      }
    }
    if (els.finalizeWrap) {
      els.finalizeWrap.hidden = !(currentProvider() === "kling" && job.can_finalize_draft && !job.final_job_id);
    }

    revokeObjectURLs();
    els.previewArea.replaceChildren();
    const assets = Array.isArray(job.assets) ? job.assets : [];
    for (const asset of assets) {
      const card = document.createElement("div");
      card.className = "preview-card";
      let urls;
      try {
        urls = await resolveAssetURLs(asset.url);
      } catch (err) {
        const errEl = document.createElement("div");
        errEl.className = "cell-sub test-error-text";
        errEl.textContent = err.message || "Preview unavailable.";
        card.appendChild(errEl);
        els.previewArea.appendChild(card);
        continue;
      }

      const mime = String(asset.mime_type || "").toLowerCase();
      if (mime.startsWith("video/") || job.kind === "video") {
        const vid = document.createElement("video");
        vid.controls = true;
        vid.src = urls.previewSrc;
        card.appendChild(vid);
      } else if (mime.startsWith("audio/") || job.kind === "audio") {
        const aud = document.createElement("audio");
        aud.controls = true;
        aud.src = urls.previewSrc;
        card.appendChild(aud);
      } else {
        const img = document.createElement("img");
        img.src = urls.previewSrc;
        img.alt = asset.asset_id || "Generated output";
        card.appendChild(img);
      }

      const metaRow = document.createElement("div");
      metaRow.className = "preview-meta";
      const idLabel = document.createElement("span");
      idLabel.className = "cell-sub mono";
      idLabel.textContent = `${asset.asset_id} (${asset.mime_type || "media"})`;
      const linkWrap = document.createElement("div");
      linkWrap.className = "row-actions";

      const openLink = document.createElement("a");
      openLink.setAttribute("href", urls.openHref);
      openLink.setAttribute("target", "_blank");
      openLink.setAttribute("rel", "noopener noreferrer");
      openLink.className = "btn btn-ghost btn-sm";
      openLink.textContent = "Open Asset";

      const dlLink = document.createElement("a");
      dlLink.setAttribute("href", urls.downloadHref);
      dlLink.setAttribute("download", `${asset.asset_id}`);
      dlLink.className = "btn btn-secondary btn-sm";
      dlLink.textContent = "Download";

      linkWrap.append(openLink, dlLink);
      metaRow.append(idLabel, linkWrap);
      card.appendChild(metaRow);
      els.previewArea.appendChild(card);
    }
  }

  function stopPolling() {
    if (state.pollTimer) {
      window.clearTimeout(state.pollTimer);
      state.pollTimer = null;
    }
  }

  async function pollJob(jobId) {
    if (state.activeJobId !== jobId) {
      return;
    }
    const base = currentProvider() === "kling" ? "/console/api/kling/test-jobs" : "/console/api/flow/test-jobs";
    try {
      const job = await api.apiJSON(`${base}/${encodeURIComponent(jobId)}`);
      await renderJobStatus(job);
      if (job.status === "succeeded" || job.status === "failed" || job.status === "canceled") {
        stopPolling();
        els.submitBtn.disabled = false;
        await loadRecentJobs();
        if (job.status === "failed") {
          showTestNotice(job.error || "Test generation failed.", true);
        } else {
          showTestNotice(`Generation completed on ${job.account_id} and saved to asset store.`);
        }
        return;
      }
      state.pollTimer = window.setTimeout(() => pollJob(jobId), 1000);
    } catch (err) {
      stopPolling();
      els.submitBtn.disabled = false;
      showTestNotice(err.message || "Failed to poll test job status.", true);
    }
  }

  async function handleRefUpload() {
    const file = els.refFileInput && els.refFileInput.files && els.refFileInput.files[0];
    if (!file) {
      state.uploadedRefId = "";
      if (els.refStatus) els.refStatus.textContent = "";
      return;
    }
    if (els.refStatus) els.refStatus.textContent = "Uploading reference...";
    try {
      const fd = new FormData();
      fd.append("file", file);
      const resp = await api.apiFetch("/v1/media/assets", { method: "POST", body: fd });
      const data = await resp.json();
      if (!resp.ok) {
        throw new Error(data.error?.message || `Upload failed (${resp.status})`);
      }
      state.uploadedRefId = data.asset_id || data.id || "";
      if (els.refStatus) els.refStatus.textContent = `Uploaded: ${state.uploadedRefId}`;
    } catch (err) {
      state.uploadedRefId = "";
      if (els.refStatus) els.refStatus.textContent = err.message || "Reference upload failed.";
    }
  }

  async function handleFinalize() {
    const job = state.activeJob;
    if (!job || !job.job_id) return;
    if (!window.confirm("Confirm paid 1080p final render for this Kling 4.5 Preview draft?")) {
      return;
    }
    els.finalizeBtn.disabled = true;
    try {
      const created = await api.apiJSON(`/console/api/kling/test-jobs/${encodeURIComponent(job.job_id)}/finalize`, {
        method: "POST",
        body: JSON.stringify({ confirm: true }),
      });
      state.activeJobId = created.job_id;
      await renderJobStatus(created);
      await loadRecentJobs();
      state.pollTimer = window.setTimeout(() => pollJob(created.job_id), 800);
    } catch (err) {
      showTestNotice(err.message || "Failed to trigger draft finalization.", true);
    } finally {
      els.finalizeBtn.disabled = false;
    }
  }

  async function handleSubmit(ev) {
    ev.preventDefault();
    showTestNotice("");
    const prov = currentProvider();
    const accountId = els.accountSelect.value.trim();
    const kind = els.kindSelect.value;
    const model = els.modelSelect.value;
    const prompt = els.promptInput.value.trim();
    if (!accountId) {
      showTestNotice(`Select a ${prov} account first.`, true);
      return;
    }
    if (!prompt) {
      showTestNotice("Enter a generation prompt.", true);
      return;
    }

    stopPolling();
    els.submitBtn.disabled = true;
    try {
      const body = { account_id: accountId, kind, model, prompt };
      if (kind !== "audio") {
        body.aspect_ratio = els.aspectSelect.value;
        body.resolution = els.resolutionSelect.value;
      }
      if (kind === "video") {
        body.duration_sec = Number.parseInt(els.durationSelect.value || "5", 10);
      }
      if (prov === "kling") {
        if (kind === "audio") {
          body.audio_mode = els.audioModeSelect ? els.audioModeSelect.value : "fast";
        }
        if (state.uploadedRefId) {
          body.reference_ids = [state.uploadedRefId];
        }
      }
      const endpoint = prov === "kling" ? "/console/api/kling/test-generate" : "/console/api/flow/test-generate";
      const created = await api.apiJSON(endpoint, {
        method: "POST",
        body: JSON.stringify(body),
      });
      state.activeJobId = created.job_id;
      await renderJobStatus(created);
      await loadRecentJobs();
      state.pollTimer = window.setTimeout(() => pollJob(created.job_id), 600);
    } catch (err) {
      els.submitBtn.disabled = false;
      showTestNotice(err.message || "Failed to submit test generation.", true);
    }
  }

  if (els.providerSelect) {
    els.providerSelect.addEventListener("change", () => {
      stopPolling();
      state.provider = currentProvider();
      state.uploadedRefId = "";
      if (els.refFileInput) els.refFileInput.value = "";
      if (els.refStatus) els.refStatus.textContent = "";
      if (els.finalizeWrap) els.finalizeWrap.hidden = true;
      els.submitBtn.disabled = false;
      refreshAccounts();
      loadRecentJobs();
    });
  }
  els.accountSelect.addEventListener("change", () => {
    if (currentProvider() === "kling") {
      loadCatalog();
    }
  });
  els.kindSelect.addEventListener("change", syncKindOptions);
  if (els.refFileInput) {
    els.refFileInput.addEventListener("change", handleRefUpload);
  }
  if (els.finalizeBtn) {
    els.finalizeBtn.addEventListener("click", handleFinalize);
  }
  els.form.addEventListener("submit", handleSubmit);
  els.refreshAccountsBtn.addEventListener("click", refreshAccounts);
  window.addEventListener("pagehide", revokeObjectURLs);

  api.onSectionChange((section) => {
    if (section !== "playground") {
      revokeObjectURLs();
      return;
    }
    syncProviderUI();
    refreshAccounts();
    loadRecentJobs();
  });
})();
