(() => {
  const api = window.DiffloConsole;
  if (!api) {
    return;
  }

  const els = {
    form: document.getElementById("testGenForm"),
    accountSelect: document.getElementById("testAccountSelect"),
    kindSelect: document.getElementById("testKindSelect"),
    modelSelect: document.getElementById("testModelSelect"),
    aspectSelect: document.getElementById("testAspectSelect"),
    resolutionSelect: document.getElementById("testResolutionSelect"),
    durationField: document.getElementById("testDurationField"),
    durationSelect: document.getElementById("testDurationSelect"),
    promptInput: document.getElementById("testPromptInput"),
    submitBtn: document.getElementById("testSubmitBtn"),
    refreshAccountsBtn: document.getElementById("testRefreshAccountsBtn"),
    notice: document.getElementById("testNotice"),
    statusCard: document.getElementById("testStatusCard"),
    statusBadge: document.getElementById("testStatusBadge"),
    statusMeta: document.getElementById("testStatusMeta"),
    statusMsg: document.getElementById("testStatusMsg"),
    progressBar: document.getElementById("testProgressBar"),
    previewArea: document.getElementById("testPreviewArea"),
    jobsList: document.getElementById("testJobsList"),
  };

  if (!els.form) {
    return;
  }

  const state = {
    catalog: null,
    pollTimer: null,
    activeJobId: null,
    objectURLs: [],
  };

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
    const prev = els.accountSelect.value;
    els.accountSelect.replaceChildren();
    if (!list.length) {
      const opt = document.createElement("option");
      opt.value = "";
      opt.textContent = "No Flow accounts available";
      els.accountSelect.appendChild(opt);
      els.submitBtn.disabled = true;
      return;
    }
    els.submitBtn.disabled = false;
    for (const acc of list) {
      const opt = document.createElement("option");
      opt.value = acc.id;
      const label = acc.alias && acc.alias !== acc.email
        ? `${acc.email || acc.id} (${acc.alias})`
        : (acc.email || acc.id);
      const statusSuffix = acc.status && acc.status !== "active" ? ` [${acc.status}]` : "";
      opt.textContent = `${label}${statusSuffix}`;
      els.accountSelect.appendChild(opt);
    }
    if (prev && list.some((a) => a.id === prev)) {
      els.accountSelect.value = prev;
    }
  }

  function syncKindOptions() {
    if (!state.catalog) {
      return;
    }
    const isVideo = els.kindSelect.value === "video";
    if (isVideo) {
      setSelectOptions(els.modelSelect, state.catalog.video_models || []);
      setSelectOptions(els.aspectSelect, state.catalog.video_aspect_ratios || ["16:9", "9:16"]);
      setSelectOptions(els.resolutionSelect, state.catalog.video_resolutions || ["720p", "360p"]);
      setSelectOptions(els.durationSelect, state.catalog.video_durations_sec || [4, 6, 8], "4");
      els.durationField.hidden = false;
    } else {
      setSelectOptions(els.modelSelect, state.catalog.image_models || []);
      setSelectOptions(els.aspectSelect, state.catalog.image_aspect_ratios || ["16:9", "1:1", "9:16"]);
      setSelectOptions(els.resolutionSelect, state.catalog.image_resolutions || ["1k", "2k", "4k", "8k"]);
      els.durationField.hidden = true;
    }
  }

  async function loadCatalog() {
    try {
      state.catalog = await api.apiJSON("/console/api/flow/test-models");
      syncKindOptions();
    } catch (err) {
      showTestNotice(err.message || "Failed to load Flow model catalog.", true);
    }
  }

  async function refreshAccounts() {
    try {
      const payload = await api.apiJSON("/console/api/flow/accounts");
      syncAccountSelect(payload.accounts || []);
    } catch (err) {
      showTestNotice(err.message || "Failed to load Flow accounts.", true);
    }
  }

  async function loadRecentJobs() {
    try {
      const payload = await api.apiJSON("/console/api/flow/test-jobs");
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
      empty.textContent = "No test jobs run yet in this session.";
      els.jobsList.appendChild(empty);
      return;
    }
    for (const job of jobs.slice(0, 12)) {
      const row = document.createElement("button");
      row.type = "button";
      row.className = "recent-job-item";
      row.addEventListener("click", () => {
        renderJobStatus(job);
      });

      const left = document.createElement("div");
      const title = document.createElement("div");
      title.className = "cell-primary";
      title.textContent = `${job.model} · ${job.account_id}`;
      const sub = document.createElement("div");
      sub.className = "cell-sub";
      sub.textContent = `${job.kind} · ${job.duration_ms || 0} ms`;
      left.append(title, sub);

      const badge = api.makePill(job.status, statusPillVariant(job.status));
      row.append(left, badge);
      els.jobsList.appendChild(row);
    }
  }

  function isSameOriginAssetURL(rawURL) {
    if (typeof rawURL !== "string" || !rawURL.trim()) {
      return false;
    }
    const trimmed = rawURL.trim();
    if (trimmed.startsWith("/") && !trimmed.startsWith("//")) {
      return true;
    }
    try {
      const parsed = new URL(trimmed, window.location.origin);
      return parsed.origin === window.location.origin;
    } catch (_) {
      return false;
    }
  }

  async function resolvePreviewURL(asset) {
    const token = api.getStoredToken();
    if (!token || !isSameOriginAssetURL(asset.url)) {
      return { src: asset.url, downloadHref: asset.url };
    }
    const resp = await api.apiFetch(asset.url);
    if (!resp.ok) {
      throw new Error(`Failed to fetch asset ${asset.asset_id} (HTTP ${resp.status})`);
    }
    const blob = await resp.blob();
    const objURL = URL.createObjectURL(blob);
    state.objectURLs.push(objURL);
    return { src: objURL, downloadHref: objURL };
  }

  async function renderJobStatus(job) {
    if (!job) {
      return;
    }
    els.statusCard.hidden = false;
    els.statusBadge.className = `pill ${statusPillVariant(job.status)}`;
    els.statusBadge.textContent = job.status;
    els.statusMeta.textContent = `${job.kind} · ${job.model} · account: ${job.account_id} · ${job.duration_ms || 0} ms`;
    els.statusMsg.textContent = job.error ? `Error: ${job.error}` : (job.message || job.status);
    els.statusMsg.className = job.error ? "cell-sub test-error-text" : "cell-sub";
    const pct = Math.max(0, Math.min(100, Number(job.progress || 0)));
    els.progressBar.style.width = `${pct}%`;

    revokeObjectURLs();
    els.previewArea.replaceChildren();

    if (job.status === "succeeded" && Array.isArray(job.assets) && job.assets.length) {
      for (const asset of job.assets) {
        const card = document.createElement("div");
        card.className = "preview-card";

        let urls = { src: asset.url, downloadHref: asset.url };
        try {
          urls = await resolvePreviewURL(asset);
        } catch (err) {
          const errEl = document.createElement("div");
          errEl.className = "notice notice-error";
          errEl.textContent = err.message || "Failed to load generated media preview.";
          card.appendChild(errEl);
          els.previewArea.appendChild(card);
          continue;
        }

        const isVideo = (asset.mime_type || "").startsWith("video/") || job.kind === "video";
        if (isVideo) {
          const video = document.createElement("video");
          video.setAttribute("controls", "controls");
          video.setAttribute("playsinline", "playsinline");
          video.setAttribute("src", urls.src);
          video.className = "preview-media";
          card.appendChild(video);
        } else {
          const img = document.createElement("img");
          img.setAttribute("src", urls.src);
          img.setAttribute("alt", job.prompt || "Generated image");
          img.className = "preview-media";
          card.appendChild(img);
        }

        const metaRow = document.createElement("div");
        metaRow.className = "preview-meta";

        const idLabel = document.createElement("span");
        idLabel.className = "mono";
        idLabel.textContent = `${asset.asset_id} (${asset.mime_type || "media"}, ${asset.size_bytes || 0} bytes)`;

        const linkWrap = document.createElement("div");
        linkWrap.className = "row-actions";

        const openLink = document.createElement("a");
        openLink.setAttribute("href", urls.downloadHref);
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
    try {
      const job = await api.apiJSON(`/console/api/flow/test-jobs/${encodeURIComponent(jobId)}`);
      await renderJobStatus(job);
      if (job.status === "succeeded" || job.status === "failed") {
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

  async function handleSubmit(ev) {
    ev.preventDefault();
    showTestNotice("");

    const accountId = els.accountSelect.value.trim();
    const kind = els.kindSelect.value;
    const model = els.modelSelect.value;
    const prompt = els.promptInput.value.trim();
    const aspectRatio = els.aspectSelect.value;
    const resolution = els.resolutionSelect.value;
    const durationSec = kind === "video" ? Number.parseInt(els.durationSelect.value || "4", 10) : 0;

    if (!accountId) {
      showTestNotice("Select a Flow account first.", true);
      return;
    }
    if (!prompt) {
      showTestNotice("Enter a generation prompt.", true);
      return;
    }

    stopPolling();
    els.submitBtn.disabled = true;
    try {
      const body = {
        account_id: accountId,
        kind,
        model,
        prompt,
        aspect_ratio: aspectRatio,
        resolution,
      };
      if (kind === "video") {
        body.duration_sec = durationSec;
      }
      const created = await api.apiJSON("/console/api/flow/test-generate", {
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

  els.kindSelect.addEventListener("change", syncKindOptions);
  els.form.addEventListener("submit", handleSubmit);
  els.refreshAccountsBtn.addEventListener("click", refreshAccounts);

  window.addEventListener("pagehide", revokeObjectURLs);

  api.onSectionChange((section) => {
    if (section !== "playground") {
      revokeObjectURLs();
      return;
    }
    if (section === "playground") {
      syncAccountSelect(api.getAccounts());
      if (!state.catalog) {
        loadCatalog();
      }
      refreshAccounts();
      loadRecentJobs();
    }
  });
})();
