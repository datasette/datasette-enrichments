// The query string selects rows. The fragment is #enrich or
// #enrich/<slug>?field=value&field=value and never starts a job by itself.
const route = /^#enrich(?:\/([\w.-]+)(?:\?(.*))?)?$/;

const jobsRoute = /^#enrichment-jobs(?:\/(\d+))?$/;
const headers = { "X-Enrichment-Dialog": "1" };

function bindOptions(form, options, signal) {
  // Only share editable fields. In particular, never populate or copy a
  // password, a hidden field, or the plugin's per-job secret.
  const fields = Array.from(form.elements).filter(
    (field) =>
      field.name &&
      field.name !== "enrichment_secret" &&
      !field.disabled &&
      field.matches("input, textarea, select") &&
      ![
        "password",
        "hidden",
        "file",
        "button",
        "submit",
        "reset",
        "image",
      ].includes(field.type),
  );
  const names = new Set(fields.map((field) => field.name));
  for (const name of new Set(options.keys())) {
    if (!names.has(name)) options.delete(name);
  }
  for (const field of fields) {
    if (!options.has(field.name)) continue;
    const values = options.getAll(field.name);
    if (field.type === "checkbox" || field.type === "radio") {
      field.checked = values.includes(field.value);
    } else if (field.type === "select-multiple") {
      for (const option of field.options)
        option.selected = values.includes(option.value);
    } else {
      field.value = values[0];
    }
  }

  // Only add options the user has set. Some defaults are long templates.
  let currentHash = location.hash;
  const prefix = currentHash.split("?")[0];
  let timer;
  const update = () => {
    clearTimeout(timer);
    // A delayed edit must not overwrite Back, Forward or another dialog.
    if (signal.aborted || location.hash !== currentHash) return;
    const hash = prefix + (options.size ? "?" + options : "");
    if (currentHash !== hash) {
      history.replaceState(history.state, "", hash);
      currentHash = location.hash;
    }
  };
  function edited(event) {
    if (!fields.includes(event.target)) return;
    const name = event.target.name;
    options.delete(name);
    for (const field of fields) {
      if (field.name !== name) continue;
      if (field.type === "select-multiple") {
        for (const option of field.selectedOptions)
          options.append(name, option.value);
      } else if (!["checkbox", "radio"].includes(field.type) || field.checked) {
        options.append(name, field.value);
      }
    }
    // An explicitly cleared group overrides any pre-checked defaults.
    if (!options.has(name)) options.append(name, "");
    // Firefox records even replaced URLs in its history library. Wait for
    // a pause in typing, but commit immediately on a field's change event.
    if (event.type === "input") {
      clearTimeout(timer);
      timer = setTimeout(update, 600);
    } else {
      update();
    }
  }
  form.addEventListener("input", edited);
  form.addEventListener("change", edited);
  form.addEventListener("submit", update);
  // Flush edits when focus moves to the address bar to copy the link.
  window.addEventListener("blur", update, { signal });
  update();
}

// Network updates arrive in bursts. Each log has just four visible lines
// and at most one refresh of queued activity.
function activityLog(panel) {
  const log = panel.querySelector(".enrichment-activity");
  const lines = log.querySelector("ol");
  const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
  let pending = [];
  let timer;

  function advance() {
    clearTimeout(timer);
    if (!pending.length || !panel.isConnected) return;
    const animate = log.open && !reducedMotion.matches && !document.hidden;
    const incoming = pending.splice(0, animate ? 1 : pending.length);
    lines.append(...incoming);
    while (lines.childElementCount > 4) lines.firstElementChild.remove();
    if (animate) {
      lines.animate(
        [
          { transform: "translateY(var(--line-height))" },
          { transform: "none" },
        ],
        { duration: 135, easing: "ease-out" },
      );
    }
    if (pending.length) timer = setTimeout(advance, 160);
  }

  log.addEventListener("toggle", () => {
    if (!log.open) advance();
  });
  return (fresh) => {
    const next = fresh.querySelector(".enrichment-activity");
    if (!next) {
      log.remove();
      return;
    }
    // Keep the user's choice across polls. A completed job arrives closed
    // with its last four rows, even if it finished before the first poll.
    if (!next.open) {
      log.open = false;
      pending = [];
      lines.replaceChildren();
    }
    log.dataset.through = next.dataset.through;
    if (!next.hidden) {
      log.hidden = false;
      pending = [...pending, ...next.querySelectorAll("li")].slice(-10);
    }
    advance();
  };
}

const activityLogs = new WeakMap();

// Refresh only the status of active jobs, keeping the user's scroll position
// and focus on the list link or job controls.
function watchJobs(container, url, signal) {
  const active = container.querySelectorAll(
    '[data-status="running"], [data-status="pending"], [data-status="paused"]',
  );
  if (!active.length || signal?.aborted) return;
  setTimeout(
    async () => {
      if (signal?.aborted || !container.isConnected) return;
      if (document.hidden) {
        watchJobs(container, url, signal);
        return;
      }
      try {
        const poll = new URL(url);
        if (container.matches(".enrichment-progress")) {
          const cursors = Array.from(active, (badge) => {
            const job = badge.closest("[data-job-id]");
            return (
              job.dataset.jobId + ":" + job.nextElementSibling.dataset.through
            );
          });
          poll.searchParams.set("_progress", cursors.join(","));
        } else if (container.querySelector(".enrichment-job-detail")) {
          poll.searchParams.set("_status", active[0].dataset.status);
          const last = container.querySelector(
            ".enrichment-history li:last-child",
          );
          if (last) poll.searchParams.set("_after", last.dataset.seq);
        }
        const response = await fetch(poll, { headers, signal });
        if (!response.ok) return;
        const page = new DOMParser().parseFromString(
          await response.text(),
          "text/html",
        );
        if (signal?.aborted) return;
        for (const badge of active) {
          const job = badge.closest("[data-job-id]");
          const fresh = page.querySelector(
            `[data-job-id="${job.dataset.jobId}"]`,
          );
          if (!fresh) continue;
          // Use the existing destination, including on standalone job lists.
          const reason = fresh.querySelector("a.enrichment-status");
          if (reason)
            reason.setAttribute(
              "href",
              job.parentElement
                .querySelector(
                  ".enrichment-panel-heading a, .enrichment-job-link",
                )
                .getAttribute("href"),
            );
          const panel = job.closest(".enrichment-panel");
          if (panel)
            activityLogs.get(panel)(fresh.closest(".enrichment-panel"));
          const sameStatus =
            badge.dataset.status ===
            fresh.querySelector("[data-status]").dataset.status;
          if (sameStatus && job.closest(".enrichment-job-detail")) {
            const history = job.querySelector(".enrichment-history ol");
            const incoming = fresh.querySelector(".enrichment-history");
            if (incoming && !history) {
              job.querySelector(".enrichment-job-facts").before(incoming);
            } else if (incoming) {
              history.append(...incoming.querySelectorAll("li"));
              while (history.childElementCount > 120)
                history.firstElementChild.remove();
            }
            // Keep the action buttons in place. The cursor and counts come
            // from the same snapshot, including the first saved cursor.
            for (const selector of [
              ".enrichment-job-progress",
              ".enrichment-job-facts",
            ]) {
              job
                .querySelector(selector)
                .replaceWith(fresh.querySelector(selector));
            }
          } else {
            const history = fresh.querySelector(".enrichment-history");
            if (history && job.querySelector(".enrichment-history[open]"))
              history.open = true;
            job.replaceChildren(...fresh.childNodes);
          }
        }
        watchJobs(container, url, signal);
      } catch (error) {
        if (!signal?.aborted) {
          console.warn("Could not refresh enrichment jobs", error);
          watchJobs(container, url, signal);
        }
      }
    },
    container.querySelector('[data-status="running"]') ? 1500 : 4000,
  );
}

function setup(picker, jobs) {
  const modal = DatasetteModal.create();
  const dialog = modal.dialog;
  dialog.className = "enrichment-dialog";
  dialog.setAttribute("aria-labelledby", "enrichment-title");
  document.body.append(modal);

  for (const [trigger, hash] of [
    [picker, "enrich"],
    [jobs, "enrichment-jobs"],
  ]) {
    if (!trigger) continue;
    trigger.setAttribute("aria-haspopup", "dialog");
    trigger.addEventListener("click", (event) => {
      if (
        event.defaultPrevented ||
        event.button ||
        event.metaKey ||
        event.ctrlKey ||
        event.shiftKey ||
        event.altKey
      )
        return;
      event.preventDefault();
      location.hash = hash;
    });
  }

  let pending;
  dialog.addEventListener("close", (event) => {
    // A native close event can arrive after another link has reopened us.
    if (event.target !== dialog || dialog.open) return;
    pending?.abort();
    dialog.replaceChildren();
    if (route.test(location.hash) || jobsRoute.test(location.hash)) {
      history.replaceState(
        history.state,
        "",
        location.pathname + location.search,
      );
    }
  });
  dialog.addEventListener("click", (event) => {
    if (event.target.closest(".enrichment-cancel"))
      modal.requestClose("cancel");
    const back = event.target.closest("[data-back]");
    if (back) location.hash = back.dataset.back;
  });

  async function render(submitted) {
    const job = jobsRoute.exec(location.hash);
    const match = job || route.exec(location.hash);
    const trigger = job ? jobs : picker;
    if (!match || !trigger) {
      if (dialog.open) modal.close();
      return;
    }
    const [, slug, query] = match;
    const url = new URL(trigger.href);
    if (slug && slug !== "." && slug !== "..") url.pathname += "/" + slug;
    pending?.abort();
    pending = new AbortController();
    const { signal } = pending;

    if (!submitted) {
      dialog.innerHTML = `
        <div class="modal-body" id="enrichment-title" role="status">Loading…</div>
        <div class="modal-footer">
          <button type="button" class="modal-btn modal-btn-ghost enrichment-cancel">Cancel</button>
        </div>`;
      modal.show({ returnFocusTo: trigger });
    }
    try {
      const response = await fetch(submitted ? submitted.action : url, {
        method: submitted ? "POST" : "GET",
        headers,
        body: submitted
          ? new URLSearchParams(new FormData(submitted))
          : undefined,
        signal,
      });
      if (!response.ok) {
        if (job && response.status === 400)
          throw new Error(await response.text());
        throw new Error(
          response.status === 404
            ? job
              ? "Job not found."
              : "Enrichment not found."
            : `Request failed (${response.status}).`,
        );
      }
      if (
        submitted &&
        response.headers.get("content-type")?.includes("application/json")
      ) {
        const result = await response.json();
        location.assign(result.redirect);
        return true;
      }
      const html = await response.text();
      if (signal.aborted || !dialog.open) return;
      const page = new DOMParser().parseFromString(html, "text/html");
      if (!page.querySelector("#enrichment-title")) {
        // Plugins that replace the entire page supply their own UI.
        location.assign(url);
        return true;
      }
      dialog.replaceChildren(...page.body.childNodes);
      const form = dialog.querySelector("#enrichment-form");
      if (form) {
        bindOptions(form, new URLSearchParams(query), signal);
        // Run trusted enrichment template scripts after prefilling the form.
        // Module scope lets a plugin declare the same names on every open.
        for (const original of dialog.querySelectorAll("script:not([type])")) {
          const script = document.createElement("script");
          if (original.src) script.src = original.src;
          else {
            script.type = "module";
            script.textContent = original.textContent;
          }
          original.replaceWith(script);
        }
      }
      if (job) watchJobs(dialog, url, signal);
      const invalid = dialog.querySelector(
        ".field.errors :is(input, select, textarea)",
      );
      const focus =
        invalid ||
        dialog.querySelector(
          ".enrichment-choices a, .enrichment-job-link, .field :is(input:not([type=hidden]), select, textarea)",
        ) ||
        dialog.querySelector(".enrichment-cancel");
      focus.focus({ preventScroll: !invalid });
    } catch (error) {
      if (signal.aborted) return;
      const message = document.createElement("p");
      message.setAttribute("role", "alert");
      message.textContent = error.message;
      const section = dialog.querySelector(".modal-body");
      if (submitted) section.prepend(message);
      else section.replaceChildren(message);
      section.scrollTop = 0;
    }
  }

  dialog.addEventListener("submit", async (event) => {
    const form = event.target;
    if (!form.matches("#enrichment-form, .enrichment-job-actions form")) return;
    event.preventDefault();
    if (modal.busy) return;
    if (
      event.submitter?.dataset.action === "cancel" &&
      !(await DatasetteModal.confirm({
        message: "Cancel this enrichment job?",
        confirmLabel: "Cancel job",
        cancelLabel: "Keep job",
        danger: true,
      }))
    )
      return;
    modal.busy = true;
    form.inert = true;
    const buttons = dialog.querySelectorAll(
      ".modal-footer button, .enrichment-job-actions button",
    );
    buttons.forEach((button) => (button.disabled = true));
    // Keep submission locked while the browser navigates to the table.
    if (await render(form)) return;
    modal.busy = false;
    form.inert = false;
    buttons.forEach((button) => (button.disabled = false));
  });

  window.addEventListener("hashchange", () => render());
  render();
}

// Use the permission-checked action links for the table filters or primary key.
// Keep them usable without JavaScript and in a new tab.
const actions = Array.from(
  document.querySelectorAll(".actions-menu-links a"),
).filter((link) => link.origin === location.origin);
const picker = actions.find((link) =>
  /\/-\/enrich\/[^/]+\/[^/]+$/.test(link.pathname),
);
const jobs = actions.find((link) =>
  /\/-\/enrich\/[^/]+\/-\/jobs$/.test(link.pathname),
);
if ((picker || jobs) && window.DatasetteModal) setup(picker, jobs);
const progress = document.querySelector(".enrichment-progress");
// Keep top_table as the fallback for templates without the standard toolbar.
if (progress) document.querySelector(".table-tools")?.after(progress);
if (progress && jobs) {
  for (const badge of progress.querySelectorAll(
    '[data-status="running"], [data-status="pending"], [data-status="paused"]',
  )) {
    const panel = badge.closest(".enrichment-panel");
    activityLogs.set(panel, activityLog(panel));
  }
  if (window.DatasetteModal) {
    for (const link of progress.querySelectorAll(
      ".enrichment-panel-heading a, a.enrichment-status",
    )) {
      link.href = "#enrichment-jobs/" + link.pathname.split("/").pop();
    }
  }
  watchJobs(progress, jobs.href);
}
const standalone = document.querySelector(".enrichment-jobs");
if (standalone) watchJobs(standalone, location.href);
