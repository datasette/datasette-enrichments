// The query string selects rows. The fragment is #enrich or
// #enrich/<slug>?field=value&field=value and never starts a job by itself.
const route = /^#enrich(?:\/([\w.-]+)(?:\?(.*))?)?$/;

function bindOptions(form, options) {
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
  const prefix = location.hash.split("?")[0];
  const update = () => {
    const hash = prefix + (options.size ? "?" + options : "");
    if (location.hash !== hash) history.replaceState(history.state, "", hash);
    form.closest("dialog").querySelector("datasette-copy-button").value =
      location.href;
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
    update();
  }
  form.addEventListener("input", edited);
  form.addEventListener("change", edited);
  update();
}

function setup(trigger) {
  const modal = DatasetteModal.create();
  const dialog = modal.dialog;
  dialog.className = "enrichment-dialog";
  dialog.setAttribute("aria-labelledby", "enrichment-title");
  document.body.append(modal);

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
    location.hash = "enrich";
  });

  let pending;
  dialog.addEventListener("close", (event) => {
    // A native close event can arrive after another link has reopened us.
    if (event.target !== dialog || dialog.open) return;
    pending?.abort();
    dialog.replaceChildren();
    if (route.test(location.hash)) {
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
    if (event.target.closest(".enrichment-back")) location.hash = "enrich";
  });

  async function render(body) {
    const match = route.exec(location.hash);
    if (!match) {
      if (dialog.open) modal.close();
      return;
    }
    const [, slug, query] = match;
    const url = new URL(trigger.href);
    if (slug && slug !== "." && slug !== "..") url.pathname += "/" + slug;
    pending?.abort();
    pending = new AbortController();
    const { signal } = pending;

    if (!body) {
      dialog.innerHTML = `
        <div class="modal-body" id="enrichment-title" role="status">Loading enrichments…</div>
        <div class="modal-footer">
          <button type="button" class="modal-btn modal-btn-ghost enrichment-cancel">Cancel</button>
        </div>`;
      modal.show({ returnFocusTo: trigger });
    }
    try {
      const response = await fetch(url, {
        method: body ? "POST" : "GET",
        headers: { "X-Enrichment-Dialog": "1" },
        body,
        signal,
      });
      if (!response.ok) {
        throw new Error(
          response.status === 404
            ? "Enrichment not found."
            : `Request failed (${response.status}).`,
        );
      }
      if (
        body &&
        response.headers.get("content-type")?.includes("application/json")
      ) {
        const result = await response.json();
        location.assign(result.redirect);
        return;
      }
      const html = await response.text();
      if (signal.aborted || !dialog.open) return;
      const page = new DOMParser().parseFromString(html, "text/html");
      if (!page.querySelector("#enrichment-title")) {
        // Plugins that replace the entire page supply their own UI.
        location.assign(url);
        return;
      }
      dialog.replaceChildren(...page.body.childNodes);
      dialog.querySelector("datasette-copy-button").value = location.href;
      const form = dialog.querySelector("#enrichment-form");
      if (form) {
        bindOptions(form, new URLSearchParams(query));
        // Run trusted enrichment template scripts after prefilling the form.
        // Module scope lets a plugin declare the same names on every open.
        for (const original of dialog.querySelectorAll("script:not([type])")) {
          const script = document.createElement("script");
          script.type = "module";
          script.textContent = original.textContent;
          original.replaceWith(script);
        }
      }
      const focus =
        dialog.querySelector(".field.errors :is(input, select, textarea)") ||
        dialog.querySelector(
          ".enrichment-choices a, .field :is(input:not([type=hidden]), select, textarea)",
        ) ||
        dialog.querySelector(".enrichment-cancel");
      focus.focus({ preventScroll: true });
    } catch (error) {
      if (signal.aborted) return;
      const message = document.createElement("p");
      message.setAttribute("role", "alert");
      message.textContent = error.message;
      const section = dialog.querySelector(".modal-body");
      if (body) section.prepend(message);
      else section.replaceChildren(message);
    }
  }

  dialog.addEventListener("submit", async (event) => {
    if (event.target.id !== "enrichment-form") return;
    event.preventDefault();
    if (modal.busy) return;
    const form = event.target;
    const body = new URLSearchParams(new FormData(form));
    modal.busy = true;
    form.inert = true;
    const buttons = dialog.querySelectorAll(".modal-footer button");
    buttons.forEach((button) => (button.disabled = true));
    try {
      await render(body);
    } finally {
      modal.busy = false;
      form.inert = false;
      buttons.forEach((button) => (button.disabled = false));
    }
  });

  window.addEventListener("hashchange", () => render());
  render();
}

// Use the permission-checked action link as the source of the table filters
// or primary key. Keep it usable without JavaScript and in a new tab.
const trigger = Array.from(
  document.querySelectorAll(".actions-menu-links a"),
).find(
  (link) =>
    link.origin === location.origin &&
    /\/-\/enrich\/[^/]+\/[^/]+$/.test(link.pathname),
);
if (trigger && window.DatasetteModal) setup(trigger);
