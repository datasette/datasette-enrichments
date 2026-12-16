// Each form owns its preview, including forms opened by a fragment change.
(() => {
  const form = document.currentScript.closest("form");
  if (!form?.isConnected) return;
  const panel = form.querySelector(".enrichment-preview");
  const fields = new Set(JSON.parse(panel.dataset.fields));
  const body = panel.querySelector(".preview-body");
  const status = panel.querySelector('[role="status"]');
  const url = new URL(form.action);
  url.pathname += "/-/preview";
  let timer, pending;

  function add(parent, tag, text, className) {
    const element = document.createElement(tag);
    if (text !== undefined) element.textContent = text;
    if (className) element.className = className;
    parent.append(element);
    return element;
  }

  function display(data) {
    body.replaceChildren();
    panel.hidden = !data;
    if (!data) return;
    if (data.error) {
      status.textContent = "Check settings";
      add(body, "div", data.error, "preview-error");
      return;
    }

    const { sampled, columns, rows, errors, summary } = data;
    status.textContent = !sampled
      ? "No matching rows"
      : sampled === 1
        ? "First matching row"
        : "First " + sampled + " matching rows";
    if (summary) add(body, "div", summary, "preview-summary");
    if (rows.length) {
      const scroll = add(body, "div", undefined, "preview-scroll");
      const table = add(scroll, "table");
      table.setAttribute("aria-label", "Sample output");
      const header = table.createTHead().insertRow();
      for (const column of columns) add(header, "th", column).scope = "col";
      const tbody = table.createTBody();
      for (const values of rows) {
        const row = tbody.insertRow();
        for (const value of values) {
          if (value === null) add(row, "td", "NULL", "preview-null");
          else add(row, "td", value === "" ? '""' : value);
        }
      }
      const limits = [];
      if (data.more_rows) limits.push(rows.length + " output rows");
      if (data.more_columns) limits.push(columns.length + " columns");
      if (limits.length)
        add(
          body,
          "div",
          "Showing the first " + limits.join(" and "),
          "preview-note",
        );
    } else if (sampled && !summary && !Object.keys(errors).length) {
      add(body, "div", "No output rows in this sample.", "preview-note");
    }
    for (const [index, message] of Object.entries(errors)) {
      add(body, "div", "Input row " + index + " · " + message, "preview-error");
    }
  }

  async function load() {
    if (!form.isConnected) return;
    pending = new AbortController();
    const { signal } = pending;
    const params = new URLSearchParams();
    for (const [name, value] of new FormData(form)) {
      if (fields.has(name) && typeof value === "string")
        params.append(name, value);
    }
    try {
      const response = await fetch(url, {
        method: "POST",
        body: params,
        signal,
      });
      const data = await response.json();
      if (signal.aborted || !form.isConnected) return;
      if (!response.ok && !data?.error) throw Error();
      display(data);
    } catch {
      if (!signal.aborted && form.isConnected) {
        display({
          error: "Preview unavailable. Check your settings and try again.",
        });
      }
    } finally {
      if (!signal.aborted) panel.removeAttribute("aria-busy");
    }
  }

  function cancel() {
    clearTimeout(timer);
    pending?.abort();
  }

  function update(event) {
    if (event?.target.validity?.customError) {
      cancel();
      panel.hidden = true;
      return;
    }
    if (event && !fields.has(event.target.name)) return;
    cancel();
    panel.setAttribute("aria-busy", "true");
    status.textContent = "Updating…";
    timer = setTimeout(load, 240);
  }

  form.addEventListener("input", update);
  form.addEventListener("change", update);
  form.addEventListener("submit", cancel);
  form.closest("dialog")?.addEventListener("close", cancel, { once: true });
  update();
})();
