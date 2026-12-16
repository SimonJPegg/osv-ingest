// The "Impact on stored advisories" panel on the policy edit page. It posts the draft
// body to the server, which runs it over every stored advisory with strict errors and
// returns up to 100 that it would block. Rendering uses textContent only.
(function () {
  "use strict";

  const panel = document.getElementById("policy-preview");
  const bodyField = document.getElementById("id_body");
  if (!panel || !bodyField) return;

  const part = (role) => panel.querySelector('[data-role="' + role + '"]');
  const csrfToken = () => document.querySelector("[name=csrfmiddlewaretoken]").value;

  async function postJson(url, payload) {
    return fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-CSRFToken": csrfToken() },
      body: JSON.stringify(payload),
    });
  }

  function describeErrors(errors) {
    return errors
      .map((e) => (e.row ? "line " + e.row + ": " : "") + e.message)
      .join("\n");
  }

  function show(role, text, level) {
    const el = part(role);
    el.textContent = text;
    el.dataset.level = level || "";
  }

  function reasonText(reason) {
    if (reason && typeof reason === "object" && typeof reason.message === "string") {
      return reason.message;
    }
    return JSON.stringify(reason);
  }

  function cell(row, text) {
    const td = document.createElement("td");
    td.textContent = text;
    row.appendChild(td);
  }

  function packagesText(names) {
    const shown = names.slice(0, 3).join(", ");
    return names.length > 3 ? shown + " (+" + (names.length - 3) + " more)" : shown;
  }

  function renderRows(rows) {
    const body = part("impact-table").querySelector("tbody");
    body.replaceChildren();
    rows.forEach((item) => {
      const tr = document.createElement("tr");
      cell(tr, item.id);
      cell(tr, item.primary + " (" + item.source + ")");
      cell(tr, item.severity || "");
      cell(tr, packagesText(item.packages));
      cell(tr, item.reasons.map(reasonText).join("; "));
      body.appendChild(tr);
    });
    part("impact-table").hidden = rows.length === 0;
  }

  function summary(result) {
    const scanned = "Scanned " + result.scanned + " of " + result.total + " advisories.";
    if (result.timed_out) {
      return scanned + " Stopped at the time limit; " + result.rows.length +
        " blocked so far. The rest were not checked.";
    }
    if (result.capped) {
      return scanned + " Showing the first " + result.rows.length +
        " blocked; there may be more.";
    }
    return scanned + " " + result.rows.length + " blocked.";
  }

  async function run() {
    const button = part("impact-run");
    renderRows([]);
    show("impact-summary", "running... this can take up to half a minute", "");
    button.disabled = true;
    try {
      const response = await postJson(button.dataset.url, { body: bodyField.value });
      const result = await response.json();
      if (!response.ok) {
        return show("impact-summary", describeErrors(result.errors), "error");
      }
      renderRows(result.rows);
      show("impact-summary", summary(result), result.timed_out ? "error" : "ok");
    } catch (error) {
      show("impact-summary", "Impact preview failed: " + error.message, "error");
    } finally {
      button.disabled = false;
    }
  }

  part("impact-run").addEventListener("click", run);
})();
