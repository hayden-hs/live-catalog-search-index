"use strict";
const el = id => document.getElementById(id);
const usd = new Intl.NumberFormat("en-US", {style: "currency", currency: "USD"});
const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
let selected = null, busy = false, searchId = 0;
let current = new URLSearchParams();

function message(text, error = false) {
  el("message").textContent = text;
  el("message").dataset.error = error ? "yes" : "no";
}

function controls() {
  for (const id of ["save", "inventory", "price"]) el(id).disabled = busy || !selected;
  for (const button of el("items").children) {
    button.disabled = busy;
    button.setAttribute("aria-pressed", String(button.dataset.id === String(selected?.id)));
  }
  el("save").textContent = busy ? "Saving…" : "Save changes";
}

function select(item) {
  selected = item;
  el("selection").textContent = item ? item.title : "Select a listing";
  el("version").textContent = item ? "Item " + item.id + "  /  Version " + item.item_version : "No listing selected.";
  el("price").value = item ? (item.price_cents / 100).toFixed(2) : "";
  el("inventory").value = item ? item.inventory : "";
  controls();
}

async function get(url) {
  const response = await fetch(url, {cache: "no-store"});
  if (!response.ok) throw new Error("Could not read the search index.");
  return response.json();
}

async function search(keep = false) {
  const id = ++searchId;
  try {
    el("count").textContent = "Searching…";
    const results = await get("/search?" + current);
    if (id !== searchId) return;
    el("connection").dataset.ok = "yes";
    el("connection").textContent = "Connected";
    el("items").replaceChildren();
    el("count").textContent = results.length === 25 ? "First 25 matches" :
      !results.length ? "No matches" : results.length + (results.length === 1 ? " match" : " matches");
    for (const item of results) {
      const button = document.createElement("button");
      button.className = "listing";
      button.dataset.id = item.id;
      const parts = [["span", item.title], ["strong", usd.format(item.price_cents / 100)],
        ["small", item.inventory ? item.inventory + " in stock" : "Out of stock"], ["small", "Version " + item.item_version]];
      for (const [tag, text] of parts) {
        const node = document.createElement(tag);
        node.textContent = text;
        button.append(node);
      }
      button.onclick = () => {
        if (busy) return;
        message("");
        select(item);
        el("price").focus({preventScroll:true});
        if (matchMedia("(max-width:740px)").matches) el("editor").scrollIntoView({block:"center"});
      };
      el("items").append(button);
    }
    if (!busy && !keep) select(results[0] || null);
    controls();
  } catch (error) {
    if (id !== searchId) return;
    el("connection").dataset.ok = "no";
    el("connection").textContent = "Unavailable";
    el("count").textContent = "Search failed";
    message(error.message, true);
  }
}

el("filters").onsubmit = event => {
  event.preventDefault();
  current = new URLSearchParams();
  if (el("query").value.trim()) current.set("q", el("query").value.trim());
  if (el("stock").checked) current.set("stock", "available");
  if (el("limit").value) current.set("max_cents", Math.round(el("limit").valueAsNumber * 100));
  if (!busy) message("");
  search();
};

el("editor").onsubmit = async event => {
  event.preventDefault();
  if (busy || !selected) return;
  const item = selected.id;
  const data = {price_cents: Math.round(el("price").valueAsNumber * 100), inventory: el("inventory").valueAsNumber};
  busy = true;
  controls();
  message("Saving to PostgreSQL…");
  const before = performance.now();
  let committed = false;
  try {
    const response = await fetch("/items/" + item, {
      method: "PUT", headers: {"Content-Type": "application/json"}, body: JSON.stringify(data)
    });
    if (!response.ok) throw new Error("Could not save the listing.");
    const saved = await response.json();
    committed = true;
    message("Saved version " + saved.item_version + ". Waiting for search…");
    while (performance.now() - before < 15000) {
      await pause(125);
      const visible = (await get("/search?id=" + item))[0];
      if (visible && visible.item_version >= saved.item_version) {
        select(visible);
        const elapsed = ((performance.now() - before) / 1000).toFixed(2);
        message(visible.item_version === saved.item_version
          ? "Version " + visible.item_version + " appeared in search after " + elapsed + " s."
          : "A newer edit is already visible. Showing version " + visible.item_version + ".");
        await search(true);
        return;
      }
    }
    throw new Error("Search has not caught up yet.");
  } catch (error) {
    message((committed ? "Saved in PostgreSQL. " : "") + error.message, true);
  } finally {
    busy = false;
    controls();
  }
};
search();
