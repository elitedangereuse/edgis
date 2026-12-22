(function () {
const $ = (id) => document.getElementById(id);
const KEY_LS = "edgis_route_key";
$("key").value = localStorage.getItem(KEY_LS) || "";
$("key").addEventListener("input", () => {
  localStorage.setItem(KEY_LS, $("key").value.trim());
  // Collapse the early-access banner once a key is entered; re-show (if there's
  // still a message) when it's cleared.
  const hasKey = !!$("key").value.trim();
  if (hasKey) $("banner").hidden = true;
  else if ($("bannerMsg").innerHTML.trim()) $("banner").hidden = false;
  if (typeof renderAccessIndicator === "function") renderAccessIndicator();
});
function headers() { const k = ($("key").value || "").trim(); return k ? { "x-route-key": k } : {}; }

// When embedded in the index, report busy state so the EDGIS hero logo animates
// during a plot/compare, just like the index's own queries.
let busyCount = 0;
function setBusy(on) {
  busyCount = Math.max(0, busyCount + (on ? 1 : -1));
  try { if (window.edgisSetRouteBusy) window.edgisSetRouteBusy(busyCount > 0); } catch (e) {}
}

// Remember the ship / supercharge choice between visits.
const SHIP_LS = "edgis_route_ship";
$("ship").value = localStorage.getItem(SHIP_LS) || "4";
$("ship").addEventListener("change", () => localStorage.setItem(SHIP_LS, $("ship").value));

// Remember the jump range too (rarely changes for a given ship build).
const RANGE_LS = "edgis_route_range";
const savedRange = localStorage.getItem(RANGE_LS);
if (savedRange) { $("range").value = savedRange; }
$("range").addEventListener("change", () => {
  const v = ($("range").value || "").trim();
  if (v) { localStorage.setItem(RANGE_LS, v); }
});

// Ship loadouts (EDSY/SLEF or a journal Loadout) enable fuel-aware plotting.
// The stored ships and the active index are the single source of truth: the
// textarea is only the paste box. Stored in this browser.
const SLEF_LS = "edgis_route_loadout";  // legacy single loadout, migrated on load
let shipInfo = null;   // /route/ship summary of the active ship, or null
let shipError = "";    // why the active ship could not be read, if it couldn't

// Each entry is { name, auto, renamed, loadout, range }: `auto` is the label
// derived from the loadout, `range` the last plotting range read for it.
const SHIPS_LS = "edgis_route_ships";
const ACTIVE_SHIP_LS = "edgis_route_active_ship";
// Recommended (PTN) builds state: declared up here because renderShips() --
// which runs before the reco wiring below -- re-renders the reco list too.
let recoBuilds = null;     // null = not fetched yet; [] = fetch failed
let recoBusy = false;      // one add at a time
function loadShips() { try { return JSON.parse(localStorage.getItem(SHIPS_LS)) || []; } catch (e) { return []; } }
function saveShips(a) { localStorage.setItem(SHIPS_LS, JSON.stringify(a)); }
function activeShip() {
  const i = Number(localStorage.getItem(ACTIVE_SHIP_LS) ?? -1);
  return Number.isInteger(i) && i >= 0 && i < loadShips().length ? i : -1;
}
function setActiveShip(i) { localStorage.setItem(ACTIVE_SHIP_LS, String(i)); }
function activeLoadout() { const s = loadShips()[activeShip()]; return s ? s.loadout : ""; }

// Same ship? The in-game ShipID when the loadout has one (journal / game
// import: stable across refits), else the derived label (EDSY exports).
function shipKey(loadout) {
  const d = parseLoadout(loadout);
  if (d && d.ShipID != null) return `id:${d.ShipID}`;
  return `label:${shipLabel(loadout)}`;
}
// Give a new ship a label distinct from the ones already shown, so two different
// builds of the same unnamed ship type (both "Caspian (Mandalay)") don't look
// identical in the library -- append " (2)", " (3)" ... on a clash.
function uniqueShipLabel(base, ships, selfIdx) {
  const shown = (s) => (s.renamed ? s.name : s.auto) || "";
  const clash = (n) => ships.some((s, j) => j !== selfIdx && shown(s) === n);
  if (!clash(base)) return base;
  let k = 2;
  while (clash(`${base} (${k})`)) k++;
  return `${base} (${k})`;
}
// Upsert a loadout and make it active. A renamed ship keeps its name.
function rememberShip(loadout, range) {
  const ships = loadShips();
  const key = shipKey(loadout);
  // Dedup by ship IDENTITY only for a reliable in-game ShipID (the same physical
  // ship re-imported across refits). EDSY / unnamed exports share a label-only key,
  // so matching on it would make a SECOND build of the same unnamed ship type
  // clobber the first (user feedback 2026-11-22: pasting a Caspian Lourd replaced
  // the saved Caspian Neutron -- both unnamed EDSY exports of the same hull). For
  // those, dedup ONLY on an exact loadout match, so distinct builds each keep their
  // own library entry.
  const byId = key.startsWith("id:");
  let i = ships.findIndex(s => s.loadout === loadout || (byId && shipKey(s.loadout) === key));
  const base = shipLabel(loadout);
  if (i < 0) {
    const label = uniqueShipLabel(base, ships, -1);
    ships.push({ name: label, auto: label, loadout, range }); i = ships.length - 1;
  } else {
    const label = uniqueShipLabel(base, ships, i);
    ships[i] = { ...ships[i], auto: label, loadout, range, name: ships[i].renamed ? ships[i].name : label };
  }
  saveShips(ships); setActiveShip(i);
  return i;
}
// Bootstrap "pencil": a pure SVG for the ship-rename button (the old unicode
// pencil rendered as a different glyph/emoji per platform). Declared HERE,
// above renderShipLibrary, because that runs during the initial render -- a
// const declared further down would be in its temporal dead zone at that point
// (ReferenceError: can't access 'pencilIconSvg' before initialization).
const pencilIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="13" height="13" fill="currentColor" viewBox="0 0 16 16"><path d="M12.146.146a.5.5 0 0 1 .708 0l3 3a.5.5 0 0 1 0 .708l-10 10a.5.5 0 0 1-.168.11l-5 2a.5.5 0 0 1-.65-.65l2-5a.5.5 0 0 1 .11-.168zM11.207 2.5 13.5 4.793 14.793 3.5 12.5 1.207zm1.586 3L10.5 3.207 4 9.707V10h.5a.5.5 0 0 1 .5.5v.5h.5a.5.5 0 0 1 .5.5v.5h.293zm-9.761 5.175-.106.106-1.528 3.821 3.821-1.528.106-.106A.5.5 0 0 1 5 12.5V12h-.5a.5.5 0 0 1-.5-.5V11h-.5a.5.5 0 0 1-.468-.325"/></svg>`;
function renderShipLibrary() {
  const el = $("shipLibrary"); if (!el) return;
  const ships = loadShips(); const active = activeShip();
  $("shipCount").textContent = ships.length ? `(${ships.length})` : "";
  $("clearAllShips").hidden = !ships.length;
  if (!ships.length) { el.innerHTML = `<li class="ship-empty tiny">No stored ships yet.</li>`; return; }
  el.innerHTML = ships.map((s, i) => {
    const d = parseLoadout(s.loadout) || {};
    const type = shipTypeName(d.Ship);
    const sub = [type, s.range ? `${fmt(s.range, 1)} LY` : ""].filter(Boolean).join(" · ");
    const tip = i === active ? "Active ship: click to deselect" : "Use this ship";
    return `<li class="ship-row ${i === active ? "active" : ""}">`
      + `<button type="button" class="ship-pick" data-i="${i}" title="${tip}" aria-pressed="${i === active}">`
      + `<span class="ship-row__name">${escapeHtml(shipDisplayName(s))}</span><span class="ship-row__sub">${escapeHtml(sub)}</span></button>`
      + `<button type="button" class="ship-ren" data-i="${i}" title="Rename this ship" aria-label="Rename ${escapeHtml(s.name)}">${pencilIconSvg}</button>`
      + `<button type="button" class="ship-del" data-i="${i}" title="Remove this ship" aria-label="Remove ${escapeHtml(s.name)}">&times;</button>`
      + `</li>`;
  }).join("");
}
// Inline rename: the row's name becomes a field. Enter or leaving the field
// saves, Escape cancels; an empty name goes back to the automatic label.
function renameShip(i) {
  const ships = loadShips();
  const pick = $("shipLibrary").querySelector(`.ship-pick[data-i="${i}"]`);
  if (!ships[i] || !pick) return;
  const input = document.createElement("input");
  input.className = "ship-name-input";
  input.value = shipDisplayName(ships[i]);
  input.maxLength = 60;
  input.setAttribute("aria-label", "Ship name");
  pick.replaceWith(input);
  input.focus(); input.select();
  let done = false;
  const finish = (save) => {
    if (done) return;
    done = true;
    if (save) {
      const all = loadShips(), s = all[i];
      const name = input.value.trim();
      if (s && name !== shipDisplayName(s)) {
        s.name = name || s.auto || shipLabel(s.loadout);
        s.renamed = !!name && name !== (s.auto || shipLabel(s.loadout));
        saveShips(all);
      }
    }
    renderShips();
  };
  input.addEventListener("keydown", (e) => {
    if (e.key === "Enter") { e.preventDefault(); finish(true); }
    else if (e.key === "Escape") { e.preventDefault(); finish(false); }
  });
  input.addEventListener("blur", () => finish(true));
}
// Remove every stored ship and return to fuel-agnostic plotting. Confirms first
// since it wipes the whole library and can't be undone.
function clearAllShips() {
  const n = loadShips().length;
  if (!n) return;
  if (!confirm(`Remove all ${n} stored ship${n > 1 ? "s" : ""}? This cannot be undone.`)) return;
  saveShips([]); clearShip();
}

// Cargo tonnage (dynamic, not in the loadout): adds mass, shortens range.
const CARGO_LS = "edgis_route_cargo";
$("cargo").value = localStorage.getItem(CARGO_LS) || "0";
const cargoTons = () => Math.max(0, Number($("cargo").value) || 0);
$("cargo").addEventListener("change", () => {
  localStorage.setItem(CARGO_LS, String(cargoTons()));
  if (shipInfo) importShip();  // re-read the ship so the range reflects cargo
});

// Opt-in companion (secondary) neutrons within N Ls of arrival (0 = off).
const COMPANION_LS = "edgis_route_companion_ls";
$("companionLs").value = localStorage.getItem(COMPANION_LS) || "500";
const companionMaxLs = () =>
  Math.min(2000, Math.max(0, Number($("companionLs").value) || 0));
$("companionLs").addEventListener("change", () =>
  localStorage.setItem(COMPANION_LS, String(companionMaxLs())));

// In-system refuel distance to a companion scoopable at a neutron (fuel layer;
// 0 = always divert). Counterpart to the boost companion above.
const SCOOP_LS = "edgis_route_scoop_ls";
$("scoopLs").value = localStorage.getItem(SCOOP_LS) || "500";
const scoopMaxLs = () =>
  Math.min(2000, Math.max(0, Number($("scoopLs").value) || 0));
$("scoopLs").addEventListener("change", () =>
  localStorage.setItem(SCOOP_LS, String(scoopMaxLs())));

// Opt-in FSD synthesis injection, used "when required" to cross gaps a normal
// jump can't reach: 1 = off, 1.25/1.5/2 = basic/standard/premium.
const INJECT_MULT = "edgis_route_inject";
const injectSelect = () => document.getElementById("injectSelect");
const injectMult = () => {
  const el = injectSelect();
  const v = el ? Number(el.dataset.value) || 1 : 1;
  return v >= 1 && v <= 2 ? v : 1;
};
// Reflect value ``v`` in the custom icon dropdown: the trigger button's icon +
// label, the aria-selected option, and the stored data-value. Falls back to Off.
// Used on init, deep-link, option clicks and keyboard. (A native <select> can't
// show per-option icons, so this is a small listbox over the synthesis-grade SVGs.)
const setInjectMult = (v) => {
  const el = injectSelect();
  if (!el) return;
  const opts = [...el.querySelectorAll(".iselect-opt")];
  const opt = opts.find((o) => o.dataset.value === String(v)) || opts.find((o) => o.dataset.value === "1");
  if (!opt) return;
  el.dataset.value = opt.dataset.value;
  const btn = el.querySelector(".iselect-btn");
  btn.querySelector(".iselect-ico").src = opt.querySelector("img").src;
  btn.querySelector(".iselect-txt").innerHTML = opt.querySelector(".iselect-lbl").innerHTML;
  opts.forEach((o) => o.setAttribute("aria-selected", o === opt ? "true" : "false"));
};
(function wireInjectDropdown() {
  const el = injectSelect();
  if (!el) return;
  const btn = el.querySelector(".iselect-btn");
  const list = el.querySelector(".iselect-list");
  const setOpen = (o) => { list.hidden = !o; btn.setAttribute("aria-expanded", String(o)); };
  const pick = (val) => { setInjectMult(val); localStorage.setItem(INJECT_MULT, String(injectMult())); };
  btn.addEventListener("click", (e) => { e.preventDefault(); setOpen(list.hidden); });
  list.addEventListener("click", (e) => {
    const opt = e.target.closest(".iselect-opt");
    if (!opt) return;
    pick(opt.dataset.value); setOpen(false); btn.focus();
  });
  document.addEventListener("click", (e) => { if (!el.contains(e.target)) setOpen(false); });
  el.addEventListener("keydown", (e) => {
    if (e.key === "Escape") { setOpen(false); return; }
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault();
      const opts = [...el.querySelectorAll(".iselect-opt")];
      let i = opts.findIndex((o) => o.dataset.value === el.dataset.value);
      i = (i + (e.key === "ArrowDown" ? 1 : -1) + opts.length) % opts.length;
      pick(opts[i].dataset.value); setOpen(true);
    }
  });
})();
setInjectMult(localStorage.getItem(INJECT_MULT) || "1");

// Friendly ship label from a SLEF loadout, shown on the Ship & fuel summary so
// it's visible even when collapsed. Prefers the commander's ship name. The SLEF
// `Ship` field is the FDev internal symbol (e.g. "explorer_nx"); this maps it to
// the display name. Source: EDHM-UI Ship_List.json (ed_short -> name), Mk-numbers
// canonicalised to Roman. New ships need adding here as FDev ships them; the
// canonical upstream to sync from is EDCD FDevIDs ship.csv.
const SHIP_TYPES = {
  adder: "Adder", anaconda: "Anaconda", anacondamkii: "Anaconda Mk II",
  asp: "Asp Explorer", asp_scout: "Asp Scout", belugaliner: "Beluga Liner",
  cobramkiii: "Cobra Mk III", cobramkiv: "Cobra Mk IV", cobramkv: "Cobra Mk V",
  combat_multicrew_srv_01: "SRV Scorpion", corsair: "Corsair", cutter: "Imperial Cutter",
  diamondback: "Diamondback Scout", diamondbackxl: "Diamondback Explorer", dolphin: "Dolphin",
  eagle: "Eagle Mk II", empire_courier: "Imperial Courier", empire_eagle: "Imperial Eagle",
  empire_trader: "Imperial Clipper", explorer_nx: "Caspian Explorer", federation_corvette: "Federal Corvette",
  federation_dropship: "Federal Dropship", federation_dropship_mkii: "Federal Assault Ship", federation_gunship: "Federal Gunship",
  ferdelance: "Fer-de-lance", hauler: "Hauler", independant_trader: "Keelback",
  krait_light: "Krait Phantom", krait_mkii: "Krait Mk II", lakonminer: "Type 11 Prospector",
  mamba: "Mamba", mandalay: "Mandalay", mediumtransport01: "Lynx Highliner",
  mev_rhino: "SRV Rhino", orca: "Orca", panthermkii: "Panther Clipper Mk II",
  python: "Python", python_nx: "Python Mk II", sidewinder: "Sidewinder",
  smallcombat01_nx: "Kestrel Mk II", testbuggy: "SRV Scarab", type6: "Type 6 Transporter",
  type7: "Type 7 Transporter", type8: "Type 8 Transporter", type9: "Type 9 Heavy",
  type9_military: "Type 10 Defender", typex: "Alliance Chieftain", typex_2: "Alliance Crusader",
  typex_3: "Alliance Challenger", viper: "Viper Mk III", viper_mkiv: "Viper Mk IV",
  vulture: "Vulture",
};
// Neutron supercharge multiplier for a loadout: 6x only on the Caspian Explorer
// (explorer_nx) fitted with the Mk II overcharge-booster SCO drive; 4x for every
// other ship/FSD. Matched loosely (mirrors fsd.detect_supercharge server-side):
// EDSY names the drive ..._overchargebooster_mkii but other exports may not
// carry that suffix, and the Mk II is the game's only size-8 FSD, so on a
// Caspian a size-8 drive IS the 6x drive. A smaller ordinary drive stays 4x.
function detectSupercharge(loadout) {
  try {
    let d = JSON.parse(loadout);
    if (Array.isArray(d)) d = d[0];
    d = (d && d.data) || d;
    const ship = String(d.Ship || "").toLowerCase();
    const fsd = (d.Modules || []).find(m => String(m.Slot || "").toLowerCase() === "frameshiftdrive");
    const item = String((fsd && fsd.Item) || "").toLowerCase();
    const mkii = item.includes("overchargebooster") || item.includes("mkii")
              || item.includes("size8");
    return (ship === "explorer_nx" && mkii) ? "6" : "4";
  } catch (e) { return "4"; }
}
function shipLabel(loadout) {
  try {
    let d = JSON.parse(loadout);
    if (Array.isArray(d)) d = d[0];
    d = (d && d.data) || d;
    const name = String(d.ShipName || "").trim();
    const type = SHIP_TYPES[String(d.Ship || "").toLowerCase()]
              || String(d.Ship || "").replace(/_/g, " ").replace(/\b\w/g, c => c.toUpperCase());
    if (name && type) return `${name} (${type})`;
    return name || type || "ship";
  } catch (e) { return "ship"; }
}
function parseLoadout(text) {
  try {
    let d = typeof text === "string" ? JSON.parse(text) : text;
    if (Array.isArray(d)) d = d[0];
    return (d && d.data) || d || null;
  } catch (e) { return null; }
}
// Normalize a loadout to SLEF text for spansh's ship_build: spansh only accepts
// a coriolis $schema build or a SLEF-wrapped {header, data} object; a bare
// journal Loadout object fails its parse ("Could not parse ship config").
function toSlef(loadout) {
  try {
    const o = JSON.parse(loadout);
    if (o && !Array.isArray(o) && !o.header && !o.$schema && Array.isArray(o.Modules))
      return JSON.stringify([{ header: { appName: "EDGIS" }, data: o }]);
  } catch (e) { /* unparseable: pass through, spansh shows its own error */ }
  return loadout;
}
function shipTypeName(symbol) {
  const k = String(symbol || "").toLowerCase();
  return SHIP_TYPES[k] || k.replace(/_/g, " ").replace(/\b\w/g, c => c.toUpperCase());
}
// FSD line for the card: "5A", "5A SCO", "8A SCO Mk II", from the module symbol
// (int_hyperdrive[_overcharge|_overchargebooster_mkii]_sizeN_classM; class 5 = A).
function fsdLabel(item) {
  const it = String(item || "").toLowerCase();
  const m = /size(\d)_class(\d)/.exec(it);
  if (!m) return "";
  const grade = `${m[1]}${"EDCBA"[Number(m[2]) - 1] || "?"}`;
  if (it.includes("mkii")) return `${grade} SCO Mk II`;
  return it.includes("overcharge") ? `${grade} SCO` : grade;
}
const FSD_BLUEPRINTS = { fsd_longrange: "Increased Range", fsd_fastboot: "Faster Boot Sequence", fsd_shielded: "Shielded" };
function fsdEngineering(mod) {
  const e = mod && mod.Engineering;
  if (!e) return "";
  const bp = FSD_BLUEPRINTS[String(e.BlueprintName || "").toLowerCase()]
    || String(e.BlueprintName || "").replace(/^FSD_/i, "").replace(/([a-z])([A-Z])/g, "$1 $2");
  const fx = e.ExperimentalEffect_Localised
    || String(e.ExperimentalEffect || "").replace(/^special_fsd_/i, "").replace(/_/g, " ");
  return [bp && `${bp}${e.Level ? ` G${e.Level}` : ""}`, fx].filter(Boolean).join(" · ");
}

// Left: what matters for jumping, for the active ship -- or "No ship selected".
function renderShipCard() {
  const el = $("shipCard"); if (!el) return;
  const s = loadShips()[activeShip()];
  if (!s) {
    el.innerHTML = `<div class="ship-card__name">No ship selected</div>`
      + `<p class="tiny">Without a ship, routes use the jump range above and <b>ignore fuel</b> `
      + `(no scooping or in-flight range growth). <b>Log in</b> to import your in-game ship, `
      + `or paste a <b>SLEF</b> (EDSY export) below.</p>`;
    return;
  }
  const d = parseLoadout(s.loadout) || {};
  const ident = d.ShipIdent ? ` <span class="ship-card__ident">${escapeHtml(d.ShipIdent)}</span>` : "";
  const head = `<div class="ship-card__head"><div class="ship-card__name">${escapeHtml(shipDisplayName(s))}</div>`
    + `<div class="ship-card__type">${escapeHtml(shipTypeName(d.Ship))}${ident}</div></div>`;
  if (!shipInfo) {
    const why = shipError ? `<span class="bad">${escapeHtml(shipError)}</span>` : "Reading loadout…";
    el.innerHTML = head + `<p class="tiny">${why}</p>`;
    return;
  }
  const fsd = (d.Modules || []).find(m => String(m.Slot || "").toLowerCase() === "frameshiftdrive");
  const eng = fsdEngineering(fsd);
  const sc = detectSupercharge(s.loadout);
  const fuel = d.FuelCapacity || {};
  const upTo = shipInfo.max_range_light > shipInfo.jump_range + 0.1
    ? `<br><span class="tiny">up to ${fmt(shipInfo.max_range_light, 1)} LY as fuel burns</span>` : "";
  // Grouped by what belongs together: RANGE (jump + trip), DRIVE (FSD + guardian
  // booster), FUEL (tank + scoop), then mass.
  const rows = [
    ["Jump range", `<b>${fmt(shipInfo.jump_range, 2)} LY</b> <span class="tiny">full tank</span>${upTo}`],
    shipInfo.tank_range ? ["Trip range",
      `${fmt(shipInfo.tank_range, 0)} LY <span class="tiny">on a full tank, no refuel</span>`] : null,
    ["FSD", `${escapeHtml(fsdLabel(fsd && fsd.Item) || "?")} · ${sc}x supercharge`
      + (eng ? `<br><span class="tiny">${escapeHtml(eng)}</span>` : "")],
    shipInfo.range_boost ? ["Guardian booster", `+${fmt(shipInfo.range_boost, 2)} LY`] : null,
    ["Fuel", `${fmt(fuel.Main || shipInfo.tank_size, 1)} t`
      + (fuel.Reserve ? ` <span class="tiny">+ ${fmt(fuel.Reserve, 2)} t reserve</span>` : "")
      + ` · ≈ ${fmt(shipInfo.tank_jumps)} jumps per tank`],
    ["Fuel scoop", shipInfo.has_scoop ? "fitted" : `<span class="bad">none: you can't refuel en route</span>`],
    ["Mass", `${fmt(d.UnladenMass, 1)} t unladen`
      + (d.CargoCapacity ? ` · cargo ${fmt(cargoTons())} / ${fmt(d.CargoCapacity)} t` : "")],
  ].filter(Boolean);
  el.innerHTML = head
    + `<dl class="ship-specs">${rows.map(([k, v]) => `<dt>${k}</dt><dd>${v}</dd>`).join("")}</dl>`
    + `<button type="button" class="linkbtn" id="deselectShip">Clear ship</button>`;
}
// The Ship & options section is collapsed by default, so its summary is the
// only always-visible signal: say which ship plots, or that none does.
function setShipSummary() {
  const el = $("shipSummary");
  const s = loadShips()[activeShip()];
  if (s && shipInfo) {
    el.innerHTML = `Ship &amp; options <span class="good">✓</span> · `
      + `${escapeHtml(shipDisplayName(s))} · ${fmt(shipInfo.jump_range, 2)} LY`;
  } else if (s) {
    el.innerHTML = `Ship &amp; options · ${escapeHtml(shipDisplayName(s))} `
      + `<span class="tiny">(${shipError ? "not usable" : "reading…"})</span>`;
  } else {
    el.innerHTML = `Ship &amp; options · <span class="tiny">no ship</span>`;
  }
}
// Display name: the type has its own line now, so drop the " (Type)" suffix of
// automatic labels (kept in storage: re-imports match on it).
function shipDisplayName(s) {
  const type = shipTypeName((parseLoadout(s.loadout) || {}).Ship);
  const suffix = ` (${type})`;
  return type && s.name.endsWith(suffix) && s.name !== suffix ? s.name.slice(0, -suffix.length) : s.name;
}
function renderShips() {
  renderShipLibrary(); renderShipCard(); setShipSummary(); renderRecoList();
  // With a ship, its loadout sets the supercharge (shown on the card) and
  // anti-stranding enforcement applies; without one, the supercharge is picked
  // by hand and there is no fuel model to enforce.
  const hasShip = activeShip() >= 0;
  $("superchargeField").hidden = hasShip;
  // The route geometry plots at this range, so with a usable ship it is the
  // ship's full-tank range: read-only (still readable), changed through Cargo.
  // Cargo can't exceed the hold (also bounds the wheel stepping below).
  const hold = hasShip ? Number((parseLoadout(activeLoadout()) || {}).CargoCapacity) : 0;
  $("cargo").max = hold > 0 ? String(hold) : "";
  const shipRange = hasShip && !shipError;
  $("range").readOnly = shipRange;
  $("rangeNote").hidden = !shipRange;
  if (shipRange) {
    // Show the cargo folded into this range, so "set by your ship" explains why the
    // range is what it is (cargo adds mass -> shorter range).
    const c = cargoTons();
    $("rangeNote").textContent = c > 0 ? `set by your ship (${c} t cargo)` : "set by your ship";
  }
  $("range").classList.toggle("has-note", shipRange);
  $("range").title = shipRange
    ? "Your ship's full-tank range (cargo included). Change Cargo to adjust it."
    : "";
  refreshNoShipPrompt();
}

// The yellow "you need a ship" prompt. Reused on landing AND on a plot attempt with
// no ship, so the copy stays in one place.
function noShipWarningHtml() {
  return `<div class="msg warn">Plotting needs a ship. <b>Log in</b> to import your in-game ship, or paste a <b>SLEF</b> (EDSY export) in “Ship &amp; options” above.<div class="demo-row" style="margin-top:8px">Just testing? <button type="button" class="linkbtn" id="demoShip">Try a demo ship</button></div></div>`;
}
// Show the prompt as soon as the panel opens with no ship (a first-time visitor used to
// only discover the requirement by clicking Plot, or via the easy-to-miss Ship & options
// copy). Clear it the moment a ship appears. Never clobbers a plotted result: only writes
// when the output is empty or already showing this prompt.
function refreshNoShipPrompt() {
  const out = $("out"); if (!out) return;
  if (activeShip() >= 0) {
    if (out.dataset.noship === "1") { out.innerHTML = ""; delete out.dataset.noship; }
  } else if (out.dataset.noship === "1" || !out.textContent.trim()) {
    out.innerHTML = noShipWarningHtml(); out.dataset.noship = "1";
  }
}

// /route/ship for a loadout: { info } or { error } (never throws).
async function fetchShipSummary(loadout) {
  try {
    const res = await fetch("/route/ship", {
      method: "POST", credentials: "include",
      headers: { ...headers(), "Content-Type": "application/json" },
      body: JSON.stringify({ loadout, cargo: cargoTons() }),
    });
    if (res.ok) return { info: await res.json() };
    // detail can be a string (our 422), a dict (the early-access 403), or a
    // list (request validation) -- never render an object raw.
    const d = (await res.json().catch(() => ({}))).detail;
    if (res.status === 403) {
      return { error: `${(d && d.message) || "This feature is in early access."} Add an access key above, or sign in as a patron.` };
    }
    return { error: (typeof d === "string" ? d : (d && d.message)) || `Could not read that loadout (HTTP ${res.status}).` };
  } catch (e) {
    return { error: e.message || String(e) };
  }
}
// Make a read ship the plotting ship: range, supercharge (6x only on the
// Caspian's Mk II SCO drive, so swapping ships never keeps a stale 6x).
function applyShipInfo(loadout, info) {
  shipInfo = info; shipError = "";
  $("range").value = info.jump_range;
  localStorage.setItem(RANGE_LS, String(info.jump_range));
  const sc = detectSupercharge(loadout);
  $("ship").value = sc;
  localStorage.setItem(SHIP_LS, sc);
}

// The read in flight (or last finished): plot() waits for it, so a plot right
// after page load (shared link, quick click) uses the stored ship instead of
// silently plotting ship-less while /route/ship is still answering.
let shipImport = Promise.resolve();
function importShip() {
  shipImport = loadActiveShip();
  return shipImport;
}
// (Re)read the active ship: on load, on switching ships, when cargo changes.
async function loadActiveShip() {
  const i = activeShip();
  const loadout = activeLoadout();
  shipInfo = null; shipError = "";
  renderShips();
  if (!loadout) { updateCompareButton(); return; }
  const r = await fetchShipSummary(loadout);
  if (activeShip() !== i) return;  // switched again meanwhile
  if (r.info) {
    applyShipInfo(loadout, r.info);
    const ships = loadShips();
    if (ships[i]) { ships[i].range = r.info.jump_range; saveShips(ships); }
  } else {
    shipError = r.error;
    // Open the section so the reason is visible, not hidden when collapsed.
    const dt = $("shipCard").closest("details"); if (dt) dt.open = true;
  }
  renderShips(); updateCompareButton();
}
// Add a new loadout (paste or game import): stored only once it reads.
async function addShip(loadout) {
  const r = await fetchShipSummary(loadout);
  if (!r.info) return r.error;
  rememberShip(loadout, r.info.jump_range);
  applyShipInfo(loadout, r.info);
  renderShips(); updateCompareButton();
  return "";
}
// #170: load a proven demo ship (first PTN build) so a user with no SLEF/login can test.
async function loadDemoShip(btn) {
  if (btn) btn.disabled = true;
  $("out").innerHTML = `<div class="msg">Loading a demo ship…</div>`;
  try {
    const r = await fetch("/static/assets/ptn_builds.json");
    const b = ((await r.json()).builds || [])[0];
    if (!b || !b.slef) throw new Error("no demo build");
    const err = await addShip(JSON.stringify(b.slef));
    if (err) { $("out").innerHTML = `<div class="msg warn">Couldn't load the demo ship: ${escapeHtml(err)}</div>`; return; }
    plot();  // addShip made it the active ship, so this plots fuel-aware
  } catch (e) {
    $("out").innerHTML = `<div class="msg warn">Couldn't load the demo ship. Paste a SLEF or log in instead.</div>`;
  }
}
function switchShip(i) {
  setActiveShip(i);
  return importShip();
}

// Deselect the active ship: fuel-agnostic plotting, ships stay in the list.
// Also used by clearAllShips (after the list has been emptied).
function clearShip() {
  shipInfo = null; shipError = "";
  setActiveShip(-1);
  // The ship set the supercharge (6x for a Caspian Mk II): don't keep it ship-less.
  $("ship").value = "4";
  localStorage.setItem(SHIP_LS, "4");
  $("shipInfo").textContent = "";
  renderShips();
  updateCompareButton();  // route may still be plotted -> fall back to neutron compare
}

// Paste box: shown only when adding a loadout by hand.
function setPasteOpen(open) {
  $("pastePanel").hidden = !open;
  $("pasteShip").setAttribute("aria-expanded", String(open));
  if (open) { $("shipInfo").textContent = ""; $("loadout").focus(); }
  else { $("loadout").value = ""; }
}
async function addPastedShip() {
  const text = ($("loadout").value || "").trim();
  if (!text) { $("shipInfo").innerHTML = `<span class="bad">Paste a loadout first.</span>`; return; }
  $("importShip").disabled = true;
  $("shipInfo").innerHTML = `<span class="tiny">Reading loadout…</span>`;
  try {
    const err = await addShip(text);
    if (err) { $("shipInfo").innerHTML = `<span class="bad">${escapeHtml(err)}</span>`; return; }
    $("shipInfo").textContent = "";
    setPasteOpen(false);
  } finally {
    $("importShip").disabled = false;
  }
}

// Migrate the legacy single stored loadout (pre ship-library) into the list.
(function migrateLegacyLoadout() {
  const legacy = (localStorage.getItem(SLEF_LS) || "").trim();
  if (!legacy) return;
  const ships = loadShips();
  const i = ships.findIndex(s => s.loadout === legacy);
  if (i < 0) {
    const label = shipLabel(legacy);
    ships.push({ name: label, auto: label, loadout: legacy });
    saveShips(ships);
    if (activeShip() < 0) setActiveShip(ships.length - 1);
  } else if (activeShip() < 0) {
    setActiveShip(i);
  }
  localStorage.removeItem(SLEF_LS);
})();
renderShips();

// Bootstrap "bi-copy" icon + clipboard helper (matches the main EDGIS app).
const copyIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="15" height="15" fill="currentColor" viewBox="0 0 16 16"><path fill-rule="evenodd" d="M4 2a2 2 0 0 1 2-2h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2zm2-1a1 1 0 0 0-1 1v8a1 1 0 0 0 1 1h8a1 1 0 0 0 1-1V2a1 1 0 0 0-1-1zM2 5a1 1 0 0 0-1 1v8a1 1 0 0 0 1 1h8a1 1 0 0 0 1-1v-1h1v1a2 2 0 0 1-2 2H2a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2h1v1z"/></svg>`;
// Bootstrap "download" icon.
const downloadIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="15" height="15" fill="currentColor" viewBox="0 0 16 16"><path d="M.5 9.9a.5.5 0 0 1 .5.5v2.5a1 1 0 0 0 1 1h12a1 1 0 0 0 1-1v-2.5a.5.5 0 0 1 1 0v2.5a2 2 0 0 1-2 2H2a2 2 0 0 1-2-2v-2.5a.5.5 0 0 1 .5-.5"/><path d="M7.646 11.854a.5.5 0 0 0 .708 0l3-3a.5.5 0 0 0-.708-.708L8.5 10.293V1.5a.5.5 0 0 0-1 0v8.793L5.354 8.146a.5.5 0 1 0-.708.708z"/></svg>`;
// Bootstrap "link-45deg" -- share: copies a deep link that reproduces the route.
const shareIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="15" height="15" fill="currentColor" viewBox="0 0 16 16"><path d="M4.715 6.542 3.343 7.914a3 3 0 1 0 4.243 4.243l1.828-1.829A3 3 0 0 0 8.586 5.5L8 6.086a1 1 0 0 0-.154.199 2 2 0 0 1 .861 3.337L6.88 11.45a2 2 0 1 1-2.83-2.83l.793-.792a4 4 0 0 1-.128-1.287z"/><path d="M6.586 4.672A3 3 0 0 0 7.414 9.5l.775-.776a2 2 0 0 1-.896-3.346L9.12 3.55a2 2 0 1 1 2.83 2.83l-.793.792c.112.42.155.855.128 1.287l1.372-1.372a3 3 0 1 0-4.243-4.243z"/></svg>`;
// Bootstrap "exclamation-triangle-fill" -- marks a leg that puts the CMDR at
// fuel risk (strand / over-range) directly in the results table.
const warnIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="14" height="14" fill="currentColor" viewBox="0 0 16 16"><path d="M8.982 1.566a1.13 1.13 0 0 0-1.96 0L.165 13.233c-.457.778.091 1.767.98 1.767h13.713c.889 0 1.438-.99.98-1.767zM8 5c.535 0 .954.462.9.995l-.35 3.507a.552.552 0 0 1-1.1 0L7.1 5.995A.905.905 0 0 1 8 5m.002 6a1 1 0 1 1 0 2 1 1 0 0 1 0-2"/></svg>`;
// GitHub mark -- report an issue with the plotted itinerary (it opens a GitHub
// issue, and the octocat reads universally where a "flag" does not).
const reportIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="14" height="14" fill="currentColor" viewBox="0 0 16 16"><path d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27s1.36.09 2 .27c1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.01 8.01 0 0 0 16 8c0-4.42-3.58-8-8-8"/></svg>`;
const syncIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="14" height="14" fill="currentColor" viewBox="0 0 16 16"><path fill-rule="evenodd" d="M8 3a5 5 0 1 0 4.546 2.914.5.5 0 0 1 .908-.417A6 6 0 1 1 8 2z"/><path d="M8 4.466V.534a.25.25 0 0 1 .41-.192l2.36 1.966c.12.1.12.284 0 .384L8.41 4.658A.25.25 0 0 1 8 4.466"/></svg>`;
function copyText(text, btn) {
  navigator.clipboard.writeText(text).then(() => {
    const prev = btn.innerHTML; btn.innerHTML = '<span class="good" style="font-size:11px">Copied</span>';
    setTimeout(() => { btn.innerHTML = prev; }, 1200);
  }).catch(() => {});
}
// Bootstrap "fuel-pump" icon (https://icons.getbootstrap.com/icons/fuel-pump/).
const FUEL = `<svg class="fuel" width="12" height="12" viewBox="0 0 16 16" fill="currentColor"><title>Fuel-scoopable (KGBFOAM)</title><path d="M3 2.5a.5.5 0 0 1 .5-.5h5a.5.5 0 0 1 .5.5v5a.5.5 0 0 1-.5.5h-5a.5.5 0 0 1-.5-.5z"/><path d="M1 2a2 2 0 0 1 2-2h6a2 2 0 0 1 2 2v8a2 2 0 0 1 2 2v.5a.5.5 0 0 0 1 0V8h-.5a.5.5 0 0 1-.5-.5V4.375a.5.5 0 0 1 .5-.5h1.495c-.011-.476-.053-.894-.201-1.222a.97.97 0 0 0-.394-.458c-.184-.11-.464-.195-.9-.195a.5.5 0 0 1 0-1q.846-.002 1.412.336c.383.228.634.551.794.907.295.655.294 1.465.294 2.081v3.175a.5.5 0 0 1-.5.501H15v4.5a1.5 1.5 0 0 1-3 0V12a1 1 0 0 0-1-1v4h.5a.5.5 0 0 1 0 1H.5a.5.5 0 0 1 0-1H1zm9 0a1 1 0 0 0-1-1H3a1 1 0 0 0-1 1v13h8z"/></svg>`;

// Little vertical fuel tank for the per-leg fuel column: liquid fills from the bottom
// to the tank level and shades green -> amber -> red as fuel runs down (a quick
// at-a-glance read next to the tonnage). `max` is the tank capacity; level clamps 0..1.
function fuelTank(v, max) {
  const lvl = max > 0 ? Math.max(0, Math.min(1, v / max)) : 0;
  const col = lvl > 0.5 ? "var(--ok)" : lvl > 0.2 ? "var(--warn)" : "var(--err)";
  // Cylinder: elliptical top rim + curved bottom, straight sides (a tank, not a battery).
  const cx = 6, rx = 3.7, ry = 1.4, topY = 2.2, botY = 13.8, Lx = cx - rx, Rx = cx + rx;
  const fy = (botY - lvl * (botY - topY)).toFixed(2);       // liquid surface height
  const body = `M${Lx},${topY} V${botY} A${rx},${ry} 0 0 0 ${Rx},${botY} V${topY}`;
  const liquid = lvl > 0.003                                 // surface meniscus down to the base
    ? `<path d="M${Lx},${fy} V${botY} A${rx},${ry} 0 0 0 ${Rx},${botY} V${fy} A${rx},${ry} 0 0 1 ${Lx},${fy} Z" fill="${col}"/>`
    : "";
  return `<svg class="fueltank" width="12" height="16" viewBox="0 0 12 16" aria-hidden="true">`
    + `<title>Tank ~${Math.round(lvl * 100)}%</title>`
    + `<path d="${body}Z" fill="currentColor" fill-opacity="0.07"/>`
    + liquid
    + `<path d="${body}" fill="none" stroke="currentColor" stroke-opacity="0.45" stroke-linejoin="round"/>`
    + `<ellipse cx="${cx}" cy="${topY}" rx="${rx}" ry="${ry}" fill="currentColor" fill-opacity="0.1" stroke="currentColor" stroke-opacity="0.45"/></svg>`;
}

// FSD synthesis injection grade icons: an upward delta with a dot inside and
// 1/2/3 horizontal lines below = basic/standard/premium (the in-game synthesis
// motif). currentColor so CSS tints them.
const _injSvg = (nLines) => {
  const ys = { 1: [12.2], 2: [11.4, 13.4], 3: [10.6, 12.4, 14.2] }[nLines];
  const lines = ys.map(y => `<path d="M4.5 ${y}h7" stroke-linecap="round"/>`).join("");
  return `<svg class="inject" width="13" height="13" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linejoin="round"><path d="M8 1.6 13.8 9H2.2Z"/><circle cx="8" cy="6.2" r="1" fill="currentColor" stroke="none"/>${lines}</svg>`;
};
const INJECT_ICONS = { "1.25": _injSvg(1), "1.5": _injSvg(2), "2": _injSvg(3) };
const INJECT_NAMES = { "1.25": "Basic", "1.5": "Standard", "2": "Premium" };
// FSD Injection synthesis recipes (materials per craft; each craft = one jump).
// Confirmed against the ED synthesis tables (Inara / Fandom wiki). All current
// quantities are 1 each.
const INJECT_RECIPES = {
  "1.25": { Carbon: 1, Vanadium: 1, Germanium: 1 },
  "1.5": { Carbon: 1, Vanadium: 1, Germanium: 1, Cadmium: 1, Niobium: 1 },
  "2": { Carbon: 1, Germanium: 1, Arsenic: 1, Niobium: 1, Yttrium: 1, Polonium: 1 },
};
// A leg's grade is a float; snap to the nearest known key.
function injectKey(g) { return g >= 2 ? "2" : g >= 1.5 ? "1.5" : "1.25"; }
function injectBadge(g) {
  if (!g) return "";
  const k = injectKey(g);
  return ` <span class="inject-badge" title="FSD synthesis: ${INJECT_NAMES[k]} injection (+${Math.round((Number(k) - 1) * 100)}% range) needed for this jump">${INJECT_ICONS[k]}</span>`;
}
// "Synthesis: N injections needed: [icon] 2x Basic ..." built from the legs, so
// the commander knows what to synthesise and how much before the route.
function injectSummary(r) {
  const counts = {};
  for (const j of r.jumps || []) {
    if (j.inject_grade) { const k = injectKey(j.inject_grade); counts[k] = (counts[k] || 0) + 1; }
  }
  const parts = ["1.25", "1.5", "2"].filter(k => counts[k])
    .map(k => `${INJECT_ICONS[k]} <b>${counts[k]}x</b> ${INJECT_NAMES[k]}`);
  if (!parts.length) return "";
  const n = Object.values(counts).reduce((a, b) => a + b, 0);
  // Total raw materials consumed = sum of each grade's recipe x its count.
  const mats = {};
  for (const k of Object.keys(counts)) {
    for (const [m, q] of Object.entries(INJECT_RECIPES[k])) mats[m] = (mats[m] || 0) + q * counts[k];
  }
  const matParts = Object.entries(mats)
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
    .map(([m, q]) => `<b>${q}x</b> ${m}`);
  return `<div class="injectbar" title="Synthesise these FSD injections before the route; each is used on one jump where a normal jump cannot reach. The least sufficient grade is chosen per gap.">`
    + `<div><b>Synthesis:</b> ${n} FSD injection${n > 1 ? "s" : ""} needed: ${parts.join(" · ")}</div>`
    + `<div class="injectmats" title="Total materials consumed across the whole route (each injection is one craft / one jump).">Materials: ${matParts.join(", ")}</div>`
    + `</div>`;
}
function escapeHtml(s) { return String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
function fmt(n, d = 0) { return Number(n).toLocaleString(undefined, { maximumFractionDigits: d }); }
// Friendly star-type display. The route legs carry whatever is in
// systems_big.mainstar: raw FDev codes ("A_BlueWhiteSuperGiant"), spansh-style
// friendly names ("A (Blue-White super giant) Star"), or bare classes ("K").
// index.html exposes the galaxy/sysmap resolvers; fall back to a split if the
// panel is ever loaded standalone.
function starShort(s) {
  const fn = typeof window !== "undefined" && window.edgisStarShort;
  if (fn) { const v = fn(s); if (v && v !== "-") return v; }
  return String(s || "").split(/[\s(]/)[0] || "";
}
function starName(s) {
  // Drop the redundant trailing " Star" (e.g. "A (Blue-White super giant) Star"
  // -> "A (Blue-White super giant)", "Neutron Star" -> "Neutron").
  const strip = (v) => v.replace(/\s+Star$/, "");
  const fn = typeof window !== "undefined" && window.edgisStarName;
  if (fn) { const v = fn(s); if (v && v !== "Unknown Star") return strip(v); }
  return strip(String(s || ""));
}
// Scoopable = the resolved short class is exactly one of KGBFOAM (super/giants
// map to their base letter, e.g. A_BlueWhiteSuperGiant -> "A" -> scoopable;
// Ae/Be, DQ, N, etc. are not).
function scoopable(s) { return /^[KGBFOAM]$/.test(starShort(s)); }
// Scoop-plan state of a leg: on a fuel-aware route a scoopable landing is
// either a PLANNED refuel (must_refuel: top up here) or a deliberate SKIP
// (refuelling would add mass and shorten the jumps -- issue #165's second
// half: the green pump must not invite a scoop the plan avoids). Without a
// ship (no fuel data) there is no plan, so markers stay neutral green.
function scoopPlan(j) {
  if (j.fuel_in_tank == null) return "";                  // ship-less: no plan
  return j.must_refuel ? "planned" : "skip";
}
function scoopTitle(base, plan, nextRefuel) {
  if (plan === "planned") return `${base} - REFUEL HERE (planned): top up to full`;
  if (plan === "skip") {
    return `${base} - do NOT scoop here: the plan carries enough fuel, and a `
      + `heavier tank jumps shorter`
      + (nextRefuel ? `. Next planned refuel: ${nextRefuel}` : "");
  }
  return base;
}
function inflightScoopMarker(ls, plan, nextRefuel) {
  const base = (ls != null)
    ? `In-system scoop: scoopable companion ~${fmt(ls, 0)} Ls (refuel without leaving the route)`
    : "In-system scoop (scoopable companion star)";
  // Green fuel-pump = scoop here; dimmed grey pump = scoopable but skip it.
  return `<span class="inflight-scoop${plan === "skip" ? " scoop-skip" : ""}" title="${escapeHtml(scoopTitle(base, plan, nextRefuel))}">${FUEL}</span>`;
}
function spectralCell(j) {
  if (!j.spectral) return "";
  // Layout: PRIMARY (the arrival/main star) on the left, COMPANION (the side-trip)
  // on the right. When the neutron is a companion (arrival_ls>0), the main star is
  // not the neutron -- it's `primary_spectral` (often the scoopable arrival star you
  // refuel at), so show its letter + pump on the left and the neutron on the right.
  const compNeutron = !!(j.neutron_star && j.arrival_ls > 0
    && j.primary_spectral && !/^(N|Neutron Star)$/i.test(j.primary_spectral));
  const primClass = compNeutron ? j.primary_spectral : j.spectral;
  const primIsNeutron = j.neutron_star && !compNeutron;   // the main star itself is the neutron
  const primScoopable = scoopable(primClass);
  const plan = scoopPlan(j);
  const primLetter = `<span class="spec${primIsNeutron ? " neutron" : ""}" title="${escapeHtml(starName(primClass))}">${escapeHtml(starShort(primClass))}</span>`;
  // Scoopable arrival star -> pump: green when the plan scoops here (or no
  // ship), dimmed when the plan says keep flying light.
  const primPump = primScoopable
    ? ` <span class="${plan === "skip" ? "scoop-skip" : "scoop-pump"}" title="${escapeHtml(scoopTitle("Scoopable arrival star", plan, j.next_refuel))}">${FUEL}</span>`
    : "";
  const arrLs = (ls) => ` <span class="arrls" title="Companion neutron ${escapeHtml(fmt(ls, 0))} Ls from arrival (supercruise to it, then supercharge)">@${escapeHtml(fmt(ls, 0))} Ls</span>`;
  const scoopLsTag = (ls) => ` <span class="arrls scoop-ls${plan === "skip" ? " skip" : ""}" title="${escapeHtml(scoopTitle(`In-system scoop: scoopable companion ${fmt(ls, 0)} Ls from arrival (refuel without leaving the route)`, plan, j.next_refuel))}">@${escapeHtml(fmt(ls, 0))} Ls</span>`;
  // Companion on the right.
  let comp = "";
  if (compNeutron) {                                      // the neutron is the companion
    comp = ` <span class="spec neutron" title="Companion neutron">N</span>${arrLs(j.arrival_ls)}`;
  } else if (j.neutron_star && j.arrival_ls > 0) {        // fallback (no primary_spectral): keep the note
    comp = arrLs(j.arrival_ls);
  }
  if (!primScoopable && j.inflight_scoop && j.scoop_ls != null) {  // a scoopable companion
    comp += ` ${inflightScoopMarker(j.scoop_ls, plan, j.next_refuel)}${j.scoop_ls > 0 ? scoopLsTag(j.scoop_ls) : ""}`;
  }
  return `<span class="starcell">${primLetter}${primPump}${comp}</span>`;
}
// next_refuel per leg: the system of the FIRST planned refuel strictly after
// each leg, for the "don't scoop here, wait for X" tooltips.
function nextRefuelNames(jumps) {
  const out = new Array(jumps.length);
  let carry = null;
  for (let i = jumps.length - 1; i >= 0; i--) {
    out[i] = carry;
    if (jumps[i] && jumps[i].must_refuel) carry = jumps[i].system;
  }
  return out;
}
function legLabel(j, last) {
  if (last) return "arrive";
  if (j.type === "boost") return j.neutron_star ? "neutron ★" : "supercharged";
  const base = j.neutron_star ? "board ★" : "bridge";
  // An FSD-injected jump reaches past a normal gap; flag it so the commander
  // knows this hop needs synthesis materials.
  return j.inject_grade ? `${base} + inject` : base;
}
function copyBtn(name) {
  return name ? `<button class="copy-btn" data-copy="${escapeHtml(name)}" title="Copy system name">${copyIconSvg}</button>` : "";
}
// The system name itself copies on click too (same as the button beside it).
function sysName(name) {
  const n = escapeHtml(name || "");
  return name ? `<span class="sysname" data-copy="${n}" title="Click to copy">${n}</span>` : n;
}

// Per-row action icons, identical to the neighbors search results on the index.
const systemMapIconSvg = `<svg width="15" height="15" version="1.1" viewBox="0 0 24.77 24.77" xmlns="http://www.w3.org/2000/svg"><path d="m18.976 12.385a6.5907 6.5907 0 0 1-6.5907 6.5907 6.5907 6.5907 0 0 1-6.5907-6.5907 6.5907 6.5907 0 0 1 6.5907-6.5907 6.5907 6.5907 0 0 1 6.5907 6.5907zm5.2941 0a11.885 11.885 0 0 1-11.885 11.885 11.885 11.885 0 0 1-11.885-11.885 11.885 11.885 0 0 1 11.885-11.885 11.885 11.885 0 0 1 11.885 11.885z" fill="none" stroke="currentColor" style="paint-order:stroke markers fill"></path><path d="m14.495 12.305a1.898 1.898 0 0 1-1.898 1.898 1.898 1.898 0 0 1-1.898-1.898 1.898 1.898 0 0 1 1.898-1.898 1.898 1.898 0 0 1 1.898 1.898zm-10.089 6.7178a1.898 1.898 0 0 1-1.898 1.898 1.898 1.898 0 0 1-1.898-1.898 1.898 1.898 0 0 1 1.898-1.898 1.898 1.898 0 0 1 1.898 1.898zm11.794-0.30414a1.898 1.898 0 0 1-1.898 1.898 1.898 1.898 0 0 1-1.898-1.898 1.898 1.898 0 0 1 1.898-1.898 1.898 1.898 0 0 1 1.898 1.898zm-0.25378-12.724a1.898 1.898 0 0 1-1.898 1.898 1.898 1.898 0 0 1-1.898-1.898 1.898 1.898 0 0 1 1.898-1.898 1.898 1.898 0 0 1 1.898 1.898zm7.9976-0.53351a1.898 1.898 0 0 1-1.898 1.898 1.898 1.898 0 0 1-1.898-1.898 1.898 1.898 0 0 1 1.898-1.898 1.898 1.898 0 0 1 1.898 1.898z" fill="currentColor" style="paint-order:stroke markers fill"></path></svg>`;
const galaxyMapIconSvg = `<svg width="15" height="15" version="1.1" viewBox="0 0 6.6237 6.6237" xmlns="http://www.w3.org/2000/svg"><defs><clipPath id="clipPathGalaxyIcon"><path class="powerclip" d="m21.17 19.375h33.981v32.301h-33.981zm20.445 16.684a2.8145 2.8145 0 0 0-2.8145-2.8145 2.8145 2.8145 0 0 0-2.8145 2.8145 2.8145 2.8145 0 0 0 2.8145 2.8145 2.8145 2.8145 0 0 0 2.8145-2.8145z"/></clipPath></defs><path transform="matrix(.26458 0 0 .26458 -6.7848 -6.0877)" d="m38.926 34.569c0.8963 1.4788-2.3745 1.5434-2.5256 3.9958-0.11266 1.7681 0.50361 3.8201 2.3294 5.2908 1.8258 1.4707 8.1248 1.9127 8.1248 1.9127s-4.6011 1.0671-6.5214 0.8882c-1.9203-0.17895-3.6192-0.95569-5.1091-2.1638-1.4899-1.2081-2.6726-3.2119-2.9177-5.0384-0.24511-1.8265 0.16728-3.606 1.4423-4.6802 1.4115-1.2279 4.2811-1.6839 5.1774-0.20507zm0.74206 0.61547c-1.7189 0.18893-0.39785-2.804-2.5577-3.9753-1.5556-0.84792-3.6761-1.1547-5.7796-0.11955-2.1036 1.0351-5.1612 6.5599-5.1612 6.5599s0.97313-4.6219 1.9453-6.2876c0.97222-1.6656 2.3931-2.8784 4.1169-3.7197 1.7238-0.84134 4.0394-1.0685 5.7989-0.52035 1.7595 0.54816 3.199 1.6726 3.6352 3.2818 0.51799 1.7978-0.27898 4.5919-1.9978 4.7808zm-0.51038 0.87536c1.0091-1.4043 2.3507 1.5794 4.666 0.75702 1.6708-0.58947 3.3169-1.9608 3.9542-4.217s-1.4254-8.2243-1.4254-8.2243 2.7854 3.8145 3.3736 5.6513 0.53956 3.7041 0.01221 5.5484c-0.52735 1.8443-1.9071 3.7178-3.4913 4.6593s-3.3829 1.2597-4.871 0.50789c-1.683-0.81718-3.2273-3.2784-2.2183-4.6826z" clip-path="url(#clipPathGalaxyIcon)" fill="currentColor"/></svg>`;
const neighborsIconSvg = `<svg width="15" height="15" viewBox="0 0 39.902 39.902" xmlns="http://www.w3.org/2000/svg"><path d="m14.241 24.519 4.7463-5.6206-4.7463-5.6206 5.6206 4.7463 5.6206-4.7463-4.7463 5.6206 4.7463 5.6206-5.6206-4.7463zm-9.6642 2.7315-0.56969-2.653-2.653-0.56969 2.653-0.56969 0.56969-2.653 0.56969 2.653 2.653 0.56969-2.653 0.56969zm30.748-16.245-0.56969-2.653-2.653-0.56969 2.653-0.56969 0.56969-2.653 0.56969 2.653 2.653 0.56969-2.653 0.56969zm-2.4608 24.336-0.78092-3.6366-3.6366-0.78092 3.6366-0.78092 0.78092-3.6366 0.78092 3.6366 3.6366 0.78092-3.6366 0.78092zm-13.002-2.7759-2.416-11.251-11.251-2.416 11.251-2.416 2.416-11.251 2.416 11.251 11.251 2.416-11.251 2.416z" fill="currentColor" stroke-linecap="round" stroke-width=".25125"/></svg>`;
// #171: magnifier = look up this system (its system card + bodies) in the lookup tool.
const lookupIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="15" height="15" fill="currentColor" viewBox="0 0 16 16"><path d="M11.742 10.344a6.5 6.5 0 1 0-1.397 1.398h-.001q.044.06.098.115l3.85 3.85a1 1 0 0 0 1.415-1.414l-3.85-3.85a1 1 0 0 0-.115-.1zM12 6.5a5.5 5.5 0 1 1-11 0 5.5 5.5 0 0 1 11 0"/></svg>`;
// Journey endpoints marked in the star column, with the SAME icons as the From
// and To input-field labels (wall-with-arrow glyphs), so the table ties back to
// the fields visually: departure on the source row (its star cell is otherwise
// empty), arrival on the destination row.
const fromIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="14" height="14" fill="currentColor" viewBox="0 0 2.6461 2.1167"><g transform="translate(-130.97 -85.46)" fill-rule="evenodd" stroke-width=".26458"><path d="m131.23 86.519a0.13229 0.13229 0 0 1 0.1323-0.13229h1.7973l-0.56806-0.5678a0.13246 0.13246 0 1 1 0.18732-0.18732l0.79375 0.79375a0.13229 0.13229 0 0 1 0 0.18732l-0.79375 0.79375a0.13246 0.13246 0 0 1-0.18732-0.18732l0.56806-0.5678h-1.7973a0.13229 0.13229 0 0 1-0.1323-0.13229"/><path d="m131.1 85.46a0.13229 0.13229 0 0 1 0.13229 0.13229v1.8521a0.1323 0.1323 0 0 1-0.26459 0v-1.8521a0.13229 0.13229 0 0 1 0.1323-0.13229"/></g></svg>`;
const toIconSvg = `<svg xmlns="http://www.w3.org/2000/svg" width="14" height="14" fill="currentColor" viewBox="0 0 2.6461 2.1167"><g fill-rule="evenodd" stroke-width=".26458"><path d="m-0.0023 1.0583a0.13229 0.13229 0 0 1 0.13229-0.13229h1.7973l-0.56806-0.5678a0.13246 0.13246 0 1 1 0.18732-0.18732l0.79375 0.79375a0.13229 0.13229 0 0 1 0 0.18732l-0.79375 0.79375a0.13246 0.13246 0 0 1-0.18732-0.18732l0.56806-0.5678h-1.7973a0.13229 0.13229 0 0 1-0.13229-0.13229"/><path d="m2.5112 6.6e-6a0.13229 0.13229 0 0 1 0.13229 0.13229v1.8521a0.13229 0.13229 0 0 1-0.26458 0v-1.8521a0.13229 0.13229 0 0 1 0.13229-0.13229"/></g></svg>`;
const fromMarker = `<span class="ep-from" title="Departure (your starting system)">${fromIconSvg}</span>`;
const toMarker = `<span class="ep-to" title="Destination (your route's end)">${toIconSvg}</span>`;
// Marker + star class on ONE flex row. white-space:nowrap is NOT enough here:
// line breaks around atomic inlines (the svg marker, the inline-flex starcell)
// are allowed regardless of whitespace, so a narrow star column stacked them.
// A flex container never line-wraps its children.
const epWrap = (marker, cell) =>
  (marker || cell) ? `<span class="ep-wrap">${marker}${cell}</span>` : "";

function actsCell(name, x, y, z) {
  const hasCoords = [x, y, z].every(v => typeof v === "number");
  const n = name ? escapeHtml(name) : "";
  return `<td class="acts">` +
    (n ? `<button class="act-btn" data-act="lookup" data-name="${n}" title="Look up this system (details + bodies)">${lookupIconSvg}</button>` : "") +
    (n ? `<button class="act-btn" data-act="sysmap" data-name="${n}" title="View system map">${systemMapIconSvg}</button>` : "") +
    (hasCoords ? `<button class="act-btn" data-act="galmap" data-x="${x}" data-y="${y}" data-z="${z}" title="Open galaxy map">${galaxyMapIconSvg}</button>` +
                 `<button class="act-btn" data-act="neighbors" data-x="${x}" data-y="${y}" data-z="${z}" title="Search neighbors within 20 LY">${neighborsIconSvg}</button>` : "") +
    `</td>`;
}

let lastOurs = null, lastQuery = null;
let exportFmt = localStorage.getItem("edgis_route_export_fmt") === "csv" ? "csv" : "json";

// A deep link that reproduces the plotted route (tool + from/to/range/
// supercharge/cargo). Uses the query that was actually plotted (lastQuery), not
// the live fields. The SLEF loadout is deliberately NOT shared (stored in the
// browser only); the range param already captures the ship's plot range.
function shareUrl() {
  const q = lastQuery || {};
  const p = new URLSearchParams({ tool: "route" });
  if (q.from) p.set("from", q.from);
  if (q.to) p.set("to", q.to);
  if (q.range) p.set("range", q.range);
  if (q.supercharge && q.supercharge !== "4") p.set("supercharge", q.supercharge);
  if (q.companionLs > 0) p.set("companion_max_ls", String(q.companionLs));
  if (q.inject > 1) p.set("inject_mult", String(q.inject));
  const cargo = cargoTons();
  if (cargo > 0) p.set("cargo", String(cargo));
  return `${location.origin}${location.pathname}?${p.toString()}`;
}
function routeSystems() {
  if (!lastOurs) return [];
  return lastOurs.jumps.map((j, i) => j.system ?? (i === lastOurs.jumps.length - 1 ? lastOurs.destination : null)).filter(Boolean);
}

// "Report issue" -> opens a GitHub issue pre-filled with everything needed to
// reproduce the plotted itinerary (systems, range, supercharge, fuel-safe,
// synthesis, companion/scoop Ls, cargo, and the SLEF loadout), a result summary,
// and a reproduction deep link. The access key is NEVER included.
const REPORT_REPO = "elitedangereuse/edgis";
async function openReport() {
  if (!lastQuery) return;
  const q = lastQuery, r = lastOurs || {};
  const loadout = q.loadout || "";   // the SLEF actually plotted, not the live field
  const inj = q.inject || 1;
  let cmdr = "(not signed in)";
  try {
    const me = await fetch("/auth/me", { credentials: "include" }).then((x) => x.json());
    if (me && me.name) cmdr = me.name;
  } catch (e) {}
  const _strandSys = r.fuel && ((r.jumps || [])[r.fuel.stranded_at] || {}).system;
  const fuel = !r.fuel ? "n/a (no ship / geometry plot)"
    : r.fuel.stranded ? `UNSAFE: may strand near ${_strandSys || ("jump " + (r.fuel.stranded_at + 1))}`
    : !r.fuel.safe ? `tight: ${r.fuel.max_dry_jumps} dry jumps, min fuel ${r.fuel.min_fuel} t`
    : `safe (longest dry run ${r.fuel.max_dry_jumps} jumps)`;
  const summary = r.total_jumps
    ? `${r.total_jumps} jumps (${r.neutron_jumps || 0} neutron, ${r.bridge_jumps || 0} bridge), efficiency ${r.efficiency != null ? (r.efficiency * 100).toFixed(1) + "%" : "?"}, engine ${r.engine || "?"}, ${r.solve_ms != null ? Math.round(r.solve_ms) + " ms" : "?"}`
    : "(no route returned)";
  const rows = [
    ["From", q.from], ["To", q.to], ["Jump range", `${q.range} ly`],
    ["Supercharge", `${q.supercharge || 4}x`],
    ["FSD synthesis", inj > 1 ? `${INJECT_NAMES[String(inj)] || inj} (x${inj})` : "off"],
    ["Companion max Ls", q.companionLs > 0 ? q.companionLs : "off"],
    ["Scoop max Ls", q.scoop || "default"],
    ["Cargo", `${q.cargo || 0} t`],
    ["Ship (SLEF)", loadout ? shipLabel(loadout) : "(none)"],
    ["Commander", cmdr],
    ["Result", summary],
    ["Fuel verdict", fuel],
  ];
  const table = "| Field | Value |\n|---|---|\n" + rows.map(([k, v]) => `| ${k} | ${v} |`).join("\n");
  const SLEF_CAP = 4000;  // keep the pre-fill URL to a sane length
  const slef = !loadout
    ? "_(no ship imported; this was a geometry-only plot)_"
    : loadout.length <= SLEF_CAP
      ? "<details><summary>Ship loadout (SLEF)</summary>\n\n```\n" + loadout + "\n```\n</details>"
      : "_(SLEF loadout too large to pre-fill; please paste it here if the issue is fuel-related)_";
  const body =
    "**Describe the issue with this itinerary:**\n\n" +
    "<!-- What went wrong? e.g. a bridge star that wasn't needed, an unsafe fuel\n" +
    "step, a worse route than another plotter, a wrong jump count, etc. -->\n\n\n\n" +
    "---\n_Auto-filled route details (please keep so we can reproduce it):_\n\n" +
    table + "\n\n" +
    `[Reproduce this route](${shareUrl()}) (geometry only; a fuel-aware route needs the SLEF below)\n\n` +
    slef + "\n";
  const title = `[Route report] ${q.from} -> ${q.to}`;
  const url = `https://github.com/${REPORT_REPO}/issues/new?title=${encodeURIComponent(title)}&body=${encodeURIComponent(body)}`;
  window.open(url, "_blank", "noopener");
}

// Which access method is currently granting entry, mirroring the backend's
// precedence (public > key > patron). Temporary: returns null once public, so
// the indicator disappears at full release. Patron tier distinguishes the
// future follower / Galactic Hunter waves.
let lastAccess = { st: null, me: null };
function accessMethod() {
  const { st, me } = lastAccess;
  if (st && st.public) return null;            // fully released -> no indicator
  if (($("key").value || "").trim()) return "key";
  if (me && me.patron) {
    const t = String(me.tier || "").toLowerCase();
    if (t.includes("hunter")) return "Galactic Hunter";
    if (t.includes("follower")) return "follower";
    return "Patreon";
  }
  return null;
}
// The CMDR chip (index header) shows who is logged in; during early access its
// tooltip also says what grants the route plotter.
function renderAccessIndicator() {
  const chip = $("cmdrChip");
  if (!chip) return;
  const m = accessMethod();
  chip.title = "Logged in on elitedangereuse.fr"
    + (m ? `\nRoute access: ${m === "key" ? "early-access key" : m}` : "");
}

// Plot button "warming up" state while the route index builds: spin the logo,
// disable the button, and poll /route/status until ready -- the poll is the
// "event" that reactivates the button.
let indexPollTimer = null;
function setPlotWarming(on, build) {
  const go = $("go");
  if (!go) return;
  go.classList.toggle("warming", on);
  go.disabled = on;
  const label = go.querySelector(".go-label");
  if (label) label.textContent = on ? "Warming up…" : "Plot route";
  showWarmProgress(on, build);
  if (on) pollIndexReady();
}
// The "new version getting ready" line under the button. The server has no row
// counts to report (big queries, then the KD-tree), so the bar is the elapsed
// time over the previous build's duration (`expected_s`), held below 100 %
// until the index is really ready; with no previous build it just pulses.
const WARM_POLL_MS = 3000;
const WARM_STAGES = { permits: "Loading permit systems", neutrons: "Loading neutron stars", index: "Building the route index" };
function showWarmProgress(on, build) {
  const note = $("warmNote");
  if (!note) return;
  const bar = $("warmBar");
  if (!on) {
    if (note.hidden) return;
    bar.style.width = "100%";
    setTimeout(() => { note.hidden = true; }, 600);
    return;
  }
  note.hidden = false;
  const stage = build && WARM_STAGES[build.stage];
  const exp = build && build.expected_s;
  note.classList.toggle("indeterminate", !exp);
  let eta = "";
  if (exp) {
    // Aim at where the build will be at the next poll: the width transition
    // (as long as the poll interval) then glides instead of jumping.
    const frac = Math.min(0.97, (build.elapsed_s + WARM_POLL_MS / 1000) / exp);
    bar.style.width = `${(frac * 100).toFixed(1)}%`;
    const left = Math.round(exp - build.elapsed_s);
    eta = left > 90 ? `about ${Math.round(left / 60)} min left` : left > 5 ? `about ${left} s left` : "almost there";
  } else {
    bar.style.width = "";
  }
  $("warmEta").textContent = [stage, eta].filter(Boolean).join(" · ");
}
function pollIndexReady() {
  if (indexPollTimer) return;  // already polling
  const check = async () => {
    indexPollTimer = null;
    let st = {};
    try { st = await fetch("/route/status").then(r => r.json()); } catch (e) {}
    if (st.index_ready) { setPlotWarming(false); loadStatus(); return; }
    showWarmProgress(true, st.index_build);
    indexPollTimer = setTimeout(check, WARM_POLL_MS);
  };
  indexPollTimer = setTimeout(check, WARM_POLL_MS);
}

// Format an ISO wave date ("2026-11-11") as "11 Nov" for the schedule copy,
// falling back to the raw value. Wave dates ALWAYS come from the API payload
// (/route/status + the 403 body both carry `waves` and `public_after`), so the
// UI never hardcodes a date -- moving the backend waves updates this copy too.
function fmtWaveDate(iso) {
  const m = /^(\d{4})-(\d{2})-(\d{2})/.exec(String(iso || ""));
  if (!m) return iso || "";
  const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
                  "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  return `${+m[3]} ${months[+m[2] - 1]}`;
}
// Build the "rolling out in waves" schedule from a status/403 payload's `waves`
// (array of {level, after}) + `public_after`. Follower and hunter usually share
// a date; show them together when equal.
function accessSchedule(obj) {
  const by = {};
  (Array.isArray(obj.waves) ? obj.waves : []).forEach(w => {
    if (w && w.level) by[w.level] = w.after;
  });
  const bits = ["key holders now"];
  if (by.supporter) bits.push(`Patreon tier 1 from <b>${fmtWaveDate(by.supporter)}</b>`);
  const f = by.follower, h = by.hunter;
  if (f && h && f === h) {
    bits.push(`free followers and <a href="https://elitedangereuse.fr/en/galactic-hunt.php" target="_blank" rel="noopener">Galactic Hunters</a> (5+ confirmed submissions) from <b>${fmtWaveDate(f)}</b>`);
  } else {
    if (f) bits.push(`free followers from <b>${fmtWaveDate(f)}</b>`);
    if (h) bits.push(`<a href="https://elitedangereuse.fr/en/galactic-hunt.php" target="_blank" rel="noopener">Galactic Hunters</a> (5+ confirmed submissions) from <b>${fmtWaveDate(h)}</b>`);
  }
  bits.push(`everyone from <b>${fmtWaveDate(obj.public_after)}</b>`);
  return bits.join(" · ");
}

// Live countdown to the caller's access-open instant (UTC ISO from /auth/me).
// Ticks every second; at zero it re-checks status so access flips automatically.
let accessCountdownTimer = null;
function startAccessCountdown(iso) {
  clearInterval(accessCountdownTimer);
  const target = Date.parse(iso);
  if (isNaN(target)) return;
  const tick = () => {
    const el = $("accessCountdown");
    if (!el) { clearInterval(accessCountdownTimer); accessCountdownTimer = null; return; }
    const ms = target - Date.now();
    if (ms <= 0) {
      clearInterval(accessCountdownTimer); accessCountdownTimer = null;
      el.textContent = "now";
      loadStatus();  // the wave just opened; re-check and unlock
      return;
    }
    const s = Math.floor(ms / 1000);
    const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600),
          m = Math.floor((s % 3600) / 60), sec = s % 60;
    const seg = [];
    if (d) seg.push(d + "d");
    if (d || h) seg.push(h + "h");
    if (d || h || m) seg.push(m + "m");
    seg.push(sec + "s");
    el.textContent = seg.join(" ");
  };
  tick();
  accessCountdownTimer = setInterval(tick, 1000);
}

async function loadStatus() {
  try {
    const [st, me] = await Promise.all([
      fetch("/route/status").then(r => r.json()),
      fetch("/auth/me", { credentials: "include" }).then(r => r.json()).catch(() => ({})),
    ]);
    lastAccess = { st, me };
    renderAccessIndicator();
    const loggedIn = !!(me && me.authenticated);
    capiAvailable = loggedIn;  // #179: enables the "Update progress" control in route results
    $("importCurrentShip").hidden = !loggedIn;
    if (loggedIn) {
      startPrefill = prefillFromCapi();
      // Always pull the current in-game ship + cargo on arriving at the route tool
      // (loadStatus runs once, when the panel first opens). Silent on failure; the
      // "Import current ship" button stays for a manual refresh.
      shipImport = importCurrentShip({ auto: true });
    }
    setPlotWarming(!st.index_ready, st.index_build);
    const pill = $("accessPill");   // removed from the UI; guard if absent
    if (pill) {
      if (st.public) { pill.textContent = "public"; pill.className = "pill ok"; }
      else if (me && me.patron) { pill.textContent = "patron ✓"; pill.className = "pill ok"; }
      else { pill.textContent = "early access"; pill.className = "pill warn"; }
    }
    const parts = [];
    const opensAt = me && me.route_opens_at;
    const opensFuture = !!opensAt && Date.parse(opensAt) > Date.now();
    if (!st.public) {
      parts.push(`<b>Early access, rolling out in waves:</b> ${accessSchedule(st)}. All dates are Universal Galactic Time (UGT), i.e. midnight UTC.`);
      if (me && me.authenticated) {
        parts.push(`Signed in as <b>${escapeHtml(me.name || "patron")}</b>.`
          + (opensFuture ? ` Your access opens in <b><span id="accessCountdown">…</span></b>.` : ""));
      } else {
        parts.push(`Become a patron on <a href="${st.patreon}" target="_blank" rel="noopener">Patreon</a>, or use the access key below.`);
      }
    }
    if (!st.index_ready) parts.push(`<span class="pill warn">index warming up…</span>`);
    $("bannerMsg").innerHTML = parts.join(" ");
    // Per-profile live countdown to this caller's wave (patron -> their wave).
    if (!st.public && opensFuture) startAccessCountdown(opensAt);
    else { clearInterval(accessCountdownTimer); accessCountdownTimer = null; }
    // Collapse the banner (with its key field) once the caller already has
    // access: it's public, a key is set, or a signed-in patron/follower/hunter
    // whose wave has opened (route_opens_at comes back null for them).
    const hasKey = !!($("key").value || "").trim();
    const patronHasAccess = loggedIn && me && me.route_opens_at == null;
    $("banner").hidden = parts.length === 0 || hasKey || st.public || patronHasAccess;
  } catch (e) {}
}

let acTimer;
async function autocomplete(ev) {
  clearTimeout(acTimer);
  const term = ev.target.value.trim();
  if (term.length < 2) return;
  acTimer = setTimeout(async () => {
    try {
      const r = await fetch("/systems/autocomplete?q=" + encodeURIComponent(term));
      const data = await r.json();
      const names = Array.isArray(data?.suggestions) ? data.suggestions : [];
      $("sysopts").innerHTML = names.slice(0, 10).map(n => `<option value="${escapeHtml(n)}"></option>`).join("");
    } catch (e) {}
  }, 150);
}
$("from").addEventListener("input", autocomplete);
$("to").addEventListener("input", autocomplete);

// From/To resolution: a system we don't have is placed by EDTS from its
// procedural name (or a hand-authored id64), and "x, y, z" plots to a raw
// position. Flag both in the field and echo the position on the line below so
// the CMDR can check the guess before plotting. Known systems show nothing.
const hintSeq = { from: 0, to: 0 };
const hintTimers = {};
const xyzText = (c) => [c.x, c.y, c.z].map(v => String(Number(v.toFixed(2)))).join(", ");
function setSysHint(id, badge, html, tip = "") {
  const el = $(id), b = $(id + "Badge"), h = $(id + "Hint"), n = $(id + "Note");
  const labels = { estimated: "estimated", coords: "coordinates", unknown: "not found" };
  el.classList.toggle("sys-estimated", badge === "estimated" || badge === "coords");
  el.classList.toggle("has-badge", !!badge);
  b.hidden = !badge;
  b.className = "sys-badge" + (badge ? " " + badge : "");
  b.textContent = badge ? labels[badge] : "";
  // A badge state (coordinates / estimated) explains itself on the line below;
  // a plain provenance note (the Frontier prefill) sits inside the field,
  // right-aligned. The two are mutually exclusive, so they share the right edge.
  const inField = !badge && !!html;
  h.hidden = badge ? !html : true;
  h.innerHTML = badge ? (html || "") : "";
  h.title = badge ? tip : "";
  n.hidden = !inField;
  n.innerHTML = inField ? html : "";
  n.title = inField ? tip : "";
  el.classList.toggle("has-note", inField);
}
// `final`: the field was committed (change/blur/prefill). While typing, a name
// that doesn't resolve yet is just incomplete, so "not found" waits for this.
async function resolveField(id, { final = false, note = "", noteTip = "" } = {}) {
  clearTimeout(hintTimers[id]);
  const v = $(id).value.trim();
  const seq = ++hintSeq[id];
  if (!v) { setSysHint(id, null, ""); return; }
  try {
    const r = await fetch("/route/resolve?q=" + encodeURIComponent(v));
    if (seq !== hintSeq[id]) return;  // the field changed meanwhile
    if (r.status === 404) {
      if (final) setSysHint(id, "unknown", "Not in EDGIS and not a procedural name we can place. Check the spelling, or type its x, y, z coordinates.");
      else setSysHint(id, null, "");
      return;
    }
    if (!r.ok) { setSysHint(id, null, ""); return; }
    const d = await r.json();
    const xyz = `<span class="xyz">${escapeHtml(xyzText(d.coords))}</span>`;
    if (d.kind === "predicted") {
      // Kept to one line; the advice lives in the tooltip.
      setSysHint(id, "estimated", `Not in EDGIS · estimated at ${xyz}`
        + (d.uncertainty ? ` ± ${fmt(d.uncertainty, 0)} LY` : ""),
        "Position guessed from the procedural name (± per axis). Check it against the in-game galaxy map.");
    } else if (d.kind === "coords") {
      setSysHint(id, "coords", `${id === "to" ? "Destination" : "Start"} point ${xyz}`,
        id === "to" ? "The route ends at this point: target the nearest star in the in-game galaxy map." : "");
    } else {
      setSysHint(id, null, note, noteTip);
    }
  } catch (e) {
    if (seq === hintSeq[id]) setSysHint(id, null, "");
  }
}
["from", "to"].forEach((id) => {
  $(id).addEventListener("input", () => {
    clearTimeout(hintTimers[id]);
    hintTimers[id] = setTimeout(() => resolveField(id), 600);
  });
  $(id).addEventListener("change", () => resolveField(id, { final: true }));
});

// Logged-in CMDRs (elitedangereuse.fr session): the site reads the Frontier
// CAPI for us -- current system to prefill the start, and on demand the current
// ship's journal Loadout (cf. elitedangereuselight outils/edgis-capi.php).
const SITE_CAPI = "https://elitedangereuse.fr/outils/edgis-capi.php";
let capiPrefilled = false;
// The last start system read from Frontier. Kept so the CMDR can RESTORE it
// after typing over the prefill (user feedback: there was no way back without
// wiping the rest of the form). null until a CAPI read succeeds.
let capiStart = null;
let startPrefill = Promise.resolve();  // the CAPI start lookup, awaited by the "Plot route" tile
function updateFromRestore() {
  const btn = $("fromRestore");
  if (!btn) return;
  const show = !!capiStart && $("from").value.trim() !== capiStart;
  btn.hidden = !show;
  if (show) btn.textContent = `↩ Current position: ${capiStart}`;
}
async function prefillFromCapi() {
  if (capiPrefilled) return;
  capiPrefilled = true;
  try {
    const d = await fetch(SITE_CAPI, { credentials: "include" }).then(r => r.json());
    if (d && d.system) capiStart = d.system;
    // Never overwrite what the CMDR typed (or a shared link's start).
    if (d && d.system && !$("from").value.trim()) {
      $("from").value = d.system;
      resolveField("from", { final: true, note: "from Frontier", noteTip: "Your current system, auto-filled from Frontier." });
    }
    updateFromRestore();
  } catch (e) {}
}
// Restore the Frontier start the CMDR typed over, touching nothing else.
// Refetches first (?refresh=1 skips the server cache, rate-limited there) so a
// CMDR who jumped since the page loaded gets their CURRENT system, falling
// back to the remembered one if Frontier does not answer.
async function restoreFromCapi() {
  const btn = $("fromRestore");
  if (btn) btn.disabled = true;
  try {
    const d = await fetch(`${SITE_CAPI}?refresh=1`, { credentials: "include" })
      .then(r => r.json()).catch(() => ({}));
    if (d && d.system) capiStart = d.system;
    if (capiStart) {
      $("from").value = capiStart;
      resolveField("from", { final: true, note: "from Frontier", noteTip: "Your current system, restored from Frontier." });
    }
  } finally {
    if (btn) btn.disabled = false;
    updateFromRestore();
  }
}
$("fromRestore") && $("fromRestore").addEventListener("click", restoreFromCapi);
$("from").addEventListener("input", updateFromRestore);
const CAPI_ERRORS = {
  not_logged_in: "Log in on elitedangereuse.fr (menu) to import your ship.",
  capi_unauthorized: "Your Frontier access has expired: log in again on elitedangereuse.fr.",
  profile_unavailable: "Frontier's API did not answer. Try again in a few minutes.",
  no_recent_loadout: "No loadout for your current ship in your last 7 days of journal. Launch the game (or visit outfitting), then try again in a few minutes: Frontier's journal lags behind live play.",
};
async function importCurrentShip(opts = {}) {
  const auto = opts.auto === true;   // auto-import on route-tab open: silent on failure
  const btn = $("importCurrentShip");
  btn.disabled = true;
  if (!auto) $("shipInfo").innerHTML = `<span class="tiny">Reading your ship from Frontier…</span>`;
  try {
    const d = await fetch(`${SITE_CAPI}?ship=1&refresh=1`, { credentials: "include" })
      .then(r => r.json()).catch(() => ({}));
    if (d.system) capiStart = d.system;
    if (d.system && !$("from").value.trim()) {
      $("from").value = d.system;
      resolveField("from", { final: true, note: "from Frontier", noteTip: "Your current system, auto-filled from Frontier." });
    }
    updateFromRestore();
    const loadout = d.ship && d.ship.loadout;
    if (!loadout) {
      if (!auto) $("shipInfo").innerHTML = `<span class="bad">${escapeHtml(CAPI_ERRORS[d.error] || CAPI_ERRORS.profile_unavailable)}</span>`;
      return;
    }
    // #175: import the live cargo tonnage from Frontier (newest journal Cargo
    // event) so the range reflects the ship's current mass. null when no Cargo
    // event is in range -- leave the field as-is then. Set it BEFORE addShip so
    // the ship summary (and its auto-filled range) already accounts for it.
    const cargo = d.ship.cargo;
    const haveCargo = cargo != null && Number.isFinite(Number(cargo));
    if (haveCargo) {
      $("cargo").value = String(Math.max(0, Math.round(Number(cargo))));
      localStorage.setItem(CARGO_LS, String(cargoTons()));
    }
    // #178: an AUTO import (on panel open) must NOT switch away from a ship the
    // user has already selected. The CAPI read is slow, so it used to resolve
    // after the user picked a SLEF and plotted, clobbering it with the in-game
    // ship. When a ship is already active, only refresh the cargo (and the range
    // it implies) -- the in-game ship still auto-imports when NONE is selected.
    // Manual "Import current ship" (auto=false) always switches, as intended.
    if (auto && activeShip() >= 0) {
      if (haveCargo && shipInfo) importShip();  // re-read the active ship at the new cargo
      return;
    }
    const err = await addShip(JSON.stringify(loadout));
    // In auto mode only touch the status on success, so a background import never
    // clobbers the panel with an error the user didn't ask for.
    if (!auto || !err) $("shipInfo").innerHTML = err ? `<span class="bad">${escapeHtml(err)}</span>` : "";
  } finally {
    btn.disabled = false;
  }
}

function fuelVerdict(f, r) {
  const tank = `tank ≈ ${f.tank_jumps} jumps`;
  const added = f.scoop_stops ? ` · ${f.scoop_stops} scoop stop${f.scoop_stops === 1 ? "" : "s"} added` : "";
  // Name the SYSTEM at the risk leg, not a jump number: a system name is
  // unambiguous and survives re-ordering / re-plots.
  const sysAt = (i) => {
    const js = (r && r.jumps) || [];
    const name = (i != null && js[i] && js[i].system)
      || (r && js.length && i === js.length - 1 ? r.destination : null);
    return name ? escapeHtml(name) : (i != null ? `jump ${i + 1}` : "a leg");
  };
  if (f.stranded) {
    return `<span class="bad">⚠ Fuel: may strand near ${sysAt(f.stranded_at)}</span> `
      + `<span class="tiny">no scoopable star within range (${tank})`
      + `${f.enforced ? ", couldn't insert a refuel detour there (sparse region)" : ""}.</span>`;
  }
  if (!f.safe) {
    return `<span class="bad">⚠ Fuel: tight</span> `
      + `<span class="tiny">${f.max_dry_jumps} jumps between scoopable stars, ${tank}${added} · min fuel ${fmt(f.min_fuel, 1)} t.</span>`;
  }
  // Stats describe the DISPLAYED refuel plan (ledger_stats): when it advises no
  // scooping at all, say so instead of a "dry run" that spans the whole route.
  if (!f.refuels) {
    return `<span class="good">✓</span> `
      + `<span class="tiny">no scooping needed (${tank})${added} · min fuel ${fmt(f.min_fuel, 1)} t.</span>`;
  }
  return `<span class="good">✓</span> `
    + `<span class="tiny">longest dry run ${f.max_dry_jumps} jumps (${tank})${added} · min fuel ${fmt(f.min_fuel, 1)} t.</span>`;
}

// Per-leg fuel risks for the results table. The fuel report's *_at indices
// point into r.jumps (the realized legs), so each maps to exactly one row.
// strand (dry tank, no scoopable star in reach) outranks over-range (jump too
// long at the current -- heavy -- fuel level) when they land on the same leg.
function fuelRisks(r) {
  const m = new Map();
  const f = r && r.fuel;
  if (!f) return m;
  const add = (idx, kind, label) => {
    if (idx == null || idx < 0) return;
    if (!m.has(idx) || kind === "strand") m.set(idx, { kind, label });
  };
  if (f.over_range) add(f.over_range_at, "over",
    "Jump too long at this fuel level: a full tank is heavy and jumps shorter (range grows as fuel burns). Likely unmakeable here.");
  if (f.stranded) add(f.stranded_at, "strand",
    "Out of fuel here: no scoopable star within reach to refuel. Risk of stranding.");
  return m;
}
function riskBadge(info) {
  return info
    ? ` <span class="risk risk-${info.kind}" title="${escapeHtml(info.label)}" aria-label="fuel warning">${warnIconSvg}</span>`
    : "";
}

// Convert our route to spansh's neutron-plotter job JSON so it imports into
// tools that read spansh routes. system_jumps = source first (jumps 0), then
// each neutron supercharge stop + the destination; `jumps` = hops to reach it
// (grouped by supercharge stop); total_jumps excludes the source. Mirrors
// spansh's exact shape: the job wrapper (created_at/job/parameters/state/
// status/updated_at), string-typed range/efficiency/supercharge_multiplier,
// and full-precision distances -- distance_jumped is the straight-line distance
// between consecutive WAYPOINTS (not summed flown LY), distance_left the
// straight-line to the destination, matching a real spansh result field-for-
// field. (id64 is null: our realized legs don't carry it yet -- backend gap.)
// spansh Exact (Galaxy) Plotter JSON: per-leg `result.jumps` (every jump, source
// first) with fuel detail + string id64s, matching what spansh's exact plotter
// exports so routes import into tools keyed on that shape. Per-leg fuel + the
// `parameters` block come from the backend when a ship loadout is used; without
// one the fuel fields are null and parameters is minimal.
function toSpanshExactRoute(r) {
  const sc = r.source_coords || { x: 0, y: 0, z: 0 };
  const sp = r.spansh_params || null;
  const tank = (sp && sp.tank_size != null) ? sp.tank_size
    : (r.fuel && r.fuel.tank_size != null ? r.fuel.tank_size : null);
  const idStr = (v) => (v === null || v === undefined) ? null : String(v);
  const legs = r.jumps || [];
  const destId = legs.length ? legs[legs.length - 1].id64 : null;
  const jumps = [{
    name: r.source, id64: idStr(r.source_id64),
    x: sc.x ?? null, y: sc.y ?? null, z: sc.z ?? null,
    distance: 0, distance_to_destination: r.straight_line_ly,
    has_neutron: false, is_scoopable: false,
    fuel_in_tank: tank, fuel_used: 0, must_inject: 0, must_refuel: false,
  }];
  legs.forEach((j, i) => {
    const last = i === legs.length - 1;
    jumps.push({
      name: j.system ?? (last ? r.destination : ""), id64: idStr(j.id64),
      x: j.x, y: j.y, z: j.z,
      distance: j.distance_jumped, distance_to_destination: j.distance_left,
      has_neutron: !!j.neutron_star,
      // A neutron with an in-system scoopable companion is scoopable here too.
      is_scoopable: scoopable(j.spectral) || !!j.inflight_scoop,
      fuel_in_tank: (j.fuel_in_tank ?? null), fuel_used: (j.fuel_used ?? null),
      must_inject: 0, must_refuel: !!j.must_refuel,
    });
  });
  const now = new Date().toISOString().slice(0, 19);  // "YYYY-MM-DDTHH:MM:SS"
  const job = (globalThis.crypto && crypto.randomUUID ? crypto.randomUUID() : "").toUpperCase();
  const scMul = r.boost_range && r.jump_range ? Math.round(r.boost_range / r.jump_range) : 4;
  const loadout = activeLoadout();
  const parameters = {
    algorithm: "optimistic", max_time: "60",
    source_system: idStr(r.source_id64) ?? r.source,
    destination_system: idStr(destId) ?? r.destination,
    supercharge_multiplier: scMul,
    ...(sp || {}),
    ...(loadout ? { ship_build: toSlef(loadout) } : {}),
  };
  return {
    created_at: now, job, parameters,
    result: { jumps, refuel_every_scoopable: false },
    state: "completed", status: "ok", updated_at: now,
  };
}

// Full per-jump route as CSV, byte-compatible with spansh's exact-plotter export
// so it imports into the same tools/spreadsheets: source row first, every field
// quoted, CRLF line endings with a trailing CRLF. Columns mirror spansh exactly
// (System Name, Distance, Distance Remaining, Fuel Left, Fuel Used, Refuel,
// Neutron Star, Inject). Fuel columns are populated only for a fuel-aware route
// (ship loadout); ship-agnostic routes leave them blank, like the JSON export.
function toCsvRoute(r) {
  const q = (v) => `"${String(v == null ? "" : v).replace(/"/g, '""')}"`;
  const yn = (b) => (b ? "Yes" : "No");
  const sp = r.spansh_params || null;
  const tank = (sp && sp.tank_size != null) ? sp.tank_size
    : (r.fuel && r.fuel.tank_size != null ? r.fuel.tank_size : null);
  const header = ["System Name", "Distance", "Distance Remaining", "Fuel Left",
    "Fuel Used", "Refuel", "Neutron Star", "Inject"];
  const rows = [[r.source, 0, r.straight_line_ly, tank, 0, "No", "No", "No"]];
  r.jumps.forEach((j, i) => {
    const last = i === r.jumps.length - 1;
    rows.push([
      j.system ?? (last ? r.destination : ""),
      j.distance_jumped, j.distance_left,
      j.fuel_in_tank ?? null, j.fuel_used ?? null,
      yn(j.must_refuel), yn(j.neutron_star), yn(j.inject_grade),
    ]);
  });
  return [header, ...rows].map((row) => row.map(q).join(",")).join("\r\n") + "\r\n";
}

function downloadRoute(fmt) {
  if (!lastOurs) return;
  const slug = (s) => String(s || "route").trim().replace(/[^\w.-]+/g, "_");
  const name = `route_${slug(lastOurs.source)}_to_${slug(lastOurs.destination)}`;
  const csv = fmt === "csv";
  const data = csv ? toCsvRoute(lastOurs) : JSON.stringify(toSpanshExactRoute(lastOurs), null, 2);
  const blob = new Blob([data], { type: csv ? "text/csv;charset=utf-8" : "application/json" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url; a.download = `${name}.${csv ? "csv" : "json"}`;
  document.body.appendChild(a); a.click(); a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// Per-row "done" progress tracking (manual, like spansh). Keyed by system name
// within the plotted route (from|to|range|supercharge) and persisted in
// localStorage, so ticks survive reloads. A future step is auto-ticking from
// live game state via the EDMC plugin / FDev cAPI (see memory).
const DONE_LS = "edgis_route_done";
let doneSet = new Set();
function routeDoneKey() {
  const q = lastQuery || {};
  return `${q.from || ""}|${q.to || ""}|${q.range || ""}|${q.supercharge || "4"}`;
}
function loadDone() {
  doneSet = new Set();
  try {
    const arr = JSON.parse(localStorage.getItem(DONE_LS) || "{}")[routeDoneKey()];
    if (Array.isArray(arr)) doneSet = new Set(arr);
  } catch (e) { /* ignore */ }
}
function saveDone() {
  try {
    const all = JSON.parse(localStorage.getItem(DONE_LS) || "{}");
    if (doneSet.size) all[routeDoneKey()] = [...doneSet];
    else delete all[routeDoneKey()];
    localStorage.setItem(DONE_LS, JSON.stringify(all));
  } catch (e) { /* ignore */ }
}
function doneBox(sys) {
  return `<td class="chk" data-label="Done"><input type="checkbox" class="done-box" data-sys="${escapeHtml(sys)}"`
    + `${doneSet.has(sys) ? " checked" : ""} title="Mark this system done" /></td>`;
}

// #179: auto-progress from the CMDR's live position. The same edgis-capi.php read
// that prefills "from" reports the current system; we match it against the route
// and tick every waypoint up to it (cumulative, never un-ticking a box the CMDR
// ticked ahead by hand), highlight it, and name the jumps remaining. Pure
// front-end, reusing the existing cAPI plumbing -- no backend change.
let capiAvailable = false;      // set by loadStatus when signed in to Frontier
const AUTOPROG_LS = "edgis_route_autoprogress";
const AUTOCOPY_LS = "edgis_route_autocopy";
const AUTO_SECTION_LS = "edgis_route_automation_open";
let progPollTimer = null;
let lastProgIdx = -1;           // reset per route; drives "scroll into view on advance"
let lastAdvanceAt = 0;          // ms of the last waypoint advance; drives the idle-stop
// On by default: an unset preference counts as enabled, so signed-in commanders
// get live progress without opting in. Explicitly toggling off persists "0".
function autoProgressOn() { return (localStorage.getItem(AUTOPROG_LS) ?? "1") === "1"; }
// Auto-copy the next system to the clipboard. On by default (opt-out): commanders
// who drive the game from an EDMC plugin (e.g. NeutronDancer) can turn it off.
function autoCopyOn() { return (localStorage.getItem(AUTOCOPY_LS) ?? "1") === "1"; }
// The collapsible Automation section remembers open/closed (default open).
function autoSectionOpen() { return (localStorage.getItem(AUTO_SECTION_LS) ?? "1") === "1"; }
// #29 experimental route map (beta): OPT-IN for everyone, off by default. Toggle
// lives in the results summary-actions row ("Galaxy map"), persisted here.
const ROUTEMAP_LS = "edgis_route_map";
function mapOn() { return localStorage.getItem(ROUTEMAP_LS) === "1"; }
// The CMDR's current waypoint index (the at-cmdr row), -1 when off-route / unknown;
// drives the "you are here" marker and the travelled/remaining split on the map.
let currentProgIdx = -1;
function normSys(s) { return (s || "").trim().toLowerCase(); }
function progBoxes() { return [...$("out").querySelectorAll(".done-box")]; }
// Tick boxes 0..idx (union with current ticks), mark idx as the CMDR's position.
function markProgressTo(idx) {
  const boxes = progBoxes();
  let changed = false;
  boxes.forEach((b, k) => {
    const tr = b.closest("tr");
    if (k <= idx && !b.checked) {
      b.checked = true; doneSet.add(b.dataset.sys); tr && tr.classList.add("done"); changed = true;
    }
    tr && tr.classList.toggle("at-cmdr", k === idx);
  });
  if (changed) saveDone();
  currentProgIdx = idx;
  refreshRouteGalaxy();   // move the "you are here" marker + travelled/remaining split
  return changed;
}
// Redraw the experimental map after progress changes (done ticks, CMDR position).
function refreshRouteGalaxy() { if (mapOn() && lastOurs) drawRouteGalaxy(lastOurs); }
async function syncProgressFromFrontier(opts = {}) {
  if (!capiAvailable) return;
  _lastProgSyncAt = Date.now();      // debounces the focus/visibilitychange re-reads
  const auto = opts.auto === true;   // auto-poll / on-render: silent on failure
  const btn = $("syncProgress"), status = $("progStatus");
  if (btn && !auto) btn.disabled = true;
  if (status && !auto) status.textContent = "Reading your position…";
  try {
    const d = await fetch(`${SITE_CAPI}?refresh=1`, { credentials: "include" })
      .then(r => r.json()).catch(() => ({}));
    const sys = d && d.system;
    if (!sys) { if (status && !auto) status.textContent = "Frontier didn't answer. Try again shortly."; return; }
    capiStart = d.system; updateFromRestore();   // keep the "current position" restore in sync
    const boxes = progBoxes();
    if (!boxes.length) return;
    const idx = boxes.findIndex((b) => normSys(b.dataset.sys) === normSys(sys));
    if (idx < 0) {
      boxes.forEach((b) => { const tr = b.closest("tr"); tr && tr.classList.remove("at-cmdr"); });
      currentProgIdx = -1; refreshRouteGalaxy();
      if (status) status.innerHTML = `At <b>${escapeHtml(sys)}</b> (not on this route).`;
      return;
    }
    markProgressTo(idx);
    const left = boxes.length - 1 - idx;
    const nextSys = left > 0 ? boxes[idx + 1].dataset.sys : null;
    const advanced = idx !== lastProgIdx;
    if (status) {
      status.innerHTML = nextSys
        ? `At <b>${escapeHtml(sys)}</b> → next <button type="button" class="nextcopy${nextSys === lastCopiedSys ? " copied" : ""}" data-copy="${escapeHtml(nextSys)}" title="Copy, then paste into the galaxy-map search in game">${escapeHtml(nextSys)}</button> · ${left} jump${left === 1 ? "" : "s"} left`
        : `Arrived at <b>${escapeHtml(sys)}</b> ✓`;
    }
    // Copy the next hop so the CMDR pastes it straight into the galaxy-map
    // search. Browsers block clipboard writes unless the tab is FOCUSED, and
    // Frontier's journal lags, so a blind background write on arrival rarely
    // lands. Instead we REMEMBER the next system and flush it the moment the tab
    // regains focus (i.e. when the CMDR alt-tabs back to read it). Manual clicks
    // flush immediately (already focused). The chip stays as a one-click fallback.
    const freshArrival = advanced && lastProgIdx >= 0;
    if (nextSys && autoCopyOn() && (!auto || freshArrival)) armNextCopy(nextSys);
    // Only scroll when the position ADVANCED, so a background poll never yanks
    // the page while the CMDR is reading it.
    if (advanced) {
      lastAdvanceAt = Date.now();   // fresh progress -> reset the idle-stop clock
      lastProgIdx = idx;
      const tr = boxes[idx].closest("tr");
      tr && tr.scrollIntoView({ block: "center", behavior: "smooth" });
    }
    if (left <= 0) stopProgressPoll();                       // journey done
    else if (!auto && autoProgressOn() && !progPollTimer) startProgressPoll();  // manual click resumes an idle-stopped poll
  } finally {
    if (btn && !auto) btn.disabled = false;
  }
}
const IDLE_STOP_MS = 20 * 60 * 1000;   // stop polling after 20 min with no waypoint advance
function startProgressPoll() {
  stopProgressPoll();
  lastAdvanceAt = Date.now();   // (re)start the idle-stop clock
  // Poll every 10s regardless of tab visibility: keep ticking off waypoints while
  // the CMDR is in-game (tab hidden) so progress is already current the instant
  // they glance back -- no click needed. Frontier's journal lags and ?refresh is
  // rate-limited server-side, so a tight cadence just picks up each server refresh
  // promptly (background tabs may be throttled slower by the browser; the focus
  // re-read on return catches up either way). Clipboard writes can't fire while
  // hidden, so the next system stays armed and flushes on return (see focus). The
  // poll stops itself on arrival (left <= 0 in syncProgressFromFrontier) and after
  // IDLE_STOP_MS with no advance (parked / AFK) -- a manual Update resumes it.
  progPollTimer = setInterval(() => {
    if (Date.now() - lastAdvanceAt > IDLE_STOP_MS) {
      stopProgressPoll();
      const st = $("progStatus");
      if (st) st.innerHTML = `Paused (no movement for 20 min). Click <b>Update progress</b> to resume.`;
      return;
    }
    syncProgressFromFrontier({ auto: true });
  }, 10000);
}
function stopProgressPoll() { if (progPollTimer) { clearInterval(progPollTimer); progPollTimer = null; } }

// --- next-system clipboard copy (focus-gated; see armNextCopy call site) ------
let pendingCopySys = null;
let lastCopiedSys = null;   // keeps the chip's green "copied" state across re-renders
function nextChip() { const s = $("progStatus"); return s ? s.querySelector(".nextcopy") : null; }
// Flush the remembered next system to the clipboard. Browsers only allow this
// while the document is focused, so we gate on it and keep the value pending
// until a focused moment arrives (tab regains focus, a click, etc.).
function flushNextCopy() {
  if (!pendingCopySys || !navigator.clipboard || !document.hasFocus()) return;
  const sys = pendingCopySys;
  navigator.clipboard.writeText(sys).then(() => {
    if (pendingCopySys === sys) pendingCopySys = null;
    lastCopiedSys = sys;
    const chip = nextChip();
    if (chip && chip.dataset.copy === sys) { chip.classList.add("copied"); chip.title = "Copied - paste into the galaxy-map search in game"; }
  }).catch(() => {});
}
function armNextCopy(sys) { pendingCopySys = sys; flushNextCopy(); }   // try now, else on next focus
// Re-read the position whenever the CMDR returns to the tab. The `focus` event is
// the reliable signal across browsers: Firefox keeps a page "visible" when a
// FULLSCREEN game covers the window (it only hides on tab-switch / minimize), so
// `visibilitychange` can't be relied on for alt-tab-to-game -- but `focus` always
// fires. Debounced so focus + visibilitychange (which can both fire on a tab
// switch) don't double-read.
let _lastProgSyncAt = 0;
function reReadOnReturn() {
  if (!progPollTimer || document.visibilityState !== "visible") return;
  if (Date.now() - _lastProgSyncAt < 5000) return;   // a poll/sync just ran; skip
  syncProgressFromFrontier({ auto: true });
}
// On any focused moment: re-read progress AND flush a next-system queued while the
// tab was hidden (CMDR in-game), so it copies the instant they alt-tab back.
window.addEventListener("focus", () => { reReadOnReturn(); flushNextCopy(); });
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState !== "visible") return;
  reReadOnReturn();
  flushNextCopy();
});
// Firefox needs a real user gesture to write the clipboard (focus is not enough),
// so also flush on the CMDR's first click/keypress after returning -- capture
// phase so the pending copy lands before any explicit copy action overrides it.
// No-ops once nothing is pending.
window.addEventListener("pointerdown", flushNextCopy, true);
window.addEventListener("keydown", flushNextCopy, true);

// The departure system as row #0 (like spansh): jumped from source is 0, "left"
// is the straight-line distance to the destination.
function sourceRow(r, hasFuel, tankMax) {
  const sc = r.source_coords || {};
  const left = fmt(r.straight_line_ly, 0);
  const nums = `<td class="num" data-label="Jumped">0</td><td class="num" data-label="Left">${left}</td>`;
  // Departure fuel = first leg's tank level before its burn.
  const j0 = (r.jumps || [])[0];
  const start = j0 && j0.fuel_in_tank != null
    ? j0.fuel_in_tank + (j0.fuel_used || 0) : null;
  const fuel = hasFuel
    ? `<td class="num fuelcell" data-label="Fuel">${start != null ? `<span class="fuelval">${fmt(start, 1)}${fuelTank(start, tankMax)}</span>` : ""}</td>` : "";
  return `<tr class="src-row${doneSet.has(r.source) ? " done" : ""}">
      ${doneBox(r.source)}
      <td class="num" data-label="Jump">0</td>
      <td class="sys">${copyBtn(r.source)}${sysName(r.source)}</td>
      <td data-label="Star">${epWrap(fromMarker, r.source_mainstar ? spectralCell({ spectral: r.source_mainstar }) : "")}</td>
      ${nums}
      ${fuel}
      ${actsCell(r.source, sc.x, sc.y, sc.z)}
    </tr>`;
}

function renderRoute(r) {
  // Keep the spansh comparison lines that belong to this plot: all of them on a
  // re-render of the SAME route, and on a fresh result the ones started while it
  // was plotting ("vs spansh" is usable meanwhile). The nodes are moved, not
  // re-created, so a running progress bar doesn't restart.
  const oldHost = document.getElementById("cmpOut");
  const keepCmp = oldHost ? [...oldHost.children].filter(
    (e) => r === lastOurs || e.dataset.plot === String(plotSeq)) : [];
  lastOurs = r;
  loadDone();
  lastProgIdx = -1;   // #179: fresh route -> scroll to the CMDR position on first sync
  currentProgIdx = -1;   // #29: clear the map's "you are here" until the first sync
  let header, rows;
  const riskMap = fuelRisks(r);
  // Per-leg fuel (fuel_in_tank after the jump) is present when a ship was
  // loaded; the column only renders then, so ship-less tables are unchanged.
  const hasFuel = Array.isArray(r.jumps) && r.jumps.some(j => j && j.fuel_in_tank != null);
  // Tank capacity for the battery gauge: the ship's tank, else the route's fuel report,
  // else the fullest leg seen (routes start full / scoop to full, so that is ~capacity).
  const tankMax = (shipInfo && shipInfo.tank_size)
    || (r.fuel && r.fuel.tank_size)
    || (hasFuel ? Math.max(1, ...r.jumps.map(j => (j && j.fuel_in_tank) || 0)) : 0);
  const fuelHead = hasFuel ? `<th class="num" title="Fuel in the tank after arriving here (tonnes)">fuel</th>` : "";
  const fuelCell = (j) => {
    if (!hasFuel) return "";
    const v = j ? j.fuel_in_tank : null;
    if (v == null) return `<td class="num" data-label="Fuel"></td>`;
    // Highlight only where a scoop is actually needed (must_refuel). A scoopable
    // or in-flight-companion star still shows its green pump in the system cell,
    // but we don't tell the commander to stop there when the tank doesn't need it.
    const refuel = !!j.must_refuel;
    return `<td class="num fuelcell${refuel ? " refuel" : ""}" data-label="Fuel"${refuel ? ` title="Refuel here (planned): top up to full"` : ""}><span class="fuelval">${v.toFixed(1)}${fuelTank(v, tankMax)}</span></td>`;
  };
  // "Don't scoop here, wait for X" tooltips name the next planned refuel.
  const nextRef = nextRefuelNames(r.jumps);
  header = `<th class="chk-head" title="Done"></th><th class="num">#</th><th>system</th><th>star</th><th class="num">jumped</th><th class="num">left</th>${fuelHead}<th class="acts-head">actions</th>`;
  rows = r.jumps.map((j, i) => {
    const last = i === r.jumps.length - 1;
    const name = j.system ?? (last ? r.destination : "?");
    const risk = riskMap.get(i);
    return `<tr class="${risk ? "risk-row " : ""}${last ? "dst-row " : ""}${doneSet.has(name) ? "done" : ""}">
    ${doneBox(name)}
    <td class="num" data-label="Jump">${i + 1}</td>
    <td class="sys ${j.neutron_star ? "boost" : ""}">${copyBtn(j.system ?? r.destination)}${sysName(name)}${injectBadge(j.inject_grade)}${riskBadge(risk)}</td>
    <td data-label="Star">${epWrap(last ? toMarker : "", spectralCell({ ...j, next_refuel: nextRef[i] }))}</td>
    <td class="num" data-label="Jumped">${fmt(j.distance_jumped, 1)}</td>
    <td class="num" data-label="Left">${fmt(j.distance_left, 0)}</td>
    ${fuelCell(j)}
    ${actsCell(j.system ?? (last ? r.destination : null), j.x, j.y, j.z)}
  </tr>`;
  }).join("");
  rows = sourceRow(r, hasFuel, tankMax) + rows;
  $("out").innerHTML = `
    <div class="statgrid cols-${visibleStatCols().length}">
      <div class="statrow" data-cmp>${statCells({
        jumps: r.total_jumps, neutron: r.neutron_jumps, regular: r.bridge_jumps,
        ly: r.total_distance_ly, eff: r.efficiency, solve: r.solve_ms })}</div>
      <div id="cmpOut"></div>
    </div>
    ${r.fuel ? `<div class="fuelbar">${fuelVerdict(r.fuel, r)}</div>` : ""}
    ${injectSummary(r)}
    <div class="summary-actions">
      <label class="map-opt" title="Show an experimental top-down galaxy map beside the route (beta)"><input type="checkbox" id="routeMapToggle"${mapOn() ? " checked" : ""}> Galaxy map <span class="beta-pill">beta</span></label>
      <div class="sa-right">
        <span class="export-group">
          <select id="exportFmt" title="Export format" aria-label="Export format">
            <option value="json"${exportFmt === "json" ? " selected" : ""}>JSON</option>
            <option value="csv"${exportFmt === "csv" ? " selected" : ""}>CSV</option>
          </select>
          <button id="exportBtn" class="ghost" title="Download this route in the selected format">${downloadIconSvg} Export</button>
        </span>
        <button id="copyRoute" class="ghost" title="Copy the route systems, one per line">${copyIconSvg} Copy route</button>
        <button id="shareRoute" class="ghost" title="Copy a link that reproduces this route">${shareIconSvg} Share</button>
        <button id="reportIssue" class="ghost quiet" title="Report an issue with this itinerary (opens a pre-filled GitHub issue)">${reportIconSvg} Report issue</button>
      </div>
    </div>
    ${capiAvailable ? `<details class="collapse automation" id="automationBox"${autoSectionOpen() ? " open" : ""}>
      <summary>Automation <span class="automation-hint">· live progress from Frontier</span></summary>
      <div class="automation-body">
        <button id="syncProgress" class="ghost" title="Tick off the waypoints you've already reached, from your current position in Frontier">${syncIconSvg} Update progress</button>
        <label class="autoprog" title="Keep ticking off waypoints as you jump (checks Frontier every 10s, even while you're in game)"><input type="checkbox" id="autoProgress"${autoProgressOn() ? " checked" : ""}> Auto-progress</label>
        <label class="autoprog" title="Copy the next system to your clipboard automatically (turn off if you use an EDMC plugin such as NeutronDancer)"><input type="checkbox" id="autoCopy"${autoCopyOn() ? " checked" : ""}> Auto-copy</label>
        <span id="progStatus" class="tiny"></span>
      </div>
    </details>` : ""}
    <div class="result-cols">
      <div class="tablewrap result-table">
        <table class="responsive-table"><thead><tr>${header}</tr></thead>
        <tbody>${rows}</tbody></table>
      </div>
      ${mapOn() ? routeGalaxyAsideHtml() : ""}
    </div>`;
  updateCompareButton();  // enable + set exact/neutron tooltip for the plotted route
  keepCmp.forEach((e) => $("cmpOut").appendChild(e));
  // A spansh row that landed before our result had no straight line for its
  // efficiency: redraw it now; this also re-marks the winners vs our new row.
  keepCmp.forEach((e) => { if (e._spansh) showSpanshRow(e, e._spansh.title, e._spansh.s); });
  highlightBest();
  // Trigger the neighbors-style refresh glow on the freshly rendered table.
  const tbl = $("out").querySelector(".tablewrap.result-table");
  if (tbl) {
    tbl.classList.remove("is-refreshing");
    void tbl.offsetWidth;
    tbl.classList.add("is-refreshing");
    setTimeout(() => tbl.classList.remove("is-refreshing"), 500);
  }
  // #179: when signed in to Frontier, mark progress from the CMDR's current
  // position on render (silent), and resume auto-polling if it was left on.
  if (capiAvailable) {
    const autoBox = document.getElementById("automationBox");
    if (autoBox) autoBox.addEventListener("toggle", () => localStorage.setItem(AUTO_SECTION_LS, autoBox.open ? "1" : "0"));
    syncProgressFromFrontier({ auto: true });
    if (autoProgressOn()) startProgressPoll(); else stopProgressPoll();
  }
  if (mapOn()) drawRouteGalaxy(r);   // #29: opt-in top-down galaxy slice (beta, off by default)
}

// #29: the experimental map's markup, shared by renderRoute and the opt-out toggle
// (which inserts/removes it live without a full re-plot).
function routeGalaxyAsideHtml() {
  return `<aside class="route-galaxy-aside">
    <div class="route-galaxy-cap">Route map <span class="route-galaxy-exp">experimental</span></div>
    <canvas class="route-galaxy-overview" width="150" height="178" role="img" aria-label="Where this route sits in the whole galaxy, top-down, framed by a box"></canvas>
    <canvas class="route-galaxy" width="280" height="840" role="img" aria-label="This route zoomed on a top-down view of the galaxy, start to destination"></canvas>
  </aside>`;
}

// #29 EXPERIMENT (dev cookie only): the route on a top-down galaxy slice, ZOOMED to
// the route, ROTATED so start->destination runs vertical (destination up), and
// CROPPED to it. The ed3d heightmap and the waypoints share one galactic->canvas
// affine (rotate about the start, scale to fit the rotated bbox, centre it), so the
// backdrop lines up with the dots. Done legs dim; neutron boosts are brighter.
function drawRouteGalaxy(r) {
  const cv = document.querySelector(".route-galaxy");
  if (!cv || !cv.getContext || !r || !Array.isArray(r.jumps)) return;
  const ctx = cv.getContext("2d");
  // Size the strip to the results table: same height as the rows beside it, the
  // column's CSS width, at device resolution (crisp on retina). Fall back to the
  // markup dimensions if the layout isn't measurable yet.
  const aside = cv.closest(".route-galaxy-aside");
  if (aside && aside.offsetParent === null) return;   // hidden (narrow window): don't draw
  const resultCols = cv.closest(".result-cols");
  const twrap = resultCols?.querySelector(".tablewrap");
  const capEl = aside && aside.querySelector(".route-galaxy-cap");
  const dpr = Math.min(window.devicePixelRatio || 1, 2);
  const cssW = (aside && aside.clientWidth) || 150;
  const capH = capEl ? capEl.offsetHeight + 6 : 0;
  // Line the widget up with the table: the zoomed strip spans the table BODY
  // (first row top to last row bottom), and the overview above it ends at the
  // first row (set in the onload). Fall back to a simple stack if the rows
  // aren't measurable yet (first paint).
  const bodyRows = resultCols?.querySelector(".tablewrap.result-table table tbody")?.rows;
  let firstRowTop, tbodyH;
  if (bodyRows && bodyRows.length && resultCols) {
    const rcTop = resultCols.getBoundingClientRect().top;
    const r0 = bodyRows[0].getBoundingClientRect();
    const rN = bodyRows[bodyRows.length - 1].getBoundingClientRect();
    firstRowTop = r0.top - rcTop;
    tbodyH = rN.bottom - r0.top;
  } else {
    firstRowTop = capH + cssW + 8;
    tbodyH = (twrap && twrap.offsetHeight) || 450;
  }
  const cssH = Math.min(Math.max(tbodyH, 160), 8000);
  cv.style.position = "absolute"; cv.style.left = "0"; cv.style.top = firstRowTop + "px";
  cv.style.width = cssW + "px"; cv.style.height = cssH + "px";
  cv.width = Math.round(cssW * dpr); cv.height = Math.round(cssH * dpr);
  const W = cv.width, H = cv.height;
  // Caption sits just above the overview, so the whole widget reads as one block
  // in the gutter rather than a label stranded at the top.
  if (capEl) {
    capEl.style.position = "absolute"; capEl.style.left = "0"; capEl.style.width = cssW + "px";
    capEl.style.top = Math.max(0, firstRowTop - cssW - capH) + "px";
  }
  const SPAN = 104000;                              // ly the heightmap spans
  const CORE = { x: 25.2, z: 25899.97 };           // Sagittarius A* (heightmap centre)
  const legs = r.jumps.filter((j) => j && j.x != null && j.z != null);
  const sc = r.source_coords || {};
  const start = (sc.x != null) ? { x: sc.x, z: sc.z } : (legs[0] || null);
  const end = legs[legs.length - 1];
  if (!start || !end) return;

  // rotate so start->destination runs top-to-bottom, matching the results table
  // (row 0 / start at the top, destination at the bottom): the +PI flips it down.
  const a = Math.atan2(end.x - start.x, end.z - start.z) + Math.PI;
  const ca = Math.cos(a), sa = Math.sin(a);
  const rot = (x, z) => ({ rx: (x - start.x) * ca - (z - start.z) * sa,
                           rz: (x - start.x) * sa + (z - start.z) * ca });
  const all = [{ x: start.x, z: start.z }, ...legs].map((p) => rot(p.x, p.z));
  let minX = Infinity, maxX = -Infinity, minZ = Infinity, maxZ = -Infinity;
  all.forEach((p) => { minX = Math.min(minX, p.rx); maxX = Math.max(maxX, p.rx); minZ = Math.min(minZ, p.rz); maxZ = Math.max(maxZ, p.rz); });
  // Thin vertical slice: zoom to fit the route LENGTH (rotated +z) to the strip
  // height, so a short bubble route fills it instead of floating tiny. The small
  // along-route floor keeps a single-hop plot sane; the width clamp only kicks in
  // for an off-axis dog-leg so it can never overflow the narrow strip.
  const padZ = 0.12;
  const spanX = Math.max(maxX - minX, 40), spanZ = Math.max(maxZ - minZ, 120);
  const zoom = Math.min(H / (spanZ * (1 + 2 * padZ)), W / (spanX * 1.5));
  const rcx = (minX + maxX) / 2, rcz = (minZ + maxZ) / 2;   // rotated bbox centre -> canvas centre
  // galactic (x,z) -> canvas: canvasX = A*x + C*z + E ; canvasY = B*x + D*z + F
  const A = zoom * ca, B = -zoom * sa, C = -zoom * sa, D = -zoom * ca;
  const E = W / 2 - zoom * (ca * start.x - sa * start.z) - zoom * rcx;
  const F = H / 2 + zoom * (sa * start.x + ca * start.z) + zoom * rcz;
  const px = (x, z) => ({ px: A * x + C * z + E, py: B * x + D * z + F });

  const img = new Image();
  img.onload = () => {
    const iw = img.naturalWidth || 256, ih = img.naturalHeight || 256;
    // image pixel (ix,iy) -> galactic: gx = A1*ix + B1 ; gz = A2*iy + B2
    const A1 = SPAN / iw, B1 = CORE.x - SPAN / 2, A2 = -SPAN / ih, B2 = CORE.z + SPAN / 2;
    ctx.clearRect(0, 0, W, H);
    ctx.save();
    // compose image -> canvas and blit the heightmap under the same transform as the dots
    ctx.setTransform(A * A1, B * A1, C * A2, D * A2, A * B1 + C * B2 + E, B * B1 + D * B2 + F);
    ctx.globalAlpha = 0.95; ctx.imageSmoothingEnabled = true; ctx.drawImage(img, 0, 0);
    ctx.restore();
    const pts = [px(start.x, start.z), ...legs.map((j) => px(j.x, j.z))];
    // Progress split: pts[0]=start, pts[k+1]=leg k, so the CMDR's current waypoint
    // is pts[cut]. Travelled path is dimmed; the leg still ahead stays bright.
    const cut = currentProgIdx >= 0 ? Math.min(currentProgIdx + 1, pts.length - 1) : 0;
    ctx.lineJoin = "round"; ctx.lineWidth = 2 * dpr;
    const strokeSeg = (from, to, style) => {
      if (to - from < 1) return;
      ctx.beginPath(); ctx.moveTo(pts[from].px, pts[from].py);
      for (let k = from + 1; k <= to; k++) ctx.lineTo(pts[k].px, pts[k].py);
      ctx.strokeStyle = style; ctx.stroke();
    };
    // Travelled legs read like the ticked checkboxes: black line, green dots.
    strokeSeg(0, cut, "rgba(0,0,0,.85)");                        // travelled (black, like the checkbox)
    strokeSeg(cut, pts.length - 1, "rgba(96,195,255,.9)");       // remaining (bright)
    legs.forEach((j, i) => {                                      // waypoint dots
      const p = px(j.x, j.z);
      const name = j.system ?? (i === legs.length - 1 ? r.destination : null);
      const done = name && doneSet.has(name);
      ctx.beginPath(); ctx.arc(p.px, p.py, (j.neutron_star ? 4 : 2.6) * dpr, 0, Math.PI * 2);
      ctx.fillStyle = done ? "#53d08a" : (j.neutron_star ? "#60c3ff" : "#eaf3ff");   // --ok green when done
      ctx.fill();
    });
    const s = pts[0], d = pts[pts.length - 1];                   // start ring + destination
    ctx.lineWidth = 2.4 * dpr;
    ctx.beginPath(); ctx.arc(s.px, s.py, 7 * dpr, 0, Math.PI * 2); ctx.strokeStyle = "#8fe3ff"; ctx.stroke();
    ctx.beginPath(); ctx.arc(d.px, d.py, 7 * dpr, 0, Math.PI * 2); ctx.fillStyle = "#fa6d00"; ctx.fill();
    // "You are here": highlight the CMDR's current waypoint on top of everything.
    if (currentProgIdx >= 0 && currentProgIdx < legs.length) {
      const p = px(legs[currentProgIdx].x, legs[currentProgIdx].z);
      ctx.beginPath(); ctx.arc(p.px, p.py, 4.5 * dpr, 0, Math.PI * 2); ctx.fillStyle = "#eaf3ff"; ctx.fill();
      ctx.beginPath(); ctx.arc(p.px, p.py, 8.5 * dpr, 0, Math.PI * 2); ctx.lineWidth = 2.4 * dpr; ctx.strokeStyle = "#60c3ff"; ctx.stroke();
    }
    // Overview: the WHOLE galaxy top-down with the SEGMENTS-VIEW rectangle (the
    // exact footprint of the zoomed strip, rotated to match) drawn on it, and a
    // funnel down to that strip, so the detail below reads as "this patch,
    // magnified". Same heightmap and SPAN/CORE mapping as the detail, un-rotated.
    // Its bottom lines up with the first results row (= the strip's top).
    const ov = aside && aside.querySelector(".route-galaxy-overview");
    if (ov && ov.getContext) {
      const octx = ov.getContext("2d");
      const mapPx = Math.round(cssW * dpr);           // square galaxy map
      ov.style.position = "absolute"; ov.style.left = "0";
      ov.style.top = (firstRowTop - cssW) + "px";     // bottom at the first row
      ov.style.width = cssW + "px"; ov.style.height = cssW + "px";
      ov.width = mapPx; ov.height = mapPx;
      const OW = ov.width, OH = ov.height;
      // galactic (x,z) -> overview pixels (whole heightmap fills the square)
      const ox = (x) => (x - CORE.x + SPAN / 2) / SPAN * OW;
      const oy = (z) => (CORE.z + SPAN / 2 - z) / SPAN * OH;
      octx.clearRect(0, 0, OW, OH);
      octx.imageSmoothingEnabled = true; octx.globalAlpha = 0.9;
      octx.drawImage(img, 0, 0, OW, OH); octx.globalAlpha = 1;
      // the route itself, tiny, for context at galaxy scale
      octx.lineWidth = 1.5 * dpr; octx.lineJoin = "round";
      octx.beginPath(); octx.moveTo(ox(start.x), oy(start.z));
      legs.forEach((j) => octx.lineTo(ox(j.x), oy(j.z)));
      octx.strokeStyle = "rgba(96,195,255,.85)"; octx.stroke();
      octx.beginPath(); octx.arc(ox(0), oy(0), 2 * dpr, 0, Math.PI * 2); octx.fillStyle = "#cfe0f5"; octx.fill();   // Sol anchor
      octx.beginPath(); octx.arc(ox(start.x), oy(start.z), 2.4 * dpr, 0, Math.PI * 2); octx.fillStyle = "#8fe3ff"; octx.fill();
      octx.beginPath(); octx.arc(ox(end.x), oy(end.z), 2.4 * dpr, 0, Math.PI * 2); octx.fillStyle = "#fa6d00"; octx.fill();
      // The segments-view rectangle: invert the detail affine at the strip's four
      // canvas corners to get their galactic (x,z), then map onto the overview.
      // This is the rotated viewport the strip actually shows, in true orientation.
      const invDet = A * D - B * C;                   // = -zoom^2
      const inv = (qx, qy) => ({ x: (D * (qx - E) - C * (qy - F)) / invDet,
                                 z: (-B * (qx - E) + A * (qy - F)) / invDet });
      const quad = [inv(0, 0), inv(W, 0), inv(W, H), inv(0, H)]
        .map((g) => ({ px: ox(g.x), py: oy(g.z) }));
      // funnel from the quad's two lowest corners down to the strip (full width)
      const bot = quad.slice().sort((p, q) => q.py - p.py).slice(0, 2).sort((p, q) => p.px - q.px);
      octx.beginPath();
      octx.moveTo(bot[0].px, bot[0].py); octx.lineTo(0, OH); octx.lineTo(OW, OH); octx.lineTo(bot[1].px, bot[1].py); octx.closePath();
      octx.fillStyle = "rgba(250,109,0,.06)"; octx.fill();
      octx.beginPath(); octx.moveTo(bot[0].px, bot[0].py); octx.lineTo(0, OH);
      octx.moveTo(bot[1].px, bot[1].py); octx.lineTo(OW, OH);
      octx.strokeStyle = "rgba(250,109,0,.45)"; octx.lineWidth = 1.2 * dpr; octx.stroke();
      // the rotated rectangle itself
      octx.beginPath(); octx.moveTo(quad[0].px, quad[0].py);
      for (let k = 1; k < 4; k++) octx.lineTo(quad[k].px, quad[k].py);
      octx.closePath();
      octx.fillStyle = "rgba(250,109,0,.10)"; octx.fill();
      octx.strokeStyle = "#fa6d00"; octx.lineWidth = 1.6 * dpr; octx.stroke();
    }
  };
  img.onerror = () => {};
  img.src = "/static/ed3d/textures/heightmap7.jpg";
}

// A dedicated line per spansh tool inside #cmpOut, so the Neutron and Galaxy
// comparisons can show at once without overwriting each other.
// `seq` is the plot the comparison was started for: once a newer plot has
// started, its writes go to a detached element, so a late spansh answer never
// lands next to a different route.
let plotSeq = 0;
function cmpLine(id, seq) {
  if (seq !== plotSeq) return document.createElement("div");
  let host = document.getElementById("cmpOut");
  if (!host) { host = document.createElement("div"); host.id = "cmpOut"; $("out").appendChild(host); }
  let el = document.getElementById(id);
  if (!el) { el = document.createElement("div"); el.id = id; host.appendChild(el); }
  el.dataset.plot = String(seq);
  return el;
}

// Route stats, shared by our summary and the spansh comparison rows (same
// columns, smaller), so the two read side by side. `better` is the direction
// that wins: the best value of each column is marked in blue on every row.
// Neutron jumps has none: more boosts is not better in itself. Labels name the
// quantity; a unit sits with its number, smaller (`unit`), "%" tight to it.
const unit = (u) => `<span class="unit">${u}</span>`;
// Jumps is the hero (big); the neutron/regular split folds into a sub-line under
// it instead of two extra columns. Efficiency is a dev-only metric (demoted).
// Solve time stays: stream viewers specifically call it out.
const STAT_COLS = [
  { k: "jumps", label: "jumps", better: "min", hero: true, show: (v) => fmt(v),
    sub: (a) => (a.neutron != null && a.regular != null) ? `${fmt(a.neutron)} neutron · ${fmt(a.regular)} regular` : "" },
  { k: "ly", label: "distance", better: "min", show: (v) => `${fmt(v)} ${unit("LY")}`, round: 1 },
  { k: "solve", label: "solve time", better: "min", show: (v) => v >= 1000 ? `${fmt(v / 1000, 1)} ${unit("s")}` : `${fmt(v, 0)} ${unit("ms")}` },
  { k: "eff", label: "efficiency", better: "max", dev: true, show: (v) => `${fmt(v * 100, 1)}${unit("%")}`, round: 3 },
];
const visibleStatCols = () => STAT_COLS.filter((c) => !c.dev || isDevMode());
function statCells(v) {
  return visibleStatCols().map((c) => {
    const val = v[c.k];
    const subTxt = c.sub ? c.sub(v) : "";
    const sub = subTxt ? `<em class="stat-sub">${subTxt}</em>` : "";
    const cls = `stat${c.hero ? " stat-hero" : ""}`;
    if (val == null || !Number.isFinite(Number(val))) {
      return `<div class="${cls}"><b>–</b><span>${c.label}</span>${sub}</div>`;
    }
    const n = c.round != null ? Number(Number(val).toFixed(c.round)) : Number(val);
    return `<div class="${cls}" data-k="${c.k}" data-v="${n}"><b>${c.show(val, v)}</b><span>${c.label}</span>${sub}</div>`;
  }).join("");
}
function highlightBest() {
  const rows = [...$("out").querySelectorAll("[data-cmp]")];
  rows.forEach((r) => r.querySelectorAll(".stat.best").forEach((e) => e.classList.remove("best")));
  if (rows.length < 2) return;
  for (const c of STAT_COLS) {
    if (!c.better) continue;
    const cells = rows.map((r) => r.querySelector(`.stat[data-k="${c.k}"]`)).filter(Boolean);
    if (cells.length < 2) continue;
    const vals = cells.map((e) => Number(e.dataset.v));
    const best = c.better === "min" ? Math.min(...vals) : Math.max(...vals);
    if (vals.every((v) => v === best)) continue;  // a tie has no winner
    cells.forEach((e, i) => e.classList.toggle("best", vals[i] === best));
  }
}
// A spansh result as a row under ours: a title line, then the same stat cells.
// Efficiency is ours' definition (straight line / LY flown) over the same
// endpoints; spansh's own "efficiency" is a plotter setting, not a result.
function showSpanshRow(el, title, s) {
  const neutron = s.neutron_jumps != null ? s.neutron_jumps : null;
  const straight = lastOurs ? lastOurs.straight_line_ly : null;
  const link = s.results_url ? ` · <a href="${escapeHtml(s.results_url)}" target="_blank" rel="noopener">open in spansh ↗</a>` : "";
  el._spansh = { title, s };
  el.setAttribute("data-cmp", "");
  el.className = "statrow small";
  el.innerHTML = `<div class="cmp-head">${title}${link}</div>` + statCells({
    jumps: s.total_jumps, neutron, regular: neutron != null ? s.total_jumps - neutron : null,
    ly: s.total_distance_ly,
    eff: straight && s.total_distance_ly ? straight / s.total_distance_ly : null,
    solve: s.duration_s != null ? s.duration_s * 1000 : null,
  });
  highlightBest();
}
// Progress / error text on a spansh line: spans the grid, not a stats row.
function showSpanshMsg(el, html) {
  el._spansh = null;
  el.removeAttribute("data-cmp");
  el.className = "statrow";
  el.innerHTML = `<div class="cmp-head">${html}</div>`;
  highlightBest();
}

// The "vs spansh" button adapts: with a ship imported we compare to spansh's
// fuel-aware Galaxy (exact) Plotter (the real competitor); without one we fall
// back to the range-only Neutron Plotter, which needs no ship. Enabled once a
// route has been plotted.
// Dev-only UI. The spansh comparison is a maintainer bias-check (am I matching
// spansh?), not an end-user feature, so it's hidden unless a dev cookie is set:
// edgisdev=1, or the contraction experimental cookie the maintainer already uses.
function isDevMode() {
  const c = document.cookie || "";
  return c.includes("edgisdev=1") || c.includes("contraction=true");
}
(function gateDevUI() {
  if (isDevMode()) return;
  const cmp = document.getElementById("cmpGalaxy");
  if (cmp) cmp.hidden = true;
})();
function updateCompareButton() {
  const btn = $("cmpGalaxy"); if (!btn) return;
  btn.disabled = !lastQuery;
  btn.title = shipInfo
    ? "Compare to spansh's fuel-aware Galaxy (exact) Plotter"
    : "Compare to spansh's Neutron Plotter (import a ship to compare to the exact Plotter)";
}
function compareVsSpansh() { return shipInfo ? compareGalaxy() : compareSpansh(); }

// spansh Neutron Plotter compare (range-only, no ship needed): the fallback when
// no loadout is imported.
async function compareSpansh() {
  if (!lastQuery) return;
  const { from, to, range, supercharge } = lastQuery;
  $("cmpGalaxy").disabled = true; $("cmpGalaxy").classList.add("querying"); setBusy(true);
  const seq = plotSeq;
  const out = () => cmpLine("cmpNeutron", seq);
  showSpanshMsg(out(), `<span class="tiny">Querying spansh Neutron Plotter… (can take ~10-30 s)</span>`);
  try {
    const res = await fetch(`/spansh/route?from=${encodeURIComponent(from)}&to=${encodeURIComponent(to)}&range=${encodeURIComponent(range)}&efficiency=60&supercharge=${encodeURIComponent(supercharge || 4)}`, { headers: headers(), credentials: "include" });
    if (!res.ok) { showSpanshMsg(out(), `<span class="bad">spansh compare failed (HTTP ${res.status})</span>`); return; }
    const s = await res.json();
    const sc = Number(supercharge || 4);
    const modeTag = sc !== 4 ? ` · supercharge ${sc}x` : "";
    showSpanshRow(out(), `<b>spansh Neutron&nbsp;Plotter</b> <span class="tiny">(efficiency setting 60${modeTag})</span>`, s);
  } catch (e) { showSpanshMsg(out(), `<span class="bad">${escapeHtml(e.message || String(e))}</span>`); }
  finally { $("cmpGalaxy").classList.remove("querying"); updateCompareButton(); setBusy(false); }
}

// Compare against spansh's fuel-aware Galaxy (exact) Plotter. Needs the ship
// build, so it's only reached (via compareVsSpansh) once a loadout is imported.
// spansh now has TWO exact-plotter algorithms (2026-11-20 rework): optimistic
// (anytime A*, the historical comparison) and beam (stronger on the longest
// routes). Query both, sequentially (gentle on spansh), as two labeled rows.
async function compareGalaxy() {
  if (!lastQuery) return;
  const loadout = shipInfo ? activeLoadout() : "";
  const seq = plotSeq;
  if (!loadout) { showSpanshMsg(cmpLine("cmpGalaxy_line_optimistic", seq), `<span class="bad">Import a ship first (the Galaxy Plotter is fuel-aware).</span>`); return; }
  const { from, to } = lastQuery;
  $("cmpGalaxy").disabled = true; $("cmpGalaxy").classList.add("querying"); setBusy(true);
  try {
    for (const algorithm of ["optimistic", "beam"]) {
      if (seq !== plotSeq) return;  // a new plot started: stop querying
      const out = () => cmpLine(`cmpGalaxy_line_${algorithm}`, seq);
      // Blue 60 s progress line: the exact plotter typically takes up to a minute,
      // so give visible feedback. Pure CSS fill (0->100% over 60s).
      showSpanshMsg(out(), `<span class="tiny">Querying spansh Galaxy Plotter (${algorithm})… (can take ~1 min)</span>`
        + `<div class="spansh-bar" title="spansh exact plotter can take up to ~60 s"><div class="spansh-bar-fill"></div></div>`);
      try {
        const res = await fetch("/spansh/galaxy-route", {
          method: "POST", credentials: "include",
          headers: { ...headers(), "Content-Type": "application/json" },
          body: JSON.stringify({ from, to, loadout, cargo: cargoTons(), inject_mult: injectMult(), algorithm }),
        });
        if (!res.ok) {
          const d = (await res.json().catch(() => ({}))).detail;
          showSpanshMsg(out(), `<span class="bad">Galaxy Plotter (${algorithm}) failed: ${escapeHtml(typeof d === "string" ? d : ("HTTP " + res.status))}</span>`);
          continue;
        }
        const s = await res.json();
        showSpanshRow(out(), `<b>spansh Galaxy&nbsp;Plotter</b> <span class="tiny">${algorithm}</span>`, s);
      } catch (e) { showSpanshMsg(out(), `<span class="bad">${escapeHtml(e.message || String(e))}</span>`); }
    }
  } finally { $("cmpGalaxy").classList.remove("querying"); updateCompareButton(); setBusy(false); }
}

// The EDGIS hero mark, IDENTICAL to the header logo: the solid-blue center is
// always on, and the three blades fill with the white->blue (#1294d6) gradient
// and reveal one after another (.is-searching pulses blink-1/2/3 in stagger).
// The gradient/clip IDs are suffixed -q so they can't collide with the header
// logo's own <defs> that live on the same page.
const edgisMarkSvg = `<svg class="q-mark is-searching" viewBox="0 0 32 32" aria-hidden="true" xmlns="http://www.w3.org/2000/svg"><defs><clipPath id="qClip"><path d="m-5.0925-4.878h12.068v11.895h-12.068zm6.174 5.6959a0.19725 0.19725 0 0 0-0.19725-0.19725 0.19725 0.19725 0 0 0-0.19725 0.19725 0.19725 0.19725 0 0 0 0.19725 0.19725 0.19725 0.19725 0 0 0 0.19725-0.19725z"/></clipPath><linearGradient id="qG1" x1=".7491" x2="-.0925" y1="1.0818" y2=".122" gradientTransform="matrix(15.476 0 0 15.476 1.4309 -.37002)" gradientUnits="userSpaceOnUse"><stop stop-color="#fff" offset="0"/><stop stop-color="#1294d6" offset=".84"/></linearGradient><linearGradient id="qG2" x1="1.1779" x2=".87444" y1=".77722" y2="2.0171" gradientTransform="matrix(15.476 0 0 15.476 1.4309 -.37002)" gradientUnits="userSpaceOnUse"><stop stop-color="#fff" offset="0"/><stop stop-color="#1294d6" offset=".84"/></linearGradient><linearGradient id="qG3" x1=".72332" x2="1.9753" y1=".56893" y2=".31996" gradientTransform="matrix(15.476 0 0 15.476 1.4309 -.37002)" gradientUnits="userSpaceOnUse"><stop stop-color="#fff" offset="0"/><stop stop-color="#1294d6" offset=".84"/></linearGradient></defs><path transform="matrix(15.476 0 0 15.476 1.4315 -.40001)" d="m0.87444 2.0171 0.59711-1.2805-0.5873 0.081246 0.27355 0.10095zm-0.96694-1.8951 0.70644 1.2236 0.27031-0.52769-0.2396 0.16618zm2.0678 0.19796-1.4129 4e-8 0.32184 0.49794-0.024115-0.29059z" clip-path="url(#qClip)" fill="#1294d6"/><g stroke-width="15.476"><path class="blink-1" d="m-6.3646e-4 1.5181 10.933 18.936 2.0917-4.0833-1.6164-1.5115z" fill="url(#qG1)"/><path class="blink-2" d="m14.964 30.847 9.2409-19.817-4.5445 0.62868-0.31107 2.191z" fill="url(#qG2)"/><path class="blink-3" d="m32.001 4.5817-21.866 6e-7 2.4904 3.8531 2.1172-0.64411z" fill="url(#qG3)"/></g></svg>`;
// Frontend plotting queue: on a 429 (server shed the solve under heavy load)
// show the user their place in line and auto-retry, rather than failing. A
// manual plot resets the attempt counter; the countdown's auto-retry is plot(true).
let _queueTimer = null, _queueAttempts = 0;
const _QUEUE_MAX_ATTEMPTS = 6;
function clearQueueRetry() { if (_queueTimer) { clearInterval(_queueTimer); _queueTimer = null; } }

// While a solve is in flight (a single POST /route, no server streaming), show the
// real pipeline PHASES on a timer instead of a frozen "Plotting...". A fast corridor
// solve only ever shows the first line; a slow neutron/Oracle solve walks the stages
// (search, thread, fuel), with an elapsed counter so it never looks stuck.
let _plotTimer = null, _plotStart = 0;
const _PLOT_PHASES = [
  { at: 0,  text: "Plotting…" },
  { at: 3,  text: "Searching the neutron highway…" },
  { at: 10, text: "Threading the route…" },
  { at: 24, text: "Checking fuel safety…" },
  { at: 55, text: "Long route, still plotting…" },
];
function renderPlotPhase() {
  const s = Math.floor((Date.now() - _plotStart) / 1000);
  let ph = _PLOT_PHASES[0];
  for (const p of _PLOT_PHASES) if (s >= p.at) ph = p;
  $("out").innerHTML = `<div class="msg plotting"><span class="plot-phase">${ph.text}</span>${s >= 3 ? `<span class="plot-elapsed">${s}s</span>` : ""}</div>`;
}
function startPlotPhases() { _plotStart = Date.now(); renderPlotPhase(); clearInterval(_plotTimer); _plotTimer = setInterval(renderPlotPhase, 1000); }
function stopPlotPhases() { if (_plotTimer) { clearInterval(_plotTimer); _plotTimer = null; } }

async function plot(isRetry = false) {
  if (!isRetry) { _queueAttempts = 0; clearQueueRetry(); }
  await shipImport;
  const from = $("from").value.trim(), to = $("to").value.trim();
  if (!from || !to) { $("out").innerHTML = `<div class="msg warn">Enter both a start and destination system.</div>`; return; }
  const range = $("range").value || "50";
  const supercharge = $("ship").value || "4";
  const companionLs = companionMaxLs();
  // Fuel-aware plotting (POST with the loadout) kicks in once a ship is imported.
  const loadout = shipInfo ? activeLoadout() : "";
  // #170: no SLEFless plotting. A route needs a ship -- prompt to log in (auto-import
  // the in-game ship) or paste a SLEF, and offer a proven demo ship for a quick test.
  if (!loadout) {
    $("out").innerHTML = noShipWarningHtml(); $("out").dataset.noship = "1";
    $("go").disabled = false; setBusy(false);
    return;
  }
  lastQuery = { from, to, range, supercharge, companionLs, inject: injectMult(),
    cargo: cargoTons(), scoop: scoopMaxLs(), loadout };
  plotSeq++;  // comparisons started from now on belong to this plot
  lastOurs = null;  // so a post-failure spansh compare doesn't show a stale "ours"
  $("go").disabled = true; setBusy(true); startPlotPhases();
  try {
    let res;
    if (loadout) {
      res = await fetch("/route", {
        method: "POST", credentials: "include",
        headers: { ...headers(), "Content-Type": "application/json" },
        body: JSON.stringify({
          from, to, range: Number(range), supercharge: Number(supercharge),
          companion_max_ls: companionLs, inject_mult: injectMult(),
          loadout, cargo: cargoTons(),
          scoop_max_ls: scoopMaxLs(),
        }),
      });
    }
    if (res.status === 403) {
      const d = (await res.json()).detail || {};
      // If the backend recognises the caller and their wave just hasn't opened
      // yet, it returns a personalized date; otherwise show the full schedule.
      const schedule = d.your_access_after
        ? ""  // d.message already states the personalized opens-on date in UGT
        : `Rolling out in waves: ${accessSchedule(d)}. All dates are Universal Galactic Time (UGT), i.e. midnight UTC.`;
      $("out").innerHTML = `<div class="msg warn"><b>Early access.</b> ${escapeHtml(d.message || "")} ${schedule} ${d.patreon ? `Join on <a href="${d.patreon}" target="_blank" rel="noopener">Patreon</a>` : ""} or add an access key above.</div>`;
      return;
    }
      if (res.status === 503) { $("out").innerHTML = `<div class="msg warn">Route index is warming up. The Plot button re-enables automatically when it's ready.</div>`; setPlotWarming(true); return; }
    if (res.status === 404) { $("out").innerHTML = `<div class="msg err">${escapeHtml((await res.json()).detail || "System not found.")}</div>`; return; }
    if (res.status === 422) { const d = (await res.json()).detail || {}; $("out").innerHTML = `<div class="msg err">No route: ${escapeHtml(d.error || "")} ${escapeHtml(d.message || "")}</div>`; return; }
    if (res.status === 429) {
      // Server shed the solve under heavy load. Show the queue + auto-retry.
      const d = (await res.json().catch(() => ({}))).detail || {};
      if (++_queueAttempts > _QUEUE_MAX_ATTEMPTS) {
        _queueAttempts = 0;
        $("out").innerHTML = `<div class="msg warn">The plotter is still under heavy load. Please try again in a few minutes.</div>`;
        return;
      }
      const pos = Number(d.position) || 0;
      let left = Math.max(3, Number(d.retry_after) || 10);
      const render = () => { $("out").innerHTML = `<div class="msg warn queue">${edgisMarkSvg}<span class="q-text"><b>Heavy load.</b> You're in the plotting queue${pos ? ` (≈${pos} ahead)` : ""}. Retrying in ${left}s…</span><button type="button" class="linkbtn" id="qCancel">cancel</button></div>`; };
      render();
      clearQueueRetry();
      _queueTimer = setInterval(() => { if (--left <= 0) { clearQueueRetry(); plot(true); } else render(); }, 1000);
      return;
    }
    if (!res.ok) { $("out").innerHTML = `<div class="msg err">Error ${res.status}.</div>`; return; }
    renderRoute(await res.json());
    _queueAttempts = 0;
  } catch (e) { $("out").innerHTML = `<div class="msg err">${escapeHtml(e.message || String(e))}</div>`; }
  finally {
    stopPlotPhases();   // the phase ticker ends with the solve (result/queue/error replaces it)
    // Keep the button disabled if we entered the warming state (503).
    if (!$("go").classList.contains("warming")) $("go").disabled = false;
    setBusy(false);
    // Allow comparing against spansh (exact) after any attempt, including when
    // EDGIS couldn't find a route (spansh often can). Needs a ship.
    updateCompareButton();
    loadStatus();
  }
}

// Delegated clicks: per-row copy, row actions, copy-all, export/share/report.
$("out").addEventListener("click", (e) => {
  const demo = e.target.closest("#demoShip");   // #170: load a proven demo ship + plot
  if (demo) { loadDemoShip(demo); return; }
  const cb = e.target.closest("[data-copy]");   // copy button or the system name itself
  if (cb) { copyText(cb.dataset.copy, cb); return; }
  const act = e.target.closest(".act-btn");
  if (act) {
    const d = act.dataset;
    if (d.act === "lookup") window.open(`/?lookup=${encodeURIComponent(d.name)}`, "_blank");
    else if (d.act === "sysmap") window.open(`/static/sysmap.html?system=${encodeURIComponent(d.name)}`, "_blank");
    else if (d.act === "galmap") window.open(`/static/galaxymap.html?x=${d.x}&y=${d.y}&z=${d.z}&radius=20`, "_blank");
    else if (d.act === "neighbors") window.open(`/?neighbors=${d.x},${d.y},${d.z},20`, "_blank");
    return;
  }
  const copyAll = e.target.closest("#copyRoute");
  if (copyAll && lastOurs) { copyText(routeSystems().join("\n"), copyAll); return; }
  const share = e.target.closest("#shareRoute");
  if (share && lastQuery) { copyText(shareUrl(), share); return; }
  const exportBtn = e.target.closest("#exportBtn");
  if (exportBtn && lastOurs) { downloadRoute(exportFmt); return; }
  const report = e.target.closest("#reportIssue");
  if (report && lastQuery) { openReport(); return; }
  const sync = e.target.closest("#syncProgress");   // #179: pull progress from Frontier now
  if (sync) { syncProgressFromFrontier(); return; }
  const qCancel = e.target.closest("#qCancel");
  if (qCancel) { clearQueueRetry(); _queueAttempts = 0; $("out").innerHTML = `<div class="msg">Plotting cancelled.</div>`; $("go").disabled = false; }
});
// Per-row "done" checkboxes and the export-format picker change on input.
$("out").addEventListener("change", (e) => {
  const box = e.target.closest(".done-box");
  if (box) {
    // Cumulative progress: ticking a row marks everything above it done too (you
    // flew past them); unticking a row clears it and everything below. Operates
    // on the displayed rows in order.
    const applyDone = (b, state) => {
      b.checked = state;
      if (state) doneSet.add(b.dataset.sys); else doneSet.delete(b.dataset.sys);
      b.closest("tr")?.classList.toggle("done", state);
    };
    const boxes = [...$("out").querySelectorAll(".done-box")];
    const idx = boxes.indexOf(box);
    if (box.checked) { for (let k = 0; k <= idx; k++) applyDone(boxes[k], true); }
    else { for (let k = idx; k < boxes.length; k++) applyDone(boxes[k], false); }
    saveDone();
    refreshRouteGalaxy();   // reflect the travelled waypoints on the map
    return;
  }
  const fmt = e.target.closest("#exportFmt");
  if (fmt) {
    exportFmt = fmt.value === "csv" ? "csv" : "json";
    localStorage.setItem("edgis_route_export_fmt", exportFmt);
    return;
  }
  const auto = e.target.closest("#autoProgress");   // #179: keep-ticking toggle
  if (auto) {
    localStorage.setItem(AUTOPROG_LS, auto.checked ? "1" : "0");
    if (auto.checked) { syncProgressFromFrontier(); startProgressPoll(); } else stopProgressPoll();
    return;
  }
  const acopy = e.target.closest("#autoCopy");   // #179: clipboard opt-out (e.g. NeutronDancer users)
  if (acopy) {
    localStorage.setItem(AUTOCOPY_LS, acopy.checked ? "1" : "0");
    if (!acopy.checked) pendingCopySys = null;   // drop any queued write
    return;
  }
  const mapT = e.target.closest("#routeMapToggle");   // #29: experimental map opt-out
  if (mapT) {
    localStorage.setItem(ROUTEMAP_LS, mapT.checked ? "1" : "0");
    const cols = $("out").querySelector(".result-cols");
    const aside = cols && cols.querySelector(".route-galaxy-aside");
    if (mapT.checked) {
      if (cols && !aside) { cols.insertAdjacentHTML("beforeend", routeGalaxyAsideHtml()); drawRouteGalaxy(lastOurs); }
    } else if (aside) { aside.remove(); }
  }
});

// Mouse wheel over a FOCUSED number option steps it (Shift: x10), within
// min/max. Only when focused: otherwise wheeling past the field while reading
// the page silently changed values (reported by users). Unfocused, we bail
// before preventDefault so the page scrolls normally and the value is left
// alone. The value moves on every notch; "change" (which saves, and re-reads
// the ship for cargo) fires once the wheel stops, so a fast scroll doesn't send
// a request per notch.
["range", "companionLs", "scoopLs", "cargo"].forEach((id) => {
  const el = $(id);
  let changeTimer;
  el.addEventListener("wheel", (e) => {
    if (el.readOnly || el.disabled) return;
    if (document.activeElement !== el) return;  // focus-gated: don't steal page scroll
    const dir = Math.sign(e.deltaY || e.deltaX);  // Shift+wheel scrolls X in some browsers
    if (!dir) return;
    e.preventDefault();
    const step = Number(el.step) || 1;
    const decimals = (String(el.step).split(".")[1] || "").length;
    let v = (Number(el.value) || 0) - dir * step * (e.shiftKey ? 10 : 1);
    if (el.min !== "") v = Math.max(Number(el.min), v);
    if (el.max !== "") v = Math.min(Number(el.max), v);
    el.value = v.toFixed(decimals);
    el.dispatchEvent(new Event("input", { bubbles: true }));
    clearTimeout(changeTimer);
    changeTimer = setTimeout(() => el.dispatchEvent(new Event("change", { bubbles: true })), 350);
  }, { passive: false });
});

$("go").addEventListener("click", plot);
$("cmpGalaxy").addEventListener("click", compareVsSpansh);
$("importShip").addEventListener("click", addPastedShip);
$("importCurrentShip").addEventListener("click", importCurrentShip);
$("pasteShip").addEventListener("click", () => setPasteOpen($("pastePanel").hidden));
$("cancelPaste").addEventListener("click", () => setPasteOpen(false));
$("clearAllShips").addEventListener("click", clearAllShips);
// The card's "Clear ship" button (rendered dynamically).
$("shipCard").addEventListener("click", (ev) => {
  if (ev.target.closest("#deselectShip")) clearShip();
});
// Use, rename or remove a stored ship (rows are rendered dynamically).
// Clicking the active ship again deselects it.
$("shipLibrary").addEventListener("click", (ev) => {
  const pick = ev.target.closest(".ship-pick");
  const del = ev.target.closest(".ship-del");
  const ren = ev.target.closest(".ship-ren");
  if (ren) { renameShip(Number(ren.dataset.i)); return; }
  if (pick) {
    const i = Number(pick.dataset.i);
    if (i === activeShip()) clearShip(); else switchShip(i);
  } else if (del) {
    const i = Number(del.dataset.i);
    const ships = loadShips();
    const active = activeShip();
    ships.splice(i, 1); saveShips(ships);
    if (i === active) { clearShip(); return; }
    if (active > i) setActiveShip(active - 1);
    renderShips();
  }
});
// Recommended exploration builds (Pilots Trade Network), below "Your ships".
// Lazy: the SLEF list (~60 KB) is fetched once, on first expand. Clicking a
// build adds it to the stored ships and makes it active -- the exact same path
// as pasting its SLEF (fetchShipSummary validates, rememberShip dedupes by
// shipKey, so re-adding an already-stored build just re-activates it).
// recoBuilds/recoBusy are declared with the ship store (renderShips runs early).
function renderRecoList() {
  const el = $("recoList");
  if (!el || recoBuilds === null) return;
  if (!recoBuilds.length) {
    el.innerHTML = `<li class="ship-empty tiny">Could not load the builds. Try again later.</li>`;
    return;
  }
  const have = new Set(loadShips().map(s => shipKey(s.loadout)));
  el.innerHTML = recoBuilds.map((b, i) => {
    const stored = have.has(shipKey(b.loadout));
    const tip = stored ? "Already in your ships: click to make it active"
                       : "Add to your ships and make it active";
    return `<li class="ship-row">`
      + `<button type="button" class="reco-pick ship-pick" data-i="${i}"${recoBusy ? " disabled" : ""} title="${tip}">`
      + `<span class="ship-row__name">${escapeHtml(b.type)}${stored ? `<span class="reco-have">stored</span>` : ""}</span>`
      + `<span class="ship-row__sub">${fmt(b.range, 1)} LY full tank</span>`
      + `</button></li>`;
  }).join("");
}
$("recoBuilds").addEventListener("toggle", async () => {
  if (!$("recoBuilds").open || recoBuilds !== null) return;
  $("recoList").innerHTML = `<li class="ship-empty tiny">Loading builds…</li>`;
  try {
    const r = await fetch("/static/assets/ptn_builds.json");
    if (!r.ok) throw new Error(String(r.status));
    const d = await r.json();
    recoBuilds = (d.builds || []).map(b =>
      ({ type: b.type, range: b.range, loadout: JSON.stringify(b.slef) }));
  } catch (e) {
    recoBuilds = [];
  }
  renderRecoList();
});
$("recoList").addEventListener("click", async (ev) => {
  const pick = ev.target.closest(".reco-pick");
  if (!pick || recoBusy || !recoBuilds) return;
  const b = recoBuilds[Number(pick.dataset.i)];
  if (!b) return;
  recoBusy = true;
  renderRecoList();
  try {
    const err = await addShip(b.loadout);
    if (err) $("shipInfo").innerHTML = `<span class="bad">${escapeHtml(err)}</span>`;
  } finally {
    recoBusy = false;
    renderRecoList();  // addShip re-rendered on success; this clears the busy state on error too
  }
});
// Swap departure and arrival, then re-plot if both are set (tester: "to go back
// I have to retype the systems").
$("swapFromTo").addEventListener("click", () => {
  const f = $("from").value;
  $("from").value = $("to").value;
  $("to").value = f;
  resolveField("from", { final: true }); resolveField("to", { final: true });
  if ($("from").value.trim() && $("to").value.trim()) plot();
});
[$("from"), $("to"), $("range")].forEach(el => el.addEventListener("keydown", e => { if (e.key === "Enter") plot(); }));
// Lazy init: defer the network calls (/route/status, /auth/me, remembered-ship
// /route/ship) and URL-param prefill until the Route tab is first opened, so
// they don't fire on every index page load. The index calls this when the route
// panel activates (and on load if ?tool=route).
let _routeInited = false;
let statusLoad = Promise.resolve();
window.edgisInitRoutePanel = function () {
  if (_routeInited) return;
  _routeInited = true;
  const q = new URLSearchParams(location.search);
  const from = q.get("from"); if (from) $("from").value = from;
  const to = q.get("to"); if (to) $("to").value = to;
  if (from) resolveField("from", { final: true });
  if (to) resolveField("to", { final: true });
  const range = q.get("range"); if (range) $("range").value = range;
  const supercharge = q.get("supercharge");
  if (supercharge) { $("ship").value = supercharge; localStorage.setItem(SHIP_LS, supercharge); }
  const cargo = q.get("cargo");
  if (cargo != null && cargo !== "") { $("cargo").value = cargo; localStorage.setItem(CARGO_LS, String(cargoTons())); }
  const cml = q.get("companion_max_ls");
  if (cml != null && cml !== "") { $("companionLs").value = cml; localStorage.setItem(COMPANION_LS, String(companionMaxLs())); }
  const sml = q.get("scoop_max_ls");
  if (sml != null && sml !== "") { $("scoopLs").value = sml; localStorage.setItem(SCOOP_LS, String(scoopMaxLs())); }
  const inj = q.get("inject_mult");
  if (inj != null && inj !== "") { setInjectMult(inj); localStorage.setItem(INJECT_MULT, String(injectMult())); }
  if (activeLoadout()) { importShip(); }
  statusLoad = loadStatus();
  // A shared link (from + to both present) plots straight away, once the stored
  // ship (if any) is imported. With a usable ship, the ship sets range and
  // supercharge (it is what you fly); without one, the link's values apply.
  if (from && to) {
    shipImport.finally(() => {
      if (!shipInfo) {
        if (range) $("range").value = range;
        if (supercharge) $("ship").value = supercharge;
      }
      plot();
    });
  }
};

// The lookup card's "Plot route" tile: set the destination, keep the start, and
// plot straight away once a start is known (typed, or the CMDR's current system
// from CAPI, which lands after the status fetch). Not while warming up or busy.
window.edgisSetRouteDestination = async function (name) {
  $("to").value = name;
  resolveField("to", { final: true });
  await statusLoad;
  await startPrefill;
  if ($("to").value.trim() !== name) return;  // changed meanwhile
  if ($("from").value.trim() && !$("go").disabled) plot();
};

// The index's init is a deferred module that runs BEFORE this (deferred) script,
// so for a deep/shared link (?tool=route&from=...) it activates the panel but
// calls window.edgisInitRoutePanel before it exists -> no prefill. Self-init
// here if the URL already requests the route tool (idempotent via _routeInited).
if (new URLSearchParams(location.search).get("tool") === "route") {
  window.edgisInitRoutePanel();
}
})();
