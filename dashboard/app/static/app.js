"use strict";
const $ = id => document.getElementById(id);
const SRC = {satellite: "#338ced", tower: "#e76624", citizen: "#00a888"};
const CAUSE = {human: "#338ced", lightning: "#e76624", unknown: "#00a888"};
const MONTHS = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
const HEAT = ["#1c222b", "#4a2616", "#8a3a14", "#c9551c", "#f28a3c", "#ffd08a"];
const INK = "#e9edf2", MUTE = "#8e9aa8", LINE = "#262e38";
let me = null, drill = {}, charts = {};

const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const fmt = (v, d = 0) => v == null ? "n/a" : Number(v).toLocaleString("en-US", {maximumFractionDigits: d, minimumFractionDigits: d});
const pct = v => v == null ? "n/a" : fmt(100 * v, 1) + " %";

async function api(url, opts) {
  const r = await fetch(url, opts);
  if (r.status === 401 && url !== "/api/login") { showLogin(); throw new Error("signed out"); }
  const body = await r.json().catch(() => ({}));
  if (!r.ok) throw new Error(body.detail || r.statusText);
  return body;
}
function fail(e) { if (e.message !== "signed out") { $("error").textContent = e.message; $("error").hidden = false; } }

function chart(id, option) {
  if (!charts[id]) charts[id] = echarts.init($(id), null, {renderer: "canvas"});
  charts[id].setOption(Object.assign({backgroundColor: "transparent", animationDuration: 300,
    textStyle: {color: MUTE, fontFamily: "system-ui"}}, option), true);
  return charts[id];
}
const tip = extra => Object.assign({backgroundColor: "#0d1116", borderColor: LINE, textStyle: {color: INK}, confine: true}, extra);
const axis = extra => Object.assign({axisLine: {lineStyle: {color: LINE}}, splitLine: {lineStyle: {color: LINE}}, axisLabel: {color: MUTE}}, extra);
const table = (head, rows) => `<table><tr>${head.map(h => `<th>${h}</th>`).join("")}</tr>${
  rows.map(r => `<tr>${r.map(c => `<td>${c}</td>`).join("")}</tr>`).join("")}</table>`;
const card = (label, value, note) => `<div class="kpi"><span>${label}</span><b>${value}</b><span>${note}</span></div>`;

function showLogin() { $("login").hidden = false; $("app").hidden = true; }

function options(id, label, values, text = v => v) {
  $(id).innerHTML = `<option value="">${label}: all</option>` +
    values.map(v => `<option value="${esc(v)}">${esc(text(v))}</option>`).join("");
}

async function start() {
  try { me = await api("/api/me"); } catch (e) { if (e.message !== "signed out") { $("app").hidden = false; fail(e); } return; }
  $("login").hidden = true; $("app").hidden = false; $("error").hidden = true;
  $("who").textContent = `${me.name} | ${me.role} | ${me.scope ? me.scope.join(", ") : "all districts"}`;
  $("govTab").hidden = me.role !== "governance";
  options("f_year", "Year", me.years); options("f_month", "Month", MONTHS.map((_, i) => i + 1), m => MONTHS[m - 1]);
  options("f_cause", "Cause", me.causes); options("f_source", "Source", me.sources);
  options("f_vegetation", "Vegetation", me.vegetation);
  drill = {}; page("analytics");
}

function page(name) {
  document.querySelectorAll("nav button").forEach(b => b.classList.toggle("on", b.dataset.page === name));
  $("analytics").hidden = name !== "analytics"; $("governance").hidden = name !== "governance";
  (name === "analytics" ? loadAnalytics() : loadGovernance()).catch(fail);
}

async function loadAnalytics() {
  const q = new URLSearchParams(drill);
  for (const k of ["year", "month", "cause", "source", "vegetation"]) if ($("f_" + k).value) q.set(k, $("f_" + k).value);
  const d = await api("/api/analytics?" + q);
  $("error").hidden = true;
  const k = d.kpis;
  $("kpis").innerHTML = card("Fire events", fmt(k.events), "additive") +
    card("Burned area", fmt(k.burned_ha) + " ha", "additive") +
    card("Mean intervention delay", fmt(k.mean_delay_min, 2) + " min", "sum of delays / events; non-additive") +
    card("Detected by satellite", pct(k.satellite_share), "ratio of counts") +
    card("Delay over 60 min", pct(k.late_share), "service-level breach");
  $("crumbs").innerHTML = (drill.governorate || drill.district) ?
    `Location: ${esc(drill.district || drill.governorate)} <button id="up">Back</button>` : "";
  if ($("up")) $("up").onclick = () => { delete drill[drill.district ? "district" : "governorate"]; loadAnalytics().catch(fail); };

  const x = d.series.map(r => `${r.event_year}-${String(r.event_month).padStart(2, "0")}`);
  const line = (id, values, color, unit) => chart(id, {tooltip: tip({trigger: "axis", valueFormatter: v => fmt(v) + " " + unit}),
    grid: {left: 60, right: 14, top: 12, bottom: 28}, xAxis: axis({type: "category", data: x}), yAxis: axis({type: "value"}),
    series: [{type: "line", data: values, showSymbol: x.length < 25, symbolSize: 8, lineStyle: {width: 2, color},
      itemStyle: {color}, areaStyle: {color, opacity: .12}}]});
  line("c_events", d.series.map(r => r.events), "#338ced", "events");
  line("c_area", d.series.map(r => r.burned_centiha / 100), "#e76624", "ha");

  chart("c_donut", {tooltip: tip({trigger: "item", formatter: p => `${p.name}: ${fmt(p.value)} events (${p.percent} %)`}),
    legend: {bottom: 0, textStyle: {color: MUTE}},
    series: [{type: "pie", radius: ["50%", "72%"], center: ["50%", "44%"], itemStyle: {borderColor: "#151a21", borderWidth: 2},
      label: {color: INK, formatter: "{d} %"},
      data: d.donut.map(r => ({name: r.detection_source, value: r.events, itemStyle: {color: SRC[r.detection_source]}}))}]});

  chart("c_hist", {tooltip: tip({trigger: "axis", valueFormatter: v => fmt(v) + " events"}),
    grid: {left: 60, right: 10, top: 10, bottom: 36},
    xAxis: axis({type: "category", name: "minutes", nameLocation: "middle", nameGap: 24,
      data: d.hist.map(r => r.bin_min === 180 ? "180+" : `${r.bin_min}`)}), yAxis: axis({type: "value"}),
    series: [{type: "bar", barCategoryGap: "8%", data: d.hist.map(r => r.events), itemStyle: {color: "#9887ef"}}]});

  const cells = d.grid, max = Math.max(1, ...cells.map(c => c.events));
  const lons = cells.map(c => c.lon), lats = cells.map(c => c.lat);
  chart("c_map", {tooltip: tip({formatter: p => `cell ${p.value[1]} N, ${p.value[0]} E<br>${fmt(p.value[2])} events<br>${fmt(p.value[3] / 100)} ha<br>mean delay ${fmt(p.value[4] / p.value[2], 1)} min`}),
    grid: {left: 52, right: 90, top: 10, bottom: 38},
    xAxis: axis({type: "value", name: "longitude E", nameLocation: "middle", nameGap: 26, min: Math.floor(Math.min(...lons) * 2) / 2, max: Math.ceil((Math.max(...lons) + .05) * 2) / 2, splitLine: {show: false}}),
    yAxis: axis({type: "value", name: "latitude N", min: Math.floor(Math.min(...lats) * 2) / 2, max: Math.ceil((Math.max(...lats) + .05) * 2) / 2, splitLine: {show: false}}),
    visualMap: {min: 0, max, dimension: 2, right: 0, top: "middle", calculable: false, text: [fmt(max), "0"], inRange: {color: HEAT.slice(1)}, textStyle: {color: MUTE}},
    series: [{type: "custom", encode: {x: 0, y: 1}, data: cells.map(c => [c.lon, c.lat, c.events, c.burned_centiha, c.delay_sum_min]),
      renderItem: (params, a) => { const p0 = a.coord([a.value(0), a.value(1)]), p1 = a.coord([a.value(0) + .05, a.value(1) + .05]);
        return {type: "rect", shape: {x: p0[0], y: p1[1], width: Math.max(1, p1[0] - p0[0] - 1), height: Math.max(1, p0[1] - p1[1] - 1)}, style: {fill: a.visual("color")}}; }}]});

  const level = d.hierarchy.level;
  const rows = d.hierarchy.rows.slice().sort((a, b) => a.burned_centiha - b.burned_centiha);
  $("hTitle").textContent = `Burned area by ${level}`;
  $("hHint").textContent = level === "parcel" ? "hectares" : "hectares; click a bar to drill down";
  $("hNote").textContent = level === "parcel" ? "Top 15 parcels. Filters: year, location." : "";
  const h = chart("c_hier", {tooltip: tip({trigger: "item", formatter: p => { const r = rows[p.dataIndex];
      return `${esc(r.label)}<br>${fmt(r.burned_centiha / 100)} ha<br>${fmt(r.events)} events<br>mean delay ${fmt(r.delay_sum_min / r.events, 1)} min`; }}),
    grid: {left: 100, right: 30, top: 6, bottom: 26}, xAxis: axis({type: "value"}),
    yAxis: axis({type: "category", data: rows.map(r => r.label)}),
    series: [{type: "bar", data: rows.map(r => r.burned_centiha / 100), itemStyle: {color: "#e76624", borderRadius: [0, 4, 4, 0]}}]});
  h.off("click");
  if (level !== "parcel") h.on("click", p => { drill[level] = rows[p.dataIndex].key; loadAnalytics().catch(fail); });

  const hmax = Math.max(1, ...d.heat.map(r => r.events));
  chart("c_heat", {tooltip: tip({formatter: p => `${MONTHS[p.value[1]]}, ${p.value[0]}:00<br>${fmt(p.value[2])} events`}),
    grid: {left: 44, right: 90, top: 6, bottom: 38},
    xAxis: axis({type: "category", name: "hour of day", nameLocation: "middle", nameGap: 26, data: [...Array(24).keys()]}),
    yAxis: axis({type: "category", data: MONTHS, inverse: true}),
    visualMap: {min: 0, max: hmax, right: 0, top: "middle", text: [fmt(hmax), "0"], inRange: {color: HEAT}, textStyle: {color: MUTE}},
    series: [{type: "heatmap", data: d.heat.map(r => [r.event_hour, r.event_month - 1, r.events]), itemStyle: {borderColor: "#151a21", borderWidth: 1}}]});

  const vegs = [...new Set(d.causeveg.map(r => r.vegetation_type))].sort();
  chart("c_veg", {tooltip: tip({trigger: "axis", axisPointer: {type: "shadow"}, valueFormatter: v => fmt(v) + " ha"}),
    legend: {bottom: 0, textStyle: {color: MUTE}}, grid: {left: 100, right: 20, top: 6, bottom: 50},
    xAxis: axis({type: "value"}), yAxis: axis({type: "category", data: vegs}),
    series: Object.keys(CAUSE).map(c => ({name: c, type: "bar", stack: "a", itemStyle: {color: CAUSE[c], borderColor: "#151a21", borderWidth: 1},
      data: vegs.map(v => { const r = d.causeveg.find(z => z.vegetation_type === v && z.cause === c); return r ? r.burned_centiha / 100 : 0; })}))});

  $("q19").innerHTML = table(["Rank", "District", "Governorate", "Sum of delays (min)", "Events", "Mean delay (min)",
      "Satellite share", "Gap to national (min)", "from source mix", "within same source"],
    d.q19.map((r, i) => [me.scope ? "-" : i + 1, esc(r.district_id), esc(r.governorate_name), fmt(r.delay_sum_min), fmt(r.events),
      fmt(r.mean_delay_min, 2), pct(r.satellite_share), fmt(r.mean_delay_min - r.national_mean_min, 2),
      fmt(r.mix_effect_min, 2), fmt(r.within_effect_min, 2)]));
  $("lineage").innerHTML = table(["Gold table", "Spark job", "Run id", "Produced (UTC)", "Rows"],
    d.lineage.map(r => [esc(r.table_name), esc(r.job), esc(r.run_id), esc(r.produced_at.slice(0, 19).replace("T", " ")), fmt(r.rows)]));
}

async function loadGovernance() {
  const g = await api("/api/governance");
  $("error").hidden = true;
  const s = g.summary[0] || {}, c = g.cluster, mrBad = g.mr.filter(r => !r.match).length;
  const flag = ok => ok ? '<span class="ok">PASS</span>' : '<span class="err">FAIL</span>';
  $("gkpis").innerHTML =
    card("Lines staged", fmt(s.staged), "last run " + esc((s.run_at || "").slice(0, 19).replace("T", " "))) +
    card("Loaded", fmt(s.loaded), "staged = loaded + rejected " + flag(s.reconciled)) +
    card("Rejected", fmt(s.rejected), "reject rate at most 1 % " + flag(s.reject_rate_ok)) +
    card("Live DataNodes", c.available ? fmt(c.live) : "n/a", c.available ? `dead ${c.dead}, under-replicated ${c.under_replicated}` : esc(c.note)) +
    card("HDFS used", c.available ? fmt(c.used_bytes / 1e6) + " MB" : "n/a", c.available ? `of ${fmt(c.total_bytes / 1e9, 1)} GB` : "") +
    card("MapReduce check", g.mr.length ? (mrBad ? "FAIL" : "MATCH") : "not run", `${g.mr.length - mrBad} of ${g.mr.length} districts equal`);
  const rules = g.rules.slice().sort((a, b) => b.rule_order - a.rule_order);
  chart("c_rules", {tooltip: tip({trigger: "item", valueFormatter: v => fmt(v) + " lines"}), grid: {left: 140, right: 44, top: 6, bottom: 24},
    xAxis: axis({type: "value"}), yAxis: axis({type: "category", data: rules.map(r => r.reason)}),
    series: [{type: "bar", label: {show: true, position: "right", color: INK}, data: rules.map(r => r.rejected_lines), itemStyle: {color: "#9887ef", borderRadius: [0, 4, 4, 0]}}]});
  chart("c_zones", {tooltip: tip({trigger: "item", valueFormatter: v => fmt(v, 1) + " MB"}), grid: {left: 80, right: 50, top: 6, bottom: 24},
    xAxis: axis({type: "value"}), yAxis: axis({type: "category", inverse: true, data: g.zones.map(z => z.zone)}),
    series: [{type: "bar", label: {show: true, position: "right", color: INK, formatter: p => fmt(p.value, 1)}, data: g.zones.map(z => z.bytes / 1e6), itemStyle: {color: "#338ced", borderRadius: [0, 4, 4, 0]}}]});
  $("checks").innerHTML = table(["Check", "Violations", "Result"], g.checks.map(r => [esc(r.check_name), fmt(r.violations), flag(r.passed)]));
  $("runs").innerHTML = table(["Job", "Started (UTC)", "Duration (s)", "Rows out", "Master"],
    g.runs.map(r => [esc(r.job), esc(r.started_at.slice(0, 19).replace("T", " ")), fmt(r.duration_s), fmt(r.rows_out), esc(r.master)]));
  $("stats").innerHTML = g.stats.length ? table(["Container", "CPU", "Memory", "Taken"],
    g.stats.map(r => [esc(r.name), esc(r.cpu), esc(r.mem), esc(r.at)])) : "<small>Run scripts/stats_snapshot.sh on the host.</small>";
  const k = g.cost;
  $("cost").innerHTML = table(["Item", "Calculation", "EUR / month"], [
    ["Storage", `${fmt(k.storage_tb, 5)} TB x 20`, fmt(k.storage_eur, 2)],
    ["Scan, 30 runs", `${fmt(k.scan_tb, 4)} TB x 5`, fmt(k.scan_eur, 2)],
    ["3 nodes always on", "3 x 730 h x 0.25", fmt(k.nodes_always_on_eur, 2)],
    ["3 nodes, 1 h per day", "3 x 30 h x 0.25", fmt(k.nodes_per_job_eur, 2)],
    ["<b>Total, always on</b>", "", `<b>${fmt(k.total_always_on_eur, 2)}</b>`],
    ["<b>Total, per job</b>", "", `<b>${fmt(k.total_per_job_eur, 2)}</b>`]]);
  $("mr").innerHTML = table(["District", "Spark events", "Wordcount", "Custom job", "Spark centi-ha", "MR centi-ha", ""],
    g.mr.map(r => [esc(r.district_id), fmt(r.spark_events), fmt(r.wc_events), fmt(r.mr_events), fmt(r.spark_centiha), fmt(r.mr_centiha), flag(r.match)]));
  $("charge").innerHTML = table(["District", "Events", "Share", "EUR / month"], g.chargeback.map(r => [esc(r.district_id), fmt(r.events), pct(r.share), fmt(r.eur_month, 2)]));
  $("access").innerHTML = table(["Time", "User", "Role", "Action", "Result"], g.access.map(r => [esc(r.ts), esc(r.user), esc(r.role || "-"), esc(r.action), r.ok ? '<span class="ok">allowed</span>' : '<span class="err">refused</span>']));
  $("accounts").innerHTML = table(["User", "Role", "District rows"], g.accounts.map(a => [esc(a.user), esc(a.role), esc(a.districts)]));
  Object.values(charts).forEach(x => x.resize());
}

$("loginForm").onsubmit = async e => {
  e.preventDefault(); $("loginError").textContent = "";
  try { await api("/api/login", {method: "POST", headers: {"Content-Type": "application/json"},
      body: JSON.stringify({username: $("u").value, password: $("p").value})}); $("p").value = ""; await start(); }
  catch (err) { $("loginError").textContent = err.message; }
};
$("logout").onclick = async () => { await api("/api/logout", {method: "POST"}); showLogin(); };
document.querySelectorAll("nav button").forEach(b => b.onclick = () => page(b.dataset.page));
document.querySelectorAll(".filters select").forEach(s => s.onchange = () => loadAnalytics().catch(fail));
window.addEventListener("resize", () => Object.values(charts).forEach(c => c.resize()));
start();
