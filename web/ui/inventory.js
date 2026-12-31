import {
  $, applyDates, atText, businessDay, chooseSite, clearPlot, connection, notice, num,
  placeholder, plot, plus, rangeOf, renderTable, requestApi, saveSite, valueText
} from "./common.js";

const pages = {
  overview: ["耗材库存", "查看各物料实时余额、集中领用提醒与消耗成本分析。"],
  metrics: ["库存指标", "按站点和业务日期查询十项耗材库存指标。"],
  events: ["库存流水", "按流水号、物料与类型追溯原始收发记录。"]
};
const metrics = [
  ["当前库存余额", "按站点和物料累加期初及收发数量，独立于日期筛选。", "sku unit qty burst_limit as_of"],
  ["集中领用提醒", "每 5 分钟滚动窗口汇总同站同物料领用量，严格超过阈值触发提醒。", "win_start sku unit used_qty burst_limit as_of"],
  ["日消耗量", "按业务日与物料仅汇总正常领用（USE）数量。", "business_day sku unit used_qty"],
  ["补货间隔", "按物料计算相邻两次到货（RECEIPT）的平均间隔天数。", "sku unit gap_n gap_days"],
  ["损耗率", "按物料计算报损量占正常领用与报损之和的百分比。", "sku unit used_qty loss_qty loss_pct"],
  ["盘点偏差", "按物料汇总盘点调整（ADJUST）数量的绝对值累计。", "sku unit adjust_n abs_delta"],
  ["缺货时长", "从库存归零到下次转正的累计分钟数，未补货计至查询截止。", "sku unit stockout_n stockout_min unrecovered"],
  ["库存覆盖天数", "期末余额除以截止日前 7 个完整日平均领用量，不足 7 日返回空。", "sku unit ending_qty avg_daily_use cover_days"],
  ["领用成本", "按正常领用量与当笔标准单价核算金额（元）。", "sku unit used_qty cost"],
  ["高频小批补货", "按物料统计低于标准补货批量（batch_qty）的到货次数。", "sku unit batch_qty receipt_n small_receipts_n"]
];
const labels = {
  sku: "物料", unit: "单位", qty: "当前余额", burst_limit: "5 分阈值", as_of: "业务时刻",
  win_start: "窗口开始", used_qty: "领用量", business_day: "业务日期", gap_n: "间隔样本",
  gap_days: "平均间隔（天）", loss_qty: "报损量", loss_pct: "损耗率", adjust_n: "盘点次数",
  abs_delta: "绝对偏差累计", stockout_n: "缺货次数", stockout_min: "缺货时长（分）",
  unrecovered: "期末未恢复", ending_qty: "期末余额", avg_daily_use: "近 7 日均领用",
  cover_days: "覆盖天数", cost: "领用成本（元）", batch_qty: "标准批量", receipt_n: "总到货次数",
  small_receipts_n: "小批补货次数", event_time: "记账时间", kind: "流水类型",
  qty_delta: "数量变动", unit_cost: "标准单价（元）", txn_id: "流水号"
};
const skus = { DET: "DET · 洗涤剂", BAG: "BAG · 垃圾袋", PAD: "PAD · 清洁垫" };
const kinds = { OPEN: "期初", RECEIPT: "到货", USE: "领用", LOSS: "报损", ADJUST: "盘点" };
const txnFields = ["event_time", "sku", "kind", "qty_delta", "unit_cost", "txn_id"];
const metricId = number => "INV-" + String(number).padStart(2, "0");
const app = { site: "", range: null, drill: null, cursors: [null], next: null };
let controller;
let busy = false;

function formatCell(field, value) {
  if (value == null) return "—";
  if (field === "sku" && skus[value]) return skus[value];
  if (field === "kind" && kinds[value]) return kinds[value];
  if (field === "unrecovered") return Number(value) ? "是" : "否";
  if (["cost", "unit_cost"].includes(field)) return Number(value).toFixed(2);
  if (field === "qty_delta") return (Number(value) > 0 ? "+" : "") + num(value);
  return valueText(field, value);
}

function table(id, rows, fields, onDetail, overrides = {}) {
  renderTable($(id), rows, fields, {
    labels: { ...labels, ...overrides },
    format: formatCell,
    onDetail
  });
}

function pageName() {
  const name = location.hash.slice(1);
  return Object.hasOwn(pages, name) ? name : "overview";
}

function queryMetric(number, signal, extra = {}) {
  return requestApi(
    "metrics/" + metricId(number),
    { ...app.range, site_id: app.site, ...extra },
    signal
  );
}

function renderLiveCards(balRes, burstRes) {
  const rows = balRes.rows;
  const sumQty = rows.reduce((s, r) => s + Number(r.qty), 0);
  $("totalQty").textContent = rows.length ? num(sumQty) : "—";
  const parts = rows.map(r => r.sku + " " + num(r.qty) + r.unit);
  $("balanceDetail").textContent = rows.length
    ? parts.join(" · ") + "（" + atText(balRes.as_of).slice(5, 16) + "）"
    : "等待站点各物料余额快照";

  $("burstCount").textContent = num(burstRes.rows.length);
  const lastBurst = burstRes.rows.at(-1);
  $("burstTime").textContent = lastBurst
    ? "最新 " + lastBurst.sku + " · " + atText(lastBurst.as_of).slice(5, 16)
    : "所选时段暂无超阈值窗口";

  plot("balanceChart", rows, {
    color: ["#d97706", "#94a3b8"],
    tooltip: { trigger: "axis" },
    legend: { top: 0, right: 8 },
    grid: { top: 36, bottom: 38, left: 42, right: 18 },
    xAxis: { type: "category", data: rows.map(r => skus[r.sku] || r.sku) },
    yAxis: { type: "value", min: 0, minInterval: 1 },
    series: [
      { name: "当前余额", type: "bar", barMaxWidth: 34, data: rows.map(r => Number(r.qty)) },
      { name: "5分提醒阈值", type: "bar", barMaxWidth: 34, data: rows.map(r => Number(r.burst_limit)) }
    ]
  });

  table(
    "burstTable",
    burstRes.rows.slice(-5).reverse(),
    ["win_start", "sku", "unit", "used_qty", "burst_limit", "as_of"],
    row => drill(2, row),
    { as_of: "窗口结束" }
  );
}

function useTrendChart(rows) {
  const days = [...new Set(rows.map(r => r.business_day))].sort();
  const skuList = ["DET", "BAG", "PAD"];
  const colors = { DET: "#d97706", BAG: "#2563eb", PAD: "#0d9488" };
  const lookup = new Map(rows.map(r => [r.business_day + ":" + r.sku, Number(r.used_qty)]));
  plot("useTrend", rows, {
    tooltip: { trigger: "axis" },
    legend: { top: 0, right: 8 },
    grid: { top: 36, bottom: 38, left: 42, right: 18 },
    xAxis: { type: "category", data: days.map(d => d.slice(5)) },
    yAxis: { type: "value", min: 0, minInterval: 1 },
    series: skuList.map(sku => ({
      name: skus[sku],
      type: "line",
      smooth: false,
      itemStyle: { color: colors[sku] },
      data: days.map(d => lookup.get(d + ":" + sku) || 0)
    }))
  });
}

async function refreshLive(signal) {
  const [balRes, burstRes] = await Promise.all([
    queryMetric(1, signal),
    queryMetric(2, signal)
  ]);
  signal.throwIfAborted();
  renderLiveCards(balRes, burstRes);
}

async function overview(signal) {
  const [, dailyRes, costRes, smallRes] = await Promise.all([
    refreshLive(signal),
    queryMetric(3, signal),
    queryMetric(9, signal),
    queryMetric(10, signal)
  ]);
  signal.throwIfAborted();
  useTrendChart(dailyRes.rows);

  if (costRes.rows.length) {
    const sumCost = costRes.rows.reduce((s, r) => s + Number(r.cost), 0);
    $("totalCost").textContent = sumCost.toLocaleString("zh-CN", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    $("costDetail").textContent = costRes.rows.map(r => r.sku + " ¥" + Number(r.cost).toFixed(0)).join(" · ");
  } else {
    $("totalCost").textContent = "—";
    $("costDetail").textContent = "所选时段暂无领用成本";
  }

  if (smallRes.rows.length) {
    const sm = smallRes.rows.reduce((s, r) => s + Number(r.small_receipts_n), 0);
    const tot = smallRes.rows.reduce((s, r) => s + Number(r.receipt_n), 0);
    $("smallCount").textContent = num(sm);
    $("smallDetail").textContent = "共到货 " + num(tot) + " 次，小批 " + num(sm) + " 次";
  } else {
    $("smallCount").textContent = "—";
    $("smallDetail").textContent = "所选时段暂无到货记录";
  }
}

async function renderMetric(number, signal) {
  const result = await queryMetric(number, signal);
  signal.throwIfAborted();
  const [, explanation, fields] = metrics[number - 1];
  const time = result.as_of
    ? (number === 2 ? "　最新窗口结束 " : "　业务时刻 ") + atText(result.as_of)
    : "";
  $("metricNote").textContent = explanation + time;
  const overrides = number === 2 ? { as_of: "窗口结束" } : {};
  table("metricRows", result.rows, fields.split(" "), row => drill(number, row), overrides);
}

function clearPaging() {
  app.cursors = [null];
  app.next = null;
}

function clearDetails() {
  app.drill = null;
  $("txnSearch").value = $("skuSearch").value = $("kindSearch").value = "";
  clearPaging();
}

function drill(number, row) {
  let range = { ...app.range };
  if (number === 2 && row.win_start) {
    range = { from: row.win_start, to: plus(row.win_start, 300000) };
  } else if (row.business_day) {
    range = rangeOf(row.business_day, row.business_day);
  }
  const kindByMetric = { 2: "USE", 3: "USE", 4: "RECEIPT", 6: "ADJUST", 9: "USE", 10: "RECEIPT" };
  app.drill = { range, label: metricId(number) + " · " + metrics[number - 1][0] };
  $("txnSearch").value = "";
  $("skuSearch").value = row.sku || "";
  $("kindSearch").value = kindByMetric[number] || "";
  clearPaging();
  location.hash = "events";
}

async function eventPage(signal) {
  const drillScope = app.drill;
  const range = drillScope?.range || app.range;
  const params = {
    ...range,
    site_id: app.site,
    limit: 50,
    txn_id: $("txnSearch").value.trim(),
    sku: $("skuSearch").value,
    kind: $("kindSearch").value
  };
  const cursor = app.cursors.at(-1);
  if (cursor) params.cursor = cursor;
  const result = await requestApi("events/inv", params, signal);
  signal.throwIfAborted();
  app.next = result.next_cursor;
  $("eventScope").textContent = (drillScope ? drillScope.label + " · " : "") +
    atText(range.from) + " 至 " + atText(range.to) + "（不含结束时刻）";
  table("eventRows", result.rows, txnFields);
  $("prev").disabled = app.cursors.length === 1;
  $("next").disabled = !app.next;
  $("pageNo").textContent = "第 " + app.cursors.length + " 页";
}

function setPage(page) {
  const [title, subtitle] = pages[page];
  $("title").textContent = $("crumb").textContent = title;
  $("subtitle").textContent = subtitle;
  document.title = title + " · LuckyCode";
  for (const link of document.querySelectorAll("[data-page]")) {
    const active = link.dataset.page === page;
    $(link.dataset.page).hidden = !active;
    if (active) link.setAttribute("aria-current", "page");
    else link.removeAttribute("aria-current");
  }
}

function loading(page) {
  if (page === "overview") {
    for (const id of ["totalQty", "burstCount", "totalCost", "smallCount"]) $(id).textContent = "—";
    $("balanceDetail").textContent = $("burstTime").textContent = $("costDetail").textContent = $("smallDetail").textContent = "读取中";
    clearPlot("useTrend", "读取中…");
    clearPlot("balanceChart", "读取中…");
    placeholder($("burstTable"), "读取中…");
  } else if (page === "metrics") {
    $("metricNote").textContent = "";
    placeholder($("metricRows"), "读取中…");
  } else {
    $("prev").disabled = $("next").disabled = true;
    $("pageNo").textContent = "";
    placeholder($("eventRows"), "读取中…");
  }
}

async function initialize(signal) {
  const { rows } = await requestApi("sites", { domain: "inv" }, signal);
  signal.throwIfAborted();
  if (!rows.length) throw new Error("请先在 MySQL 初始化站点维表。");
  const selected = chooseSite(rows);
  $("site").replaceChildren(...rows.map(row => new Option(row.site_name + " · " + row.site_id, row.site_id)));
  $("site").disabled = false;
  app.site = $("site").value = selected.site_id;
  const day = selected.last_event?.slice(0, 10) || businessDay();
  $("from").value = $("to").value = day;
  app.range = rangeOf(day, day);
}

async function show() {
  controller?.abort();
  controller = new AbortController();
  const { signal } = controller;
  const page = pageName();
  busy = true;
  setPage(page);
  notice("");
  loading(page);
  try {
    if (!app.site) await initialize(signal);
    if (page === "overview") await overview(signal);
    if (page === "metrics") await renderMetric(Number($("metric").value), signal);
    if (page === "events") await eventPage(signal);
    connection(true);
  } catch (error) {
    if (!signal.aborted) {
      connection(false);
      notice(error.message + " 可点击「刷新数据」重试。");
      for (const node of $(page).querySelectorAll(".empty")) {
        if (node.textContent === "读取中…") node.textContent = "未能载入数据";
      }
    }
  } finally {
    if (!signal.aborted) busy = false;
  }
}

async function tick() {
  const page = pageName();
  const number = Number($("metric").value);
  if (document.hidden || busy || !app.site || page === "events" || (page === "metrics" && number > 2)) return;
  const { signal } = controller;
  busy = true;
  try {
    if (page === "overview") await refreshLive(signal);
    else await renderMetric(number, signal);
    connection(true);
    if ($("notice").dataset.live === "1") {
      notice("");
      delete $("notice").dataset.live;
    }
  } catch (error) {
    if (!signal.aborted) {
      connection(false);
      notice("自动刷新失败，当前保留上次结果。" + error.message);
      $("notice").dataset.live = "1";
    }
  } finally {
    if (!signal.aborted) busy = false;
  }
}

for (const [index, metric] of metrics.entries()) {
  $("metric").add(new Option(metricId(index + 1) + " · " + metric[0], String(index + 1)));
}
for (const [code, name] of Object.entries(skus)) $("skuSearch").add(new Option(name, code));
for (const [code, name] of Object.entries(kinds)) $("kindSearch").add(new Option(name, code));
window.addEventListener("hashchange", show);
$("refresh").onclick = show;
$("site").onchange = () => {
  app.site = $("site").value;
  saveSite(app.site);
  clearDetails();
  show();
};
$("apply").onclick = () => {
  const range = applyDates();
  if (!range) return;
  app.range = range;
  clearDetails();
  show();
};
$("metric").onchange = show;
$("allBursts").onclick = () => {
  $("metric").value = "2";
  location.hash = "metrics";
};
$("eventForm").onsubmit = event => {
  event.preventDefault();
  clearPaging();
  show();
};
$("resetEvents").onclick = () => { clearDetails(); show(); };
$("prev").onclick = () => {
  if (app.cursors.length > 1) {
    app.cursors.pop();
    show();
  }
};
$("next").onclick = () => {
  if (app.next) {
    app.cursors.push(app.next);
    show();
  }
};
show();
setInterval(tick, 5000);
