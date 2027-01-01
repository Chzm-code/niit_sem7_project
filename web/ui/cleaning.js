import {
  $, applyDates, atText, businessDay, chooseSite, clearPlot, connection, notice, num,
  placeholder, plot, plus, rangeOf, renderTable, requestApi, saveSite, valueText
} from "./common.js";

const pages = {
  overview: ["保洁工单", "查看待领保洁任务、超时完工提醒与区域作业分析。"],
  metrics: ["保洁指标", "按站点和业务日期查询十项保洁工单指标。"],
  events: ["工单明细", "按工单号、区域、动作与优先级追溯原始事件。"]
};
const metrics = [
  ["未接单工单数", "当前站点快照独立于日期筛选，包含验收失败待返工工单。", "as_of pending_n"],
  ["完工超时提醒", "每 5 分钟滚动窗口汇总实际完工晚于期限的去重工单数。", "win_start late_n as_of"],
  ["任务来源结构", "按建单时刻统计例行巡查与现场报告占比。", "source tickets_n total_n source_pct"],
  ["高频区域", "按站点区域统计建单数并降序排列，返工不增加建单数。", "zone tickets_n"],
  ["派工响应时长", "统计首次领取减去建单的平均分钟数，建单可早于查询起点。", "sample_n claim_min"],
  ["作业耗时", "按清理项目统计每轮领取至完工的平均分钟数。", "task_type sample_n work_min"],
  ["首次验收合格率", "每张工单取首次验收记录，统计合格占比。", "inspected_n pass_n pass_pct"],
  ["返工成本", "汇总验收失败后第 2 轮及以后返工的累计作业分钟数。", "rework_rounds_n rework_min"],
  ["高优先级占比", "按建单业务日统计高优先级工单占比。", "business_day total_n high_n high_pct"],
  ["收班遗留账龄", "每日 20:00 含当刻，列出尚未合格关闭工单及滞留分钟数。", "cutoff ticket_id action inspection event_time due_at age_min"]
];
const labels = {
  as_of: "业务时刻", pending_n: "未接单数（张）", win_start: "窗口开始", late_n: "超时工单（张）",
  source: "任务来源", tickets_n: "建单数（张）", total_n: "全部建单", source_pct: "来源占比",
  zone: "作业区域", sample_n: "样本数", claim_min: "平均响应（分）", task_type: "清理项目",
  work_min: "平均耗时（分）", inspected_n: "首次验收数", pass_n: "合格数", pass_pct: "首次合格率",
  rework_rounds_n: "返工轮次", rework_min: "返工累计（分）", business_day: "业务日期",
  high_n: "高优单数", high_pct: "高优占比", cutoff: "收班时刻", ticket_id: "工单号",
  action: "最新动作", inspection: "验收结果", event_time: "事件时间", due_at: "完成期限",
  age_min: "滞留账龄（分）", priority: "优先级", event_id: "事件编号"
};
const zones = { FLOOR: "FLOOR · 地面", DRUM: "DRUM · 滚筒区", DESK: "DESK · 服务台" };
const taskTypes = { MOP: "MOP · 拖地", CLEAN: "CLEAN · 保洁", DISINFECT: "DISINFECT · 消杀" };
const sources = { ROUTINE: "例行巡查", REPORT: "现场报告" };
const priorities = { NORMAL: "常规", HIGH: "高优" };
const actions = { CREATE: "建单", CLAIM: "领取", FINISH: "完工", INSPECT: "验收" };
const inspections = { PASS: "合格", FAIL: "不合格" };
const eventFields = [
  "event_time", "ticket_id", "zone", "task_type", "source",
  "priority", "action", "inspection", "due_at", "event_id"
];
const metricId = number => "CLN-" + String(number).padStart(2, "0");
const app = { site: "", range: null, drill: null, cursors: [null], next: null };
let controller;
let busy = false;

function formatCell(field, value) {
  if (value == null) return "—";
  if (field === "zone" && zones[value]) return zones[value];
  if (field === "task_type" && taskTypes[value]) return taskTypes[value];
  if (field === "source" && sources[value]) return sources[value];
  if (field === "priority" && priorities[value]) return priorities[value];
  if (field === "action" && actions[value]) return actions[value];
  if (field === "inspection" && inspections[value]) return inspections[value];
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

function renderLiveCards(pendingRes, lateRes) {
  const pendingRow = pendingRes.rows[0];
  $("pendingCount").textContent = num(pendingRow?.pending_n);
  const time = pendingRow?.as_of;
  const historical = time && Date.now() - Date.parse(time) > 300000;
  $("pendingTime").textContent = time
    ? (historical ? "历史快照 · " : "业务时刻 · ") + atText(time).slice(5)
    : "等待站点快照（含待返工）";
  $("pendingTime").title = time ? "业务时刻 " + atText(time) : "";

  const totalLate = lateRes.rows.reduce((sum, row) => sum + Number(row.late_n), 0);
  $("lateCount").textContent = lateRes.rows.length ? num(totalLate) : "0";
  const lastWin = lateRes.rows.at(-1);
  $("lateTime").textContent = lastWin
    ? lateRes.rows.length + " 个窗口 · 最新 " + atText(lastWin.as_of).slice(5, 16)
    : "所选时段暂无超时窗口";
  table(
    "lateTable",
    lateRes.rows.slice(-5).reverse(),
    ["win_start", "late_n", "as_of"],
    row => drill(2, row),
    { as_of: "窗口结束" }
  );
}

function zoneBarChart(rows) {
  plot("zoneChart", rows, {
    color: ["#3b72d9"],
    tooltip: { trigger: "axis" },
    grid: { top: 22, bottom: 38, left: 42, right: 18 },
    xAxis: { type: "category", data: rows.map(row => zones[row.zone] || row.zone) },
    yAxis: { type: "value", min: 0, minInterval: 1 },
    series: [{ name: "建单数（张）", type: "bar", barMaxWidth: 46, data: rows.map(row => row.tickets_n) }]
  });
}

function workBarChart(rows) {
  plot("workChart", rows, {
    color: ["#2a8d74"],
    tooltip: { trigger: "axis" },
    grid: { top: 22, bottom: 38, left: 46, right: 18 },
    xAxis: { type: "category", data: rows.map(row => taskTypes[row.task_type] || row.task_type) },
    yAxis: { type: "value", min: 0, name: "分钟" },
    series: [{ name: "平均耗时（分）", type: "bar", barMaxWidth: 46, data: rows.map(row => Number(row.work_min)) }]
  });
}

async function refreshLive(signal) {
  const [pendingRes, lateRes] = await Promise.all([
    queryMetric(1, signal),
    queryMetric(2, signal)
  ]);
  signal.throwIfAborted();
  renderLiveCards(pendingRes, lateRes);
}

async function overview(signal) {
  const [, zoneRes, workRes, passRes, reworkRes] = await Promise.all([
    refreshLive(signal),
    queryMetric(4, signal),
    queryMetric(6, signal),
    queryMetric(7, signal),
    queryMetric(8, signal)
  ]);
  signal.throwIfAborted();
  zoneBarChart(zoneRes.rows);
  workBarChart(workRes.rows);

  const pass = passRes.rows[0];
  $("passRate").textContent = num(pass?.pass_pct, 2);
  $("passDetail").textContent = pass?.inspected_n > 0
    ? "合格 " + num(pass.pass_n) + " / 验收 " + num(pass.inspected_n)
    : "所选时段暂无首次验收记录";

  const rework = reworkRes.rows[0];
  $("reworkMin").textContent = rework ? num(rework.rework_min, 2) : "—";
  $("reworkDetail").textContent = rework
    ? "返工 " + num(rework.rework_rounds_n) + " 轮"
    : "所选时段暂无返工记录";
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
  table("metricRows", result.rows, fields.split(" "), number === 1 ? null : row => drill(number, row), overrides);
}

function clearPaging() {
  app.cursors = [null];
  app.next = null;
}

function clearDetails() {
  app.drill = null;
  $("ticketSearch").value = $("zoneSearch").value = $("actionSearch").value = $("prioritySearch").value = "";
  clearPaging();
}

function drill(number, row) {
  let range = { ...app.range };
  const extraFilters = {};
  if (number === 2 && row.win_start) {
    range = { from: row.win_start, to: plus(row.win_start, 300000) };
    extraFilters.late_only = "1";
  } else if (row.business_day) {
    range = rangeOf(row.business_day, row.business_day);
  } else if (number === 10 && row.event_time) {
    range = { from: row.event_time, to: plus(row.event_time, 1) };
  }
  if (row.source) extraFilters.source = row.source;
  if (row.task_type) extraFilters.task_type = row.task_type;

  const actionByMetric = {
    2: "FINISH", 3: "CREATE", 4: "CREATE", 5: "CLAIM",
    6: "FINISH", 7: "INSPECT", 8: "FINISH", 9: "CREATE"
  };
  app.drill = { range, extraFilters, label: metricId(number) + " · " + metrics[number - 1][0] };
  $("ticketSearch").value = row.ticket_id || "";
  $("zoneSearch").value = row.zone || "";
  $("actionSearch").value = actionByMetric[number] || "";
  $("prioritySearch").value = number === 9 ? "HIGH" : "";
  clearPaging();
  location.hash = "events";
}

async function eventPage(signal) {
  const drillScope = app.drill;
  const range = drillScope?.range || app.range;
  const params = {
    ...range,
    ...drillScope?.extraFilters,
    site_id: app.site,
    limit: 50,
    ticket_id: $("ticketSearch").value.trim(),
    zone: $("zoneSearch").value,
    action: $("actionSearch").value,
    priority: $("prioritySearch").value
  };
  const cursor = app.cursors.at(-1);
  if (cursor) params.cursor = cursor;
  const result = await requestApi("events/cln", params, signal);
  signal.throwIfAborted();
  app.next = result.next_cursor;
  const extras = [];
  if (params.source) extras.push(sources[params.source] || params.source);
  if (params.task_type) extras.push(taskTypes[params.task_type] || params.task_type);
  $("eventScope").textContent = (drillScope ? drillScope.label + " · " : "") +
    atText(range.from) + " 至 " + atText(range.to) + "（不含结束时刻）" +
    (extras.length ? " · " + extras.join(" / ") : "");
  table("eventRows", result.rows, eventFields, null, { action: "工单动作" });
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
    for (const id of ["pendingCount", "lateCount", "passRate", "reworkMin"]) $(id).textContent = "—";
    $("pendingTime").textContent = $("lateTime").textContent = $("passDetail").textContent = $("reworkDetail").textContent = "读取中";
    clearPlot("zoneChart", "读取中…");
    clearPlot("workChart", "读取中…");
    placeholder($("lateTable"), "读取中…");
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
  const { rows } = await requestApi("sites", { domain: "cln" }, signal);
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
for (const [code, name] of Object.entries(zones)) $("zoneSearch").add(new Option(name, code));
for (const [code, name] of Object.entries(actions)) $("actionSearch").add(new Option(name, code));
for (const [code, name] of Object.entries(priorities)) $("prioritySearch").add(new Option(name, code));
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
$("allLate").onclick = () => {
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
