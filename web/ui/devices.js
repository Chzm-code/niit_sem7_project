import {
  $, applyDates, atText, businessDay, chooseSite, clearPlot, connection, notice, num,
  placeholder, plot, plus, rangeOf, renderTable, requestApi, saveSite, valueText
} from "./common.js";

const pages = {
  overview: ["设备监测", "查看空闲机器、采样缺口与故障告警。"],
  metrics: ["设备指标", "按站点和业务日期查询十项设备指标。"],
  events: ["采样明细", "按机器、状态和故障码追溯采样。"]
};
const metrics = [
  ["空闲与未知台数", "每分钟取各机器最后一次采样。窗内未采到的机器计为未知。", "win_start idle_n unknown_n as_of"],
  ["故障设备告警", "每五分钟按机器和故障码归并故障采样。", "win_start machine_id fault_code sample_n first_at last_at as_of"],
  ["运行利用率", "运行覆盖时长占有效观测时长的比例。", "run_pct"],
  ["故障原因构成", "按故障码统计故障发生次数。", "fault_code fault_n"],
  ["停机损失", "按日汇总故障、维修状态的有效覆盖时长。", "business_day lost_hours"],
  ["维修响应时长", "统计从首次故障到进入维修的平均时长，未维修单列。", "repaired_n repair_min unrepaired_n"],
  ["修复后复发率", "统计修复后 24 小时内同码复发的比例，缺观测单列。", "repair_obs_n recur_n recur_pct missing_obs_n"],
  ["运行能效", "按机型统计每运行小时用电量。", "model run_kwh run_hours kwh_per_hour"],
  ["待机耗电占比", "空闲采样电量占全部采样电量的比例。", "idle_wh total_wh idle_wh_pct"],
  ["采样完整率", "营业时段 08:00–20:00，每台配置机器每 30 秒应采一次。", "actual_n machine_n expected_n coverage_pct"]
];
const labels = {
  win_start: "窗口开始", as_of: "窗口结束", idle_n: "空闲台数", unknown_n: "未知台数",
  machine_id: "机器编号", fault_code: "故障码", sample_n: "观测次数", first_at: "首次观测",
  last_at: "末次观测", run_pct: "运行利用率", fault_n: "故障次数", business_day: "业务日期",
  lost_hours: "停机（机器小时）", repaired_n: "已维修数", repair_min: "平均响应（分）",
  unrepaired_n: "未维修数", repair_obs_n: "观察满 24 小时", recur_n: "同码复发数",
  recur_pct: "复发率", missing_obs_n: "缺观测数", model: "机型", run_kwh: "运行耗电（kWh）",
  run_hours: "运行小时", kwh_per_hour: "每运行小时耗电（kWh）", idle_wh: "空闲耗电（Wh）",
  total_wh: "总耗电（Wh）", idle_wh_pct: "待机耗电占比", actual_n: "实采槽数",
  machine_n: "配置机器数", expected_n: "应采槽数", coverage_pct: "采样完整率",
  sample_time: "采样时间", state: "设备状态", interval_wh: "本次耗电（Wh）", sample_id: "采样编号"
};
const states = { IDLE: "空闲", RUN: "运行", FAULT: "故障", REPAIR: "维修" };
const codes = { NONE: "无故障", MOTOR: "MOTOR · 电机", DRAIN: "DRAIN · 排水" };
const sampleFields = ["sample_time", "machine_id", "model", "state", "fault_code", "interval_wh", "sample_id"];
const metricId = number => "DEV-" + String(number).padStart(2, "0");
const app = { site: "", range: null, drill: null, cursors: [null], next: null };
let controller;
let busy = false;

function table(id, rows, fields, onDetail) {
  renderTable($(id), rows, fields, {
    labels, onDetail,
    format(field, value) {
      if (field === "state" && states[value]) return states[value];
      if (field === "fault_code" && codes[value]) return codes[value];
      return valueText(field, value);
    }
  });
}

function pageName() {
  const name = location.hash.slice(1);
  return Object.hasOwn(pages, name) ? name : "overview";
}

function queryMetric(number, signal, extra = {}) {
  return requestApi("metrics/" + metricId(number),
    { ...app.range, site_id: app.site, ...extra }, signal);
}

function liveCards(latest) {
  const row = latest.rows[0];
  $("idleCount").textContent = num(row?.idle_n);
  $("unknownCount").textContent = num(row?.unknown_n);
  const time = row?.as_of;
  const historical = time && Date.now() - Date.parse(time) > 300000;
  $("idleTime").textContent = time
    ? (historical ? "历史窗口 · " : "窗口结束 · ") + atText(time).slice(5, 16)
    : "暂无已关闭窗口";
  $("idleTime").title = time ? "窗口结束 " + atText(time) : "";
}

function idleChart(rows) {
  plot("idleTrend", rows, {
    color: ["#127e71", "#cb7a42"],
    tooltip: { trigger: "axis" },
    legend: { top: 0, right: 8 },
    grid: { top: 42, bottom: 42, left: 39, right: 18 },
    xAxis: { type: "category", data: rows.map(row => atText(row.win_start).slice(5, 16)) },
    yAxis: { type: "value", min: 0, minInterval: 1 },
    series: [
      { name: "空闲", type: "line", showSymbol: false, data: rows.map(row => row.idle_n) },
      { name: "未知", type: "line", showSymbol: false, data: rows.map(row => row.unknown_n) }
    ]
  });
}

function faultChart(rows) {
  plot("faultKinds", rows, {
    color: ["#cb7a42"],
    tooltip: { trigger: "axis" },
    grid: { top: 18, bottom: 42, left: 43, right: 18 },
    xAxis: { type: "category", data: rows.map(row => codes[row.fault_code] || row.fault_code) },
    yAxis: { type: "value", min: 0, minInterval: 1 },
    series: [{ name: "发生次数", type: "bar", barMaxWidth: 42, data: rows.map(row => row.fault_n) }]
  });
}

function renderAlerts(result) {
  $("alertCount").textContent = num(result.rows.length);
  table("alerts", result.rows.slice(-5).reverse(), metrics[1][2].split(" "), row => drill(2, row));
}

async function refreshLive(signal) {
  const [latest, idle, faults] = await Promise.all([
    queryMetric(1, signal, { latest: "1" }), queryMetric(1, signal), queryMetric(2, signal)
  ]);
  signal.throwIfAborted();
  liveCards(latest);
  idleChart(idle.rows);
  renderAlerts(faults);
}

async function overview(signal) {
  const [, causes, coverage] = await Promise.all([
    refreshLive(signal), queryMetric(4, signal), queryMetric(10, signal)
  ]);
  signal.throwIfAborted();
  faultChart(causes.rows);
  const result = coverage.rows[0];
  $("coverage").textContent = num(result?.coverage_pct, 2);
  $("coverageDetail").textContent = result?.expected_n > 0
    ? "实采 " + num(result.actual_n) + " / 应采 " + num(result.expected_n)
    : "所选时段暂无应采数据";
}

async function renderMetric(number, signal) {
  const result = await queryMetric(number, signal);
  signal.throwIfAborted();
  const [, explanation, fields] = metrics[number - 1];
  const time = result.as_of
    ? (number <= 2 ? "　最新窗口结束 " : "　站点最新采样 ") + atText(result.as_of)
    : "";
  $("metricNote").textContent = explanation + time;
  table("metricRows", result.rows, fields.split(" "), row => drill(number, row));
}

function clearPaging() {
  app.cursors = [null];
  app.next = null;
}

function clearDetails() {
  app.drill = null;
  $("machineSearch").value = $("stateSearch").value = $("faultSearch").value = "";
  clearPaging();
}

function drill(number, row) {
  let range = app.range;
  if (row.win_start) {
    range = { from: row.win_start, to: plus(row.win_start, number === 1 ? 60000 : 300000) };
  } else if (row.business_day) {
    range = rangeOf(row.business_day, row.business_day);
  }
  app.drill = { range, model: row.model, label: metricId(number) + " · " + metrics[number - 1][0] };
  $("machineSearch").value = row.machine_id || "";
  $("stateSearch").value = number === 2 || number === 4 ? "FAULT" : "";
  $("faultSearch").value = row.fault_code || "";
  clearPaging();
  location.hash = "events";
}

async function eventPage(signal) {
  const drillScope = app.drill;
  const range = drillScope?.range || app.range;
  const params = {
    ...range, site_id: app.site, limit: 50,
    machine_id: $("machineSearch").value.trim(),
    state: $("stateSearch").value, fault_code: $("faultSearch").value
  };
  if (drillScope?.model) params.model = drillScope.model;
  const cursor = app.cursors.at(-1);
  if (cursor) params.cursor = cursor;
  const result = await requestApi("events/dev", params, signal);
  signal.throwIfAborted();
  app.next = result.next_cursor;
  $("eventScope").textContent = (drillScope ? drillScope.label + " · " : "") +
    atText(range.from) + " 至 " + atText(range.to) + "（不含结束时刻）" +
    (params.model ? " · 机型 " + params.model : "");
  table("eventRows", result.rows, sampleFields);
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
    for (const id of ["idleCount", "unknownCount", "alertCount", "coverage"]) $(id).textContent = "—";
    $("idleTime").textContent = $("coverageDetail").textContent = "读取中";
    clearPlot("idleTrend", "读取中…");
    clearPlot("faultKinds", "读取中…");
    placeholder($("alerts"), "读取中…");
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
  const { rows } = await requestApi("sites", { domain: "dev" }, signal);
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
for (const [code, name] of Object.entries(states)) $("stateSearch").add(new Option(name, code));
for (const [code, name] of Object.entries(codes)) $("faultSearch").add(new Option(name, code));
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
$("allAlerts").onclick = () => {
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
