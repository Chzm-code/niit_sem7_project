export const $ = id => document.getElementById(id);
const charts = {};
const paths = {
  grid:"M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
  chart:"M3 4v16h18 M7 15l4-5 4 2 5-7", list:"M8 5h13 M8 12h13 M8 19h13 M3 5h1 M3 12h1 M3 19h1",
  panel:"M3 4h18v16H3z M9 4v16", building:"M3 21h18 M5 21V7l7-4 7 4v14 M9 10h1m4 0h1m-6 4h1m4 0h1",
  pin:"M19 10c0 5-7 11-7 11S5 15 5 10a7 7 0 1114 0z M14.5 10a2.5 2.5 0 11-5 0 2.5 2.5 0 015 0z",
  calendar:"M3 5h18v16H3z M3 10h18 M8 3v5 M16 3v5",
  people:"M9 12a4 4 0 100-8 4 4 0 000 8z M2 21v-2a7 6 0 0114 0v2 M16 5a3.5 3.5 0 010 7 M18 15q4 0 4 6",
  clock:"M21 12a9 9 0 11-18 0 9 9 0 0118 0z M12 6v6l4 2",
  receipt:"M5 3h14v18l-3-2-4 2-4-2-3 2z M8 8h8 M8 12h6",
  wallet:"M3 6l14-3 2 4 M3 7h18v13H3z M21 11h-6v5h6 M17 13.5h1",
  device:"M4 3h16v18H4z M4 8h16 M8 5.5h1 M12 14a3 3 0 100 6 3 3 0 000-6z",
  clean:"M12 3l2.2 4.8L19 10l-4.8 2.2L12 17l-2.2-4.8L5 10l4.8-2.2z M19 16l.9 2.1L22 19l-2.1.9L19 22l-.9-2.1L16 19l2.1-.9z",
  stock:"M3 7l9-4 9 4-9 4-9-4z M3 12l9 4 9-4 M3 17l9 4 9-4",
  refresh:"M20 10a8 8 0 00-14-4L3 9 M3 4v5h5 M4 14a8 8 0 0014 4l3-3 M21 20v-5h-5"
};
for (const icon of document.querySelectorAll("[data-icon]")) {
  icon.innerHTML='<svg class="icon" aria-hidden="true" viewBox="0 0 24 24"><path d="'+paths[icon.dataset.icon]+'"/></svg>';
}

export const atText=value=>value ? value.replace("T"," ").slice(0,19) : "—";
export const num=(value,digits=0)=>value==null?"—":Number(value).toLocaleString("zh-CN",{maximumFractionDigits:digits});
export const el=(tag,text)=>{const node=document.createElement(tag);if(text!=null)node.textContent=text;return node;};

function dayAfter(day){return new Date(Date.parse(day+"T00:00:00Z")+86400000).toISOString().slice(0,10);}
function midnight(day){return day+"T00:00:00+08:00";}
export function plus(value,ms){return new Date(Date.parse(value)+ms+28800000).toISOString().slice(0,23)+"+08:00";}
export function businessDay(){return new Date(Date.now()+28800000).toISOString().slice(0,10);}
export function rangeOf(start,end){return {from:midnight(start),to:midnight(dayAfter(end))};}
export function notice(message){$("notice").hidden=!message;$("notice").textContent=message||"";}
export function connection(ok){
  $("connection").className="connection "+(ok?"ok":"bad");
  $("connection").lastElementChild.textContent=ok?"已连接 · 实时指标每 5 秒刷新":"连接异常";
}
export async function requestApi(path, params, signal) {
  const res = await fetch("/api/v1/" + path + "?" + new URLSearchParams(params),
    { signal, cache: "no-store" });
  const json = await res.json().catch(() => ({}));
  signal?.throwIfAborted();
  if (!res.ok) {
    throw new Error(json.error?.message || "接口请求失败（HTTP " + res.status + "）。");
  }
  return json;
}

export function chooseSite(rows) {
  const saved = sessionStorage.getItem("luckycode.site");
  return rows.find(row => row.site_id === saved) ?? rows[0];
}

export function saveSite(site) {
  sessionStorage.setItem("luckycode.site", site);
}

export function applyDates() {
  const start = $("from").value;
  const end = $("to").value;
  if (!start || !end || start > end) {
    notice("请选择有效日期，结束日期须等于或晚于开始日期。");
    return null;
  }
  const range = rangeOf(start, end);
  if (Date.parse(range.to) - Date.parse(range.from) > 366 * 86400000) {
    notice("请选择不超过 366 天的日期范围。");
    return null;
  }
  return range;
}

export function valueText(field, value) {
  if (value == null) return "—";
  if (typeof value === "string" && /^\d{4}-.*T/.test(value)) return atText(value);
  if (field.endsWith("_pct")) return Number(value).toFixed(2) + "%";
  return typeof value === "number" ? num(value, 4) : String(value);
}

export function placeholder(node,message="所选范围暂无数据"){
  const empty=el("div",message);empty.className="empty";node.replaceChildren(empty);
}
export function renderTable(node, rows, fields, { labels, format, onDetail }){
  if(!rows.length){placeholder(node);return;}
  const box=el("div"),t=el("table"),head=el("tr");box.className="table-wrap";
  for(const key of fields)head.append(el("th",labels[key]||key));
  if(onDetail)head.append(el("th","操作"));
  t.createTHead().append(head);const body=t.createTBody();
  for(const row of rows){
    const tr=el("tr");
    for(const key of fields)tr.append(el("td",format(key,row[key])));
    if(onDetail){const td=el("td"),b=el("button","查看明细");b.addEventListener("click",()=>onDetail(row));td.append(b);tr.append(td);}
    body.append(tr);
  }
  box.append(t);node.replaceChildren(box);
}
export function plot(id,rows,option){
  if (!rows.length) { clearPlot(id); return; }
  if(!charts[id]){$(id).replaceChildren();charts[id]=window.echarts.init($(id),null,{renderer:"canvas"});}
  charts[id].setOption({...option,animation:false,textStyle:{fontFamily:'"Segoe UI","Microsoft YaHei",sans-serif'}},true);
  charts[id].resize();
}
window.addEventListener("resize",()=>Object.values(charts).forEach(c=>{if(c.getDom().offsetWidth)c.resize();}));

export function clearPlot(id, message) {
  charts[id]?.dispose();
  delete charts[id];
  placeholder($(id), message);
}
