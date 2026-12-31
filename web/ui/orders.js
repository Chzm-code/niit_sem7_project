import { $, applyDates, atText, businessDay, chooseSite, clearPlot, connection, el, notice, num,
  placeholder, plot, plus, rangeOf, renderTable, requestApi, saveSite, valueText } from "./common.js";

const pageNames={overview:"订单总览",metrics:"指标分析",events:"订单明细"};
const subtitles={overview:"查看站点排队、到单趋势与洗涤程序分布。",metrics:"按站点和业务时间复核十项订单指标。",events:"按订单号、业务动作追溯原始事件。"};
const metrics=[
 ["当前排队","当前站点快照独立于日期筛选。","as_of queued_n"],
 ["开洗平均等待","每 5 分钟按开洗时刻分窗，平均值只计已开洗订单。","win_start wait_min sample_n as_of"],
 ["半小时到单量","按入队时刻分入半小时区间。","bucket_start orders_n"],
 ["排队取消率","按入队日分组，跨日取消回到原入队日。","business_day queued_n cancelled_n cancel_pct"],
 ["放弃前等待","统计所选时段内取消的订单，计算取消前平均等待分钟数。","wait_min sample_n"],
 ["程序需求结构","各程序完成数占所选时段完成订单总数的比例。","program completed_n total_n program_pct"],
 ["洗涤时长中位数","归入完成时段，开洗时刻可以早于查询起点。","program median_min sample_n"],
 ["每日实收","按完成日确认实收金额。","business_day revenue completed_n"],
 ["收班未结清单","每日 20:00 含当刻，列出仍排队或运行的订单。","cutoff order_id event_type event_time"],
 ["跨站机器负荷","每台日到单量按配置机器数计算，差值方向为 S01 减 S02。","business_day orders_n machine_n per_machine gap"]
];
const labels={as_of:"业务时刻",queued_n:"排队数",win_start:"窗口开始",wait_min:"平均等待（分）",sample_n:"样本数",
 bucket_start:"半小时起点",orders_n:"入队订单",business_day:"业务日",cancelled_n:"取消数",cancel_pct:"取消率",
 program:"洗涤程序",completed_n:"完成数",total_n:"总完成数",program_pct:"程序占比",median_min:"中位时长（分）",
 revenue:"实收（元）",cutoff:"收班时刻",order_id:"订单号",event_type:"订单动作",event_time:"事件时间",
 machine_n:"配置机器",per_machine:"单量 / 台",gap:"跨站差（单 / 台）",machine_id:"机器",paid_amount:"实收（元）",event_id:"事件编号",queued_at:"入队时间"};
const actions={QUEUED:"入队",STARTED:"开洗",COMPLETED:"完成",CANCELLED:"取消"};
const programs={QUICK:"快洗",STANDARD:"标准洗",DEEP:"深度洗"};
const colors={QUICK:"#695cdc",STANDARD:"#49ac9b",DEEP:"#f1ad69"};
const idOf=n=>"ORD-"+String(n).padStart(2,"0");
for (const [i,m] of metrics.entries()) $("metric").add(new Option(idOf(i+1)+" · "+m[0],String(i+1)));
for (const [action,title] of Object.entries(actions)) $("actionSearch").add(new Option(title,action));
const appState={sites:[],site:"",range:null,page:"overview",drill:null,cursors:[null],next:null,epoch:0};
let requestGroup=null,liveBusy=false,screenBusy=false;
function pageFromHash(){const name=location.hash.slice(1);return Object.hasOwn(pageNames,name)?name:"overview";}
function begin(){
  requestGroup?.abort();requestGroup=new AbortController();
  appState.epoch++;liveBusy=false;screenBusy=true;
  return {epoch:appState.epoch,signal:requestGroup.signal};
}
async function api(path, params, ctx) {
  const result = await requestApi(path, params, ctx.signal);
  if (ctx.epoch !== appState.epoch) throw new DOMException("stale", "AbortError");
  return result;
}
function queryMetric(n,ctx,extra={}){
  return api("metrics/"+idOf(n),{...appState.range,site_id:appState.site,...extra},ctx);
}
function human(field, value) {
  if (value == null) return "—";
  if (field === "program") return programs[value] || value;
  if (field === "event_type") return actions[value] || value;
  if (["revenue", "paid_amount"].includes(field)) return Number(value).toFixed(2);
  return valueText(field, value);
}
function table(node, rows, fields, onDetail, overrides = {}) {
  renderTable(node, rows, fields, {labels: {...labels, ...overrides}, format: human, onDetail});
}
function trendGraph(rows){
  // Empty buckets inside the observed reporting span have zero arrivals.
  const points=new Map(rows.map(r=>[Date.parse(r.bucket_start),r.orders_n]));
  const times=[],counts=[];
  if(rows.length){
    const first=Date.parse(rows[0].bucket_start),last=Date.parse(rows[rows.length-1].bucket_start);
    for(let t=first;t<=last;t+=1800000){times.push(plus(new Date(t).toISOString(),0).slice(5,16).replace("T"," "));counts.push(points.get(t)||0);}
  }
  plot("trendPlot",rows,{grid:{left:35,right:16,top:18,bottom:32},tooltip:{trigger:"axis",renderMode:"richText"},
    xAxis:{type:"category",data:times,boundaryGap:false,axisLine:{lineStyle:{color:"#dfe1eb"}},axisTick:{show:false},
      axisLabel:{color:"#797e90",fontSize:10,hideOverlap:true,formatter:v=>times[0]?.slice(0,5)===times.at(-1)?.slice(0,5)?v.slice(-5):v}},
    yAxis:{type:"value",minInterval:1,axisLabel:{color:"#858b9c",fontSize:10},splitLine:{lineStyle:{color:"#e9eaf2",type:"dashed"}}},
    series:[{name:"入队订单（单）",type:"line",data:counts,symbol:"circle",showSymbol:times.length<35,symbolSize:5,
      lineStyle:{width:3},itemStyle:{color:"#665bd7"},areaStyle:{color:new echarts.graphic.LinearGradient(0,0,0,1,[{offset:0,color:"#b8b0f99c"},{offset:1,color:"#efedff20"}])}}]});
}
function donutGraph(rows){
  const total=rows.reduce((a,r)=>a+Number(r.completed_n),0);
  plot("donutPlot",rows,{tooltip:{trigger:"item",renderMode:"richText"},title:{text:num(total),subtext:"完成订单",left:"center",top:"32%",itemGap:2,textStyle:{fontSize:25,color:"#26263e"},subtextStyle:{color:"#777d90",fontSize:11}},
    series:[{type:"pie",radius:["67%","89%"],center:["50%","50%"],label:{show:false},itemStyle:{borderColor:"#fff",borderWidth:3,borderRadius:4},
      data:rows.map(r=>({name:programs[r.program],value:r.completed_n,itemStyle:{color:colors[r.program]}}))}]});
  $("programLegend").replaceChildren(...rows.map(r=>{const d=el("div"),dot=el("i");dot.style.background=colors[r.program];
    d.append(dot,el("span",programs[r.program]),el("b",num(r.completed_n)+" 单"),el("em",num(r.program_pct,2)+"%"));return d;}));
}
function currentValue(valueId,timeId,row,key,note){
  $(valueId).textContent=num(row?.[key],2);
  const old=row?.as_of && Date.now()-Date.parse(row.as_of)>300000;
  $(timeId).textContent=row?(old?"历史时刻 · ":"")+atText(row.as_of).slice(5):note;
  $(timeId).title=row?"业务时刻 "+atText(row.as_of)+" · "+note:note;
}
function renderLive(q,w){
  currentValue("queue","queueTime",q.rows[0],"queued_n","等待站点快照");
  currentValue("wait","waitTime",w.rows[0],"wait_min","暂无已关闭的窗口");
  if(w.rows.length)$("waitTime").textContent="最近有样本 · "+atText(w.rows[0].as_of).slice(5,16)+(Date.now()-Date.parse(w.rows[0].as_of)>300000?" · 历史":"");
}
function renderWindowRows(rows){
  table($("windows"),rows.slice(-5).reverse(),["win_start","wait_min","sample_n","as_of"],r=>drill(2,r),{as_of:"窗口结束"});
}
async function overview(ctx){
  const [q,w,a,p,r,windows]=await Promise.all([queryMetric(1,ctx),queryMetric(2,ctx,{latest:"1"}),queryMetric(3,ctx),queryMetric(6,ctx),queryMetric(8,ctx),queryMetric(2,ctx)]);
  renderLive(q,w);
  $("orders").textContent=a.rows.length?num(a.rows.reduce((s,x)=>s+Number(x.orders_n),0)):"—";
  $("revenue").textContent=r.rows.length?r.rows.reduce((s,x)=>s+Number(x.revenue),0).toLocaleString("zh-CN",{minimumFractionDigits:2,maximumFractionDigits:2}):"—";
  trendGraph(a.rows);donutGraph(p.rows);renderWindowRows(windows.rows);
}
function renderMetric(n,result){
  $("metricNote").textContent=metrics[n-1][1]+(result.as_of?"　业务时刻 "+atText(result.as_of):"");
  table($("metricRows"),result.rows,metrics[n-1][2].split(" "),n===1?null:r=>drill(n,r),
    n===4?{queued_n:"入队数"}:n===2?{as_of:"窗口结束"}:{});
}
function resetPaging(){appState.cursors=[null];appState.next=null;}
function clearDetails(){
  appState.drill=null;$("orderSearch").value="";$("actionSearch").value="";resetPaging();
}
function drill(n,row){
  const filters={},range={...appState.range};
  if(n===2){range.from=row.win_start;range.to=plus(row.win_start,300000);}
  if(n===3){range.from=row.bucket_start;range.to=plus(row.bucket_start,1800000);}
  if(row.business_day)Object.assign(range,rangeOf(row.business_day,row.business_day));
  if(row.program)filters.program=row.program;
  if(row.order_id)filters.order_id=row.order_id;
  const action=({2:"STARTED",3:"QUEUED",4:"QUEUED",5:"CANCELLED",6:"COMPLETED",7:"COMPLETED",8:"COMPLETED",10:"QUEUED"})[n];
  if(action)filters.event_type=action;
  if(n===9){
    // Drill to the exact transition that determines the order's state at closing time.
    range.from=row.event_time;
    range.to=plus(row.event_time,1);
  }
  appState.drill={range,filters,label:idOf(n)+" · "+metrics[n-1][0]};resetPaging();
  $("orderSearch").value=filters.order_id||"";$("actionSearch").value=filters.event_type||"";
  location.hash="events";
}
async function eventPage(ctx){
  const scope=appState.drill,range=scope?.range||appState.range;
  const params={...range,...scope?.filters,site_id:appState.site,limit:50,order_id:$("orderSearch").value.trim(),event_type:$("actionSearch").value};
  const cursor=appState.cursors.at(-1);if(cursor)params.cursor=cursor;
  const result=await api("events/ord",params,ctx);appState.next=result.next_cursor;
  $("eventScope").textContent=(scope?scope.label+" · ":"")+atText(range.from)+" 至 "+atText(range.to)+"（不含结束时刻）"+(params.program?" · "+programs[params.program]:"");
  table($("eventRows"),result.rows,["event_time","order_id","event_type","program","machine_id","paid_amount","queued_at","event_id"]);
  $("prev").disabled=appState.cursors.length===1;$("next").disabled=!appState.next;
  $("pageNo").textContent="第 "+appState.cursors.length+" 页";
}
function loading(page){
  if(page==="overview"){
    for(const id of ["queue","wait","orders","revenue"])$(id).textContent="—";
    for(const id of ["queueTime","waitTime"])$(id).textContent="读取中";
    for (const id of ["trendPlot", "donutPlot"]) clearPlot(id, "读取中…");
    $("programLegend").replaceChildren();placeholder($("windows"),"读取中…");
  }else if(page==="metrics"){placeholder($("metricRows"),"读取中…");$("metricNote").textContent="";}
  else{placeholder($("eventRows"),"读取中…");$("prev").disabled=$("next").disabled=true;$("pageNo").textContent="";}
}
async function show(reset=true){
  const ctx=begin(),page=pageFromHash();appState.page=page;
  history.replaceState(null,"","#"+page);
  for(const link of document.querySelectorAll("[data-page]")){
    $(link.dataset.page).hidden=link.dataset.page!==page;
    if(link.dataset.page===page)link.setAttribute("aria-current","page");else link.removeAttribute("aria-current");
  }
  $("title").textContent=$("crumb").textContent=pageNames[page];document.title=pageNames[page]+" · LuckyCode";
  $("subtitle").textContent=subtitles[page];notice("");
  if(reset)loading(page);
  try{
    if(!appState.sites.length){
      const result=await api("sites",{},ctx);appState.sites=result.rows;
      if(!result.rows.length)throw new Error("请先在 MySQL 初始化站点维表。");
      $("site").replaceChildren(...result.rows.map(s=>new Option(s.site_name+" · "+s.site_id,s.site_id)));
      const selected = chooseSite(result.rows);
      appState.site = $("site").value = selected.site_id;
      const day=selected.last_event?.slice(0,10)||businessDay();
      $("from").value=$("to").value=day;appState.range=rangeOf(day,day);
    }
    if(page==="overview")await overview(ctx);
    if(page==="metrics"){const n=Number($("metric").value);renderMetric(n,await queryMetric(n,ctx));}
    if(page==="events")await eventPage(ctx);
    connection(true);
  }catch(e){if(e.name!=="AbortError"){connection(false);notice(e.message+" 可点击「刷新数据」重试。");
    if(reset){for(const node of document.querySelectorAll("#"+page+" .empty"))node.textContent="未能载入数据";}}}
  finally{if(ctx.epoch===appState.epoch)screenBusy=false;}
}
async function tick(){
  if(document.hidden||screenBusy||liveBusy)return;
  const page=appState.page,n=Number($("metric").value);
  if(page==="events"||(page==="metrics"&&n>2))return;
  if(!appState.sites.length){show();return;}
  const ctx={epoch:appState.epoch,signal:requestGroup.signal};liveBusy=true;
  try{
    if(page==="overview"){
      const [q,w,windows]=await Promise.all([queryMetric(1,ctx),queryMetric(2,ctx,{latest:"1"}),queryMetric(2,ctx)]);
      renderLive(q,w);renderWindowRows(windows.rows);
    }else{renderMetric(n,await queryMetric(n,ctx));}
    connection(true);
    if($("notice").dataset.live==="1"){notice("");delete $("notice").dataset.live;}
  }catch(e){if(e.name!=="AbortError"){connection(false);notice("自动刷新失败，当前保留上次结果。"+e.message);$("notice").dataset.live="1";}}
  finally{if(ctx.epoch===appState.epoch)liveBusy=false;}
}
window.addEventListener("hashchange",()=>show());
$("refresh").onclick=()=>show();
$("site").onchange=()=>{appState.site=$("site").value;saveSite(appState.site);clearDetails();show();};
$("apply").onclick=()=>{
  const r = applyDates();
  if (!r) return;
  appState.range=r;clearDetails();show();
};
$("metric").onchange=()=>show();
$("allWindows").onclick=()=>{$("metric").value="2";location.hash="metrics";};
$("eventForm").onsubmit=e=>{e.preventDefault();resetPaging();show();};
$("resetEvents").onclick=()=>{clearDetails();show();};
$("prev").onclick=()=>{if(appState.cursors.length>1){appState.cursors.pop();show();}};
$("next").onclick=()=>{if(appState.next){appState.cursors.push(appState.next);show();}};
show();setInterval(tick,5000);
