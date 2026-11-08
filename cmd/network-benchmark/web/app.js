'use strict';
const $ = s => document.querySelector(s);
const esc = s => String(s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt = n => Number(n).toLocaleString(undefined,{maximumFractionDigits:1});
let state = {nodes:[],links:[],jobs:[],events:[]}, selected = null, errorTimer;
let selectedConnection = null;
let linking = null, hovered = null, hoverPoint = {x:0,y:0};
function showError(error){$('#error').textContent=error.message||String(error);$('#error').hidden=false;clearTimeout(errorTimer);errorTimer=setTimeout(()=>$('#error').hidden=true,7000);}
async function command(name,args={}){const res=await fetch('/api/command',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name,arguments:args})});const data=await res.json();if(!res.ok)throw new Error(data.error||res.statusText);await refresh();return data;}
async function refresh(){const res=await fetch('/api/state');if(!res.ok)throw new Error('Cannot read simulation state');update(await res.json());}
function options(select,items){const prior=select.value,signature=JSON.stringify(items);if(select.dataset.items===signature)return;select.dataset.items=signature;select.replaceChildren(...items.map(([value,label])=>{const o=document.createElement('option');o.value=value;o.textContent=label;return o;}));if(items.some(([value])=>value===prior))select.value=prior;}
function update(next){state=next;if(selected&&!state.nodes.some(n=>n.id===selected))selected=null;
const total=key=>state.nodes.reduce((s,n)=>s+n[key],0), sent=state.sent;
$('#metrics').innerHTML=[['Duplicates',fmt(total('push_duplicates')+total('repeated_responses')),`${fmt(total('push_duplicates'))} duplicate Push · ${fmt(total('repeated_responses'))} repeated reads`],['Messages delivered',fmt(state.delivered),`${fmt(sent)} sent · ${fmt(state.pending)} pending`],['Mean delivery',`${fmt(state.mean_delivery_ms)} ms`,sent?`${fmt(100*state.delivered/sent)}% delivered`:'Waiting for messages'],['Blob transfers',fmt(total('received_blobs')),'Received blob payloads']].map(([label,value,sub])=>`<div class="metric"><span>${label}</span><strong>${value}</strong><small>${sub}</small></div>`).join('');
$('#uptime').textContent=`${Math.floor(state.uptime_seconds)}s · seed ${state.seed}`;
if(document.activeElement!==$('#latency input'))$('#latency input').value=state.latency_ms;
const items=state.nodes.map(n=>[n.id,`${n.config.name} (${n.id})`]);document.querySelectorAll('.node-select').forEach(s=>options(s,items));
options($('#address-select'),state.nodes.flatMap(n=>n.addresses.map((a,i)=>[a,`${addressPrefix(n,a)} ${n.config.name} / address ${i+1} · ${a.slice(0,12)}…`])));
$('#jobs').innerHTML=state.jobs.length?`<table><thead><tr><th>Route</th><th>Interval</th><th>Sent</th><th>Errors</th><th></th></tr></thead><tbody>${state.jobs.map(j=>`<tr><td>${esc(j.from)} → ${esc(owner(j.to))}</td><td>${fmt(j.every_ms)} ms</td><td>${fmt(j.sent)}</td><td title="${esc(j.last_error||'')}">${fmt(j.errors)}</td><td><button data-stop="${j.id}">Stop</button></td></tr>`).join('')}</tbody></table>`:'<p>No recurring jobs. Add a workload from the sidebar.</p>';
renderLinks();
renderGraph();renderInspector();renderTooltip();renderConnection();}
function owner(address){return state.nodes.find(n=>n.addresses.includes(address))?.id||'removed';}
const graphHint = 'Drag to pan · Scroll to zoom · Shift-click nodes to connect · Click a link to inspect';
const topology = new TopologyGraph($('#graph'), {
  onNodeClick(node,event){
    const id=node.id;
    if(linking){const from=linking;linking=null;if(from!==id)command('connect',{a:from,b:id,enabled:true}).catch(showError);}
    else if(event.shiftKey&&selected&&selected!==id){const linked=state.links.some(l=>[l.a,l.b].includes(selected)&&[l.a,l.b].includes(id));command('connect',{a:selected,b:id,enabled:!linked}).catch(showError);}
    selected=id;renderGraph();renderInspector();renderTooltip();
  },
  onLinkClick(link){selectedConnection=`${link.snapshot.a}/${link.snapshot.b}`;renderConnection();renderGraph();},
  onNodeHover(node){hovered=node?.id||null;renderTooltip();},
  onDrag(active){if(active){hovered=null;tooltip.hidden=true;}}
});
function renderGraph(){
  if(linking&&!state.nodes.some(n=>n.id===linking))linking=null;
  $('#graph-instruction').textContent=linking?`Select a destination for ${linking}. Escape to cancel.`:graphHint;
  topology.update(state.nodes,state.links,selected,linking,selectedConnection);
  $('#empty').hidden=!!state.nodes.length;
  $('#graph-count').textContent=`${state.nodes.length} nodes · ${state.links.length} links`;
}
$('#layout').onclick=()=>topology.resetLayout();$('#fit').onclick=()=>topology.fit();
let linkPage=0;
const linksPerPage=100;
function renderLinks(){
  const pages=Math.max(1,Math.ceil(state.links.length/linksPerPage));linkPage=Math.min(linkPage,pages-1);
  const links=state.links.slice(linkPage*linksPerPage,(linkPage+1)*linksPerPage);
  $('#links').innerHTML=links.length?`<table><thead><tr><th>Link</th><th>RPC</th><th>Active</th><th>Errors</th><th>Traffic</th><th>Mean RPC</th><th></th></tr></thead><tbody>${links.map(l=>`<tr><td><button data-inspect-a="${esc(l.a)}" data-inspect-b="${esc(l.b)}">${esc(l.a)} ↔ ${esc(l.b)}</button></td><td title="${esc(JSON.stringify(l.methods))}">${fmt(l.calls)}</td><td>${l.in_flight}</td><td>${fmt(l.errors)}</td><td>${fmt(l.bytes/1024)} KiB</td><td>${fmt(l.mean_rpc_ms)} ms</td><td><button data-unlink-a="${esc(l.a)}" data-unlink-b="${esc(l.b)}">Cut</button></td></tr>`).join('')}</tbody></table>`:'<p>No links. Connect nodes to start exchanging blobs.</p>';
  $('#link-page').textContent=`${linkPage+1} / ${pages} · ${state.links.length} links`;
  $('#links-prev').disabled=linkPage===0;$('#links-next').disabled=linkPage===pages-1;
}
$('#links-prev').onclick=()=>{linkPage--;renderLinks();};$('#links-next').onclick=()=>{linkPage++;renderLinks();};
function blobHeatmap(prefixes) {
  const counts=Array.from({length:256},(_,byte)=>prefixes[byte.toString(16).padStart(2,'0')]||0);
  const peak=Math.max(...counts);
  const dots=counts.map((count,byte)=>{
    const label=`Byte 0x${byte.toString(16).padStart(2,'0')} (${byte}): ${fmt(count)} blobs`;
    const level=peak?Math.round(15*count/peak):0;
    return `<span class="byte-cell heat-${level}" role="img" aria-label="${label}" data-tooltip="${label}"></span>`;
  }).join('');
  return `<div class="blob-heatmap" role="group" aria-label="Live blobs by first byte">${dots}</div><div class="heatmap-scale"><span>0x00–0xff · row by row</span><span>0–${fmt(peak)} blobs</span></div>`;
}
function renderInspector(){const n=state.nodes.find(n=>n.id===selected);if(!n){$('#inspector').innerHTML='<h2>Node inspector</h2><p>Select a node on the graph.</p>';return;}
const rows=[['Live blobs',n.blobs],['Blobs sent',n.sent_blobs],['Blobs received',n.received_blobs],['Duplicate Push',n.push_duplicates],['Repeated GetSyncBlobs',n.repeated_responses],['New imports',n.new_imports],['Messages sent',n.sent_messages],['Messages received',n.received_messages],['Messages delivered',n.delivered_messages],['Publish failures',n.failed_messages]];
$('#inspector').innerHTML=`<h2>${esc(n.config.name)} <span class="muted">${esc(n.id)}</span></h2><div class="kv">${rows.map(([k,v])=>`<span>${k}</span><strong>${fmt(v)}</strong>`).join('')}</div><p>Coverage: ${n.coverage.map(p=>esc(p||'*')).join(', ')}</p><p>Live blobs by first byte</p>${blobHeatmap(n.prefixes)}${n.addresses.map((a,i)=>`<label>${addressPrefix(n,a)} Address ${i+1}<input class="address" readonly value="${esc(a)}"></label>`).join('')}<button data-connect="${esc(n.id)}">${linking===n.id?'Cancel connection':'Connect to another node'}</button> <button class="danger" data-delete="${esc(n.id)}">Delete node</button>`;}
function bindForm(id,fn){$(id).addEventListener('submit',async e=>{e.preventDefault();const buttons=[...e.target.querySelectorAll('button')];buttons.forEach(b=>b.disabled=true);try{await fn(new FormData(e.target),e.submitter?.value);}catch(err){showError(err);}finally{buttons.forEach(b=>b.disabled=false);}});}
bindForm('#create',async f=>{const raw=f.get('seeds').trim(),seeds=raw?raw.split(',').map(item=>{const match=item.trim().match(/^([0-9a-f]{0,8}):(\d+)$/);if(!match)throw new Error('Use comma-separated prefix:count pairs, e.g. ab:1000, f:50');return {prefix:match[1],count:Number(match[2])};}):[];const result=await command('create_node',{name:f.get('name'),addresses:Number(f.get('addresses')),target_leaves:Number(f.get('target_leaves')),seeds,size:{min:Number(f.get('size_min')),max:Number(f.get('size_max'))},ttl:{min:Number(f.get('ttl_min')),max:Number(f.get('ttl_max'))}});selected=result.id;renderGraph();renderInspector();});
bindForm('#latency',f=>command('set_latency',{latency_ms:Number(f.get('latency_ms'))}));
bindForm('#connect',(f,action)=>command('connect',{a:f.get('a'),b:f.get('b'),enabled:action==='connect'}));
bindForm('#send',(f,action)=>command(action==='job'?'add_job':'send_message',{from:f.get('from'),to:f.get('to'),...(action==='job'?{every_ms:Number(f.get('every_ms'))}:{})}));
document.addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;if(b.dataset.stop)command('delete_job',{id:Number(b.dataset.stop)}).catch(showError);if(b.dataset.delete)command('delete_node',{node:b.dataset.delete}).catch(showError);if(b.dataset.unlinkA)command('connect',{a:b.dataset.unlinkA,b:b.dataset.unlinkB,enabled:false}).catch(showError);});
const events=new EventSource('/api/events');events.onmessage=e=>{try{update(JSON.parse(e.data));$('#status').textContent='Live simulation';$('#status-dot').className='live';}catch(err){showError(err);}};events.onerror=()=>{$('#status').textContent='Reconnecting';$('#status-dot').className='';};
refresh().catch(showError);

function addressPrefix(node,address) {
  const stream=node.address_streams?.[address];
  return stream ? `(${stream.slice(0,4)})` : '';
}
const tooltip=document.createElement('div');
tooltip.id='node-tooltip';tooltip.hidden=true;tooltip.setAttribute('role','tooltip');document.body.append(tooltip);
function renderTooltip() {
  const n=state.nodes.find(n=>n.id===hovered);
  if(!n||linking){tooltip.hidden=true;return;}
  const rows=[['Live blobs',n.blobs],['Blobs sent',n.sent_blobs],['Blobs received',n.received_blobs],['Duplicate Push',n.push_duplicates],['Repeated GetSyncBlobs',n.repeated_responses],['New imports',n.new_imports],['Messages sent',n.sent_messages],['Messages received',n.received_messages],['Messages delivered',n.delivered_messages],['Publish failures',n.failed_messages]];
  tooltip.innerHTML=`<h2>${esc(n.config.name)} <span class="muted">${esc(n.id)}</span></h2><div class="kv">${rows.map(([label,value])=>`<span>${label}</span><strong>${fmt(value)}</strong>`).join('')}</div><p>Coverage: ${n.coverage.map(p=>esc(p||'*')).join(', ')}</p><p>Message TTL: ${n.config.ttl.min}–${n.config.ttl.max} s</p>`;
  tooltip.hidden=false;
  tooltip.style.left=`${Math.max(8,Math.min(hoverPoint.x+18,innerWidth-tooltip.offsetWidth-8))}px`;
  tooltip.style.top=`${Math.max(8,Math.min(hoverPoint.y+18,innerHeight-tooltip.offsetHeight-8))}px`;
}
$('#graph').addEventListener('pointermove',e=>{
  hoverPoint={x:e.clientX,y:e.clientY};renderTooltip();
});
$('#graph').addEventListener('pointerleave',()=>{hovered=null;tooltip.hidden=true;});
document.addEventListener('click',e=>{
  const connect=e.target.closest('[data-connect]');
  if(connect){linking=linking===connect.dataset.connect?null:connect.dataset.connect;renderGraph();renderInspector();renderTooltip();}
});
document.addEventListener('keydown',e=>{if(e.key==='Escape'){linking=null;renderGraph();renderInspector();$('#graph-instruction').textContent=graphHint;}});

function renderConnection() {
  const panel=$('#connection-inspector');
  const link=state.links.find(l=>`${l.a}/${l.b}`===selectedConnection);
  if(!link){panel.hidden=true;return;}
  panel.hidden=false;
  const fields=[['Push payloads','pushes'],['Duplicate Push','push_duplicates'],['GetSyncBlobs payloads','responses'],['Repeated responses','repeated_responses'],['Sync responses','sync_reads'],['Tree sample responses','samples'],['Replica probe responses','probes'],['Requested while already stored','known_requests'],['↳ Sync','known_sync_requests'],['↳ Tree sample','known_sample_requests'],['↳ Replica probe','known_probe_requests']];
  panel.innerHTML=`<h2>Connection ${esc(link.a)} ↔ ${esc(link.b)}</h2><p>Columns show payload direction. For GetSyncBlobs, the destination initiates the request.</p><div class="table-wrap"><table><thead><tr><th>Counter</th>${(link.directions||[]).map(d=>`<th>${esc(d.from)} → ${esc(d.to)}</th>`).join('')}</tr></thead><tbody>${fields.map(([label,key])=>`<tr><td>${label}</td>${(link.directions||[]).map(d=>`<td>${fmt(d[key])}</td>`).join('')}</tr>`).join('')}</tbody></table></div><p>RPC: ${fmt(link.calls)} · errors: ${fmt(link.errors)} · in flight: ${link.in_flight}</p><button class="danger" data-unlink-a="${esc(link.a)}" data-unlink-b="${esc(link.b)}">Disconnect</button>`;
}
document.addEventListener('click',e=>{const target=e.target.closest('[data-inspect-a]');if(target){selectedConnection=`${target.dataset.inspectA}/${target.dataset.inspectB}`;renderConnection();renderGraph();}});
