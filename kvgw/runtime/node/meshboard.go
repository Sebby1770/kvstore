package node

// meshboardHTML is the mesh control room served at GET /mesh. Like the KV
// dashboard it is one self-contained page (no build step, no dependencies) that
// polls the node's own JSON: /mesh/status for membership, consensus, transport,
// actors and the event log; the autonomy endpoints (/mesh/foresight, /mesh/time,
// /mesh/pressure, /replica, /mesh/offload, /mesh/spec, /mesh/fabric) for the
// self-managing layers; plus the lease / job / actor / replica / fabric
// endpoints for the controls. Any node serves it; every node shows the cluster
// from its own seat.
const meshboardHTML = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>KVStore Mesh</title>
<style>
  :root{
    --bg:#0b0d10; --panel:#12151b; --line:#1c2330;
    --phosphor:#9ae6b4; --amber:#e6b35a; --steel:#8b9bb4;
    --ink:#d5ddd8; --dim:#6d7b88; --bad:#e07a7a; --cyan:#7cc7e8;
  }
  *{box-sizing:border-box}
  html,body{margin:0;background:var(--bg);color:var(--ink);
    font-family:"IBM Plex Sans","Segoe UI",system-ui,sans-serif;}
  body{min-height:100vh;
    background-image:linear-gradient(rgba(139,155,180,.045) 1px,transparent 1px),
      linear-gradient(90deg,rgba(139,155,180,.045) 1px,transparent 1px);
    background-size:28px 28px;}
  .wrap{max-width:1240px;margin:0 auto;padding:28px 20px 64px}
  header.brand{display:flex;flex-wrap:wrap;gap:12px;align-items:baseline;margin-bottom:6px}
  h1{margin:0;font-size:22px;letter-spacing:.18em;text-transform:uppercase;color:var(--phosphor);
    text-shadow:0 0 18px rgba(154,230,180,.25);font-weight:650}
  .tag{color:var(--steel);font-size:12px;letter-spacing:.08em;text-transform:uppercase}
  a{color:var(--cyan)}
  .top{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:8px 0 18px;color:var(--steel);font-size:13px}
  .pill{padding:3px 10px;border-radius:999px;font-size:11px;letter-spacing:.08em;text-transform:uppercase;
    border:1px solid var(--line);white-space:nowrap}
  .pill.ok{color:var(--phosphor);border-color:rgba(154,230,180,.35);background:rgba(154,230,180,.08)}
  .pill.warn{color:var(--amber);border-color:rgba(230,179,90,.4);background:rgba(230,179,90,.08)}
  .pill.bad{color:var(--bad);border-color:rgba(224,122,122,.4);background:rgba(224,122,122,.08)}
  .pill.info{color:var(--cyan);border-color:rgba(124,199,232,.35);background:rgba(124,199,232,.07)}
  h2{font-size:11px;color:var(--steel);font-weight:600;margin:0 0 10px;text-transform:uppercase;letter-spacing:1.4px}
  .panel{border:1px solid var(--line);border-radius:4px;padding:14px;background:var(--panel);margin-bottom:16px;min-width:0}
  .cols{display:grid;grid-template-columns:1.05fr 1fr;gap:16px}
  .cols3{display:grid;grid-template-columns:repeat(3,1fr);gap:16px}
  #topo{display:block;width:100%;height:auto;background:#0b0d10;border:1px solid var(--line);border-radius:3px}
  table{width:100%;border-collapse:collapse;font-size:12.5px}
  th,td{text-align:left;padding:6px 7px;border-bottom:1px solid var(--line);font-variant-numeric:tabular-nums;
    overflow:hidden;text-overflow:ellipsis;white-space:nowrap;max-width:220px}
  th{color:var(--steel);font-weight:500;letter-spacing:.04em;text-transform:uppercase;font-size:10.5px}
  .muted{color:var(--dim)}
  .st-alive{color:var(--phosphor)} .st-suspect{color:var(--amber)} .st-dead,.st-left{color:var(--bad)}
  .bar{height:6px;background:#0b0d10;border:1px solid var(--line);border-radius:2px;overflow:hidden;min-width:60px}
  .bar>i{display:block;height:100%;background:linear-gradient(90deg,var(--phosphor),var(--cyan))}
  .kv{display:grid;grid-template-columns:repeat(auto-fill,minmax(112px,1fr));gap:8px;margin-bottom:12px}
  .metric{border:1px solid var(--line);border-radius:4px;padding:8px 10px;background:#0f1217}
  .metric .k{font-size:10px;color:var(--steel);letter-spacing:.08em;text-transform:uppercase}
  .metric .v{font-size:17px;font-weight:600;color:var(--phosphor);font-variant-numeric:tabular-nums;margin-top:2px;
    overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
  .row{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-top:8px}
  input{background:#0b0d10;color:var(--ink);border:1px solid var(--line);border-radius:3px;padding:7px 9px;
    font:inherit;font-size:13px;min-width:0}
  input:focus{outline:1px solid var(--phosphor);border-color:var(--phosphor)}
  button{background:transparent;color:var(--phosphor);border:1px solid rgba(154,230,180,.45);border-radius:3px;
    padding:7px 12px;font:inherit;font-size:11.5px;letter-spacing:.06em;text-transform:uppercase;cursor:pointer}
  button:hover{background:rgba(154,230,180,.1)}
  button.ghost{color:var(--steel);border-color:var(--line)}
  button.amber{color:var(--amber);border-color:rgba(230,179,90,.45)}
  .out{margin-top:8px;font-size:12.5px;color:var(--steel);font-variant-numeric:tabular-nums;min-height:17px;word-break:break-all}
  #events{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:12px;background:#0b0d10;
    border:1px solid var(--line);border-radius:3px;padding:8px 10px;max-height:260px;overflow:auto;line-height:1.55;
    color:var(--steel);white-space:pre}
  #events .k-swim{color:var(--cyan)} #events .k-raft{color:var(--phosphor)} #events .k-ring{color:var(--amber)}
  #events .k-actor{color:#c5a3ef} #events .k-bad{color:var(--bad)}
  #events .k-replica{color:#8fd3c8} #events .k-time{color:#b8c7a0} #events .k-foresight{color:var(--amber)}
  .scroll{overflow-x:auto}
  .sect{display:flex;align-items:center;gap:10px;margin:26px 0 12px;color:var(--amber);font-size:11px;
    letter-spacing:.22em;text-transform:uppercase}
  .sect::after{content:"";flex:1;height:1px;background:linear-gradient(90deg,rgba(230,179,90,.35),transparent)}
  .bar.warn>i{background:var(--amber)} .bar.bad>i{background:var(--bad)}
  .why{color:var(--dim);font-size:11.5px}
  .metric .v.s{font-size:12.5px;font-weight:500;padding-top:4px}
  select{background:#0b0d10;color:var(--ink);border:1px solid var(--line);border-radius:3px;padding:7px 6px;
    font:inherit;font-size:13px}
  td.val{max-width:260px}
  @media(max-width:900px){
    .cols,.cols3{grid-template-columns:1fr}
    input,button,select{min-height:42px;font-size:15px}
    .wrap{padding:16px 12px 48px}
  }
</style>
</head>
<body>
<div class="wrap">
  <header class="brand">
    <h1>KVStore Mesh</h1>
    <span class="tag">distributed runtime · KTP transport · SWIM · Raft · virtual actors</span>
    <span style="margin-left:auto" class="tag"><a href="/dashboard">kv control room →</a></span>
  </header>
  <div class="top" id="top"><span class="muted">connecting…</span></div>

  <div class="cols">
    <div class="panel">
      <h2>topology · gossip view from this node</h2>
      <svg id="topo" viewBox="0 0 520 330" aria-label="cluster topology"></svg>
      <div class="out muted" id="topocap">edges are live KTP connections, labelled with smoothed RTT</div>
    </div>
    <div class="panel">
      <h2>consensus · control plane</h2>
      <div class="kv" id="raftkv"></div>
      <div class="scroll"><table><thead><tr><th>peer</th><th>role</th><th>match</th><th>next</th><th>state</th><th>replication</th></tr></thead>
        <tbody id="progress"></tbody></table></div>
    </div>
  </div>

  <div class="panel">
    <h2>members · SWIM</h2>
    <div class="scroll"><table><thead><tr><th>name</th><th>address</th><th>state</th><th>incarnation</th><th>raft</th><th>http</th><th>since</th></tr></thead>
      <tbody id="members"></tbody></table></div>
  </div>

  <div class="panel">
    <h2>transport · KTP connections from this node</h2>
    <div class="scroll"><table><thead><tr><th>peer</th><th>srtt</th><th>min rtt</th><th>cwnd</th><th>in flight</th><th>sent</th><th>lost</th><th>retransmits</th><th>streams</th><th>cc</th></tr></thead>
      <tbody id="conns"></tbody></table></div>
  </div>

  <div class="sect">autonomous fabric · self-managing layers</div>

  <div class="cols">
    <div class="panel" id="p-foresight">
      <h2>failure forecasts · foresight</h2>
      <div class="scroll"><table><thead><tr><th>peer</th><th>state</th><th>risk</th><th>trend</th><th>rtt ×</th><th>why</th></tr></thead>
        <tbody id="foresight"></tbody></table></div>
      <div class="out muted" id="foresightcap">LSTM forecasts + φ-accrual + fuzzy rules over probes and transport telemetry</div>
    </div>
    <div class="panel" id="p-time">
      <h2>clock discipline · PTP / HLC</h2>
      <div class="kv" id="timekv"></div>
      <div class="out muted" id="timecap">offsets measured against the elected grandmaster; ε bounds the true time</div>
    </div>
  </div>

  <div class="cols">
    <div class="panel" id="p-replica">
      <h2>replicated objects · causal delta-CRDTs</h2>
      <div class="kv" id="replicakv"></div>
      <div class="row" style="margin-top:0">
        <select id="rkind" aria-label="object kind">
          <option value="counter">counter</option><option value="set">set</option>
          <option value="register">register</option><option value="mvregister">mv-register</option>
        </select>
        <input id="rname" placeholder="name" value="visits" size="9" />
        <input id="rval" placeholder="amount / value" value="1" size="10" />
        <button id="rapply">apply</button>
        <button id="rremove" class="amber">remove</button>
      </div>
      <div class="out" id="rout"></div>
      <div class="scroll"><table><thead><tr><th>object</th><th>kind</th><th>value</th></tr></thead>
        <tbody id="replica"></tbody></table></div>
      <div class="out muted" id="replicacap"></div>
    </div>
    <div class="panel" id="p-pressure">
      <h2>backpressure · APP_PRESSURE</h2>
      <div class="kv" id="pressurekv"></div>
      <div class="scroll"><table><thead><tr><th>peer</th><th>credits</th><th>load</th><th>queue</th></tr></thead>
        <tbody id="pressure"></tbody></table></div>
    </div>
  </div>

  <div class="cols">
    <div class="panel" id="p-offload">
      <h2>data path · offload programs</h2>
      <div class="scroll"><table><thead><tr><th>program</th><th>insns</th><th>runs</th><th>pass</th><th>tx</th><th>redirect</th><th>drop</th><th>faults</th></tr></thead>
        <tbody id="offload"></tbody></table></div>
      <div class="out" id="offloadcap"></div>
    </div>
    <div class="panel" id="p-spec">
      <h2>speculation · hedged reads</h2>
      <div class="kv" id="speckv"></div>
      <div class="scroll"><table><thead><tr><th>coordinator</th><th>load</th><th>queue</th><th>p50</th><th>p99</th><th>digest age</th></tr></thead>
        <tbody id="spec"></tbody></table></div>
    </div>
  </div>

  <div class="panel" id="p-fabric">
      <h2>memory fabric · one-sided verbs</h2>
      <div class="kv" id="fabrickv"></div>
      <div class="row" style="margin-top:0">
        <input id="fmember" placeholder="member" value="" size="7" />
        <input id="fkey" placeholder="key" value="greeting" size="8" />
        <input id="fval" placeholder="value (put)" value="hello" size="9" />
        <button id="fget">read</button>
        <button id="fput" class="ghost">put here</button>
      </div>
      <div class="out" id="fout"></div>
    </div>

  <div class="cols3">
    <div class="panel">
      <h2>leases · fencing tokens</h2>
      <div class="row" style="margin-top:0">
        <input id="lname" placeholder="lease" value="leader-election" size="12" />
        <input id="lholder" placeholder="holder" value="worker-a" size="8" />
        <input id="lttl" placeholder="ttl" value="10s" size="4" />
      </div>
      <div class="row">
        <button id="lacq">acquire</button>
        <button id="lren" class="ghost">renew</button>
        <button id="lrel" class="amber">release</button>
      </div>
      <div class="out" id="lout"></div>
      <div class="scroll"><table><thead><tr><th>name</th><th>holder</th><th>token</th><th>expires</th></tr></thead>
        <tbody id="leases"></tbody></table></div>
    </div>
    <div class="panel">
      <h2>job queues · at-least-once</h2>
      <div class="row" style="margin-top:0">
        <input id="jq" placeholder="queue" value="emails" size="8" />
        <input id="jp" placeholder="payload" value="hello" size="10" />
      </div>
      <div class="row">
        <button id="jenq">enqueue</button>
        <button id="jclaim" class="ghost">claim</button>
        <button id="jdone" class="ghost">complete</button>
        <button id="jfail" class="amber">fail</button>
      </div>
      <div class="out" id="jout"></div>
      <div class="scroll"><table><thead><tr><th>queue</th><th>ready</th><th>in flight</th><th>done</th><th>dead</th></tr></thead>
        <tbody id="queues"></tbody></table></div>
    </div>
    <div class="panel">
      <h2>virtual actors · on this node</h2>
      <div class="row" style="margin-top:0">
        <input id="atype" placeholder="type" value="counter" size="7" />
        <input id="akey" placeholder="key" value="visits" size="8" />
        <input id="amsg" placeholder="message" value="inc 1" size="7" />
        <button id="aask">ask</button>
      </div>
      <div class="out" id="aout"></div>
      <div class="scroll"><table><thead><tr><th>actor</th><th>messages</th><th>age</th></tr></thead>
        <tbody id="actors"></tbody></table></div>
    </div>
  </div>

  <div class="panel">
    <h2>event log · hybrid-logical-clock ordered</h2>
    <div id="events" class="muted">waiting for events…</div>
  </div>
</div>
<script>
(function(){
  function el(id){return document.getElementById(id);}
  function esc(t){var d=document.createElement('div');d.textContent=(t==null?'':String(t));return d.innerHTML;}
  function num(v){var n=Number(v);return isFinite(n)?n:0;}
  function ms(v){var n=num(v);return n>=100?n.toFixed(0)+' ms':n>=10?n.toFixed(1)+' ms':n.toFixed(2)+' ms';}
  function bytes(v){var n=num(v);if(n>=1<<20)return (n/(1<<20)).toFixed(1)+' MiB';if(n>=1024)return (n/1024).toFixed(1)+' KiB';return n+' B';}
  function ago(iso){if(!iso)return '—';var t=Date.parse(iso);if(!t)return '—';var s=Math.max(0,Math.round((Date.now()-t)/1000));
    if(s<60)return s+'s';if(s<3600)return Math.floor(s/60)+'m';return Math.floor(s/3600)+'h';}
  function untilNs(unixNanos){if(!unixNanos)return '—';var s=Math.round((num(unixNanos)/1e6-Date.now())/1000);return s<=0?'expired':s+'s';}
  function post(u,body){return fetch(u,{method:'POST',body:body||''}).then(function(r){
    return r.text().then(function(t){var j=null;try{j=JSON.parse(t);}catch(e){}return {status:r.status,json:j,text:t};});});}
  var lastJob=null;
  var status=null;

  function renderTop(s){
    var n=s.node||{}, r=s.raft||{}, ring=(s.control||{}).ring||{};
    var role=(r.role||'—').toLowerCase();
    var cls=role==='leader'?'ok':role==='follower'?'info':role==='candidate'||role==='precandidate'?'warn':'';
    var alive=(s.members||[]).filter(function(m){return m.state==='alive';}).length;
    el('top').innerHTML=[
      '<span class="pill ok">'+esc(n.name||'?')+'</span>',
      '<span class="muted">'+esc(n.addr||'')+'</span>',
      '<span class="pill '+cls+'">raft '+esc(role)+'</span>',
      '<span class="pill">term '+esc(r.term||0)+'</span>',
      '<span class="pill info">leader '+esc(r.leader||'none')+'</span>',
      '<span class="pill '+(alive===(s.members||[]).length?'ok':'warn')+'">'+alive+'/'+(s.members||[]).length+' alive</span>',
      '<span class="pill">ring epoch '+esc(ring.epoch||0)+'</span>',
      '<span class="muted" style="margin-left:auto">hlc '+esc(n.hlc||'')+'</span>'
    ].join('');
  }

  function renderTopo(s){
    var svg=el('topo'), W=520, H=330, cx=W/2, cy=H/2+4, R=118;
    var members=(s.members||[]).slice().sort(function(a,b){return a.name<b.name?-1:1;});
    var me=(s.node||{}).name, leader=(s.raft||{}).leader;
    var pos={};
    members.forEach(function(m,i){
      var a=-Math.PI/2+i*2*Math.PI/Math.max(1,members.length);
      pos[m.name]={x:cx+R*Math.cos(a),y:cy+R*Math.sin(a)};
    });
    var parts=[];
    (s.transport||[]).forEach(function(c){
      var p=pos[c.peer], q=pos[me];
      if(!p||!q) return;
      var mx=(p.x+q.x)/2, my=(p.y+q.y)/2;
      parts.push('<line x1="'+q.x.toFixed(1)+'" y1="'+q.y.toFixed(1)+'" x2="'+p.x.toFixed(1)+'" y2="'+p.y.toFixed(1)+
        '" stroke="#7cc7e8" stroke-opacity=".55" stroke-width="1.4" stroke-dasharray="4 4">'+
        '<animate attributeName="stroke-dashoffset" from="16" to="0" dur="1.2s" repeatCount="indefinite"/></line>');
      parts.push('<text x="'+mx.toFixed(1)+'" y="'+(my-4).toFixed(1)+'" fill="#8b9bb4" font-size="10" text-anchor="middle">'+esc(ms(c.srtt_ms))+'</text>');
    });
    members.forEach(function(m){
      var p=pos[m.name];
      var col=m.state==='alive'?'#9ae6b4':m.state==='suspect'?'#e6b35a':'#e07a7a';
      if(m.name===leader){
        parts.push('<circle cx="'+p.x.toFixed(1)+'" cy="'+p.y.toFixed(1)+'" r="21" fill="none" stroke="#9ae6b4" stroke-opacity=".5" stroke-width="1.2">'+
          '<animate attributeName="r" values="18;25;18" dur="2.4s" repeatCount="indefinite"/></circle>');
      }
      parts.push('<circle cx="'+p.x.toFixed(1)+'" cy="'+p.y.toFixed(1)+'" r="13" fill="#12151b" stroke="'+col+'" stroke-width="'+(m.name===me?3:1.6)+'"/>');
      parts.push('<text x="'+p.x.toFixed(1)+'" y="'+(p.y+4).toFixed(1)+'" fill="'+col+'" font-size="10.5" text-anchor="middle" font-weight="600">'+esc(m.name.slice(0,4))+'</text>');
      var ly=p.y>cy?p.y+30:p.y-21;
      parts.push('<text x="'+p.x.toFixed(1)+'" y="'+ly.toFixed(1)+'" fill="#6d7b88" font-size="9.5" text-anchor="middle">'+esc(m.state+(m.name===leader?' · leader':''))+'</text>');
    });
    if(!members.length) parts.push('<text x="20" y="30" fill="#6d7b88" font-size="12">no members yet</text>');
    svg.innerHTML=parts.join('');
  }

  function renderRaft(s){
    var r=s.raft||{}, ctl=s.control||{}, ring=ctl.ring||{};
    var cells=[['term',r.term],['commit',r.commit],['applied',r.applied],['voters',(r.voters||[]).length],
      ['learners',(r.learners||[]).length],['ring nodes',(ring.nodes||[]).length],['rf/r/w',(ring.rf||0)+'/'+(ring.r||0)+'/'+(ring.w||0)],
      ['leases',ctl.leases||0]];
    el('raftkv').innerHTML=cells.map(function(c){return '<div class="metric"><div class="k">'+c[0]+'</div><div class="v">'+esc(c[1]==null?0:c[1])+'</div></div>';}).join('');
    var prog=r.progress||{}, names=Object.keys(prog).sort(), last=num(r.last_index||r.commit);
    var voters={};(r.voters||[]).forEach(function(v){voters[v]=1;});
    el('progress').innerHTML=names.map(function(id){
      var p=prog[id]||{}, pct=last?Math.max(0,Math.min(100,Math.round(num(p.match)/last*100))):0;
      return '<tr><td>'+esc(id)+'</td><td>'+(voters[id]?'voter':'learner')+'</td><td>'+esc(p.match)+'</td><td>'+esc(p.next)+'</td><td>'+esc(p.state||'')+
        '</td><td><div class="bar"><i style="width:'+pct+'%"></i></div></td></tr>';
    }).join('')||'<tr><td colspan="6" class="muted">'+(r.role==='leader'?'no peers':'replication progress is tracked by the leader ('+esc(r.leader||'none')+')')+'</td></tr>';
  }

  function renderMembers(s){
    var r=s.raft||{}, voters={}, learners={};
    (r.voters||[]).forEach(function(v){voters[v]=1;});(r.learners||[]).forEach(function(v){learners[v]=1;});
    el('members').innerHTML=(s.members||[]).map(function(m){
      var meta=m.meta||{};
      var http=meta.http?'<a href="http://'+esc(meta.http)+'/mesh">'+esc(meta.http)+'</a>':'—';
      return '<tr><td>'+esc(m.name)+'</td><td>'+esc(m.addr)+'</td><td class="st-'+esc(m.state)+'">'+esc(m.state)+'</td><td>'+esc(m.incarnation)+
        '</td><td>'+(voters[m.name]?'voter':learners[m.name]?'learner':'—')+'</td><td>'+http+'</td><td>'+esc(ago(m.since))+'</td></tr>';
    }).join('')||'<tr><td colspan="7" class="muted">no members</td></tr>';
  }

  function renderConns(s){
    el('conns').innerHTML=(s.transport||[]).map(function(c){
      return '<tr><td>'+esc(c.peer||c.addr)+'</td><td>'+ms(c.srtt_ms)+'</td><td>'+ms(c.min_rtt_ms)+'</td><td>'+bytes(c.cwnd)+'</td><td>'+bytes(c.bytes_in_flight)+
        '</td><td>'+esc(c.packets_sent)+'</td><td>'+esc(c.packets_lost)+'</td><td>'+esc(c.retransmits)+'</td><td>'+esc(c.streams)+'</td><td>'+esc(c.congestion||'')+'</td></tr>';
    }).join('')||'<tr><td colspan="10" class="muted">no connections yet</td></tr>';
  }

  function renderControl(s){
    var ctl=s.control||{};
    el('leases').innerHTML=(ctl.lease_list||[]).map(function(l){
      return '<tr><td>'+esc(l.name)+'</td><td>'+esc(l.holder)+'</td><td>'+esc(l.token)+'</td><td>'+esc(untilNs(l.expires_at))+'</td></tr>';
    }).join('')||'<tr><td colspan="4" class="muted">no leases</td></tr>';
    var qs=ctl.queues||{}, names=Object.keys(qs).sort();
    el('queues').innerHTML=names.map(function(q){var x=qs[q]||{};
      return '<tr><td>'+esc(q)+'</td><td>'+esc(x.ready||0)+'</td><td>'+esc(x.in_flight||0)+'</td><td>'+esc(x.completed||0)+'</td><td>'+esc(x.dead||0)+'</td></tr>';
    }).join('')||'<tr><td colspan="5" class="muted">no queues</td></tr>';
  }

  function renderActors(s){
    var a=s.actors||{};
    el('actors').innerHTML=(a.activations||[]).map(function(x){
      return '<tr><td>'+esc(x.type+'/'+x.key)+'</td><td>'+esc(x.messages||0)+'</td><td>'+esc(ago(x.activated))+'</td></tr>';
    }).join('')||'<tr><td colspan="3" class="muted">no activations here</td></tr>';
  }

  function renderEvents(s){
    var ev=(s.events||[]).slice().reverse();
    el('events').innerHTML=ev.map(function(e){
      var k=String(e.kind||''), cls='k-'+k.split('.')[0];
      if(/dead|fail|lost|stale|reject/.test(k)) cls='k-bad';
      return '<span class="'+cls+'">'+esc(e.hlc||'')+'  '+esc(k.padEnd(18))+'  '+esc(e.detail||'')+'</span>';
    }).join('\n')||'<span class="muted">no events yet</span>';
  }

  // ---- autonomy panels ----
  function getJSON(u){return fetch(u).then(function(r){return r.ok?r.json():null;}).catch(function(){return null;});}
  function nsms(v){return ms(num(v)/1e6);}
  function metric(k,v,title,small){return '<div class="metric" title="'+esc(title||v)+'"><div class="k">'+esc(k)+'</div><div class="v'+(small?' s':'')+'">'+esc(v)+'</div></div>';}
  function barOf(frac,cls){var f=Math.max(0,Math.min(1,num(frac)));return '<div class="bar '+(cls||'')+'"><i style="width:'+(f*100).toFixed(1)+'%"></i></div>';}
  function placeholder(id,cols,text){el(id).innerHTML='<tr><td colspan="'+cols+'" class="muted">'+esc(text)+'</td></tr>';}
  function shortReplica(id){id=String(id||'');var i=id.lastIndexOf('#');return i<0?id:id.slice(0,i)+'#'+id.slice(i+1,i+7);}
  function showValue(v){if(v==null)return '—';if(Array.isArray(v))return v.length?v.join(', '):'∅';return String(v);}

  function renderForesight(fs){
    if(!Array.isArray(fs)){placeholder('foresight',6,fs===null?'unavailable':'no peers');return;}
    if(!fs.length){placeholder('foresight',6,'no peers to forecast');return;}
    el('foresight').innerHTML=fs.map(function(a){
      var st=String(a.state||'');
      var cls=st==='healthy'?'ok':st==='degrading'?'warn':st==='failing'?'bad':'';
      var barCls=st==='failing'?'bad':st==='degrading'?'warn':'';
      return '<tr><td>'+esc(a.peer)+'</td><td><span class="pill '+cls+'">'+esc(st||'?')+'</span></td>'+
        '<td title="score '+esc(num(a.score).toFixed(3))+'">'+barOf(a.score,barCls)+'</td>'+
        '<td>'+esc((num(a.forecast)>=0?'+':'')+num(a.forecast).toFixed(2))+'σ</td>'+
        '<td>'+esc((1+num(a.rtt_inflation)).toFixed(2))+'</td>'+
        '<td class="why">'+esc((a.reasons||[]).join(', '))+(a.hung?' · hung':'')+'</td></tr>';
    }).join('');
  }

  function renderTime(t){
    if(!t){el('timekv').innerHTML='<span class="muted">unavailable</span>';return;}
    var c=t.clock||{};
    var role=c.master?'grandmaster':c.synced?'synced':'free-running';
    el('timekv').innerHTML=[
      metric('role',role),
      metric('grandmaster',t.grandmaster||'—','',true),
      metric('ε bound','±'+nsms(c.epsilon),'half-width of the interval that holds true time'),
      metric('last offset',nsms(t.last_offset_ns)),
      metric('path delay',nsms(t.last_delay_ns)),
      metric('rate',num(c.rate_ppm).toFixed(1)+' ppm'),
      metric('samples',num(c.samples)),
      metric('steps',num(c.steps)),
      metric('hlc',t.hlc||'—','hybrid logical clock: wall ms . logical',true)
    ].join('');
    el('timecap').className='out'+(c.synced||c.master?' muted':'');
    el('timecap').textContent=c.synced||c.master?'offsets measured against the elected grandmaster; ε bounds the true time':'not yet disciplined: waiting for grandmaster sync';
  }

  function renderPressure(p){
    if(!p){el('pressurekv').innerHTML='<span class="muted">unavailable</span>';placeholder('pressure',4,'unavailable');return;}
    var s=p.server||{}, c=p.client||{};
    var act=num(s.active), mx=num(s.max_concurrent), q=num(s.queued), mq=num(s.max_queue);
    el('pressurekv').innerHTML=[
      '<div class="metric"><div class="k">active '+act+'/'+(mx||'∞')+'</div>'+barOf(mx?act/mx:0,mx&&act/mx>.8?'warn':'')+'</div>',
      '<div class="metric"><div class="k">queued '+q+'/'+(mq||'∞')+'</div>'+barOf(mq?q/mq:0,mq&&q/mq>.5?'bad':'')+'</div>',
      metric('admitted',num(s.admitted)),
      metric('rejected',num(s.rejected)),
      metric('throttled',num(c.throttled),'calls this node held back for lack of credits')
    ].join('');
    var peers=p.peers||{}, names=Object.keys(peers).sort();
    if(!names.length){placeholder('pressure',4,'no pressure reports yet');return;}
    el('pressure').innerHTML=names.map(function(n){
      var x=peers[n]||{}, load=num(x.load_permille)/1000;
      return '<tr><td>'+esc(n)+'</td><td>'+esc(num(x.credits))+'</td><td>'+barOf(load,load>.8?'bad':load>.5?'warn':'')+'</td><td>'+esc(num(x.queue))+'</td></tr>';
    }).join('');
  }

  function renderReplica(r){
    if(!r){el('replicakv').innerHTML='<span class="muted">unavailable</span>';placeholder('replica',3,'unavailable');return;}
    var d=r.delivery||{}, st=r.replica||{}, ps=st.persist;
    var kv=[
      metric('replica',shortReplica(st.replica)||'—',st.replica||'',true),
      metric('synced',(st.synced||[]).length+' peers',(st.synced||[]).join('\n')),
      metric('origins',num(d.origins)),
      metric('delivered',num(d.delivered)),
      metric('waiting',num(d.buffered),'messages held for missing causal predecessors'),
      metric('repair log',num(d.logged),'kept until every member has them'),
      metric('repaired',num(d.repaired)),
      metric('origin keys',d.signed?'Ed25519':'unsigned',d.signed?'every message this replica sends is signed by its key; peers refuse anything under its name without that signature':'this replica does not sign')
    ];
    var refused=num(d.forged)+num(st.foreign);
    if(refused) kv.push(metric('refused',refused,num(d.forged)+' forged message(s), '+num(st.foreign)+' update(s) adding to another replica'));
    if(ps) kv.push(metric('on disk',ps.error?'error':ps.saves?bytes(ps.bytes):'not yet',ps.error||ps.path||''));
    el('replicakv').innerHTML=kv.join('');
    var objs=r.objects||{}, names=Object.keys(objs).sort();
    el('replica').innerHTML=names.length?names.map(function(n){
      var o=objs[n]||{}, v=showValue(o.value);
      return '<tr><td>'+esc(n)+'</td><td><span class="pill info">'+esc(o.kind||'?')+'</span></td><td class="val" title="'+esc(v)+'">'+esc(v)+'</td></tr>';
    }).join(''):'<tr><td colspan="3" class="muted">no replicated objects yet — apply one above</td></tr>';
    var cap=[];
    if(ps&&ps.restored) cap.push('restored '+num(ps.restored_objects)+' object(s) from disk (previous life '+shortReplica(ps.restored_from)+')');
    if(ps&&ps.saves) cap.push('saved '+num(ps.saves)+'× · last '+ago(ps.saved_at));
    if(num(st.rejected)) cap.push(num(st.rejected)+' snapshot object(s) rejected');
    if(num(st.unrouted)) cap.push(num(st.unrouted)+' datagram(s) awaiting membership');
    if(num(d.forged)) cap.push(num(d.forged)+' forged message(s) refused');
    if(num(st.foreign)) cap.push(num(st.foreign)+' update(s) made in another replica\'s name refused');
    if(num(d.unsigned)) cap.push(num(d.unsigned)+' unsigned message(s) from pre-2.3 members');
    el('replicacap').textContent=cap.join(' · ')||'every process is a new replica; peers and the data directory bring its state back';
  }

  function renderOffload(o){
    if(!o){placeholder('offload',8,'unavailable');el('offloadcap').textContent='';return;}
    var progs=o.programs||[];
    el('offload').innerHTML=progs.length?progs.map(function(p){
      var s=p.stats||{}, v=s.verdicts||{};
      return '<tr><td>'+esc(p.name)+'</td><td>'+esc(num(p.instructions))+'</td><td>'+esc(num(s.runs))+'</td><td>'+esc(num(v.pass))+
        '</td><td>'+esc(num(v.tx))+'</td><td>'+esc(num(v.redirect))+'</td><td>'+esc(num(v.drop))+'</td><td'+(num(s.faults)?' class="st-dead"':'')+'>'+esc(num(s.faults))+'</td></tr>';
    }).join(''):'<tr><td colspan="8" class="muted">no programs attached</td></tr>';
    var f=o.filter||{}, cap=['hook: answered in-path '+num(f.TX),'consumed '+num(f.Consumed),'dropped '+num(f.Dropped)];
    if(num(f.Aborted)) cap.push('aborted '+num(f.Aborted));
    var rl=o.rate_limiter;
    if(rl) cap.push('rate limiter '+num(rl.rate_per_peer)+'/s per source (burst '+num(rl.burst)+', tracking '+num(rl.tracked)+')');
    el('offloadcap').textContent=cap.join(' · ');
  }

  function renderSpec(sp){
    if(!sp){el('speckv').innerHTML='<span class="muted">unavailable</span>';placeholder('spec',6,'unavailable');return;}
    var e=sp.executor||{}, g=sp.registry||{};
    el('speckv').innerHTML=[
      metric('reads',num(e.calls)),metric('hedges',num(e.hedges)),metric('hedge wins',num(e.hedge_wins)),
      metric('failovers',num(e.failovers)),metric('cancelled',num(e.cancels)+num(g.cancelled),'losing copies cancelled'),
      metric('denied',num(e.denied),'hedges refused by the hedging budget')
    ].join('');
    var ds=(sp.digests||[]).slice().sort(function(a,b){return String(a.n).localeCompare(String(b.n));});
    el('spec').innerHTML=ds.length?ds.map(function(d){
      var age=d.t?Math.max(0,(Date.now()-num(d.t)/1e6)/1000):null;
      return '<tr><td title="'+esc(d.a)+'">'+esc(d.n)+'</td><td>'+barOf(num(d.l)/1000,num(d.l)>800?'bad':num(d.l)>500?'warn':'')+'</td><td>'+esc(num(d.q))+
        '</td><td>'+esc(nsms(d.p50))+'</td><td>'+esc(nsms(d.p99))+'</td><td>'+(age==null?'—':esc(age<1?'<1s':Math.round(age)+'s'))+'</td></tr>';
    }).join(''):'<tr><td colspan="6" class="muted">no load digests gossiped yet</td></tr>';
  }

  function renderFabric(f){
    if(!f){el('fabrickv').innerHTML='<span class="muted">unavailable</span>';return;}
    var s=f.stats||{}, ix=f.index;
    el('fabrickv').innerHTML=[
      metric('regions',num(s.regions)),metric('verbs served',num(s.verbs_served),'executed in the packet path for peers'),
      metric('verbs issued',num(s.verbs_issued)),metric('local',num(s.verbs_local)),
      metric('retries',num(s.retries)),metric('dedup hits',num(s.dedup_hits)),metric('denied',num(s.denied)),
      metric('index',ix?bytes(ix.size):'off',ix?('region '+ix.region+' · rkey '+ix.key+' @ '+ix.addr):'fabric index disabled on this node')
    ].join('');
  }

  var autoBusy=false, autoTick=0;
  function refreshAutonomy(){
    if(autoBusy) return;
    autoBusy=true;
    Promise.all([getJSON('/mesh/foresight'),getJSON('/mesh/time'),getJSON('/mesh/pressure'),getJSON('/replica'),
      getJSON('/mesh/offload'),getJSON('/mesh/spec'),getJSON('/mesh/fabric')]).then(function(x){
      var fns=[renderForesight,renderTime,renderPressure,renderReplica,renderOffload,renderSpec,renderFabric];
      fns.forEach(function(fn,i){try{fn(x[i]);}catch(e){}});
    }).then(function(){autoBusy=false;},function(){autoBusy=false;});
  }

  function replicaOp(remove){
    var kind=el('rkind').value, name=el('rname').value.trim(), val=el('rval').value;
    if(!name){el('rout').textContent='name the object first';return;}
    var body;
    if(kind==='counter'){
      if(remove){el('rout').textContent='counters only add (use a negative amount)';return;}
      var n=parseInt(val,10);
      if(!isFinite(n)){el('rout').textContent='a counter takes a whole number';return;}
      body={action:'add',amount:n};
    } else if(kind==='set'){
      body={action:remove?'remove':'add',value:val};
    } else {
      if(remove){el('rout').textContent='registers are overwritten, not removed';return;}
      body={action:'set',value:val};
    }
    post('/replica/'+encodeURIComponent(kind)+'/'+encodeURIComponent(name),JSON.stringify(body)).then(function(res){
      var j=res.json||{};
      el('rout').textContent=kind+' '+name+' → '+res.status+(j.value!==undefined?' · '+showValue(j.value):'')+(j.error?' · '+j.error:'');
      autoBusy=false;refreshAutonomy();
    });
  }

  function fabricOp(put){
    var key=el('fkey').value.trim(); if(!key){el('fout').textContent='key?';return;}
    var p;
    if(put) p=fetch('/fabric/'+encodeURIComponent(key),{method:'PUT',body:el('fval').value});
    else p=fetch('/fabric/'+encodeURIComponent(el('fmember').value.trim()||(status&&status.node&&status.node.name)||'-')+'/'+encodeURIComponent(key));
    p.then(function(r){return r.text().then(function(t){var j=null;try{j=JSON.parse(t);}catch(e){}return {status:r.status,json:j};});})
     .then(function(res){
       var j=res.json||{};
       el('fout').textContent=(put?'put ':'read ')+key+' → '+res.status+(j.value!=null?' · "'+j.value+'"':'')+(j.bytes!=null?' · '+j.bytes+' bytes':'')+(j.via?' · '+j.via:'')+(j.error?' · '+j.error:'');
       autoBusy=false;refreshAutonomy();
     },function(){el('fout').textContent='request failed';});
  }

  function refresh(){
    if(autoTick++%2===0) refreshAutonomy();
    fetch('/mesh/status').then(function(r){return r.json();}).then(function(s){
      status=s;
      renderTop(s);renderTopo(s);renderRaft(s);renderMembers(s);renderConns(s);renderControl(s);renderActors(s);renderEvents(s);
    }).catch(function(){el('top').innerHTML='<span class="pill bad">node unreachable</span>';});
  }

  function lease(kind){
    var n=el('lname').value, h=el('lholder').value, ttl=el('lttl').value;
    if(!n) return;
    var u='/lease/'+encodeURIComponent(n)+'?holder='+encodeURIComponent(h)+'&ttl='+encodeURIComponent(ttl);
    var tok=el('lout').getAttribute('data-token');
    if(tok) u+='&token='+encodeURIComponent(tok);
    var p=kind==='release'?fetch(u,{method:'DELETE'}).then(function(r){return r.text().then(function(t){var j=null;try{j=JSON.parse(t);}catch(e){}return {status:r.status,json:j,text:t};});})
      :post(u+(kind==='renew'?'&renew=1':''));
    p.then(function(res){
      var j=res.json||{};
      if(j.token) el('lout').setAttribute('data-token', j.token);
      el('lout').textContent=kind+' '+n+' → '+res.status+(j.token?' · fencing token '+j.token:'')+(j.error?' · '+j.error:'')+(j.holder?' · holder '+j.holder:'');
      refresh();
    });
  }
  function job(kind){
    var q=el('jq').value; if(!q) return;
    var base='/jobs/'+encodeURIComponent(q);
    var p;
    if(kind==='enqueue') p=post(base, el('jp').value);
    else if(kind==='claim') p=post(base+'/claim?worker=dashboard&visibility=30s');
    else {
      if(!lastJob){el('jout').textContent='claim a job first';return;}
      p=post(base+'/'+encodeURIComponent(lastJob.id)+'/'+kind+'?token='+encodeURIComponent(lastJob.token)+(kind==='fail'?'&error=manual':''));
    }
    p.then(function(res){
      var j=res.json||{};
      if(kind==='claim'&&j.id){lastJob={id:j.id,token:j.token};}
      if(kind==='complete'||kind==='fail'){lastJob=null;}
      el('jout').textContent=kind+' → '+res.status+(j.id?' · job '+j.id:'')+(j.token?' · token '+j.token:'')+(j.attempt?' · attempt '+j.attempt:'')+
        (j.payload!=null?' · "'+j.payload+'"':'')+(j.error?' · '+j.error:'');
      refresh();
    });
  }
  function ask(){
    var t=el('atype').value,k=el('akey').value; if(!t||!k) return;
    post('/actor/'+encodeURIComponent(t)+'/'+encodeURIComponent(k), el('amsg').value).then(function(res){
      el('aout').textContent=t+'/'+k+' → '+res.status+' · '+(res.json&&res.json.reply!=null?res.json.reply:res.text.trim())+
        (res.json&&res.json.node?' · served by '+res.json.node:'');
      refresh();
    });
  }
  el('lacq').addEventListener('click',function(){lease('acquire');});
  el('lren').addEventListener('click',function(){lease('renew');});
  el('lrel').addEventListener('click',function(){lease('release');});
  el('jenq').addEventListener('click',function(){job('enqueue');});
  el('jclaim').addEventListener('click',function(){job('claim');});
  el('jdone').addEventListener('click',function(){job('complete');});
  el('jfail').addEventListener('click',function(){job('fail');});
  el('aask').addEventListener('click',ask);
  el('rapply').addEventListener('click',function(){replicaOp(false);});
  el('rremove').addEventListener('click',function(){replicaOp(true);});
  el('fget').addEventListener('click',function(){fabricOp(false);});
  el('fput').addEventListener('click',function(){fabricOp(true);});
  refresh();setInterval(refresh,1200);
})();
</script>
</body>
</html>`
