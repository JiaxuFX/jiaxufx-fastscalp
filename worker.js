import { DurableObject } from 'cloudflare:workers';
const keys = ['TWELVE_DATA_API_KEY','TELEGRAM_BOT_TOKEN','TELEGRAM_CHANNEL_ID','TELEGRAM_CHAT_ID','SUPABASE_URL','SUPABASE_SECRET_KEY','OWNER_USER_ID','DIAGNOSTIC_ACCESS_KEY'];
const json = (data,status=200) => Response.json(data,{status,headers:{'Cache-Control':'no-store'}});
export class FastScalpEngine extends DurableObject {
  socket = null;
  connecting = false;
  constructor(ctx,env){super(ctx,env);this.sql=ctx.storage.sql;this.sql.exec('CREATE TABLE IF NOT EXISTS r4_state (id INTEGER PRIMARY KEY, data TEXT NOT NULL)');}
  read(){const a=this.sql.exec('SELECT data FROM r4_state WHERE id=1').toArray();return a.length?JSON.parse(a[0].data):{state:'IDLE'};}
  save(s){this.sql.exec('INSERT OR REPLACE INTO r4_state VALUES (1,?)',JSON.stringify(s));}
  log(s,event,details={}){s.events.push({at:new Date().toISOString(),event,...details});s.events=s.events.slice(-40);}
  view(s){const fmt=t=>t?new Date(t+28800000).toISOString().replace('T',' ').replace('Z',' SGT'):null;return {...s,startedSGT:fmt(s.startedAt),endsSGT:fmt(s.endsAt),lastUpdateSGT:fmt(s.lastUpdate),finishedSGT:fmt(s.finishedAt),providerSGT:fmt(s.providerTimestamp*1000),secondsSinceLastMessage:s.lastUpdate?Math.round((Date.now()-s.lastUpdate)/1000):null,secondsSinceProviderTimestamp:s.providerTimestamp?Math.round(Date.now()/1000-s.providerTimestamp):null};}
  disconnect(){const ws=this.socket;this.socket=null;if(ws)try{ws.close(1000,'Diagnostic disconnect');}catch{}}
  finish(s,state){this.disconnect();s.state=state;s.connection='CLOSED';s.finishedAt=Date.now();this.log(s,state);this.save(s);}
  async fetch(request){const path=new URL(request.url).pathname;
    if(path==='/health')return json({application:'JiaxuFX FastScalp',version:'V1.0',mode:'STREAM_TEST_R4',durable_object:'CONNECTED',sqlite_storage:this.sql.exec('SELECT 1 AS storage_test').one().storage_test===1?'WORKING':'FAILED',scanner:'OFFLINE',timestamp:new Date().toISOString()});
    const action=path.split('/').pop();let s=this.read();
    if(action==='start'){
      if(s.state==='RUNNING'||this.connecting)return json({error:'Test already running or ending',...this.view(s)},409);
      this.disconnect();const now=Date.now();s={state:'RUNNING',startedAt:now,endsAt:now+900000,connection:'CONNECTING',attempts:0,updates:0,distinctConsecutiveQuotes:0,priceChanges:0,providerTimestampAdvances:0,latestPrice:null,lastUpdate:null,providerTimestamp:null,lastHeartbeat:null,heartbeatsSent:0,heartbeatsReceived:0,disconnects:0,nextAttemptAt:now,events:[]};this.log(s,'START');this.save(s);await this.ctx.storage.setAlarm(now+1000);
    }else if(action==='stop'&&s.state==='RUNNING'){this.finish(s,'STOPPED');await this.ctx.storage.deleteAlarm();}
    return json(this.view(this.read()));
  }
  fail(ws,session,event,details={}){if(this.socket!==ws)return;this.disconnect();const s=this.read();if(s.state!=='RUNNING'||s.startedAt!==session)return;s.disconnects++;s.connection='RETRY_WAIT';s.nextAttemptAt=Date.now()+Math.min(60000,5000*2**Math.min(s.attempts-1,4));this.log(s,event,details);this.save(s);}
  async alarm(){let s=this.read();if(s.state!=='RUNNING'){this.disconnect();return;}
    if(Date.now()>=s.endsAt){this.finish(s,'COMPLETE');return;}
    await this.ctx.storage.setAlarm(Math.min(s.endsAt,Date.now()+10000));s=this.read();if(s.state!=='RUNNING')return;
    if(this.socket){const ws=this.socket;if(Date.now()-(s.lastSocketMessage||s.connectedAt)>35000){this.fail(ws,s.startedAt,'NO_SOCKET_MESSAGES_35S');return;}try{ws.send(JSON.stringify({action:'heartbeat'}));s.heartbeatsSent++;this.save(s);}catch{this.fail(ws,s.startedAt,'HEARTBEAT_SEND_FAILED');}return;}
    if(this.connecting||Date.now()<s.nextAttemptAt)return;
    if(s.attempts>=12){s.connection='RETRY_LIMIT';this.save(s);return;}
    this.connecting=true;const session=s.startedAt;s.attempts++;s.connection='CONNECTING';this.log(s,'CONNECT_ATTEMPT',{attempt:s.attempts});this.save(s);
    let ws;const controller=new AbortController();const timer=setTimeout(()=>controller.abort(),15000);
    try{const u=new URL('https://ws.twelvedata.com/v1/quotes/price');u.searchParams.set('apikey',this.env.TWELVE_DATA_API_KEY.trim());const res=await fetch(u,{headers:{Upgrade:'websocket'},redirect:'manual',signal:controller.signal});clearTimeout(timer);ws=res.webSocket;
      s=this.read();if(s.state!=='RUNNING'||s.startedAt!==session||Date.now()>=s.endsAt){if(ws){ws.accept();ws.close(1000,'Test ended');}return;}
      if(!ws){s.connection='RETRY_WAIT';s.nextAttemptAt=Date.now()+Math.min(60000,5000*2**Math.min(s.attempts-1,4));this.log(s,'UPGRADE_REJECTED',{httpStatus:res.status});this.save(s);return;}
      ws.accept();this.socket=ws;s.connectedAt=Date.now();s.lastSocketMessage=null;s.connection='OPEN';this.log(s,'UPGRADE_OK');this.save(s);
      ws.addEventListener('message',e=>this.onMessage(ws,session,e.data));
      ws.addEventListener('close',e=>{this.fail(ws,session,'SOCKET_CLOSE',{code:e.code,wasClean:e.wasClean,reasonPresent:!!e.reason});});
      ws.addEventListener('error',()=>this.fail(ws,session,'SOCKET_ERROR'));
      ws.send(JSON.stringify({action:'subscribe',params:{symbols:'XAU/USD'}}));
    }catch(e){if(ws&&this.socket===ws)this.disconnect();s=this.read();if(s.state==='RUNNING'&&s.startedAt===session){s.connection='RETRY_WAIT';s.nextAttemptAt=Date.now()+Math.min(60000,5000*2**Math.min(s.attempts-1,4));this.log(s,'CONNECT_FAILED',{category:controller.signal.aborted?'UPGRADE_TIMEOUT':e?.name==='TypeError'?'TypeError':'RuntimeError'});this.save(s);}}
    finally{clearTimeout(timer);this.connecting=false;}
  }
  onMessage(ws,session,raw){if(this.socket!==ws)return;const s=this.read();if(s.state!=='RUNNING'||s.startedAt!==session||Date.now()>=s.endsAt)return;let d;try{d=JSON.parse(raw);}catch{return;}s.lastSocketMessage=Date.now();
    if(d.event==='subscribe-status'){const ok=d.status==='ok'&&d.success?.some(x=>x.symbol==='XAU/USD');s.connection=ok?'SUBSCRIBED':'SUBSCRIPTION_FAILED';this.log(s,ok?'SUBSCRIBED':'SUBSCRIPTION_FAILED');this.save(s);if(!ok)this.fail(ws,session,'SUBSCRIPTION_REJECTED');return;}
    if(d.event==='heartbeat'){s.heartbeatsReceived++;s.lastHeartbeat=Date.now();}
    else if(d.event==='price'&&d.symbol==='XAU/USD'&&Number.isFinite(d.price)&&d.price>0){const ts=Number.isFinite(d.timestamp)?d.timestamp:null;s.updates++;if(s.latestPrice!==d.price||s.providerTimestamp!==ts)s.distinctConsecutiveQuotes++;if(s.latestPrice!==null&&s.latestPrice!==d.price)s.priceChanges++;if(ts!==null&&(s.providerTimestamp===null||ts>s.providerTimestamp))s.providerTimestampAdvances++;s.latestPrice=d.price;s.providerTimestamp=ts;s.lastUpdate=Date.now();s.connection='STREAMING';}
    else if(d.event==='error'){this.log(s,'PROVIDER_ERROR',{code:Number.isInteger(d.code)?d.code:null});}
    this.save(s);
  }
}
async function authorized(request,env){
  const expected=env.DIAGNOSTIC_ACCESS_KEY;
  const supplied=request.headers.get('Authorization')||'';
  if(typeof expected!=='string'||expected.length<32||supplied.length>4096)return false;
  const enc=new TextEncoder();
  const a=await crypto.subtle.digest('SHA-256',enc.encode(supplied));
  const b=await crypto.subtle.digest('SHA-256',enc.encode('Bearer '+expected));
  return crypto.subtle.timingSafeEqual(a,b);
}
async function check(fn){try{return await fn();}catch(e){const n=e?.name;return 'FAILED ('+(['TypeError','SyntaxError','AbortError','TimeoutError','RangeError'].includes(n)?n:'RuntimeError')+')';}}
async function requestJSON(url,options){
  const controller=new AbortController();
  const timer=setTimeout(()=>controller.abort(),10000);
  try { const r=await fetch(url,{...options,signal:controller.signal,redirect:'manual'});
    let d=null;try{d=await r.json();}catch(e){if(r.ok)throw e;}
    return {ok:r.ok,status:r.status,data:d};
  } finally {clearTimeout(timer);}
}
async function telegram(env,method,body){
  const r=await requestJSON('https://api.telegram.org/bot'+env.TELEGRAM_BOT_TOKEN.trim()+'/'+method,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
  return {ok:r.ok&&r.data?.ok===true,result:r.data?.result,status:r.status};
}
const page=`<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>FastScalp Diagnostics</title><style>body{background:#101015;color:#eee;font:16px system-ui;padding:20px;max-width:640px;margin:auto}h1{color:#c084fc}input,button{box-sizing:border-box;width:100%;padding:14px;margin:8px 0;border-radius:10px;font:inherit}input{background:#222;color:white;border:1px solid #777}button{background:#7e22ce;color:white;border:0}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#222;padding:15px;border-radius:10px}</style></head><body><h1>FastScalp V1.0</h1><p>Private connectivity diagnostics R4. Fifteen-minute cloud streaming test. No market scanner.</p><label for="key">Diagnostic access key</label><input id="key" type="password" autocomplete="off" autocapitalize="none" spellcheck="false"><button id="check">Check credentials and database</button><button id="send">Send Telegram test messages</button><button id="start">Start 15-minute cloud test</button><button id="status">Check cloud streaming status</button><button id="stop">Stop cloud test</button><pre id="result">Ready</pre><script>const k=document.getElementById('key'),r=document.getElementById('result'),buttons=[document.getElementById('check'),document.getElementById('send'),document.getElementById('start'),document.getElementById('status'),document.getElementById('stop')];async function run(action){if(!k.value)return;r.textContent='Testingâ¦';buttons.forEach(b=>b.disabled=true);try{const res=await fetch('/diagnostics/'+action,{method:'POST',headers:{Authorization:'Bearer '+k.value},cache:'no-store'});r.textContent=JSON.stringify(await res.json(),null,2);}catch{r.textContent='Request failed';}finally{buttons.forEach(b=>b.disabled=false);}}buttons[0].onclick=()=>run('check');buttons[1].onclick=()=>{if(confirm('Send one test message to each FastScalp destination?'))run('telegram');};buttons[2].onclick=()=>run('start');buttons[3].onclick=()=>run('status');buttons[4].onclick=()=>run('stop');</script></body></html>`;
export default {
  async fetch(request,env){
    const url=new URL(request.url);
    if(request.method==='GET'&&url.pathname==='/health')return env.FASTSCALP_ENGINE.get(env.FASTSCALP_ENGINE.idFromName('fastscalp-main')).fetch(request);
    if(request.method==='GET'&&url.pathname==='/diagnostics')return new Response(page,{headers:{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store','Referrer-Policy':'no-referrer','X-Content-Type-Options':'nosniff','Content-Security-Policy':"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"}});
    if(request.method==='POST'&&['/diagnostics/start','/diagnostics/status','/diagnostics/stop'].includes(url.pathname)){
      if(!await authorized(request,env))return json({error:'Unauthorized'},401);
      if(!env.TWELVE_DATA_API_KEY?.trim())return json({error:'Missing market data key'},503);
      return env.FASTSCALP_ENGINE.get(env.FASTSCALP_ENGINE.idFromName('fastscalp-main')).fetch(new Request('https://internal'+url.pathname,{method:'POST'}));
    }
    if(request.method==='POST'&&['/diagnostics/check','/diagnostics/telegram'].includes(url.pathname)){
      if(!await authorized(request,env))return json({error:'Unauthorized'},401);
      const secrets=Object.fromEntries(keys.map(k=>[k,typeof env[k]==='string'&&env[k].trim().length>0?'PRESENT':'MISSING']));
      if(Object.values(secrets).includes('MISSING'))return json({secrets,error:'Missing runtime configuration'},503);
      const bot=await check(async()=>{const t=await telegram(env,'getMe',{});return !t.ok?'FAIL (Telegram HTTP '+t.status+')':t.result?.username?.toLowerCase()==='jiaxufxfastscalpbot'?'PASS':'FAIL (bot identity mismatch)';});
      if(url.pathname.endsWith('/telegram')){
        if(bot!=='PASS'||env.TELEGRAM_CHANNEL_ID!=='-1005876717970'||!/^\d+$/.test(env.TELEGRAM_CHAT_ID))return json({bot,error:'Bot or destination configuration mismatch'},400);
        const send=async(chat_id)=>check(async()=>{const t=await telegram(env,'sendMessage',{chat_id,text:'JiaxuFX FastScalp V1.0 - connectivity test only. No trading signal.'});return t.ok?'PASS':'FAIL (Telegram HTTP '+t.status+')';});
        return json({bot,private_chat:await send(env.TELEGRAM_CHAT_ID),vip_channel:await send(env.TELEGRAM_CHANNEL_ID)});
      }
      const supabase=await check(async()=>{
        const base=new URL(env.SUPABASE_URL.trim());if(base.protocol!=='https:'||base.hostname!=='mfpanzeyvnsmnrmnpvuh.supabase.co')return 'FAIL (FastScalp project URL mismatch)';
        const u=new URL('/rest/v1/app_settings',base);u.searchParams.set('select','strategy,auto_scan');u.searchParams.set('user_id','eq.'+env.OWNER_USER_ID.trim());
        const key=env.SUPABASE_SECRET_KEY.trim();const headers={apikey:key};if(!key.startsWith('sb_secret_'))headers.Authorization='Bearer '+key;
        const r=await requestJSON(u,{headers});if(!r.ok)return 'FAIL (Supabase HTTP '+r.status+')';const rows=r.data;if(!Array.isArray(rows))return 'FAIL (unexpected database response)';return rows.length===1&&rows[0].strategy==='M5_M1'&&rows[0].auto_scan===false?'PASS (owner settings found; scanner OFF)':'FAIL (owner settings mismatch or scanner enabled)';
      });
      return json({secrets,supabase,telegram_bot:bot,market_data:'NOT_TESTED',scanner:'OFFLINE'});
    }
    return new Response('JiaxuFX FastScalp V1.0 - Connectivity Diagnostic',{headers:{'Content-Type':'text/plain','Cache-Control':'no-store'}});
  }
};
