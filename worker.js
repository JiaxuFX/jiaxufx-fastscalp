import { DurableObject } from 'cloudflare:workers';
const keys = ['TWELVE_DATA_API_KEY','TELEGRAM_BOT_TOKEN','TELEGRAM_CHANNEL_ID','TELEGRAM_CHAT_ID','SUPABASE_URL','SUPABASE_SECRET_KEY','OWNER_USER_ID','DIAGNOSTIC_ACCESS_KEY'];
const json = (data,status=200) => Response.json(data,{status,headers:{'Cache-Control':'no-store'}});
export class FastScalpEngine extends DurableObject {
  socket = null;
  connecting = false;
  async fetch(request) {
    const path = new URL(request.url).pathname;
    if (path === '/health') {
      const r=this.ctx.storage.sql.exec('SELECT 1 AS storage_test').one();
      return json({application:'JiaxuFX FastScalp',version:'V1.0',mode:'STREAM_TEST_R3',durable_object:'CONNECTED',sqlite_storage:r.storage_test===1?'WORKING':'FAILED',scanner:'OFFLINE',timestamp:new Date().toISOString()});
    }
    const action=path.split('/').pop();
    let s=await this.ctx.storage.get('streamTest');
    if(action==='start') {
      if(s?.state==='RUNNING' && Date.now()<s.endsAt)return json({error:'Test already running',...s},409);
      if(this.connecting)return json({error:'Connection attempt in progress'},409);
      this.disconnect();
      s={state:'RUNNING',startedAt:Date.now(),endsAt:Date.now()+300000,updates:0,attempts:0,latestPrice:null,lastUpdate:null,providerTimestamp:null,connection:'CONNECTING',error:null};
      await this.ctx.storage.put('streamTest',s);
      await this.ctx.storage.setAlarm(Date.now()+1000);
    } else if(action==='stop' && s?.state==='RUNNING') {
      s.state='STOPPED';s.connection='CLOSED';s.finishedAt=Date.now();this.disconnect();await this.ctx.storage.put('streamTest',s);await this.ctx.storage.deleteAlarm();
    }
    return json(s||{state:'IDLE'});
  }
  disconnect(){const ws=this.socket;this.socket=null;if(ws)try{ws.close(1000,'Test ended');}catch{}}
  async alarm(){
    let s=await this.ctx.storage.get('streamTest');
    if(s?.state!=='RUNNING'){this.disconnect();return;}
    if(Date.now()>=s.endsAt){this.disconnect();s.state='COMPLETE';s.connection='CLOSED';s.finishedAt=Date.now();await this.ctx.storage.put('streamTest',s);return;}
    await this.ctx.storage.setAlarm(Math.min(s.endsAt,Date.now()+10000));
    if(this.socket){
      if(Date.now()-(s.lastUpdate||s.connectedAt||s.startedAt)>45000){this.disconnect();s.connection='STALE';await this.ctx.storage.put('streamTest',s);}
      else {try{this.socket.send(JSON.stringify({action:'heartbeat'}));}catch{this.disconnect();}return;}
    }
    if(this.connecting||s.attempts>=5)return;
    this.connecting=true;s.attempts++;s.connection='CONNECTING';await this.ctx.storage.put('streamTest',s);
    const session=s.startedAt;
    let ws;
    try{
      const u=new URL('https://ws.twelvedata.com/v1/quotes/price');u.searchParams.set('apikey',this.env.TWELVE_DATA_API_KEY.trim());
      const res=await fetch(u,{headers:{Upgrade:'websocket'},redirect:'manual',signal:AbortSignal.timeout(8000)});
      ws=res.webSocket;if(!ws)throw new Error('Upgrade failed');
      s=await this.ctx.storage.get('streamTest');
      if(s?.state!=='RUNNING'||s.startedAt!==session||Date.now()>=s.endsAt){try{ws.accept();ws.close(1000,'Test ended');}catch{}return;}
      ws.accept();this.socket=ws;s.connection='OPEN';s.connectedAt=Date.now();s.lastUpdate=null;s.error=null;await this.ctx.storage.put('streamTest',s);
      ws.addEventListener('message',event=>{this.ctx.waitUntil(this.onMessage(ws,session,event.data));});
      ws.addEventListener('close',()=>{if(this.socket===ws)this.socket=null;});
      ws.addEventListener('error',()=>{if(this.socket===ws)this.disconnect();});
      ws.send(JSON.stringify({action:'subscribe',params:{symbols:'XAU/USD'}}));
    }catch{if(ws&&this.socket!==ws)try{ws.close();}catch{};this.disconnect();s=await this.ctx.storage.get('streamTest');if(s?.state==='RUNNING'&&s.startedAt===session){s.connection='RETRY_WAIT';s.error='WebSocket upgrade or connection failed';await this.ctx.storage.put('streamTest',s);}}
    finally{this.connecting=false;}
  }
  async onMessage(ws,session,raw){
    if(this.socket!==ws)return;
    let d;try{d=JSON.parse(raw);}catch{return;}
    await this.ctx.storage.transaction(async txn=>{
      const s=await txn.get('streamTest');if(s?.state!=='RUNNING'||s.startedAt!==session||Date.now()>=s.endsAt||this.socket!==ws)return;
      if(d.event==='subscribe-status'){s.connection=d.status==='ok'&&d.success?.some(x=>x.symbol==='XAU/USD')?'SUBSCRIBED':'SUBSCRIPTION_FAILED';}
      else if(d.event==='price'&&d.symbol==='XAU/USD'&&Number.isFinite(d.price)&&d.price>0){s.connection='STREAMING';s.updates++;s.latestPrice=d.price;s.lastUpdate=Date.now();s.providerTimestamp=Number.isFinite(d.timestamp)?d.timestamp:null;}
      else return;
      await txn.put('streamTest',s);
    });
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
const page=`<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>FastScalp Diagnostics</title><style>body{background:#101015;color:#eee;font:16px system-ui;padding:20px;max-width:640px;margin:auto}h1{color:#c084fc}input,button{box-sizing:border-box;width:100%;padding:14px;margin:8px 0;border-radius:10px;font:inherit}input{background:#222;color:white;border:1px solid #777}button{background:#7e22ce;color:white;border:0}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#222;padding:15px;border-radius:10px}</style></head><body><h1>FastScalp V1.0</h1><p>Private connectivity diagnostics R3. Five-minute cloud streaming test. No market scanner.</p><label for="key">Diagnostic access key</label><input id="key" type="password" autocomplete="off" autocapitalize="none" spellcheck="false"><button id="check">Check credentials and database</button><button id="send">Send Telegram test messages</button><button id="start">Start 5-minute cloud test</button><button id="status">Check cloud streaming status</button><button id="stop">Stop cloud test</button><pre id="result">Ready</pre><script>const k=document.getElementById('key'),r=document.getElementById('result'),buttons=[document.getElementById('check'),document.getElementById('send'),document.getElementById('start'),document.getElementById('status'),document.getElementById('stop')];async function run(action){if(!k.value)return;r.textContent='Testingâ¦';buttons.forEach(b=>b.disabled=true);try{const res=await fetch('/diagnostics/'+action,{method:'POST',headers:{Authorization:'Bearer '+k.value},cache:'no-store'});r.textContent=JSON.stringify(await res.json(),null,2);}catch{r.textContent='Request failed';}finally{buttons.forEach(b=>b.disabled=false);}}buttons[0].onclick=()=>run('check');buttons[1].onclick=()=>{if(confirm('Send one test message to each FastScalp destination?'))run('telegram');};buttons[2].onclick=()=>run('start');buttons[3].onclick=()=>run('status');buttons[4].onclick=()=>run('stop');</script></body></html>`;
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
