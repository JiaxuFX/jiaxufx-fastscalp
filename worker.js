import { DurableObject } from 'cloudflare:workers';
const keys = ['OANDA_API_TOKEN','OANDA_ACCOUNT_ID','TELEGRAM_BOT_TOKEN','TELEGRAM_CHANNEL_ID','TELEGRAM_CHAT_ID','SUPABASE_URL','SUPABASE_SECRET_KEY','OWNER_USER_ID','DIAGNOSTIC_ACCESS_KEY'];
const json = (data,status=200) => Response.json(data,{status,headers:{'Cache-Control':'no-store'}});
export class FastScalpEngine extends DurableObject {
  socket = null;
  connecting = false;
  constructor(ctx,env){super(ctx,env);this.sql=ctx.storage.sql;this.sql.exec('CREATE TABLE IF NOT EXISTS r53_state (id INTEGER PRIMARY KEY,data TEXT NOT NULL)');this.sql.exec('CREATE TABLE IF NOT EXISTS r53_candles (tf TEXT PRIMARY KEY, fetched INTEGER NOT NULL,data TEXT NOT NULL)');this.sql.exec('CREATE TABLE IF NOT EXISTS r5_state (id INTEGER PRIMARY KEY, data TEXT NOT NULL)');this.sql.exec('CREATE TABLE IF NOT EXISTS r5_candles (session INTEGER NOT NULL, tf INTEGER NOT NULL, bucket INTEGER NOT NULL, data TEXT NOT NULL, PRIMARY KEY(session,tf,bucket))');this.sql.exec('CREATE TABLE IF NOT EXISTS r51_validation (session INTEGER PRIMARY KEY,data TEXT NOT NULL)');}
  read(){if(this.cached)return this.cached;const a=this.sql.exec('SELECT data FROM r5_state WHERE id=1').toArray();const s=a.length?JSON.parse(a[0].data):{state:'IDLE'};this.cached=s;if(s.state==='RUNNING'){this.breakCoverage(s,'OBJECT_RESTART');this.save(s);}return s;}
  save(s,force=true){this.cached=s;if(!force&&Date.now()-(this.lastFlush||0)<5000)return;this.lastFlush=Date.now();this.sql.exec('INSERT OR REPLACE INTO r5_state VALUES (1,?)',JSON.stringify(s));}
  log(s,event,details={}){s.events.push({at:new Date().toISOString(),event,...details});s.events=s.events.slice(-40);}
  view(s){const fmt=t=>t?new Date(t+28800000).toISOString().replace('T',' ').replace('Z',' SGT'):null;const recent=tf=>this.sql.exec('SELECT data FROM r5_candles WHERE session=? AND tf=? ORDER BY bucket DESC LIMIT 6',s.startedAt||0,tf).toArray().map(r=>JSON.parse(r.data));return {...s,recentM1:recent(1),recentM5:recent(5),startedSGT:fmt(s.startedAt),endsSGT:fmt(s.endsAt),lastUpdateSGT:fmt(s.lastUpdate),finishedSGT:fmt(s.finishedAt),providerSGT:fmt(s.providerTimestamp*1000),secondsSinceLastMessage:s.lastUpdate?Math.round((Date.now()-s.lastUpdate)/1000):null,secondsSinceProviderTimestamp:s.providerTimestamp?Math.round(Date.now()/1000-s.providerTimestamp):null};}
  disconnect(){const ws=this.socket;this.socket=null;if(ws)try{ws.close(1000,'Diagnostic disconnect');}catch{}}
  finish(s,state){if(s.currentM1){s.currentM1.eligible=false;s.currentM1.reason='TEST_ENDED_BEFORE_NEXT_BUCKET';this.storeCandle(s,1,s.currentM1);s.currentM1=null;}this.disconnect();s.state=state;s.connection='CLOSED';s.finishedAt=Date.now();this.log(s,state);this.save(s);}
  selfTest(){
    const tests=[];const t=1800000000000;
    const fresh=(direction='BUY')=>{const s={state:'RUNNING',endsAt:t+7200000,latest:{ask:3800,bid:3800},candidateEngine:{stats:{wins:0,losses:0,excluded:0,tp1:0,tp2:0,tp3:0,sl:0,closed:0},active:null,created:0,suppressed:{},history:[],maxEvaluationQuoteAgeSeconds:0}};this.evaluateCandidate(s,{buy:direction==='BUY'?2:0,sell:direction==='SELL'?2:0,m1Time:'test',providerAgeSeconds:0},t);return s;};
    const quote=(s,p,offset=1000,age=0,tradeable=true)=>this.trackOutcome(s,{bid:p,ask:p,tradeable,providerTime:new Date(t+offset-age).toISOString()},t+offset);
    const check=(name,fn)=>{try{tests.push({name,pass:!!fn()});}catch(e){tests.push({name,pass:false,error:String(e.message)});}};
    for(const direction of ['BUY','SELL']){const sign=direction==='BUY'?1:-1;
      check(direction+' TP1 TP2 TP3',()=>{const s=fresh(direction);[3,6,9].forEach((v,i)=>quote(s,3800+sign*v,(i+1)*1000));const a=s.candidateEngine.stats;return a.wins===1&&a.tp1===1&&a.tp2===1&&a.tp3===1&&a.closed===1&&!s.candidateEngine.active;});
      check(direction+' SL first',()=>{const s=fresh(direction);quote(s,3800-sign*10);return s.candidateEngine.stats.losses===1&&s.candidateEngine.stats.sl===1;});
      check(direction+' TP1 then SL',()=>{const s=fresh(direction);quote(s,3800+sign*3);quote(s,3800-sign*10,2000);return s.candidateEngine.stats.wins===1&&s.candidateEngine.stats.losses===0&&s.candidateEngine.stats.sl===1;});
    }
    check('Natural expiry',()=>{const s=fresh();this.expireCandidate(s,t+3600000);return s.candidateEngine.stats.excluded===1&&s.candidateEngine.history[0].status==='EXPIRED';});
    check('Repeated TP1',()=>{const s=fresh();quote(s,3803);quote(s,3803,2000);return s.candidateEngine.stats.tp1===1&&s.candidateEngine.active.events.length===1;});
    check('Stale and untradeable quotes',()=>{const s=fresh();quote(s,3809,5000,4000);quote(s,3809,6000,0,false);quote(s,NaN,7000);return s.candidateEngine.stats.tp1===0&&!!s.candidateEngine.active;});
    check('Data gap closure primitive',()=>{const s=fresh();this.closeCandidate(s,'DATA_GAP',t+1000);return s.candidateEngine.stats.excluded===1&&!s.candidateEngine.active;});
    check('Scheduled rotation bounded gap',()=>{const s=fresh();quote(s,3800,1000);const c=s.candidateEngine.active;s.rotationPending={id:c.id,lastQuoteTime:c.lastQuoteTime};this.resumeRotation(s,{tradeable:true,providerTime:new Date(t+2000).toISOString()},t+2000);quote(s,3803,2000);return s.rotationResumes===1&&s.candidateEngine.active?.hits.tp1===true;});
    check('Scheduled rotation excessive gap',()=>{const s=fresh();quote(s,3800,1000);const c=s.candidateEngine.active;s.rotationPending={id:c.id,lastQuoteTime:c.lastQuoteTime};this.resumeRotation(s,{tradeable:true,providerTime:new Date(t+6000).toISOString()},t+6000);return s.rotationPending?.first===t+6000&&s.candidateEngine.active?.status==='RECOVERY_PENDING';});
    check('S5 safe range and missing coverage',()=>{const s=fresh(),c=s.candidateEngine.active;const rows=[{time:new Date(t).toISOString(),complete:true,bid:{h:'3801',l:'3799'}}];return this.gapSafe(c,rows,t+1000,t+2000)&&!this.gapSafe(c,[],t+1000,t+2000)&&!this.gapSafe(c,[{...rows[0],bid:{h:'3803',l:'3799'}}],t+1000,t+2000);});
    return {mode:'SIMULATION_ONLY',passed:tests.filter(x=>x.pass).length,total:tests.length,tests,externalRequests:0};
  }
  async recoveryTest(action){
    if(this.recoveryBusy)return json({error:'RECOVERY_BUSY'},409);
    this.recoveryBusy=true;
    try{
      this.sql.exec('CREATE TABLE IF NOT EXISTS v93_recovery (id INTEGER PRIMARY KEY,data TEXT NOT NULL)');
      const load=()=>{const r=this.sql.exec('SELECT data FROM v93_recovery WHERE id=1').toArray()[0];return r?JSON.parse(r.data):null;};
      const save=j=>this.sql.exec('INSERT OR REPLACE INTO v93_recovery VALUES(1,?)',JSON.stringify(j));
      let j=load();
      if(action==='recovery-queue'){
        if(j)return json({error:'PENDING_JOB_EXISTS',diagnostic_id:j.id},409);
        j={id:crypto.randomUUID(),owner:this.env.OWNER_USER_ID.trim(),created:new Date().toISOString()};save(j);
        return json({mode:'RECOVERY_DIAGNOSTIC_ONLY',queued:load()?.id===j.id,diagnostic_id:j.id,next:'Run recovery replay',scanner:'OFFLINE'});
      }
      if(!j)return json({error:'NO_PENDING_JOB'},409);
      const base=new URL(this.env.SUPABASE_URL.trim()),key=this.env.SUPABASE_SECRET_KEY.trim(),owner=this.env.OWNER_USER_ID.trim(),version='V9.3_DIAGNOSTIC';
      if(base.origin!=='https://mfpanzeyvnsmnrmnpvuh.supabase.co'||owner!==j.owner)return json({error:'PROJECT_OR_OWNER_MISMATCH'},400);
      const headers={apikey:key,'Content-Type':'application/json',Prefer:'return=representation'};if(!key.startsWith('sb_secret_'))headers.Authorization='Bearer '+key;
      const call=async(table,method,query={},body)=>{const u=new URL('/rest/v1/'+table,base);for(const [k,v] of Object.entries(query))u.searchParams.set(k,v);const r=await fetch(u,{method,headers,body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(10000),redirect:'manual'});let data;try{data=await r.json();}catch{}return {ok:r.ok,status:r.status,data};};
      const f={id:'eq.'+j.id,user_id:'eq.'+owner,version:'eq.'+version},ef={signal_id:'eq.'+j.id,user_id:'eq.'+owner};
      const tests=[];let stage='persisted job reload';const check=(name,ok,r)=>{stage=name;tests.push({name,pass:!!ok,...(r?{httpStatus:r.status,databaseCode:r.data?.code}: {})});if(!ok)throw Error(name);};
      try{
        check(stage,!!j.id);stage='scanner disabled';const settings=await call('app_settings','GET',{user_id:'eq.'+owner,select:'auto_scan,strategy'});check('scanner disabled',settings.ok&&settings.data?.length===1&&settings.data[0].auto_scan===false&&settings.data[0].strategy==='M5_M1',settings);
        const row={id:j.id,user_id:owner,direction:'BUY',strategy:'M5_M1',version,entry_price:3800,entry_low:3795,entry_high:3800,tp1:3803,tp2:3806,tp3:3809,sl:3790,status:'DIAGNOSTIC',tp1_result:'EXCLUDED',created_at:j.created};
        const ensure=async()=>{const r=await call('signals','POST',{},row);if(!r.ok&&!(r.status===409&&r.data?.code==='23505'))return false;const q=await call('signals','GET',f);return q.ok&&q.data?.length===1&&q.data[0].status==='DIAGNOSTIC'&&q.data[0].tp1_result==='EXCLUDED';};
        stage='signal creation or recovery';check(stage,await ensure());stage='signal replay idempotent';check(stage,await ensure());
        stage='recover pending TP1 flag';const patch=await call('signals','PATCH',f,{tp1_hit:true});check('recover pending TP1 flag',patch.ok&&patch.data?.length===1&&patch.data[0].tp1_hit===true,patch);
        const event={signal_id:j.id,user_id:owner,event_type:'TP1',price:3803,source:'DIAGNOSTIC'};
        const eventReplay=async()=>{const r=await call('signal_events','POST',{},event);return r.ok||(r.status===409&&r.data?.code==='23505');};
        stage='recover pending event';check(stage,await eventReplay());stage='event replay idempotent';check(stage,await eventReplay());
        stage='consistent flags and history';const q=await call('signals','GET',f),e=await call('signal_events','GET',ef);check('consistent flags and history',q.ok&&q.data?.length===1&&q.data[0].tp1_hit===true&&e.ok&&e.data?.length===1&&e.data[0].event_type==='TP1'&&Number(e.data[0].price)===3803);
        stage='cleanup verified';const d=await call('signals','DELETE',f),a=await call('signals','GET',f),b=await call('signal_events','GET',ef);check('cleanup verified',d.ok&&a.ok&&b.ok&&a.data?.length===0&&b.data?.length===0);this.sql.exec('DELETE FROM v93_recovery WHERE id=1');
      }catch(e){if(!tests.some(t=>!t.pass))tests.push({name:stage,pass:false,errorType:e?.name||'Error',message:String(e?.message||'Request failed').split(key).join('[REDACTED]').replace(/https?:\/\/[^\s]+/g,'[URL]').slice(0,300),pendingJobRetained:true});}
      const passed=tests.filter(t=>t.pass).length;return json({mode:'RECOVERY_DIAGNOSTIC_ONLY',passed,total:9,tests,pending:!!load(),diagnostic_id:j.id,scanner:'OFFLINE'},passed===9?200:500);
    }finally{this.recoveryBusy=false;}
  }
  async fetch(request){const path=new URL(request.url).pathname;
    if(path==='/health')return json({application:'JiaxuFX FastScalp',version:'V9.5.3.1',mode:'OANDA_DIAGNOSTICS_V8',durable_object:'CONNECTED',sqlite_storage:this.sql.exec('SELECT 1 AS storage_test').one().storage_test===1?'WORKING':'FAILED',scanner:'OFFLINE',timestamp:new Date().toISOString()});
    const action=path.split('/').pop();if(['market-start','market-start-120','market-start-240','market-status','market-stop'].includes(action))return this.marketAction(action);if(['recovery-queue','recovery-replay'].includes(action))return this.recoveryTest(action);if(action==='self-test'){const isolated={cloudSave:()=>{}};for(const name of ['selfTest','evaluateCandidate','expireCandidate','closeCandidate','trackOutcome','resumeRotation','cloudLog','gapSafe'])isolated[name]=FastScalpEngine.prototype[name];try{return json(isolated.selfTest());}catch(e){return json({error:'SELF_TEST_FAILED',type:e?.name||'Error'},500);}}if(['cloud-start','cloud-status','cloud-stop'].includes(action))return this.cloudAction(action);let s=this.read();
    if(action==='validate'){const old=this.sql.exec('SELECT data FROM r51_validation WHERE session=?',s.startedAt||0).toArray();return json(old.length?JSON.parse(old[0].data):{error:'No saved validation'});}
    if(action==='start')return json({error:'Legacy Twelve Data test disabled'},409);
    if(action==='stop'&&s.state==='RUNNING'){this.finish(s,'STOPPED');await this.ctx.storage.deleteAlarm();}
    return json(this.view(this.read()));
  }
  async alarm(){if(this.cloudRead().marketSync&&this.cloudRead().state!=='RUNNING'){await this.marketFlush(this.cloudRead());return;}if(this.cloudRead().state==='RUNNING')return this.cloudAlarm();const s=this.read();if(s.state==='RUNNING')this.finish(s,'STOPPED');await this.ctx.storage.deleteAlarm();}
  breakCoverage(s,reason){s.coverageBroken=true;if(s.currentM1){s.currentM1.eligible=false;s.currentM1.reason=reason;}}
  storeCandle(s,tf,c){this.sql.exec('INSERT OR REPLACE INTO r5_candles(session,tf,bucket,data) VALUES(?,?,?,?)',s.startedAt,tf,c.bucket,JSON.stringify(c));}

  cloudRead(){if(this.cloud)return this.cloud;const r=this.sql.exec('SELECT data FROM r53_state WHERE id=1').toArray();return this.cloud=r.length?JSON.parse(r[0].data):{state:'IDLE'};}
  cloudSave(s){if(s.marketSync){s.outbox??={};for(const c of [...(s.candidateEngine?.history||[]),s.candidateEngine?.active].filter(Boolean)){const {lastQuoteTime,...persistable}=c;const snapshot=JSON.stringify(persistable);if(s.synced?.[c.id]!==snapshot)s.outbox[c.id]=snapshot;}}this.cloud=s;this.sql.exec('INSERT OR REPLACE INTO r53_state VALUES(1,?)',JSON.stringify(s));}
  cloudView(s){return {...s,scanner:'OFFLINE',strategyMode:s.candidateEngine?.mode||'SHADOW_ONLY',twelveDataRequests:0,provider:'OANDA PRACTICE',startedSGT:s.startedAt?new Date(s.startedAt+28800000).toISOString().replace('Z',' SGT'):null,endsSGT:s.endsAt?new Date(s.endsAt+28800000).toISOString().replace('Z',' SGT'):null,secondsSincePrice:s.lastPriceAt?(Date.now()-s.lastPriceAt)/1000:null};}
  async cloudAction(action,market=false,duration=1800000){let s=this.cloudRead();if(action==='cloud-start'){
    if(s.state==='RUNNING'||this.cloudBusy||Object.keys(s.outbox||{}).length)return json(this.cloudView(s),409);
    try{oandaId(this.env);}catch{return json({error:'Invalid practice configuration'},400);}
    const now=Date.now();s={state:'RUNNING',startedAt:now,endsAt:now+duration,connection:'PENDING',attempts:0,rotations:0,disconnects:0,prices:0,heartbeats:0,invalidMessages:0,stalePrices:0,maxMessageGapSeconds:0,maxProviderAgeSeconds:0,maxSpread:0,spreadSum:0,restRequests:0,restFailures:0,candleChecks:0,nextCandleAt:now,latest:null,lastPriceAt:null,lastMessageAt:null,events:[]};
    if(market){s.marketSync=true;s.marketVersion='V9.5.3.1_MARKET_DIAGNOSTIC';s.outbox={};s.synced={};s.syncErrors=0;s.syncWrites=0;s.syncErrorHistory=[];s.restErrorHistory=[];s.restRetries=0;s.rotationResumes=0;s.rotationGapClosures=0;}s.candidateEngine={mode:'OUTCOME_ONLY',stats:{wins:0,losses:0,excluded:0,tp1:0,tp2:0,tp3:0,sl:0,closed:0},active:null,created:0,suppressed:{},history:[],lastAcceptedM1:null,lastQuoteAgeSeconds:null,maxEvaluationQuoteAgeSeconds:0};s.strategy={mode:'SHADOW_ONLY',evaluations:0,confirmedBuy:0,confirmedSell:0,developingBuy:0,developingSell:0,blocked:0,blockReasons:{},latest:null,lastEvaluatedM1:null,observations:[]};this.cloudSave(s);await this.ctx.storage.setAlarm(now+1000);
  }else if(action==='cloud-stop'&&s.state==='RUNNING'){s.state='STOPPED';s.connection='CLOSED';s.finishedAt=Date.now();this.finishCandidate(s);this.cloudSave(s);this.cloudController?.abort();await this.ctx.storage.deleteAlarm();if(s.marketSync)await this.marketFlush(s);}
    return json(this.cloudView(s));
  }
  async marketAction(action){
    const s=this.cloudRead();
    if(['market-start','market-start-120','market-start-240'].includes(action)){
      if(this.marketBusy||this.recoveryBusy||this.cloudBusy||s.state==='RUNNING'||Object.keys(s.outbox||{}).length)return json({error:'BUSY_OR_PENDING'},409);
      try{const r=await this.marketCall('app_settings','GET',{user_id:'eq.'+this.env.OWNER_USER_ID.trim(),select:'strategy,auto_scan'});if(!r.ok||r.data?.length!==1||r.data[0].auto_scan!==false||r.data[0].strategy!=='M5_M1')return json({error:'SETTINGS_MISMATCH'},409);}catch{return json({error:'SETTINGS_CHECK_FAILED'},500);}
      return this.cloudAction('cloud-start',true,action==='market-start-240'?14400000:action==='market-start-120'?7200000:1800000);
    }
    if(action==='market-stop'&&s.marketSync)return this.cloudAction('cloud-stop');
    return json({...this.cloudView(s),pendingWrites:Object.keys(s.outbox||{}).length,marketMode:s.marketSync?'MARKET_DIAGNOSTIC_ONLY':'OFFLINE'});
  }
  async marketCall(table,method,query={},body){
    const base=new URL(this.env.SUPABASE_URL.trim());if(base.origin!=='https://mfpanzeyvnsmnrmnpvuh.supabase.co')throw Error('PROJECT_MISMATCH');
    const key=this.env.SUPABASE_SECRET_KEY.trim(),headers={apikey:key,'Content-Type':'application/json',Prefer:'return=representation'};if(!key.startsWith('sb_secret_'))headers.Authorization='Bearer '+key;
    const u=new URL('/rest/v1/'+table,base);for(const [k,v] of Object.entries(query))u.searchParams.set(k,v);
    const r=await fetch(u,{method,headers,body:body===undefined?undefined:JSON.stringify(body),redirect:'manual',signal:AbortSignal.timeout(5000)});let data;try{data=await r.json();}catch{}return {ok:r.ok,status:r.status,data};
  }
  async marketFlush(s){
    if(!s.marketSync||this.marketBusy)return;this.marketBusy=true;
    try{const owner=this.env.OWNER_USER_ID.trim(),version=s.marketVersion||'V9.4.1_MARKET_DIAGNOSTIC';
      for(const [id,snapshot] of Object.entries(s.outbox||{}).slice(0,2)){
        const c=JSON.parse(snapshot),f={id:'eq.'+id,user_id:'eq.'+owner,version:'eq.'+version};
        const requireOK=(r,stage)=>{if(!r.ok){const e=Error(stage+' HTTP '+r.status+' '+(r.data?.code||''));e.stage=stage;e.httpStatus=r.status;e.databaseCode=r.data?.code||null;throw e;}};
        let q=await this.marketCall('signals','GET',f);requireOK(q,'read');
        if(!q.data?.length){const r=await this.marketCall('signals','POST',{}, {id,user_id:owner,direction:c.direction,strategy:'M5_M1',version,entry_price:c.reference,entry_low:c.entryLow,entry_high:c.entryHigh,tp1:c.tp1,tp2:c.tp2,tp3:c.tp3,sl:c.sl,status:'DIAGNOSTIC',tp1_result:'EXCLUDED',created_at:new Date(c.createdAt).toISOString(),expires_at:new Date(c.expiresAt).toISOString()});if(!(r.status===409&&r.data?.code==='23505'))requireOK(r,'insert');q=await this.marketCall('signals','GET',f);requireOK(q,'verify insert');}
        if(q.data?.length!==1||q.data[0].status!=='DIAGNOSTIC'||q.data[0].tp1_result!=='EXCLUDED')throw Error('ROW_MISMATCH');
        for(const e of c.events){const r=await this.marketCall('signal_events','POST',{}, {signal_id:id,user_id:owner,event_type:e.type,price:e.price,source:'DIAGNOSTIC',created_at:new Date(e.observedAt).toISOString()});if(!(r.status===409&&r.data?.code==='23505'))requireOK(r,'event');}
        const patch=await this.marketCall('signals','PATCH',f,{tp1_hit:c.hits.tp1,tp2_hit:c.hits.tp2,tp3_hit:c.hits.tp3,sl_hit:c.hits.sl,closed_at:c.closedAt?new Date(c.closedAt).toISOString():null});requireOK(patch,'patch');if(patch.data?.length!==1)throw Error('PATCH_ROW_COUNT');
        s.synced[id]=snapshot;if(s.outbox[id]===snapshot)delete s.outbox[id];s.syncWrites++;s.lastSyncError=null;this.cloudSave(s);
      }
    }catch(e){s.syncErrors++;s.lastSyncError=String(e.message||'Request failed').replace(/https?:\/\/[^\s]+/g,'[URL]').slice(0,150);s.syncErrorHistory??=[];s.syncErrorHistory.push({at:new Date().toISOString(),stage:e.stage||'transport_or_validation',httpStatus:e.httpStatus||null,databaseCode:e.databaseCode||null,message:s.lastSyncError});s.syncErrorHistory=s.syncErrorHistory.slice(-30);this.cloudSave(s);}finally{this.marketBusy=false;if(s.state!=='RUNNING'&&Object.keys(s.outbox||{}).length)await this.ctx.storage.setAlarm(Date.now()+30000);}
  }
  cloudLog(s,event){(s.events??=[]).push({time:new Date().toISOString(),event});s.events=s.events.slice(-30);}
  async refreshCandles(s,tf){let last;for(let attempt=0;attempt<2;attempt++){if(s.state!=='RUNNING'||Date.now()>=s.endsAt)throw Error('TEST_ENDED');if(attempt){s.restRetries=(s.restRetries||0)+1;await new Promise(r=>setTimeout(r,250));}s.restRequests++;try{const r=await fetch('https://api-fxpractice.oanda.com/v3/instruments/XAU_USD/candles?price=M&count=151&granularity='+tf,{headers:oandaHeaders(this.env),redirect:'manual',signal:AbortSignal.timeout(2500)});if(r.ok)return {ok:true,status:r.status,data:await r.json()};last='HTTP_'+r.status;this.recordRestError(s,tf,last);if(r.status!==429&&r.status<500)break;}catch(e){last=e.name||'TRANSPORT_ERROR';this.recordRestError(s,tf,last);}}throw Error(last||'REFRESH_FAILED');}
  recordRestError(s,tf,code){s.restErrorHistory??=[];s.restErrorHistory.push({at:new Date().toISOString(),tf,code});s.restErrorHistory=s.restErrorHistory.slice(-30);}
  async cloudCandles(s){const failuresBefore=s.restFailures;s.nextCandleAt=Date.now()+60000;for(const tf of ['M1','M5']){if(s.state!=='RUNNING'||Date.now()>=s.endsAt)break;try{const r=await this.refreshCandles(s,tf);if(s.state!=='RUNNING')return;const rows=(r.data?.candles||[]).filter(c=>c.complete===true&&Number.isFinite(Date.parse(c.time))&&['o','h','l','c'].every(k=>Number(c.mid?.[k])>0&&Number.isFinite(Number(c.mid[k])))&&Number(c.mid.h)>=Math.max(Number(c.mid.o),Number(c.mid.c))&&Number(c.mid.l)<=Math.min(Number(c.mid.o),Number(c.mid.c))).sort((a,b)=>Date.parse(a.time)-Date.parse(b.time));if(!r.ok||!rows.length)throw Error('candles');const latest=rows.at(-1),step=tf==='M1'?60000:300000;const gapCount=rows.slice(1).filter((c,i)=>Date.parse(c.time)-Date.parse(rows[i].time)!==step).length;s[tf]={completed:rows.length,latest:latest.time,close:latest.mid.c,gapCount,ageSeconds:(Date.now()-Date.parse(latest.time)-step)/1000};this.sql.exec('INSERT OR REPLACE INTO r53_candles VALUES(?,?,?)',tf,Date.now(),JSON.stringify(rows));}catch{s.restFailures++;}}s.candleChecks++;this.evaluateShadow(s,s.restFailures===failuresBefore);this.cloudSave(s);}
  evaluateShadow(s,refreshOK){
    if(!s.strategy)return;
    const read=tf=>{const r=this.sql.exec('SELECT fetched,data FROM r53_candles WHERE tf=?',tf).toArray()[0];return r?{fetched:r.fetched,rows:JSON.parse(r.data)}:null;};
    const now=Date.now(), result=shadowEvaluate(read('M1'),read('M5'),s.latest,s.lastPriceAt,now,refreshOK);
    const st=s.strategy;st.latest=result;
    if(result.blocked){if(s.candidateEngine)this.expireCandidate(s,now);st.blocked++;st.blockReasons??={};const key=result.reason+(result.timeframe?'_'+result.timeframe:'');st.blockReasons[key]=(st.blockReasons[key]||0)+1;return;}
    if(st.lastEvaluatedM1===result.m1Time)return;
    st.lastEvaluatedM1=result.m1Time;st.evaluations++;
    if(result.buy===2)st.confirmedBuy++;else if(result.buy===1)st.developingBuy++;
    if(result.sell===2)st.confirmedSell++;else if(result.sell===1)st.developingSell++;
    this.evaluateCandidate(s,result,now);
    st.observations.push(result);st.observations=st.observations.slice(-35);
  }
  closeCandidate(s,status,now){const e=s.candidateEngine,c=e?.active;if(!c)return;c.status=status;c.closedAt=now;const stats=e.stats;if(stats){if(c.result==='PENDING')c.result='EXCLUDED';stats.closed++;stats[c.result==='WIN'?'wins':c.result==='LOSS'?'losses':'excluded']++;}e.history.push(c);e.history=e.history.slice(-100);e.active=null;this.cloudSave(s);}
  expireCandidate(s,now){if(s.candidateEngine?.active&&now>=s.candidateEngine.active.expiresAt)this.closeCandidate(s,'EXPIRED',now);}
  trackOutcome(s,q,now){const e=s.candidateEngine,c=e?.active;if(!c||!e.stats||s.state!=='RUNNING'||s.rotationPending)return;if(now>=s.endsAt)return;if(now>=c.expiresAt){this.expireCandidate(s,now);return;}const ts=Date.parse(q.providerTime),age=now-ts;if(!q.tradeable||!Number.isFinite(ts)||age<0||age>3000||ts<=c.createdAt||ts<= (c.lastQuoteTime||0))return;const price=c.direction==='BUY'?q.bid:q.ask;if(!Number.isFinite(price)||price<=0)return;c.lastQuoteTime=ts;const hit=(level,stop=false)=>c.direction==='BUY'?(stop?price<=level:price>=level):(stop?price>=level:price<=level);const record=k=>{if(c.hits[k])return;c.hits[k]=true;e.stats[k]++;c.events.push({type:k.toUpperCase(),price,providerTime:q.providerTime,observedAt:now});};if(hit(c.sl,true)){record('sl');if(c.result==='PENDING')c.result='LOSS';this.closeCandidate(s,'SL',now);return;}let changed=false;for(const k of ['tp1','tp2','tp3'])if(!c.hits[k]&&hit(c[k])){record(k);changed=true;if(k==='tp1')c.result='WIN';}if(c.hits.tp3)this.closeCandidate(s,'TP3',now);else if(changed)this.cloudSave(s);}
  evaluateCandidate(s,r,now){const e=s.candidateEngine;if(!e)return;this.expireCandidate(s,now);e.lastQuoteAgeSeconds=r.providerAgeSeconds;e.maxEvaluationQuoteAgeSeconds=Math.max(e.maxEvaluationQuoteAgeSeconds,r.providerAgeSeconds);const direction=r.buy===2?'BUY':r.sell===2?'SELL':null;if(!direction)return;const suppress=k=>{e.suppressed[k]=(e.suppressed[k]||0)+1;};if(e.active)return suppress('ACTIVE_CANDIDATE');if(e.lastAcceptedM1===r.m1Time)return suppress('DUPLICATE_CANDLE');const previous=e.history.at(-1);if(previous&&now-previous.closedAt<180000)return suppress('COOLDOWN');const q=s.latest,reference=direction==='BUY'?q.ask:q.bid;const sign=direction==='BUY'?1:-1;const round=x=>Math.round(x*1000)/1000;e.active={id:crypto.randomUUID(),direction,status:'SIMULATED_ACTIVE',createdAt:now,expiresAt:now+3600000,m1Time:r.m1Time,reference:round(reference),mid:r.mid,spread:r.spread,entryLow:round(reference+(sign===1?-5:0)),entryHigh:round(reference+(sign===-1?5:0)),tp1:round(reference+sign*3),tp2:round(reference+sign*6),tp3:round(reference+sign*9),sl:round(reference-sign*10)};e.active.result='PENDING';e.active.hits={tp1:false,tp2:false,tp3:false,sl:false};e.active.events=[];e.created++;e.lastAcceptedM1=r.m1Time;this.cloudSave(s);}
  gapSafe(c,rows,from,to){const first=Math.floor(from/5000)*5000,last=Math.floor(to/5000)*5000;if(!Array.isArray(rows)||last-first>30000)return false;for(let t=first;t<=last;t+=5000){const r=rows.find(x=>Date.parse(x.time)===t&&x.complete===true),side=c.direction==='BUY'?r?.bid:r?.ask;const h=Number(side?.h),l=Number(side?.l);if(!(l>0&&h>=l&&Number.isFinite(h)))return false;if(c.direction==='BUY'?l<=c.sl:h>=c.sl)return false;for(const k of ['tp1','tp2','tp3'])if(!c.hits[k]&&(c.direction==='BUY'?h>=c[k]:l<=c[k]))return false;}return true;}
  resumeRotation(s,q,now){const p=s.rotationPending,c=s.candidateEngine?.active;if(!p)return;if(!c||c.id!==p.id){s.rotationPending=null;return;}const ts=Date.parse(q.providerTime);if(!q.tradeable||!Number.isFinite(ts)||now-ts<0||now-ts>3000||ts<=p.lastQuoteTime)return;const gap=ts-p.lastQuoteTime;s.maxRotationQuoteGapMs=Math.max(s.maxRotationQuoteGapMs||0,gap);if(p.lastQuoteTime>0&&gap<=3000&&!p.first){s.rotationPending=null;s.rotationResumes=(s.rotationResumes||0)+1;this.cloudLog(s,'ROTATION_RESUMED_BOUNDED_GAP');this.cloudSave(s);return;}if(!p.first){p.first=ts;p.deadline=now+12000;p.quotes=[];c.status='RECOVERY_PENDING';this.cloudSave(s);}if(!p.lastQuoteTime||gap>30000||now>=p.deadline){this.failGap(s,now);return;}if(p.quotes.length>=100){this.failGap(s,now);return;}p.quotes.push({q,now});}
  failGap(s,now){s.rotationPending=null;s.rotationGapClosures=(s.rotationGapClosures||0)+1;this.closeCandidate(s,'DATA_GAP',now);this.cloudSave(s);}
  async verifyRotation(s,now){const p=s.rotationPending,c=s.candidateEngine?.active;if(!p?.first||!c||now<Math.floor(p.first/5000)*5000+5500||p.checked)return;p.checked=true;s.recoveryRequests=(s.recoveryRequests||0)+1;let rows;try{const url='https://api-fxpractice.oanda.com/v3/instruments/XAU_USD/candles?price=BA&granularity=S5&from='+encodeURIComponent(new Date(Math.floor(p.lastQuoteTime/5000)*5000).toISOString())+'&to='+encodeURIComponent(new Date(Math.floor(p.first/5000)*5000+5000).toISOString());const r=await fetch(url,{headers:oandaHeaders(this.env),redirect:'manual',signal:AbortSignal.timeout(2500)});if(r.ok)rows=(await r.json()).candles;}catch{}if(s.state!=='RUNNING'||s.rotationPending!==p||s.candidateEngine?.active!==c)return;if(!this.gapSafe(c,rows,p.lastQuoteTime,p.first)){this.failGap(s,Date.now());return;}s.rotationPending=null;c.status='SIMULATED_ACTIVE';s.verifiedGapResumes=(s.verifiedGapResumes||0)+1;s.rotationResumes=(s.rotationResumes||0)+1;this.cloudLog(s,'ROTATION_RESUMED_VERIFIED_S5');for(const x of p.quotes)this.trackOutcome(s,x.q,x.now);this.cloudSave(s);}
  finishCandidate(s){if(s.candidateEngine?.active){if(s.rotationPending)this.failGap(s,Date.now());else this.closeCandidate(s,'TEST_ENDED_UNRESOLVED',Date.now());}}
  async cloudAlarm(){const s=this.cloudRead();if(s.state!=='RUNNING')return;if(this.cloudBusy)return;if(Date.now()>=s.endsAt){s.state='COMPLETE';s.connection='CLOSED';s.finishedAt=Date.now();this.finishCandidate(s);this.cloudSave(s);if(s.marketSync)await this.marketFlush(s);return;}
    this.cloudBusy=true;const ctl=new AbortController();this.cloudController=ctl;let reader,timer,watchdog,reason='ROTATION';const cutoff=Math.min(s.endsAt,Date.now()+240000);let lastWire=Date.now(),lastFlush=0;
    try{await this.ctx.storage.setAlarm(cutoff+30000);if(s.candidateEngine?.active&&!s.rotationPending)this.closeCandidate(s,'DATA_GAP',Date.now());s.attempts++;s.connection='CONNECTING';this.cloudLog(s,'CONNECT');this.cloudSave(s);timer=setTimeout(()=>ctl.abort(),Math.max(1,cutoff-Date.now()));watchdog=setInterval(()=>{if(Date.now()-lastWire>15000){reason='STALE_STREAM';ctl.abort();}},1000);
      const r=await fetch('https://stream-fxpractice.oanda.com/v3/accounts/'+oandaId(this.env)+'/pricing/stream?instruments=XAU_USD',{headers:oandaHeaders(this.env),redirect:'manual',signal:ctl.signal});s.httpStatus=r.status;if(!r.ok||!r.body){reason='HTTP_'+r.status;throw Error('stream');}reader=r.body.getReader();s.connection='STREAMING';let buffer='';const decoder=new TextDecoder();
      while(!ctl.signal.aborted&&s.state==='RUNNING'){const {done,value}=await reader.read();if(done){reason='EARLY_EOF';break;}buffer+=decoder.decode(value,{stream:true});if(buffer.length>262144){reason='BUFFER_LIMIT';break;}let nl;while((nl=buffer.indexOf('\n'))>=0){const line=buffer.slice(0,nl).trim();buffer=buffer.slice(nl+1);if(!line)continue;let d;try{d=JSON.parse(line);}catch{s.invalidMessages++;continue;}const now=Date.now();if(d.type!=='HEARTBEAT'&&(d.type!=='PRICE'||d.instrument!=='XAU_USD'))continue;lastWire=now;if(s.lastMessageAt)s.maxMessageGapSeconds=Math.max(s.maxMessageGapSeconds,(now-s.lastMessageAt)/1000);s.lastMessageAt=now;if(d.type==='HEARTBEAT'){s.heartbeats++;continue;}const bid=Number(d.bids?.[0]?.price),ask=Number(d.asks?.[0]?.price),ts=Date.parse(d.time);if(!(bid>0&&ask>=bid&&Number.isFinite(ts))){s.invalidMessages++;continue;}const age=(now-ts)/1000;s.maxProviderAgeSeconds=Math.max(s.maxProviderAgeSeconds,age);if(age>10||age< -5)s.stalePrices++;s.prices++;s.lastPriceAt=now;const spread=ask-bid;s.spreadSum+=spread;s.maxSpread=Math.max(s.maxSpread,spread);s.latest={bid,ask,mid:(bid+ask)/2,spread,providerTime:d.time,tradeable:d.tradeable??(d.status==='tradeable')};this.resumeRotation(s,s.latest,now);if(s.rotationPending)await this.verifyRotation(s,now);else this.trackOutcome(s,s.latest,now);}
      if(Date.now()-lastFlush>=5000){this.cloudSave(s);lastFlush=Date.now();if(s.marketSync)await this.marketFlush(s);}if(Date.now()>=s.nextCandleAt&&!ctl.signal.aborted)await this.cloudCandles(s);
      }
    }catch{if(!ctl.signal.aborted&&reason==='ROTATION')reason='NETWORK_ERROR';}finally{clearTimeout(timer);clearInterval(watchdog);ctl.abort();if(reader)try{await reader.cancel();}catch{}this.cloudController=null;this.cloudBusy=false;if(s.state==='RUNNING'){if(Date.now()>=s.endsAt){s.state='COMPLETE';s.connection='CLOSED';s.finishedAt=Date.now();this.finishCandidate(s);this.cloudLog(s,'COMPLETE');this.cloudSave(s);await this.ctx.storage.deleteAlarm();if(s.marketSync)await this.marketFlush(s);}else{if(reason==='ROTATION'){s.rotations++;if(s.rotationPending&&s.candidateEngine?.active)this.closeCandidate(s,'DATA_GAP',Date.now());s.rotationPending=null;if(s.candidateEngine?.active)s.rotationPending={id:s.candidateEngine.active.id,lastQuoteTime:s.candidateEngine.active.lastQuoteTime||0};}else {s.rotationPending=null;s.disconnects++;if(s.candidateEngine?.active)this.closeCandidate(s,'DATA_GAP',Date.now());}s.connection='RECONNECTING';this.cloudLog(s,reason);this.cloudSave(s);await this.ctx.storage.setAlarm(Date.now()+(reason==='ROTATION'?1000:10000));}}}
  }

}
// Provisional EMA20/EMA50 trend and EMA5/EMA15 momentum rules; diagnostic only.
function ema(values,n){let v=values.slice(0,n).reduce((a,b)=>a+b,0)/n;const out=[v];for(const x of values.slice(n)){v+=(x-v)*2/(n+1);out.push(v);}return out;}
// Regular Singapore OANDA gold hours, expressed in New York local time (DST aware).
const nyClock=new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',weekday:'short',hour:'2-digit',minute:'2-digit',hourCycle:'h23'});
function scheduledClosedMinute(t){const p=Object.fromEntries(nyClock.formatToParts(t).map(x=>[x.type,x.value]));const m=Number(p.hour)*60+Number(p.minute);return p.weekday==='Sat'||(p.weekday==='Sun'&&m<1085)||(p.weekday==='Fri'&&m>=1019)||(['Mon','Tue','Wed','Thu'].includes(p.weekday)&&m>=1019&&m<1085);}
function scheduledCandleGap(previous,next,step){const delta=next-previous;if(!Number.isFinite(delta)||delta<=step||delta%step!==0||delta>3*86400000)return false;for(let t=previous+step;t<next;t+=step){for(let m=t;m<t+step;m+=60000)if(!scheduledClosedMinute(m))return false;}return true;}
function shadowEvaluate(m1,m5,quote,received,now,refreshOK){
  const block=(reason,details={})=>({blocked:true,reason,at:new Date(now).toISOString(),buy:null,sell:null,...details});
  if(!refreshOK)return block('REST_REFRESH_FAILED');
  for(const [tf,data,step,maxAge] of [['M1',m1,60000,75000],['M5',m5,300000,315000]]){
    if(!data||data.rows.length<100)return block('INSUFFICIENT_CANDLES',{timeframe:tf});
    if(now-data.fetched>90000)return block('STALE_REST_REFRESH',{timeframe:tf});
    const a=data.rows;for(let i=1;i<a.length;i++){const prev=Date.parse(a[i-1].time),next=Date.parse(a[i].time);if(next-prev!==step&&!scheduledCandleGap(prev,next,step))return block('CANDLE_GAP',{timeframe:tf,previousCandle:a[i-1].time,nextCandle:a[i].time});}
    const age=now-Date.parse(a.at(-1).time)-step;if(!Number.isFinite(age)||age<0||age>maxAge)return block('STALE_COMPLETED_CANDLE',{timeframe:tf,candleOpen:a.at(-1).time,candleClose:new Date(Date.parse(a.at(-1).time)+step).toISOString(),ageSeconds:age/1000,maxAgeSeconds:maxAge/1000});
  }
  const age=now-Date.parse(quote?.providerTime);if(!quote||quote.tradeable!==true||!Number.isFinite(age)||age< -1000||age>3000||!received||now-received>3000)return block('STALE_OR_UNTRADEABLE_QUOTE');
  if(!Number.isFinite(quote.spread)||quote.spread>0.8||quote.spread<0)return block('SPREAD_FILTER');
  const c5=m5.rows.map(x=>Number(x.mid.c)),c1=m1.rows.map(x=>Number(x.mid.c));
  const f=ema(c5,20), slow=ema(c5,50), a=ema(c1,5),b=ema(c1,15);const last=m1.rows.at(-1),prev=m1.rows.at(-2);
  const up=f.at(-1)>slow.at(-1)&&f.at(-1)>f.at(-2)&&c5.at(-1)>f.at(-1);
  const down=f.at(-1)<slow.at(-1)&&f.at(-1)<f.at(-2)&&c5.at(-1)<f.at(-1);
  const bull=a.at(-1)>b.at(-1)&&a.at(-1)>a.at(-2)&&Number(last.mid.c)>Number(last.mid.o)&&Number(last.mid.c)>Number(prev.mid.c);
  const bear=a.at(-1)<b.at(-1)&&a.at(-1)<a.at(-2)&&Number(last.mid.c)<Number(last.mid.o)&&Number(last.mid.c)<Number(prev.mid.c);
  return {blocked:false,at:new Date(now).toISOString(),m1Time:last.time,m5Time:m5.rows.at(-1).time,m5Trend:up?'BULLISH':down?'BEARISH':'NEUTRAL',m1Momentum:bull?'BULLISH':bear?'BEARISH':'NEUTRAL',buy:Number(up)+Number(bull),sell:Number(down)+Number(bear),mid:quote.mid,spread:quote.spread,providerAgeSeconds:age/1000,ema:{m5_20:f.at(-1),m5_50:slow.at(-1),m1_5:a.at(-1),m1_15:b.at(-1)},mode:'OBSERVATION_ONLY'};
}
async function bearerAuthorized(request,env){
  const expected=env.DIAGNOSTIC_ACCESS_KEY;
  const supplied=request.headers.get('Authorization')||'';
  if(typeof expected!=='string'||expected.length<32||supplied.length>4096)return false;
  const enc=new TextEncoder();
  const a=await crypto.subtle.digest('SHA-256',enc.encode(supplied));
  const b=await crypto.subtle.digest('SHA-256',enc.encode('Bearer '+expected));
  return crypto.subtle.timingSafeEqual(a,b);
}

const sessionCookie='__Host-fastscalp_session';
const encSession=new TextEncoder();
async function sessionSignature(env,value){
 const key=await crypto.subtle.importKey('raw',encSession.encode(env.DIAGNOSTIC_ACCESS_KEY),{name:'HMAC',hash:'SHA-256'},false,['sign']);
 return Array.from(new Uint8Array(await crypto.subtle.sign('HMAC',key,encSession.encode('fastscalp-session-v1:'+value))),b=>b.toString(16).padStart(2,'0')).join('');
}
async function cookieAuthorized(request,env){
 if(typeof env.DIAGNOSTIC_ACCESS_KEY!=='string'||env.DIAGNOSTIC_ACCESS_KEY.length<32)return false;
 const token=(request.headers.get('Cookie')||'').split(';').map(x=>x.trim()).find(x=>x.startsWith(sessionCookie+'='))?.slice(sessionCookie.length+1)||'';
 const m=/^(\d{13})\.([a-f0-9-]{36})\.([a-f0-9]{64})$/.exec(token);
 if(!m||Number(m[1])<=Date.now()||Number(m[1])>Date.now()+30*86400000)return false;
 const sig=await sessionSignature(env,m[1]+'.'+m[2]);
 return crypto.subtle.timingSafeEqual(encSession.encode(sig),encSession.encode(m[3]));
}
async function authorized(request,env){return await bearerAuthorized(request,env)||await cookieAuthorized(request,env);}
async function sessionRoute(request,env,action){
 const reply=(data,status=200,cookie)=>Response.json(data,{status,headers:{'Cache-Control':'no-store',...(cookie?{'Set-Cookie':cookie}:{})}});
 const attrs='; Path=/; Secure; HttpOnly; SameSite=Strict';
 if(action==='status')return reply({authenticated:await cookieAuthorized(request,env)},await cookieAuthorized(request,env)?200:401);
 if(action==='logout')return reply({authenticated:false},200,sessionCookie+'='+attrs+'; Max-Age=0');
 if(action!=='login')return reply({error:'Not found'},404);
 let body;try{body=await request.json();}catch{return reply({error:'Invalid request'},400);}
 if(typeof body?.key!=='string'||body.key.length>4096||!await bearerAuthorized(new Request(request.url,{headers:{Authorization:'Bearer '+body.key}}),env))return reply({error:'Unauthorized'},401);
 const seconds=body.remember===true?2592000:43200;
 const value=(Date.now()+seconds*1000)+'.'+crypto.randomUUID();
 return reply({authenticated:true},200,sessionCookie+'='+value+'.'+await sessionSignature(env,value)+attrs+(body.remember===true?'; Max-Age='+seconds:''));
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
// OANDA practice-only, bounded diagnostics. No trade endpoints.
function oandaHeaders(env){return {Authorization:'Bearer '+env.OANDA_API_TOKEN.trim(),'Accept':'application/json'};}
function oandaId(env){const id=env.OANDA_ACCOUNT_ID?.trim();if(!/^101-\d{3}-\d{8}-\d{3}$/.test(id||'')||!env.OANDA_API_TOKEN?.trim())throw new Error('Invalid practice configuration');return encodeURIComponent(id);}
async function oandaCheck(env){
  let id;try{id=oandaId(env);}catch{return json({error:'Check OANDA practice secrets'},400);}
  const headers=oandaHeaders(env),base='https://api-fxpractice.oanda.com';
  const result={provider:'OANDA PRACTICE',instrument:'XAU_USD',scanner:'OFFLINE',twelveDataRequests:0};
  try{const r=await requestJSON(base+'/v3/accounts/'+id+'/instruments?instruments=XAU_USD',{headers});result.instrumentCheck={httpStatus:r.status,available:r.ok&&r.data?.instruments?.some(i=>i.name==='XAU_USD')===true};}catch{result.instrumentCheck={error:'NETWORK_OR_TIMEOUT'};}
  if(!result.instrumentCheck.available)return json(result,502);
  for(const tf of ['M1','M5']){try{const r=await requestJSON(base+'/v3/instruments/XAU_USD/candles?price=M&count=51&granularity='+tf,{headers});const rows=Array.isArray(r.data?.candles)?r.data.candles:[];const completed=rows.filter(c=>c.complete===true&&Number.isFinite(Date.parse(c.time))&&['o','h','l','c'].every(k=>Number.isFinite(Number(c.mid?.[k]))&&Number(c.mid[k])>0)&&Number(c.mid.h)>=Math.max(Number(c.mid.o),Number(c.mid.c))&&Number(c.mid.l)<=Math.min(Number(c.mid.o),Number(c.mid.c)));result[tf]={httpStatus:r.status,received:rows.length,completed:completed.length,latest:completed.slice(-3).map(c=>({time:c.time,open:c.mid.o,high:c.mid.h,low:c.mid.l,close:c.mid.c,volume:c.volume})),status:r.ok&&completed.length>=40?'PASS':'FAIL'};}catch{result[tf]={status:'FAIL',error:'NETWORK_OR_TIMEOUT'};}}
  return json(result);
}
async function oandaStream(env){
  let id;try{id=oandaId(env);}catch{return json({error:'Check OANDA practice secrets'},400);}
  const controller=new AbortController(),start=Date.now();let reader,buffer='',lastTime=null;const stats={provider:'OANDA PRACTICE',instrument:'XAU_USD',mode:'BOUNDED_HTTP_STREAM',prices:0,heartbeats:0,priceChanges:0,latest:null,firstPriceAt:null,lastPriceAt:null,httpStatus:null,scanner:'OFFLINE',twelveDataRequests:0};
  const timer=setTimeout(()=>controller.abort(),20000);
  try{const r=await fetch('https://stream-fxpractice.oanda.com/v3/accounts/'+id+'/pricing/stream?instruments=XAU_USD',{headers:oandaHeaders(env),redirect:'manual',signal:controller.signal});stats.httpStatus=r.status;if(!r.ok||!r.body){stats.status='HTTP_FAILED';return json(stats,502);}reader=r.body.getReader();const decoder=new TextDecoder();while(!controller.signal.aborted){const {done,value}=await reader.read();if(done){stats.endedEarly=true;break;}buffer+=decoder.decode(value,{stream:true});if(buffer.length>262144){stats.parseError=true;break;}let nl;while((nl=buffer.indexOf('\n'))>=0){const line=buffer.slice(0,nl).trim();buffer=buffer.slice(nl+1);if(!line)continue;let d;try{d=JSON.parse(line);}catch{stats.invalidMessages=(stats.invalidMessages||0)+1;continue;}if(d.type==='HEARTBEAT'){stats.heartbeats++;continue;}if(d.type!=='PRICE'||d.instrument!=='XAU_USD')continue;const bid=Number(d.bids?.[0]?.price),ask=Number(d.asks?.[0]?.price),ts=Date.parse(d.time);if(!(bid>0&&ask>=bid&&Number.isFinite(ts)))continue;const mid=(bid+ask)/2;if(stats.latest&&stats.latest.mid!==mid)stats.priceChanges++;stats.prices++;stats.firstPriceAt??=new Date().toISOString();stats.lastPriceAt=new Date().toISOString();stats.latest={bid,ask,mid,spread:ask-bid,providerTime:d.time,tradeable:d.tradeable??null};lastTime=ts;}}}catch{if(!controller.signal.aborted)stats.networkError=true;}finally{clearTimeout(timer);controller.abort();if(reader)try{await reader.cancel();}catch{}}
  stats.durationSeconds=(Date.now()-start)/1000;stats.providerAgeSeconds=lastTime===null?null:(Date.now()-lastTime)/1000;stats.status=stats.httpStatus===200&&stats.prices>0&&stats.heartbeats>0&&!stats.networkError&&!stats.endedEarly&&!stats.parseError?'PASS_INITIAL':'INCONCLUSIVE';return json(stats);
}
async function storageTest(env){
 const tests=[]; let id=null, attempted=false, cleanup=false, stage='configuration';
 const base=new URL(env.SUPABASE_URL.trim());
 if(base.origin!=='https://mfpanzeyvnsmnrmnpvuh.supabase.co')return json({error:'PROJECT_MISMATCH'},400);
 const owner=env.OWNER_USER_ID.trim(), key=env.SUPABASE_SECRET_KEY.trim();
 const headers={apikey:key,'Content-Type':'application/json',Prefer:'return=representation'};if(!key.startsWith('sb_secret_'))headers.Authorization='Bearer '+key;
 const call=async(table,method,query,body)=>{const u=new URL('/rest/v1/'+table,base);for(const [k,v] of Object.entries(query))u.searchParams.set(k,v);const r=await fetch(u,{method,headers,body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(10000)});let data;try{data=await r.json();}catch{}return {ok:r.ok,status:r.status,data};};
 const requirePass=(name,ok)=>{tests.push({name,pass:!!ok});if(!ok)throw Error(name);};
 try{
 stage='owner settings';const settings=await call('app_settings','GET',{user_id:'eq.'+owner,select:'strategy,auto_scan'});requirePass(stage,settings.ok&&settings.data?.length===1&&settings.data[0].strategy==='M5_M1'&&settings.data[0].auto_scan===false);
 id=crypto.randomUUID();
 const row={id,user_id:owner,direction:'BUY',strategy:'M5_M1',version:'V9.1.2_DIAGNOSTIC',entry_price:3800,entry_low:3795,entry_high:3800,tp1:3803,tp2:3806,tp3:3809,sl:3790,status:'DIAGNOSTIC',tp1_result:'EXCLUDED',closed_at:new Date().toISOString()};
 const filter={id:'eq.'+id,user_id:'eq.'+owner,version:'eq.V9.1.2_DIAGNOSTIC'};
 stage='insert';attempted=true;const ins=await call('signals','POST',{},row);tests.push({name:stage,pass:!!(ins.ok&&ins.data?.[0]?.id===id),httpStatus:ins.status, ...(ins.ok?{returnedRows:Array.isArray(ins.data)?ins.data.length:null}:{databaseCode:ins.data?.code??null,message:String(ins.data?.message??'No database error message').slice(0,500)})});if(!tests.at(-1).pass)throw Error(stage);
 const generatedNumber=ins.data[0].signal_number;
 stage='read';const read=await call('signals','GET',filter);requirePass(stage,read.ok&&read.data?.length===1&&generatedNumber!=null&&read.data[0].signal_number===generatedNumber&&read.data[0].tp1_result==='EXCLUDED');
 stage='duplicate rejection';const dup=await call('signals','POST',{},row);requirePass(stage,dup.status===409&&dup.data?.code==='23505');
 }catch(e){if(!tests.some(t=>t.name===stage&&!t.pass))tests.push({name:stage,pass:false});}
 finally{if(attempted){try{const filter={id:'eq.'+id,user_id:'eq.'+owner,version:'eq.V9.1.2_DIAGNOSTIC'};const del=await call('signals','DELETE',filter);const read=await call('signals','GET',filter);cleanup=del.ok&&read.ok&&Array.isArray(read.data)&&read.data.length===0;}catch{}tests.push({name:'cleanup verified',pass:cleanup});}}
 return json({mode:'DATABASE_DIAGNOSTIC_ONLY',passed:tests.filter(t=>t.pass).length,total:5,tests,cleanup:attempted?(cleanup?'VERIFIED':'UNCONFIRMED'):'NOT_REQUIRED',...(attempted&&!cleanup?{diagnostic_id:id}:{}),scanner:'OFFLINE'},tests.length===5&&tests.every(t=>t.pass)?200:500);
}

async function syncTest(env){
 const base=new URL(env.SUPABASE_URL.trim());
 if(base.origin!=='https://mfpanzeyvnsmnrmnpvuh.supabase.co')return json({error:'PROJECT_MISMATCH'},400);
 const owner=env.OWNER_USER_ID.trim(),key=env.SUPABASE_SECRET_KEY.trim(),id=crypto.randomUUID(),version='V9.2_DIAGNOSTIC';
 const headers={apikey:key,'Content-Type':'application/json',Prefer:'return=representation'};if(!key.startsWith('sb_secret_'))headers.Authorization='Bearer '+key;
 const call=async(table,method,query={},body)=>{const u=new URL('/rest/v1/'+table,base);for(const [k,v] of Object.entries(query))u.searchParams.set(k,v);const r=await fetch(u,{method,headers,body:body===undefined?undefined:JSON.stringify(body),signal:AbortSignal.timeout(10000)});let data;try{data=await r.json();}catch{}return {ok:r.ok,status:r.status,data};};
 const filter={id:'eq.'+id,user_id:'eq.'+owner,version:'eq.'+version},ef={signal_id:'eq.'+id,user_id:'eq.'+owner};
 const tests=[];let stage='owner settings',attempted=false,cleanup=false;
 function check(name,ok,r){tests.push({name,pass:!!ok,...(r?{httpStatus:r.status,...(!r.ok?{databaseCode:r.data?.code,message:String(r.data?.message||'').slice(0,300)}:{})}:{})});if(!ok)throw Error(name);}
 try{
 const settings=await call('app_settings','GET',{user_id:'eq.'+owner,select:'strategy,auto_scan'});check(stage,settings.ok&&settings.data?.length===1&&settings.data[0].strategy==='M5_M1'&&settings.data[0].auto_scan===false,settings);
 stage='create isolated signal';attempted=true;const ins=await call('signals','POST',{}, {id,user_id:owner,direction:'BUY',strategy:'M5_M1',version,entry_price:3800,entry_low:3795,entry_high:3800,tp1:3803,tp2:3806,tp3:3809,sl:3790,status:'DIAGNOSTIC',tp1_result:'EXCLUDED'});check(stage,ins.ok&&ins.data?.[0]?.id===id,ins);
 for(const [event,price,field] of [['TP1',3803,'tp1_hit'],['TP2',3806,'tp2_hit'],['TP3',3809,'tp3_hit'],['SL',3790,'sl_hit']]){
 stage=event+' update and event';const patch=await call('signals','PATCH',filter,{[field]:true});if(!patch.ok||patch.data?.length!==1||patch.data[0][field]!==true){check(stage,false,patch);}
 const ev=await call('signal_events','POST',{}, {signal_id:id,user_id:owner,event_type:event,price,source:'DIAGNOSTIC'});check(stage,ev.ok&&ev.data?.length===1,ev);
 }
 stage='duplicate event rejection';const dup=await call('signal_events','POST',{}, {signal_id:id,user_id:owner,event_type:'TP1',price:3803,source:'DIAGNOSTIC'});check(stage,dup.status===409&&dup.data?.code==='23505',dup);
 stage='read back flags and history';const row=await call('signals','GET',filter),events=await call('signal_events','GET',ef);check(stage,row.ok&&row.data?.length===1&&['tp1_hit','tp2_hit','tp3_hit','sl_hit'].every(k=>row.data[0][k]===true)&&row.data[0].tp1_result==='EXCLUDED'&&events.ok&&events.data?.length===4&&['TP1','TP2','TP3','SL'].every(k=>events.data.some(e=>e.event_type===k)),!row.ok?row:events);
 }catch(e){if(!tests.some(t=>t.name===stage&&!t.pass))tests.push({name:stage,pass:false,message:'Request or validation failed'});}
 finally{if(attempted){try{const del=await call('signals','DELETE',filter);const rows=await call('signals','GET',filter),events=await call('signal_events','GET',ef);cleanup=del.ok&&rows.ok&&events.ok&&rows.data?.length===0&&events.data?.length===0;}catch{}tests.push({name:'cleanup signal and events',pass:cleanup});}}
 const passed=tests.filter(t=>t.pass).length;return json({mode:'DATABASE_SYNC_DIAGNOSTIC_ONLY',passed,total:9,tests,cleanup:attempted?(cleanup?'VERIFIED':'UNCONFIRMED'):'NOT_REQUIRED',...(attempted&&!cleanup?{diagnostic_id:id}:{}),scanner:'OFFLINE'},passed===9?200:500);
}

const page=String.raw`<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>JiaxuFX FastScalp</title><style>
*{box-sizing:border-box} [hidden]{display:none!important}body{background:#101015;color:#eee;font:16px system-ui;padding:16px;max-width:640px;margin:auto}h1{color:#c084fc;font-size:26px;margin:8px 0}h2{font-size:18px}p,small{color:#bdb7c9}button,input,select{font:inherit;border-radius:9px;padding:12px;width:100%;margin:5px 0}button{background:#7e22ce;color:white;border:0}button:disabled{opacity:.45}input,select{background:#222;color:white;border:1px solid #777}nav,.row{display:flex;gap:8px;align-items:center}nav button{flex:1;padding:10px 4px;font-size:14px;background:#292330}nav button[aria-selected=true]{background:#7e22ce}.panel,details{background:#202026;border-radius:12px;padding:14px;margin:12px 0}.grid{display:grid;grid-template-columns:1fr 1fr;gap:8px}.metric{background:#292530;padding:12px;border-radius:8px}.metric small{display:block}.metric strong{display:block;margin-top:5px;font-size:20px}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}summary{cursor:pointer}#logout{width:auto;background:#292330;font-size:13px}#marketStop{background:#542832}#history{white-space:pre-wrap;overflow-wrap:anywhere;font-size:14px}</style></head><body><h1>JiaxuFX FastScalp</h1><small>V9.5.3.1 - OANDA Practice - No Telegram or orders</small><section id="auth"><label for="key">Diagnostic access key</label><input id="key" type="password" autocomplete="off" autocapitalize="none" spellcheck="false"><label><input id="remember" type="checkbox" checked style="width:auto"> Remember this device for 30 days</label><button id="login">Unlock diagnostics</button></section><div class="row"><p id="authStatus" role="status">Checking session...</p><button id="logout" hidden>Sign out</button></div><main id="app" hidden><nav aria-label="Sections"><button data-tab="dashboard" aria-selected="true">Dashboard</button><button data-tab="market" aria-selected="false">Market Test</button><button data-tab="diagnostics" aria-selected="false">Diagnostics</button></nav><section id="dashboard"><div class="grid" id="metrics"></div><div class="panel"><h2>Active signal</h2><div id="active">No data yet</div></div><div class="panel"><h2>Recent signal history</h2><div id="history">No data yet</div></div><details><summary>Connection details</summary><pre id="connection">No data yet</pre></details></section><section id="market" hidden><div class="panel"><label for="duration">Test duration</label><select id="duration"><option value="market-start">30 minutes</option><option value="market-start-120" selected>2 hours</option><option value="market-start-240">4 hours</option></select><button id="marketStart">Start market test</button><div class="row"><button id="marketStatus">Refresh</button><button id="marketStop">Stop test</button></div><p id="marketInfo">Waiting for status</p></div><details><summary>Raw market report</summary><button id="copyMarket">Copy full report</button><button id="downloadMarket">Download JSON</button><pre id="marketRaw">Ready</pre></details></section><section id="diagnostics" hidden><details><summary>Advanced validation tools</summary><button data-action="self-test">Run controlled outcome validation</button><button data-action="cloud-status">Check outcome status</button><button data-action="cloud-stop">Stop outcome test</button><button data-action="storage-test">Run Supabase storage validation</button><button data-action="sync-test">Run Supabase synchronization validation</button><button data-action="recovery-queue">Queue recovery diagnostic</button><button data-action="recovery-replay">Run recovery replay</button></details><div class="panel" id="diagSummary" role="status">Ready</div><details><summary>Raw diagnostic report</summary><button id="copyDiag">Copy full report</button><button id="downloadDiag">Download JSON</button><pre id="result">Ready</pre></details></section><p id="notice" role="status"></p></main><script>
const $=id=>document.getElementById(id);let authenticated=false,busy=false,tab='dashboard',last=null;const reports={};const controls=[...document.querySelectorAll('[data-action],#marketStart,#marketStatus,#marketStop')];function showAuth(ok){authenticated=ok;$('auth').hidden=ok;$('app').hidden=!ok;$('logout').hidden=!ok;$('authStatus').textContent=ok?'Authenticated device':'Enter access key to unlock';if(!ok){last=null;delete reports.marketRaw;delete reports.result;$('metrics').replaceChildren();for(const id of ['active','history','connection','marketRaw','result','diagSummary','marketInfo','notice'])$(id).textContent='Ready';}}async function session(action,body){return fetch('/diagnostics/session/'+action,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body||{}),cache:'no-store',credentials:'same-origin',signal:AbortSignal.timeout(15000)});}async function authAction(action){if(busy)return;busy=true;$('login').disabled=$('logout').disabled=true;try{const res=await session(action,action==='login'?{key:$('key').value,remember:$('remember').checked}:{});if(res.ok){$('key').value='';showAuth(action==='login');}else $('authStatus').textContent=action+' failed (HTTP '+res.status+')';}catch{$('authStatus').textContent='Session request failed';}finally{busy=false;$('login').disabled=$('logout').disabled=false;}if(authenticated)run('market-status',true);}$('login').onclick=()=>authAction('login');$('logout').onclick=()=>authAction('logout');session('status').then(res=>{showAuth(res.ok);if(res.ok)run('market-status',true);}).catch(()=>{showAuth(false);$('authStatus').textContent='Session check failed. Enter key and retry.';});
for(const b of document.querySelectorAll('[data-tab]'))b.onclick=()=>{tab=b.dataset.tab;for(const x of document.querySelectorAll('[data-tab]')){x.setAttribute('aria-selected',String(x===b));$(x.dataset.tab).hidden=x!==b;}if(tab!=='diagnostics')run('market-status',true);};function metric(label,value){const div=document.createElement('div');div.className='metric';const a=document.createElement('small'),b=document.createElement('strong');a.textContent=label;b.textContent=value;div.append(a,b);return div;}function render(d){last=d;const e=d.candidateEngine||{},st=e.stats||{},a=e.active,win=(st.wins||0)+(a?.result==='WIN'?1:0),loss=st.losses||0,valid=d.marketSync;const val=x=>valid?(x??'-'):'-';$('metrics').replaceChildren(...[['Scanner',d.scanner||'OFFLINE'],['Market test',valid?d.state:'Standby'],['TP1 win rate',valid&&win+loss?(100*win/(win+loss)).toFixed(1)+'%':'-'],['Sync errors',val(d.syncErrors)],['Price updates',val(d.prices)],['Wins / losses',valid?win+' / '+loss:'-'],['Excluded rate',valid&&st.closed?(100*(st.excluded||0)/st.closed).toFixed(1)+'%':'-'],['Outcome coverage',valid&&st.closed?(100*(st.wins+st.losses)/st.closed).toFixed(1)+'%':'-']].map(x=>metric(...x)));$('active').textContent=valid&&a?a.direction+' '+a.reference+' | TP1 '+a.hits?.tp1+' | TP2 '+a.hits?.tp2+' | TP3 '+a.hits?.tp3:'No active signal';$('history').textContent=valid?(e.history||[]).slice(-10).reverse().map(c=>c.direction+' '+c.reference+' | '+c.status+' | '+c.result).join('\n')||'No completed signals':'No market test data';$('connection').textContent=JSON.stringify({connection:d.connection,rotations:d.rotations,resumes:d.rotationResumes,restFailures:d.restFailures,restRetries:d.restRetries,pendingWrites:Object.keys(d.outbox||{}).length,maxProviderAgeSeconds:d.maxProviderAgeSeconds,staleBlocks:d.strategy?.blockReasons?.STALE_OR_UNTRADEABLE_QUOTE||0,excluded:st.excluded||0},null,2);$('marketInfo').textContent=valid?d.state+' - Ends '+(d.endsSGT||'-'):'Standby';}function enable(){controls.forEach(b=>b.disabled=busy);$('logout').disabled=busy;$('marketStart').disabled=busy||last?.state==='RUNNING'||Object.keys(last?.outbox||{}).length>0;$('marketStop').disabled=busy||!last?.marketSync||last?.state!=='RUNNING';}async function run(action,quiet=false){if(!authenticated||busy)return;busy=true;enable();const market=action.startsWith('market-'),out=$(market?'marketRaw':'result');if(!quiet)$('notice').textContent='Working...';try{const res=await fetch('/diagnostics/'+action,{method:'POST',cache:'no-store'});if(res.status===401){showAuth(false);return;}const body=await res.text();let d;try{d=JSON.parse(body);}catch{throw Error('Non-JSON response (HTTP '+res.status+')');}reports[out.id]=d;out.textContent=(res.ok?'':'HTTP '+res.status+' - ')+JSON.stringify(d,null,2);if(market&&d.state)render(d);if(!market)$('diagSummary').textContent=d.passed!==undefined?d.passed+'/'+d.total+' passed':d.error||d.state||(d.queued?'Recovery queued':'Response received');$('notice').textContent=res.ok?'Updated '+new Date().toLocaleTimeString():'Request returned HTTP '+res.status;}catch(e){$('notice').textContent='Request failed: '+e.message;}finally{busy=false;enable();}}for(const [suffix,id] of [['Market','marketRaw'],['Diag','result']]){ $('copy'+suffix).onclick=async()=>{if(!authenticated||!reports[id])return;try{await navigator.clipboard.writeText(JSON.stringify(reports[id],null,2));$('notice').textContent='Report copied';}catch{$('notice').textContent='Copy failed; use Download JSON';}};$('download'+suffix).onclick=()=>{if(!authenticated||!reports[id])return;const u=URL.createObjectURL(new Blob([JSON.stringify(reports[id],null,2)],{type:'application/json'}));const a=document.createElement('a');a.href=u;a.download='fastscalp-'+suffix.toLowerCase()+'-report.json';a.click();setTimeout(()=>URL.revokeObjectURL(u),1000);};} $('marketStart').onclick=()=>run($('duration').value);$('marketStatus').onclick=()=>run('market-status');$('marketStop').onclick=()=>{if(confirm('Stop the current market test?'))run('market-stop');};for(const b of document.querySelectorAll('[data-action]'))b.onclick=()=>run(b.dataset.action);setInterval(()=>{if(authenticated&&!document.hidden&&tab!=='diagnostics')run('market-status',true);},15000);document.addEventListener('visibilitychange',()=>{if(!document.hidden&&authenticated&&tab!=='diagnostics')run('market-status',true);});
</script></body></html>`;
export default {
  async fetch(request,env){
    const url=new URL(request.url);
    if(request.method==='POST'&&url.pathname.startsWith('/diagnostics/')){const origin=request.headers.get('Origin');if((origin&&origin!==url.origin)||request.headers.get('Sec-Fetch-Site')==='cross-site')return json({error:'Forbidden'},403);if(url.pathname.startsWith('/diagnostics/session/')){if(origin!==url.origin)return json({error:'Forbidden'},403);return sessionRoute(request,env,url.pathname.split('/').pop());}}
    if(request.method==='GET'&&url.pathname==='/health')return env.FASTSCALP_ENGINE.get(env.FASTSCALP_ENGINE.idFromName('fastscalp-main')).fetch(request);
    if(request.method==='GET'&&url.pathname==='/diagnostics')return new Response(page,{headers:{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-store','Referrer-Policy':'no-referrer','X-Content-Type-Options':'nosniff','Content-Security-Policy':"default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"}});
    if(request.method==='POST'&&url.pathname==='/diagnostics/sync-test'){if(!await authorized(request,env))return json({error:'Unauthorized'},401);try{return await syncTest(env);}catch{return json({error:'SYNC_TEST_CONFIGURATION_OR_NETWORK_ERROR'},500);}}
    if(request.method==='POST'&&url.pathname==='/diagnostics/storage-test'){if(!await authorized(request,env))return json({error:'Unauthorized'},401);try{return await storageTest(env);}catch{return json({error:'STORAGE_TEST_CONFIGURATION_OR_NETWORK_ERROR'},500);}}
    if(request.method==='POST'&&['/diagnostics/oanda','/diagnostics/stream'].includes(url.pathname)){if(!await authorized(request,env))return json({error:'Unauthorized'},401);return url.pathname.endsWith('/oanda')?oandaCheck(env):oandaStream(env);}
    if(request.method==='POST'&&['/diagnostics/status','/diagnostics/stop','/diagnostics/validate','/diagnostics/cloud-start','/diagnostics/cloud-status','/diagnostics/cloud-stop','/diagnostics/self-test','/diagnostics/recovery-queue','/diagnostics/recovery-replay','/diagnostics/market-start','/diagnostics/market-start-120','/diagnostics/market-start-240','/diagnostics/market-status','/diagnostics/market-stop'].includes(url.pathname)){
      if(!await authorized(request,env))return json({error:'Unauthorized'},401);
      return env.FASTSCALP_ENGINE.get(env.FASTSCALP_ENGINE.idFromName('fastscalp-main')).fetch(new Request('https://internal'+url.pathname,{method:'POST'}));
    }
    if(request.method==='POST'&&['/diagnostics/check','/diagnostics/telegram'].includes(url.pathname)){
      if(!await authorized(request,env))return json({error:'Unauthorized'},401);
      const secrets=Object.fromEntries(keys.map(k=>[k,typeof env[k]==='string'&&env[k].trim().length>0?'PRESENT':'MISSING']));
      if(Object.values(secrets).includes('MISSING'))return json({secrets,error:'Missing runtime configuration'},503);
      const bot=await check(async()=>{const t=await telegram(env,'getMe',{});return !t.ok?'FAIL (Telegram HTTP '+t.status+')':t.result?.username?.toLowerCase()==='jiaxufxfastscalpbot'?'PASS':'FAIL (bot identity mismatch)';});
      if(url.pathname.endsWith('/telegram')){
        if(bot!=='PASS'||env.TELEGRAM_CHANNEL_ID!=='-1005876717970'||!/^\d+$/.test(env.TELEGRAM_CHAT_ID))return json({bot,error:'Bot or destination configuration mismatch'},400);
        const send=async(chat_id)=>check(async()=>{const t=await telegram(env,'sendMessage',{chat_id,text:'JiaxuFX FastScalp V8 - connectivity test only. No trading signal.'});return t.ok?'PASS':'FAIL (Telegram HTTP '+t.status+')';});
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
    return new Response('JiaxuFX FastScalp V8 - Connectivity Diagnostic',{headers:{'Content-Type':'text/plain','Cache-Control':'no-store'}});
  }
};
