const byteLength = s => new TextEncoder().encode(s).length;
export function transition(old, action, now){
 const s=old??{failures:0,expires:0,lockedUntil:0};
 if(s.lockedUntil>now)return {state:s,allowed:false};
 const next=s.expires<=now?{failures:0,expires:0,lockedUntil:0}:{...s};
 if(action==='success')return {state:{failures:0,expires:0,lockedUntil:0},allowed:true};
 if(action!=='failure')throw Error('Invalid action');
 next.failures++;next.expires=now+900000;if(next.failures>=5)next.lockedUntil=now+600000;
 return {state:next,allowed:false};
}
export async function atomic(store,key,action,{now=Date.now,maxRetries=20}={}){
 for(let i=0;i<=maxRetries;i++){
  const {value,etag}=await store.read(key);if(!etag)throw Error('Missing ETag');
  const result=transition(value,action,now());
  if(await store.write(key,result.state,etag))return {...result,retries:i};
  await new Promise(r=>setTimeout(r,Math.min(100,2**Math.min(i,6))));
 }throw Error('Conflict retry budget exhausted');
}
export class MemoryStore{
 data=new Map();
 async read(k){const x=this.data.get(k);return {value:structuredClone(x?.value??null),etag:String(x?.version??0)};}
 async write(k,value,etag){const x=this.data.get(k);if(String(x?.version??0)!==etag)return false;this.data.set(k,{value:structuredClone(value),version:(x?.version??0)+1});return true;}
 async cleanup(){this.data.clear();}
}
export class RTDBStore{
 constructor(url,token,run){this.url=url;this.token=token;this.run=run;this.requests=0;this.downloadBytes=0;this.uploadBytes=0;}
 async request(key,method,body,headers={}){
  const u=new URL(`${this.url}/authStorageBench/${this.run}${key?'/'+key:''}.json`);
  const payload=body===undefined?undefined:JSON.stringify(body);this.requests++;this.uploadBytes+=byteLength(payload??'');
  const r=await fetch(u,{method,headers:{Authorization:`Bearer ${this.token}`,'Content-Type':'application/json',...headers},body:payload,signal:AbortSignal.timeout(10000),redirect:'error'});
  const raw=await r.text();this.downloadBytes+=byteLength(raw);return {r,raw};
 }
 async read(k){const {r,raw}=await this.request(k,'GET',undefined,{'X-Firebase-ETag':'true'});if(!r.ok)throw Error(`Read HTTP ${r.status}`);return {value:JSON.parse(raw),etag:r.headers.get('etag')};}
 async write(k,v,e){const {r}=await this.request(k,'PUT',v,{'if-match':e});if(r.status===412)return false;if(!r.ok)throw Error(`Write HTTP ${r.status}`);return true;}
 async cleanup(){const {r}=await this.request('','DELETE');if(!r.ok)throw Error(`Cleanup HTTP ${r.status}`);}
}
export function stats(a){const s=[...a].sort((a,b)=>a-b);const p=q=>s[Math.ceil(q*s.length)-1];return {count:s.length,avg:s.reduce((a,b)=>a+b,0)/s.length,p95:p(.95),p99:p(.99),max:s.at(-1)};}
export async function benchmark(store,count,concurrency){
 const times=[],reads=[];let retries=0;for(let start=0;start<count;start+=concurrency){await settle(Array.from({length:Math.min(concurrency,count-start)},async(_,j)=>{const key=`v${start+j}`;let t=performance.now();await store.read(key);reads.push(performance.now()-t);t=performance.now();const r=await atomic(store,key,'success');times.push(performance.now()-t);retries+=r.retries;if(!r.allowed)throw Error('Unexpected denial');}));}
 const results=await settle(Array.from({length:5},()=>atomic(store,'shared','failure')));const lock=await atomic(store,'shared','success');const final=await store.read('shared');if(lock.allowed||final.value.failures!==5)throw Error('Atomic invariant failed');
 return {count,concurrency,read:stats(reads),transaction:stats(times),retries,sharedRetries:results.reduce((a,b)=>a+b.retries,0),lockInvariant:true};
}

async function settle(promises){const results=await Promise.allSettled(promises); const failure=results.find(r=>r.status==="rejected"); if(failure)throw failure.reason; return results.map(r=>r.value);}
