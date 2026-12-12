import {atomic,transition,RTDBStore,stats} from './core.mjs';
const HOST='adesportstorres-v2-default-rtdb.asia-southeast1.firebasedatabase.app';
const json=(v,status=200)=>Response.json(v,{status,headers:{'Cache-Control':'no-store'}});
export class BenchState {
 constructor(ctx){this.ctx=ctx;}
 async fetch(req){const {action}=await req.json();if(action==='cleanup'){await this.ctx.storage.deleteAll();return json({ok:true});}if(action==='read')return json({value:await this.ctx.storage.get('state')??null});if(!['success','failure'].includes(action))return json({},400);
 const result=await this.ctx.storage.transaction(async tx=>{const r=transition(await tx.get('state'),action,Date.now());await tx.put('state',r.state);return r;});return json({...result,retries:null});}
}
export class DOStore {
 constructor(binding,run){this.binding=binding;this.run=run;this.keys=new Set();this.requests=0;}
 async call(key,action){this.keys.add(key);this.requests++;const r=await this.binding.get(this.binding.idFromName(`${this.run}:${key}`)).fetch('https://internal/operation',{method:'POST',body:JSON.stringify({action})});if(!r.ok)throw Error('DO operation failed');return r.json();}
 read(k){return this.call(k,'read');} apply(k,a){return this.call(k,a);}
 async cleanup(){for(const k of this.keys)await this.call(k,'cleanup');}
}
export async function workload(store,count,concurrency){const reads=[],transactions=[];let retries=0;const apply=(k,a)=>store.apply?store.apply(k,a):atomic(store,k,a);const batch=async jobs=>{const r=await Promise.allSettled(jobs);const failed = r.find(x => x.status === 'rejected');

if (failed) {
    throw failed.reason;
}return r.map(x=>x.value);};
 for(let i=0;i<count;i+=concurrency)await batch(Array.from({length:Math.min(concurrency,count-i)},async(_,j)=>{const k=`v${i+j}`;let t=performance.now();await store.read(k);reads.push(performance.now()-t);t=performance.now();const r=await apply(k,'success');transactions.push(performance.now()-t);if(!r.allowed)throw Error('Unexpected denial');retries+=r.retries??0;}));
 const t=performance.now();const failures=await batch(Array.from({length:5},()=>apply('shared','failure')));const locked=await apply('shared','success');const final=await store.read('shared');if(locked.allowed||final.value.failures!==5)throw Error('Lock invariant failed');return {read:stats(reads),transaction:stats(transactions),retries:store.apply?null:retries,sharedRetries:store.apply?null:failures.reduce((a,b)=>a+b.retries,0),sharedElapsedMs:performance.now()-t,lockInvariant:true};}
export default {async fetch(req,env){if(req.method!=='POST'||new URL(req.url).pathname!=='/bench')return json({},404);if(!env.BENCH_KEY||req.headers.get('Authorization')!==`Bearer ${env.BENCH_KEY}`)return json({},401);if(env.CONFIRM_ISOLATED_TEST!=='yes'||env.RTDB_BENCH_URL!==`https://${HOST}`)return json({error:'Isolation configuration required'},503);let b;try{b=await req.json();}catch{return json({},400);}if(!b||!['rtdb','do'].includes(b.mode)||!Number.isInteger(b.count)||b.count<1||b.count>5||!Number.isInteger(b.concurrency)||b.concurrency<1||b.concurrency>20)return json({error:'Invalid workload'},400);const token=req.headers.get('X-RTDB-Token');if(b.mode==='rtdb'&&!token)return json({},400);const run=crypto.randomUUID();const store=b.mode==='rtdb'?new RTDBStore(env.RTDB_BENCH_URL,token,run):new DOStore(env.BENCH_STATE,run);let result,cleanup=true;try{result=await workload(store,b.count,b.concurrency);}catch (error) {
    console.error('BENCHMARK_FAILED', error.name);
    result = {
        error: 'STORAGE_OPERATION_FAILED',
        errorType: error.name
    };
}finally{try{await store.cleanup();}catch{cleanup=false;}}return json({mode:b.mode,run,count:b.count,concurrency:b.concurrency,colo:req.cf?.colo??null,cleanup,requestsIncludingCleanup:store.requests,downloadPayloadBytes:store.downloadBytes??null,uploadPayloadBytes:store.uploadBytes??null,...result},result?.lockInvariant === true && cleanup ? 200 : 502);}};
