const test = require('node:test');
const assert = require('node:assert/strict');
const { harness, fixture, merge } = require('./policy-tools.cjs');
const profile = require('./slow-partial-demand-v25-profile.cjs');
const H = 3600, K = 1024, MiB = K*K, G = K*MiB;
const guarded = { maxDelete:1, guardedDispatch:true, executionGuard:{enabled:true}, slowPartial:{enabled:true}, logging:{intervalSeconds:3600} };
const active = merge(guarded,profile);
function partial(changes={}) {
    return fixture('old',{name:'partial',savePath:'/private',category:'FREE',tags:'',state:'downloading',size:4*G,
        completed:G,downloaded:G,uploaded:0,completedTime:0,progress:0.25,addedTime:1800000000-2*24*H,
        uploadSpeed:0,downloadSpeed:0,leecher:0,totalLeecher:1,originProp:{dl_limit:0,up_limit:80*MiB},...changes});
}
function sim(mode='delete',extra={}) {
    const h=harness(merge(active,extra),mode), permits=[];
    const step=(ts,seconds=60)=>h.step(ts.map(t=>({...t})), {timestamp:'now',advance:seconds,data:{registerDeletePermit:p=>permits.push(p)}});
    return {h,step,permits};
}
function update(t, bytes, wire=bytes) { t.completed+=bytes; t.progress=t.completed/t.size; t.downloaded+=wire; }
function twoHours(s,ts,advance=()=>{}) {
    let r=s.step(ts,0);
    for(let i=1;i<=120;i++) { advance(i); r=s.step(ts); if(i<120)assert.ok(r.results.every(v=>!v)); }
    return r;
}
const reason=r=>r.state.decision[0]?.reason;

test('99.99% with no new pieces: requires full two hours AND 24h age, not a day of absolute zeros',()=>{
    const s=sim(), t=partial({addedTime:s.h.time-22*H+1,completed:4*G-32768,downloadSpeed:8*K});update(t,0);
    const r=twoHours(s,[t],()=>update(t,0,8*K*60)); // Retransmissions can make the old speed ETA look like a few seconds.
    assert.equal(r.latest.slowPartial.counts.age,1); assert.equal(s.permits.length,0);
    const next=s.step([t],1);assert.equal(next.results[0],true);assert.equal(reason(next),'slow-partial-low-demand');
    const e=next.state.decision[0].slowPartial.finishEvidence;assert.equal(e.recentCompletedBps,0);assert.equal(e.verifiedEtaSeconds,null);
    assert.equal(s.permits[0].deleteFilesPlanned,true);
});
for(const left of [899,900,901]) test(`verified short ETA boundary from actual completed bytes: remaining ${left}s`,()=>{
    const s=sim();const t=partial({completed:4*G-(2*H+left)*K,downloadSpeed:K});update(t,0);
    const r=twoHours(s,[t],()=>update(t,K*60));assert.equal(r.results[0],left>900);
    assert.equal(r.latest.slowPartial.counts[left>900?'qualified':'near-finish'],1);
    if(left>900)assert.equal(r.state.decision[0].slowPartial.finishEvidence.verifiedEtaSeconds,901);
});
test('nonzero trickle with hours to go no longer gets immunity from high percentage/old 24h speed ETA',()=>{
    const s=sim(), t=partial({completed:4*G-30*MiB,downloadSpeed:K});update(t,0);
    const r=twoHours(s,[t],()=>update(t,60*K));assert.ok(t.progress>0.99);
    assert.equal(r.results[0],true);assert.ok(r.state.decision[0].slowPartial.finishEvidence.verifiedEtaSeconds>6*H);
});
test('no new pieces for >120s invalidates the speed ETA, and fresh verified progress can immediately restore grace',()=>{
    const s=sim('observe'), t=partial({completed:4*G-(2*H+25)*K,downloadSpeed:K});update(t,0);
    let r=twoHours(s,[t],()=>update(t,60*K));assert.equal(r.latest.slowPartial.counts['near-finish'],1);
    s.step([t]);r=s.step([t]);assert.equal(r.latest.slowPartial.counts['near-finish'],1);
    r=s.step([t],1);assert.equal(r.latest.slowPartial.counts.qualified,1);
    update(t,K);r=s.step([t],19);assert.equal(r.latest.slowPartial.counts['near-finish'],1);assert.equal(s.permits.length,0);
});
test('only low-upload, scarce-demand tasks can use the new finish logic, even if 99.99% complete',()=>{
    const s=sim(), cases=[{tags:'HR'},{category:'FREE|26H|R1'},{tags:'keep'},{category:'FREE|rescue'},{state:'forcedDL'},
        {state:'stoppedDL'},{state:'checkingDL'},{progress:1},{totalLeecher:9},{leecher:-1},{leecher:4},
        {uploadSpeed:33*K},{originProp:{dl_limit:90*K,up_limit:0}},{tracker:'tracker.open.cd'},{savePath:undefined},{}];
    const ts=cases.map((p,i)=>partial({name:'guard'+i,hash:'guard'+i,completed:4*G-128*K,progress:1-128*K/(4*G),...p}));
    const r=twoHours(s,ts,i=>{if(i===120)ts[ts.length-1].uploaded+=16*MiB;});assert.ok(r.results.every(v=>!v));
    assert.ok(r.latest.slowPartial.counts.traffic>=2);assert.equal(s.permits.length,0);
});
test('96KiB/s partial is eligible only with the enlarged download cap, and shared-to-unique starts NEW evidence',()=>{
    const s=sim(),t=partial({downloadSpeed:96*K}), k={...t,category:'keep',hash:'keeper'};
    const r=twoHours(s,[t,k],()=>update(t,96*K*60));assert.equal(r.results[0],true);assert.equal(s.permits[0].deleteFilesPlanned,false);
    let z=s.step([t]);assert.equal(z.latest.slowPartial.longestObservedSeconds,0);
    for(let i=1;i<=120;i++){update(t,96*K*60);z=s.step([t]);if(i<120)assert.equal(z.results[0],false);}
    assert.equal(z.results[0],true);assert.equal(s.permits[1].deleteFilesPlanned,true);
});
test('fifteen-minute issuance floor is shared across targets, not one delete per task per tick',()=>{
    const s=sim(),a=partial({hash:'a',name:'a'}),b=partial({hash:'b',name:'b'});
    const r=twoHours(s,[a,b]);assert.deepEqual(r.results,[true,false]);assert.equal(s.permits.length,1);
    for(let i=0;i<14;i++)assert.equal(s.step([b]).results[0],false);
    assert.equal(s.step([b],59).results[0],false);assert.equal(s.step([b],1).results[0],true);assert.equal(s.permits.length,2);
});
for(const bad of [0,-1,true,'900',3601])test('reject malformed verifiedFinishGraceSeconds: '+bad,()=>{
    const s=sim('delete',{slowPartial:{verifiedFinishGraceSeconds:bad}}),r=s.step([partial()]);assert.equal(r.results[0],false);assert.equal(r.latest.reason,'error');
});
