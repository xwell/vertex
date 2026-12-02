const test = require('node:test');
const assert = require('node:assert/strict');
const { fixture, harness, merge } = require('./policy-tools.cjs');
const G = 2 ** 30, H = 3600;
const base = { maxDelete: 1, guardedDispatch: true, capacityWarning: true, executionGuard: { enabled: true },
    slowPartial: { enabled: true }, logging: { intervalSeconds: 3600 } };
function task(changes = {}) {
    return fixture('old', { name:'old', savePath:'/data', size:100*G, completed:10*G, progress:0.1, downloaded:10*G,
        uploaded:0, completedTime:0, addedTime:1800000000-72*H, state:'stalledDL', category:'FREE', tags:'',
        leecher:1,totalLeecher:2,originProp:{dl_limit:0,up_limit:90*2**20}, ...changes });
}
function bench(patch={},mode='delete') {
    const h=harness(merge(base,patch),mode), permits=[];
    const tick=(list,advance=60,data={})=>h.step(list.map(t=>({...t})),{advance,timestamp:'now',data:{registerDeletePermit:p=>permits.push(p),...data}});
    return {h,permits,tick};
}
test('full duration: real nonzero slow transfer and mild transient demand are not zero-progress; shared removes torrent only',()=>{
    const b=bench(), t=task({state:'downloading',downloadSpeed:32*1024}), keeper=task({hash:'keeper',category:'keep'}); let r;
    for(let i=0;i<=360;i++) {
        t.downloaded+=32*1024*60; t.completed+=32*1024*60; t.progress=t.completed/t.size; t.leecher=i===180?8:1;
        r=b.tick([t,keeper]); if(i<360)assert.ok(!r.results.some(Boolean));
    }
    assert.deepEqual(r.results,[true,false]);assert.equal(b.permits.length,1);const p=b.permits[0];
    assert.equal(p.reason,'slow-partial-low-demand');assert.equal(p.deleteFilesPlanned,false);
    const e=b.h.logs.filter(l=>l.startsWith('BUFFER_POLICY_EVENT ')).map(l=>JSON.parse(l.slice(20)));
    assert.equal(e.length,1);assert.equal(e[0].eventId,p.eventId);assert.equal(e[0].candidate.slowPartial.observedSeconds,21600);
    assert.equal(b.tick([t,keeper]).results[0],false);
});
test('never converts missing peers, HR/manual protections, shared unknowns, forced/paused, active upload, or a close ETA into slow permission',()=>{
    const b=bench();const specs=[{category:'FREE|26H|R2'},{tags:'keep'},{tags:'HR'},{category:'rescue'},{tracker:'none.exists'},
        {tracker:'tracker.open.cd'},{state:'forcedDL'},{state:'pausedDL'},{progress:1},{leecher:-1},{totalLeecher:undefined},
        {originProp:{dl_limit:1024,up_limit:0}},{totalLeecher:10},{uploadSpeed:64*1024},{savePath:undefined},
        {downloadSpeed:48*1024,completed:99*G,progress:0.99},{category:'FREE|R1.5'}];
    const list=specs.map((p,i)=>task({name:'case'+i,hash:'case'+i,...p}));
    for(let i=0;i<=360;i++)assert.ok(b.tick(list).results.every(v=>!v));
    assert.equal(b.permits.length,0);
});
test('byte-only bursts and short recovery veto old history; a fresh full quiet window is necessary after a gap or rollback',()=>{
    const b=bench(), t=task();for(let i=0;i<360;i++)b.tick([t]);
    t.uploaded+=128*2**20;assert.equal(b.tick([t]).results[0],false);assert.equal(b.h.context.global._vertexBufferV4.contexts.values().next().value.latest.slowPartial.counts.traffic,1);
    assert.equal(b.tick([t],91).latest.slowPartial.longestObservedSeconds,0);
    b.tick([t]);t.uploaded=0;assert.equal(b.tick([t]).latest.slowPartial.longestObservedSeconds,0);
    for(let i=0;i<359;i++)assert.equal(b.tick([t]).results[0],false);
    assert.equal(b.tick([t]).results[0],true);assert.equal(b.permits[0].deleteFilesPlanned,true);
});
test('partial near completion is protected unless 24h truly motionless; restarting progress never borrows quiet time',()=>{
    const b=bench(), t=task({completed:99.99*G,progress:0.9999});let r=b.tick([t]);
    for(let i=1;i<=1440;i++){r=b.tick([t]);if(i<1440)assert.equal(r.results[0],false);}
    assert.equal(r.results[0],true);t.completed+=1;t.progress=t.completed/t.size;
    assert.equal(b.tick([t],60).latest.slowPartial.counts['near-finish'],1);
});
test('last shared member must build fresh unique evidence before authorizing deletion of files',()=>{
    const b=bench(), t=task(), k=task({hash:'companion',category:'keep'});
    for(let i=0;i<=360;i++)b.tick([t,k]);assert.equal(b.permits[0].deleteFilesPlanned,false);
    assert.equal(b.tick([t]).latest.slowPartial.longestObservedSeconds,0);
    for(let i=1;i<360;i++)assert.equal(b.tick([t]).results[0],false);
    assert.equal(b.tick([t]).results[0],true);assert.equal(b.permits[1].deleteFilesPlanned,true);
});
test('insufficient-direct prewarning fires once per contiguous signal episode and does not change decisions',()=>{
    const v12=require('./v12-profile.cjs'); const profile=merge(merge(base,v12),{precriticalReclaim:{enabled:true},
        reclaimPlanning:{enabled:true},sharedGroupReclaim:{enabled:true},criticalLargeReclaim:{enabled:true},
        smallDeficitPlanning:{enabled:true},recoveryGroupFallback:{enabled:true,allowInsufficientDirect:true},
        disk:{lowGiB:50,recoverGiB:60,criticalGiB:35},logging:{intervalSeconds:0}});
    const h=harness(profile,'delete'), tiny=fixture('tiny',{name:'tiny',size:0.1*G,completed:0.1*G,savePath:'/data',category:'FREE'});
    let count=0;
    function tick(free) {const x=h.step([{...tiny}],{timestamp:'now',advance:20,data:{freeSpaceOnDisk:free*G,registerDeletePermit:()=>{}}});
        if(x.results[0] && x.latest.recoveryGroupFallback.insufficientDirect)count++;}
    function episode(){for(let i=0;i<5;i++)tick(100);for(let i=0;i<26;i++)tick(49-i*.15);}
    episode();assert.ok(count>1);assert.equal(h.logs.filter(x=>x.startsWith('BUFFER_CAPACITY_WARNING ')).length,1);
    for(let i=0;i<10;i++)tick(100);episode();assert.equal(h.logs.filter(x=>x.startsWith('BUFFER_CAPACITY_WARNING ')).length,2);
});

test('guarded profile fails closed on old host, and observe never issues permits or consumes a quota',()=>{
    for(const mode of ['delete','observe']){
        const b=bench({},mode),t=task();let r;
        for(let i=0;i<=360;i++)r=b.tick([t],60,{registerDeletePermit:undefined});
        assert.equal(r.latest.slowPartial.counts.qualified,1);assert.equal(r.results[0],false);assert.equal(b.permits.length,0);
        assert.equal(r.state.lastSlowAt,-Infinity);
    }
});
