const test = require('node:test');
const assert = require('node:assert/strict');
const {fixture,harness,merge} = require('./policy-tools.cjs');
const v25=require('./slow-partial-demand-v25-profile.cjs'), v26=require('./slow-partial-upload-v26-profile.cjs');
const long=7200, short=900, cap=300*1024, G=2**30;
const config=merge(merge({maxDelete:1,guardedDispatch:true,executionGuard:{enabled:true},slowPartial:{enabled:true},logging:{intervalSeconds:3600}},v25),v26);
function setup(mode='delete', patch={}) {
    const h=harness(merge(config,patch),mode), permits=[];
    const t=fixture('low',{name:'low',savePath:'/data',category:'FREE',tags:'',size:10*G,progress:.5,completed:5*G,
        downloaded:5*G,uploaded:7*G,completedTime:0,addedTime:h.time-48*3600,state:'downloading',leecher:0,totalLeecher:1,
        originProp:{up_limit:0,dl_limit:0},uploadSpeed:0,downloadSpeed:0});
    function step(advance=20) {return h.step([{...t}],{timestamp:'now',advance,data:{registerDeletePermit:p=>permits.push(p)}});}
    return {h,t,step,permits};
}
// Drive the real policy, not a copy of the comparison. Exactly controlled byte totals with a zero endpoint speed.
function drive(s,bytes,tail) {
    const initial=s.t.uploaded;s.step(0);let r;
    for(let at=20;at<=long;at+=20){s.t.uploaded=initial+(at<=long-short ? Math.floor((bytes-tail)*at/(long-short)) :
        bytes-tail+Math.floor(tail*(at-(long-short))/short));r=s.step();if(at<long)assert.equal(r.results[0],false);}
    return r;
}
for (const [label,all,last,allowed] of [
    ['both lower by one byte',cap*long-1,cap*short-1,true],
    ['only 2h equal',cap*long,0,false], ['only 15min equal',cap*short,cap*short,false],
    ['both equal',cap*long,cap*short,false],['2h above, 15min below',cap*long+1,cap*short-1,false],
    ['15min above, 2h below',cap*long-1,cap*short+1,false],['steady 299 KiB/s',299*1024*long,299*1024*short,true]
]) test('v26 dual upload means: '+label,()=>{
    const s=setup(),r=drive(s,all,last);assert.equal(r.results[0],allowed);assert.equal(s.permits.length,+allowed);
    assert.equal(r.latest.slowPartial.uploadMeanBelowKiB,300);assert.equal(r.latest.slowPartial.recentSeconds,900);
    assert.equal(r.latest.slowPartial.counts[allowed?'qualified':'traffic'],1);
    if(allowed){const meta=r.state.decision[0].slowPartial.finishEvidence;assert.equal(meta.uploadBps,all/long);assert.equal(meta.recentUploadBps,last/short);}
});
test('v26 instantaneous upload recovery stays a separate guard, not an alternative to the two means',()=>{
    const s=setup();s.t.uploadSpeed=2*cap+1;const r=drive(s,0,0);assert.equal(r.results[0],false);assert.equal(r.latest.slowPartial.counts.traffic,1);
    s.t.uploadSpeed=cap;assert.equal(s.step().results[0],true);
});
test('v26 does not count manually capped upload or scarce observations as evidence',()=>{
    const s=setup();s.t.originProp.up_limit=cap;const r=drive(s,0,0);assert.equal(r.results[0],false);assert.equal(r.latest.slowPartial.longestObservedSeconds,0);
    s.t.originProp.up_limit=0;s.step();assert.equal(s.step(91).latest.slowPartial.longestObservedSeconds,0);
    s.t.leecher=5;assert.equal(drive(s,0,0).latest.slowPartial.counts.demand,1);
});
test('v26 does not drop an uncertain boundary burst early and expires it when provably outside the 15min window',()=>{
    const s=setup('observe');s.step(0);
    for(let at=20;at<=long-short;at+=20)s.step();
    s.t.uploaded+=cap*short;s.step(1);  // upload observed 1s after boundary, between recorded endpoints
    s.step(19);for(let at=long-short+40;at<=long-20;at+=20)s.step();
    assert.equal(s.step(20).latest.slowPartial.counts.traffic,1);
    assert.equal(s.step(1).latest.slowPartial.counts.traffic,1); // retained conservatively at an unaligned boundary
    assert.equal(s.step(19).latest.slowPartial.counts.qualified,1);
});
test('v26 strictly scoped window ledger is sparse, bounded, and cannot survive re-add/counter rollback',()=>{
    const s=setup('observe');let r=drive(s,0,0);assert.equal(r.state.stats.get('low').slow.uploadWindow,undefined);
    for(let i=0;i<800;i++){s.t.uploaded+=20;r=s.step();}
    const bins=r.state.stats.get('low').slow.uploadWindow.bins;assert.ok(bins.length<=361 && bins.length>=350);
    s.t.uploaded=0;r=s.step();assert.equal(r.latest.slowPartial.longestObservedSeconds,0);assert.equal(r.state.stats.get('low').slow.uploadWindow,undefined);
    s.t.addedTime=s.h.time;s.t.uploaded+=20;assert.equal(s.step().latest.slowPartial.longestObservedSeconds,0);
});
test('v26 rejects non-boolean strict-window configuration',()=>{
    const s=setup('delete',{slowPartial:{strictUploadWindows:'true'}});assert.equal(s.step(0).latest.reason,'error');
});
