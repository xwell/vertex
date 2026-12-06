#!/usr/bin/env python3
"""BHS only: export separately verified single-gap labels from two READ-ONLY local sources."""
import argparse
import bisect
import collections
from contextlib import closing
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time
from typing import NamedTuple
import zlib

from collector import atomic_json
from value_training import GIB, HOUR, MAX_GAP, STATES, number, pseudonym
from value_training_agent import DEFAULT, read_json, ro

CID = '7eec6702'
DIRECTORY = 'BHS-single-gap'
VERSION = 'bhs-single-short-v1'
LOW = 60 * GIB  # fixed study stratum, NOT a deletion threshold
SETTLE = 600  # let the natural action log/reconciliation and the strict horizon settle
BATCH_HOURS = 6
BUDGET = 512 * 1024**2
FIELDS = ('added_on','uploaded','downloaded','state','up_limit','dl_limit','size')
SERVER = ('up_rate_limit','dl_rate_limit','alltime_ul','alltime_dl')
NORMAL = {'uploading','stalledUP','forcedUP','downloading','stalledDL','forcedDL','metaDL','forcedMetaDL'}


class EvidenceError(Exception):
    """Don't publish/relabel this bucket or advance the watermark on inconsistent evidence."""


class Anchor(NamedTuple):
    sid: int
    at: float
    key: str
    added: int
    up: int
    down: int
    state: str
    ul: int
    dl: int
    profile: str
    policy: str
    free: int


def hour(t):
    return int(t // HOUR) * HOUR


def continuous(old, new):
    # Unknown data never earns a bridge. State may progress normally (e.g. downloading -> uploading).
    return (old is not None and new is not None and
            number(old[0]) and old[0] == new[0] and number(old[6]) and old[6] == new[6] and
            old[3] in NORMAL and new[3] in NORMAL and
            all(number(x) is not None for x in (old[1],old[2],new[1],new[2],old[4],old[5],new[4],new[5])) and
            old[1] <= new[1] and old[2] <= new[2] and old[4:6] == new[4:6])


def same_host_settings(old, new):
    return (all(number(x) is not None for x in (*old,*new)) and old[:2] == new[:2]
            and old[2] <= new[2] and old[3] <= new[3])


def between(times, start, end):
    return bisect.bisect_right(times,end) != bisect.bisect_right(times,start)


class Timeline:
    """Keep only anchor/endpoint points; update continuity on EVERY intervening successful poll."""
    def __init__(self, wanted, key):
        self.wanted, self.secret = wanted, key
        self.keys, self.book, self.snaps = {}, {}, {}
        self.epoch, self.failures, self.gaps = 0, 0, []
        self.last, self.policy, self.server, self.last_poll = None, None, None, None

    def token(self, h):
        if h not in self.keys:
            self.keys[h] = pseudonym(self.secret, h)
        return self.keys[h]

    def feed(self, at, ok, native_full, policy, count, checkpoint, packed):
        if self.last_poll is not None and at <= self.last_poll:
            raise EvidenceError('nonmonotonic-poll')
        self.last_poll = at
        if not ok:
            self.failures += 1
            return
        if not packed or not policy or (self.last is None and not checkpoint) or (native_full and not checkpoint):
            raise EvidenceError('missing-successful-frame')
        data = json.loads(zlib.decompress(packed))
        server = tuple(data['server'].get(k) for k in SERVER)
        if self.last is not None:
            if (at-self.last > MAX_GAP or policy != self.policy or not same_host_settings(self.server,server)
                    or (self.failures and (self.failures != 1 or not (native_full and checkpoint)))):
                self.epoch += 1
            if self.failures:
                self.gaps.append((self.last,at))
        old = self.book
        current = {} if checkpoint else old.copy()
        for h,patch in data['torrents'].items():
            k = self.token(h); before = old.get(k)
            prior = before[0] if before else None
            if checkpoint or prior is None:
                values = tuple(patch.get(f) for f in FIELDS)
            else:
                values = tuple(patch.get(f,v) for f,v in zip(FIELDS,prior))
            # Each record is immutable; a removal/re-add always gets a new segment, even at the same added_on.
            current[k] = (values, before[1] if continuous(prior,values) else at)
        for h in data['removed']:
            current.pop(self.token(h),None)
        if len(current) != count:
            raise EvidenceError('inventory-count-mismatch')
        self.last,self.policy,self.server,self.book,self.failures = at,policy,server,current,0
        if at in self.wanted:
            self.snaps[at] = (policy,self.epoch,len(self.gaps),{k:current.get(k) for k in self.wanted[at]})

    def classify(self, a, end, runs, actions):
        if end is None:
            return 'no-timely-endpoint', None
        src, dest = self.snaps[a.at], self.snaps[end]
        x, y = src[3][a.key], dest[3][a.key]
        if x is None or src[0] != a.policy:
            raise EvidenceError('anchor-identity-or-policy-mismatch')
        vals = x[0]; state = vals[3] if vals[3] in STATES else None
        if (vals[:3],state,vals[4:6]) != ((a.added,a.up,a.down),a.state,(a.ul,a.dl)):
            raise EvidenceError('anchor-counters-or-state-mismatch')
        if dest[2]-src[2] != 1:
            return 'not-one-gap', None
        if src[1] != dest[1]:
            return 'host-gap-or-policy-change', None
        if not y or x[1] != y[1] or not continuous(vals,y[0]):
            return 'task-discontinuous-or-constrained', None
        witnesses = [rid for rid,added,first,last,gone in runs.get(a.key,()) if added==a.added
                     and first<=a.at and last>=end and (gone is None or gone>end)]
        if len(witnesses)!=1:
            return 'unresolved-lifecycle', None
        if any(between(actions.get(k,()),a.at,end) for k in (a.key,None)):
            return 'action-or-unresolved-action', None
        left,right = self.gaps[src[2]]
        return 'single-short', (a.sid,a.at,a.key,a.added,a.profile,end,left,right,
                                y[0][1]-a.up,y[0][2]-a.down,int(a.free is not None and a.free<LOW))


def strict_window(training, lo, hi, cid):
    """One bounded read transaction; never open the live strict database for writes."""
    with closing(ro(training)) as db:
        db.execute('BEGIN')
        counts = db.execute('''SELECT count(*),coalesce(sum(s.label='observed'),0),coalesce(sum(s.label='source-failure'),0),
          coalesce(sum(f.free_space_on_disk<?),0),coalesce(sum(f.free_space_on_disk<? AND s.label='observed'),0),
          coalesce(sum(s.label='pending'),0) FROM frames f CROSS JOIN samples s ON s.frame_id=f.id
          WHERE f.at>=? AND f.at<?''',(LOW,LOW,lo,hi)).fetchone()
        if counts[-1]:
            raise EvidenceError('pending-in-mature-bucket')
        if counts[2] > 40000:
            raise EvidenceError('candidate-budget')
        anchors=[]
        for row in db.execute('''SELECT s.id,f.at,s.content_key,s.added_on,s.uploaded,s.downloaded,s.state,s.up_limit,s.dl_limit,
          f.profile_id,p.policy,f.free_space_on_disk,p.host,p.source,json_extract(p.metadata,'$.client_id'),
          s.future_upload_bytes,s.future_download_bytes,s.label_seconds FROM frames f CROSS JOIN samples s ON s.frame_id=f.id
          LEFT JOIN profiles p ON p.id=f.profile_id WHERE f.at>=? AND f.at<? AND s.label='source-failure' ORDER BY f.at,s.id''',(lo,hi)):
            if tuple(row[12:])!=('BHS','local-telemetry',cid,None,None,None):
                raise EvidenceError('not-an-unknown-bhs-source-failure')
            anchors.append(Anchor(*row[:12]))
        ticks = [r[0] for r in db.execute("SELECT at FROM frames WHERE at>=? AND at<=? AND cadence!='arrival' ORDER BY at",
                                           (lo+HOUR,hi+HOUR+MAX_GAP))] if anchors else []
    return counts[:5],anchors,ticks


def evaluate(training, raw, key, lo, hi):
    if not lo < hi <= lo+HOUR:
        raise ValueError('one bounded feature-hour required')
    counts, anchors, ticks = strict_window(training,lo,hi,CID)
    targets={}; wanted=collections.defaultdict(set)
    for a in anchors:
        i=bisect.bisect_left(ticks,a.at+HOUR)
        end=ticks[i] if i<len(ticks) and ticks[i]-a.at<=HOUR+MAX_GAP else None
        targets[a.sid]=end
        if end is not None:
            wanted[a.at].add(a.key); wanted[end].add(a.key)
    blocked=collections.Counter()
    if not wanted:
        if anchors: blocked['no-timely-endpoint']=len(anchors)
        return counts,'ok',[],blocked
    start,finish=min(wanted),max(wanted)
    with closing(ro(raw)) as db:
        db.execute('BEGIN')
        cp=db.execute('''SELECT p.ts FROM polls p JOIN frames f ON f.poll_id=p.id WHERE p.client_id=?
            AND p.ts BETWEEN ? AND ? AND f.full_snapshot=1 ORDER BY p.ts DESC LIMIT 1''',(CID,start-900,start)).fetchone()
        if cp is None:
            oldest=db.execute('''SELECT p.ts FROM polls p JOIN frames f ON f.poll_id=p.id WHERE p.client_id=?
                                 AND f.full_snapshot=1 ORDER BY p.ts LIMIT 1''',(CID,)).fetchone()
            if oldest and oldest[0]>start:
                return counts,'expired-input',[],{'expired-input':len(anchors)}
            raise EvidenceError('no-local-checkpoint')
        params=(CID,cp[0],finish)
        # Bound compressed bytes before fetchall(). Release the WAL read snapshot before decompression.
        n,b=db.execute('''SELECT count(*),sum(length(f.payload)) FROM polls p LEFT JOIN frames f ON f.poll_id=p.id
                          WHERE p.client_id=? AND p.ts BETWEEN ? AND ?''',params).fetchone()
        if not n or n>4000 or not b or b>48*1024**2:
            raise EvidenceError('raw-batch-budget')
        polls=db.execute('''SELECT p.ts,p.ok,p.full_update,p.policy_id,p.torrent_count,f.full_snapshot,f.payload FROM polls p
          LEFT JOIN frames f ON f.poll_id=p.id WHERE p.client_id=? AND p.ts BETWEEN ? AND ? ORDER BY p.ts,p.id''',params).fetchall()
        labels=Timeline(wanted,key)
        runs=collections.defaultdict(list); actions=collections.defaultdict(list)
        for h,*run in db.execute('''SELECT hash,id,added_on,first_seen,last_seen,ended_at FROM runs
                                     WHERE client_id=? AND last_seen>=? AND first_seen<=?''',(CID,start,finish)):
            runs[labels.token(h)].append(run)
        for at,h in db.execute("""SELECT ts,hash FROM events WHERE client_id=? AND ts BETWEEN ? AND ?
                             AND kind IN ('policy-returned','action-success','action-failure') ORDER BY ts""",(CID,start,finish)):
            actions[labels.token(h) if h else None].append(at)
    for row in polls:
        labels.feed(*row)
    if labels.snaps.keys()!=wanted.keys():
        raise EvidenceError('missing-exact-source-timestamp')
    extra=[]
    for a in anchors:
        reason,out=labels.classify(a,targets[a.sid],runs,actions)
        if out: extra.append(out)
        else: blocked[reason]+=1
    return counts,'ok',extra,blocked


SCHEMA='''
CREATE TABLE IF NOT EXISTS origin(version TEXT PRIMARY KEY,identity TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS hours(hour INTEGER PRIMARY KEY,status TEXT NOT NULL,mature INTEGER NOT NULL,
 strict_n INTEGER NOT NULL,source_fail INTEGER NOT NULL,low_n INTEGER NOT NULL,low_strict INTEGER NOT NULL,
 extra INTEGER NOT NULL,low_extra INTEGER NOT NULL,rejections TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS single_short(sample_id INTEGER PRIMARY KEY, feature_at REAL NOT NULL,content_key TEXT NOT NULL,
 added_on INTEGER NOT NULL,profile_id TEXT NOT NULL,endpoint_at REAL NOT NULL,gap_left REAL NOT NULL,gap_right REAL NOT NULL,
 shadow_upload_bytes INTEGER NOT NULL CHECK(shadow_upload_bytes>=0), shadow_download_bytes INTEGER NOT NULL CHECK(shadow_download_bytes>=0),
 low_space INTEGER NOT NULL,hour INTEGER NOT NULL,
 CHECK(endpoint_at-feature_at BETWEEN 3600 AND 3690),CHECK(gap_left>=feature_at AND gap_right<=endpoint_at AND gap_right>gap_left AND gap_right-gap_left<=90));
CREATE INDEX IF NOT EXISTS shadow_hour ON single_short(hour);
'''


def publish(out, h, counts, status, extra, blocked):
    if counts[2]!=len(extra)+sum(blocked.values()):
        raise EvidenceError('incomplete-candidate-accounting')
    with out:
        # A refresh can also REMOVE a label if a late action is discovered. Never erase verified evidence solely due to raw rotation.
        old=out.execute('SELECT status FROM hours WHERE hour=?',(h,)).fetchone()
        if old==('ok',) and status=='expired-input': return
        out.execute('DELETE FROM single_short WHERE hour=?',(h,))
        out.executemany('INSERT INTO single_short VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',((*row,h) for row in extra))
        out.execute('INSERT OR REPLACE INTO hours VALUES(?,?,?,?,?,?,?,?,?,?)',
                    (h,status,*counts,len(extra),sum(row[-1] for row in extra),json.dumps(blocked,sort_keys=True)))


def coverage(mature,strict,extra):
    return {'mature':mature,'strict_observed':strict,'extra_single_short':extra,
            'strict_fraction':round(strict/mature,5) if mature else None,
            'strict_plus_shadow_fraction':round((strict+extra)/mature,5) if mature else None}


def summary(db):
    counts=db.execute("""SELECT count(*),min(hour),max(hour),sum(mature),sum(strict_n),sum(extra),
                         sum(low_n),sum(low_strict),sum(low_extra) FROM hours WHERE status='ok'""").fetchone()
    expired=db.execute("SELECT count(*),coalesce(sum(mature),0) FROM hours WHERE status='expired-input'").fetchone()
    return {'covered_hours':counts[0], 'first_covered_hour':counts[1], 'last_covered_hour':counts[2],
            'unreviewable_hours':expired[0],'unreviewable_mature':expired[1],
            'all_covered':coverage(*(x or 0 for x in counts[3:6])),
            'free_below_60gib':coverage(*(x or 0 for x in counts[6:9]))}


def advance(config, state, out, now):
    root=Path(config['state_dir']); training=root/'BHS'/'training.sqlite';raw=Path(config['raw_db'])
    host=config['hosts']['BHS']
    if host['client_id']!=CID or host['source']!='telemetry':raise EvidenceError('unexpected-bhs-source')
    key=(root/'content.key').read_bytes()
    if len(key)!=32:raise EvidenceError('invalid-content-key')
    st=training.stat(); identity=hashlib.sha256(f'{CID}:{st.st_dev}:{st.st_ino}'.encode()+key).hexdigest()
    existing=out.execute('SELECT version,identity FROM origin').fetchall()
    if existing and existing!=[(VERSION,identity)]:raise EvidenceError('changed-bhs-database-or-key')
    with out:
        out.execute('INSERT OR IGNORE INTO origin VALUES(?,?)',(VERSION,identity))
    with closing(ro(training)) as db:
        db.execute('BEGIN'); first=db.execute('SELECT min(at) FROM frames').fetchone()[0]
        head=dict(db.execute("SELECT k,v FROM meta WHERE k IN ('last_ok','cursor')"))
    with closing(ro(raw)) as db:
        row=db.execute('SELECT ts FROM polls WHERE client_id=? AND ok=1 ORDER BY ts DESC LIMIT 1',(CID,)).fetchone()
    if first is None or not row or len(head)!=2:raise EvidenceError('source-not-ready')
    source_head=min(now,row[0],*head.values()); due=hour(source_head-HOUR-MAX_GAP-SETTLE)
    cutoff=(int(now//86400)-config['retention_days']+1)*86400
    with out:
        out.execute('DELETE FROM single_short WHERE hour<?',(cutoff,));out.execute('DELETE FROM hours WHERE hour<?',(cutoff,))
    last=out.execute('SELECT max(hour) FROM hours').fetchone()[0]
    # Initial historical lookback is bounded, not a promise to reconstruct expired raw data.
    start=max(cutoff,hour(first),last+HOUR if last is not None else due-24*HOUR)
    new=list(range(start,min(due,start+BATCH_HOURS*HOUR),HOUR))
    redo=[last] if last is not None and due-2*HOUR<=last<due else []
    pagesize=out.execute('PRAGMA page_size').fetchone()[0]
    for h in redo+new:
        used=(out.execute('PRAGMA page_count').fetchone()[0]-out.execute('PRAGMA freelist_count').fetchone()[0])*pagesize
        if shutil.disk_usage(state).free < config['reserve_gib']*GIB or used>BUDGET*.95: raise EvidenceError('storage-hold')
        publish(out,h,*evaluate(training,raw,key,h,h+HOUR))
    last=out.execute('SELECT max(hour) FROM hours').fetchone()[0]
    through=last+HOUR if last is not None else None
    condition=('source-stale' if now-source_head>180 else 'catching-up' if through is not None and through<due
               else 'warming-up' if through is None else 'ok')
    return {'condition':condition,'version':VERSION,'source_head':source_head,'due_feature_until_exclusive':due,
            'processed_feature_until_exclusive':through,'new_hours':len(new),'refreshed_hours':len(redo),
            'retention_days':config['retention_days'],'coverage':summary(out)}


def run(config):
    state=Path(config['state_dir'])/DIRECTORY; state.mkdir(mode=0o700,exist_ok=True)
    with (state/'writer.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        try:
            if shutil.disk_usage(state).free<config['reserve_gib']*GIB:raise EvidenceError('storage-hold')
            path=state/'shadow.sqlite'
            with closing(sqlite3.connect(path,timeout=2)) as db:
                db.execute('PRAGMA journal_mode=WAL');db.execute('PRAGMA synchronous=NORMAL');db.execute('PRAGMA cache_size=-4096')
                pagesize=db.execute('PRAGMA page_size').fetchone()[0];db.execute('PRAGMA max_page_count='+str(BUDGET//pagesize))
                db.execute('PRAGMA wal_autocheckpoint=256');db.execute('PRAGMA journal_size_limit=4194304');db.executescript(SCHEMA)
                result=advance(config,state,db,time.time())
            result.update(as_of=time.time(),db_bytes=path.stat().st_size)
        except Exception as exc:
            # Source names, paths, raw torrent data and credentials must not enter health records.
            atomic_json(state/'latest.json',{'condition':'failed','as_of':time.time(),'error':str(exc) if isinstance(exc,EvidenceError) else type(exc).__name__})
            raise
        atomic_json(state/'latest.json',result)
        return result


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',type=Path,default=DEFAULT);a=p.parse_args()
    os.umask(0o077);r=run(read_json(a.config)); print(json.dumps(r,allow_nan=False))
    return 1 if r['condition']=='source-stale' else 0


if __name__=='__main__':raise SystemExit(main())
