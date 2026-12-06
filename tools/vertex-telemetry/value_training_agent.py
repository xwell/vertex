#!/usr/bin/env python3
"""Observe-only training exporter. One independent worker, database and quota per downloader."""
import argparse
import fcntl
import hashlib
import http.cookiejar
import json
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import time
import urllib.error
import urllib.request
import zlib

from collector import QB, atomic_json
from value_training import GIB, MAX_GAP, Recorder, encode

HERE = Path(__file__).resolve().parent
DEFAULT = HERE / 'value-training.json'
BOOTSTRAP = 135 * 60
STOP = False


def ro(path):
    db = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True, timeout=1)
    db.execute('PRAGMA query_only=ON')
    return db


def read_json(path):
    return json.loads(path.read_bytes())


class FrameSource:
    """Drain bounded batches; release the raw database read transaction BEFORE writing features."""
    def __init__(self, raw, cfg, rec, now):
        self.raw, self.cfg, self.rec = raw, cfg, rec
        self.cid = cfg['client_id']
        saved = rec.meta('cursor')
        self.floor = max(saved or 0, now - BOOTSTRAP)
        self.cursor = None
        self.cached = None
        self.audit_to = None

    def position(self, db):
        args = (self.cid, self.floor-900, self.floor)
        before = db.execute('''SELECT p.ts FROM polls p JOIN frames f ON f.poll_id=p.id
          WHERE p.client_id=? AND p.ts BETWEEN ? AND ? AND f.full_snapshot=1 ORDER BY p.ts DESC LIMIT 1''', args).fetchone()
        after = None if before else db.execute('''SELECT p.ts FROM polls p JOIN frames f ON f.poll_id=p.id
          WHERE p.client_id=? AND p.ts>=? AND f.full_snapshot=1 ORDER BY p.ts LIMIT 1''', (self.cid, self.floor)).fetchone()
        if before or after:
            self.cursor = (before or after)[0] - .0001

    def policy_info(self, db, pid):
        if not pid:
            return None
        if self.cached is not None and self.cached[0] == pid:
            return self.cached
        row = db.execute('SELECT build,mode,rules,profile FROM policies WHERE id=? AND client_id=?', (pid, self.cid)).fetchone()
        if row is None:
            return None
        build, mode, rules, profile = row
        rules = [{k: r.get(k) for k in ('id', 'codeSha256', 'type', 'pause', 'limitSpeed', 'onlyDeleteTorrent')} for r in json.loads(rules)]
        md = {**self.cfg['hardware'], 'policy_family': self.cfg['policy_family'], 'client_id': self.cid, 'bound_rules': rules,
              'buffer_build': build, 'buffer_mode': mode}
        recover = json.loads(profile).get('disk', {}).get('recoverGiB')
        threshold = recover * GIB if self.cfg.get('pressure_anchors') and isinstance(recover, (int,float)) and recover > 0 else None
        self.cached = (pid, self.rec.register('local-telemetry', pid, md), threshold)
        return self.cached

    def step(self, now):
        db = ro(self.raw)
        try:
            if self.cursor is None:
                self.position(db)
            if self.cursor is None:
                return False
            rows = db.execute('''SELECT p.ts,p.ok,p.torrent_count,p.policy_id,f.full_snapshot,f.payload
               FROM polls p LEFT JOIN frames f ON f.poll_id=p.id WHERE p.client_id=? AND p.ts>? AND p.ts<=?
               ORDER BY p.ts LIMIT 32''', (self.cid, self.cursor, now)).fetchall()
            policies = {pid: self.policy_info(db, pid) for pid in dict.fromkeys(r[3] for r in rows if r[1])}
            # Events can arrive later than the source timestamp. Re-read an overlapping bounded tail.
            end = rows[-1][0] if rows else self.cursor
            read_events = end > self.floor and (self.audit_to is None or end-self.audit_to>=55)
            events = []
            if read_events:
                lo = max(self.floor, (self.audit_to if self.audit_to is not None else max(self.floor, self.cursor)) - 300)
                events = db.execute('''SELECT kind,id,ts,hash,rule_id,build,payload FROM events
                  WHERE client_id=? AND ts BETWEEN ? AND ? AND kind IN ('policy-returned','action-success','action-failure')
                  ORDER BY ts''', (self.cid, lo, end)).fetchall()
        finally:
            db.close()
        for ts, ok, count, pid, full, packed in rows:
            info = policies.get(pid)
            if not ok or not packed or info is None:
                self.rec.break_all('gap' if ok else 'source-failure')
                self.rec.mark('last_failure', ts)
            else:
                frame = json.loads(zlib.decompress(packed))
                self.rec.feed(ts, bool(full), frame['torrents'], frame['removed'], frame['server'], info[1],
                              expected=count, pressure_below=info[2], emit=ts>self.floor)
            self.cursor = ts
        for kind, event_id, ts, h, rid, build, payload in events:
            self.rec.decision(kind, event_id, ts, h, rid, build, json.loads(payload))
        if read_events:
            self.audit_to = end
        if rows and self.cursor > self.floor:
            self.rec.mark('cursor', self.cursor)
        return len(rows) == 32


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, 'redirect refused', headers, fp)


class RBXSource:
    """Reuses the existing QB endpoint allowlist, session, RID merge and sanitized storage hints."""
    def __init__(self, data, cfg, rec, trial=None):
        self.data, self.cfg, self.rec = Path(data), cfg, rec
        self.trial = trial
        self.cid = cfg['client_id']
        self.client_path = self.data/'client'/f'{self.cid}.json'
        self.qb = self.new_session()
        # On an instrumented handover do not poll twice in the old worker's minute.
        self.last_attempt = max(rec.meta('last_ok') or 0, rec.meta('last_failure') or 0) if trial and not trial.finalized else 0
        self.provenance = self.connection = None

    def new_session(self):
        qb = QB(self.cid, self.client_path, timeout=5)
        jar = http.cookiejar.CookieJar()
        qb.opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect(),
                                                urllib.request.HTTPCookieProcessor(jar))
        if self.trial and not self.trial.finalized:
            from rbx_request_diag import NaturalOpener
            qb.opener = NaturalOpener(qb.opener, jar, NoRedirect, self.trial)
        return qb

    def local_policy(self):
        c = read_json(self.client_path)
        if c.get('id') != self.cid or c.get('type') != 'qBittorrent' or c.get('enable') is not True:
            raise ValueError('inactive or unexpected downloader')
        connection = hashlib.sha256(encode([c['clientUrl'], c['username'], c['password']]).encode()).digest()
        if self.connection is not None and self.connection != connection:
            self.qb = self.new_session()
            self.rec.break_all('source-change')
        self.connection = connection  # in memory only
        rules = []
        for rid in c['deleteRules']:
            if not re.fullmatch('[0-9a-f]{8}', rid):
                raise ValueError('invalid rule identity')
            rules.append([rid, hashlib.sha256((self.data/'rule'/'delete'/f'{rid}.json').read_bytes()).hexdigest()])
        # The digest covers the ordered bound rules, including all old non-JS conditions, and the schedule.
        policy = hashlib.sha256(encode([c.get('autoDelete'), c.get('autoDeleteCron'), c.get('cron'), rules]).encode()).hexdigest()
        if self.provenance is None or self.provenance[0] != policy:
            md = {**self.cfg['hardware'], 'policy_family': self.cfg['policy_family'], 'client_id': self.cid, 'bound_rules': rules}
            self.provenance = policy, self.rec.register('qb-rid-60s', policy, md)
        return self.provenance[1]

    def step(self, now):
        if now-self.last_attempt < 55 or int(now//60) == int(self.last_attempt//60) or now < self.qb.retry_at:
            return False
        self.last_attempt = now
        profile = self.local_policy()
        if self.trial and self.trial.admits(now):
            self.trial.begin(now, self.rec.meta('last_ok'), self.qb.rid)
        r = self.qb.poll()  # The only poll; diagnostic transport observes this call, never makes a probe.
        censored = 0
        if not r['ok']:
            censored = self.rec.break_all('source-failure')
            self.rec.mark('last_failure', r['ts'])
        else:
            self.rec.feed(r['ts'], r['full'], r['torrents'], r['removed'], r['server'], profile)
            # If continuity was lost while an RID delta was in flight, obtain a NEW full snapshot, not a partial book.
            if not self.rec.ready:
                self.qb.rid = 0
        if self.trial:
            self.trial.finish(r, self.rec.ready, censored)
        return False


def health(path, rec, cfg, now, condition):
    daily = [dict(day_utc=day, label=label, n=n) for day,label,n in rec.db.execute(
        'SELECT day,label,n FROM quality WHERE day>=? AND n>0 ORDER BY day,label', (int(now//86400)-2,))]
    return {'host': rec.host, 'as_of': now, 'condition': condition, 'last_ok': rec.meta('last_ok'),
            'last_failure': rec.meta('last_failure'), 'tracked_valid': len(rec.tracks), 'recent_anchor_counts': daily,
            'sqlite_and_wal_bytes': disk_bytes(path), 'db_budget_gib': cfg['db_gib'],
            'free_gib': round(shutil.disk_usage(path.parent).free/GIB, 2)}


def disk_bytes(path):
    return sum(p.stat().st_size for p in (path,Path(str(path)+'-wal'),Path(str(path)+'-shm')) if p.exists())


def run(config, host):
    cfg = config['hosts'][host]
    state = Path(config['state_dir'])/host
    state.mkdir(mode=0o700, parents=True, exist_ok=True)
    lk = (state/'writer.lock').open('a')
    fcntl.flock(lk, fcntl.LOCK_EX|fcntl.LOCK_NB)
    key = (state.parent/'content.key').read_bytes()
    if len(key) != 32:
        raise ValueError('invalid pseudonym key')
    path = state/'training.sqlite'
    budget, reserve = cfg['db_gib']*GIB, config['reserve_gib']*GIB
    if shutil.disk_usage(state).free < reserve and not path.exists():
        raise OSError('disk reserve')
    db = sqlite3.connect(path, timeout=4)
    try:
        db.execute('PRAGMA journal_mode=WAL'); db.execute('PRAGMA synchronous=NORMAL')
        db.execute('PRAGMA journal_size_limit=4194304'); db.execute('PRAGMA wal_autocheckpoint=384')
        db.execute('PRAGMA cache_size=-8192')
        db.execute('PRAGMA max_page_count='+str(int(budget/db.execute('PRAGMA page_size').fetchone()[0])))
        rec = Recorder(db,key,host)
        local = cfg['source']=='telemetry'
        if not local and cfg['source']!='qb':
            raise ValueError('unknown source')
        trial = None
        if not local and host=='RBX' and cfg['client_id']=='2a9d2a55':
            from rbx_request_diag import Trial
            trial = Trial.load(state, host, cfg['client_id'])
        source = FrameSource(config['raw_db'],cfg,rec,time.time()) if local else RBXSource(config['vertex_data'],cfg,rec,trial)
        last_health = last_trim = 0
        blocked = False
        while not STOP:
            now = time.time()
            if now-last_trim >= 6*3600:
                with db:
                    rec.trim(now, config['retention_days'])
                db.execute('PRAGMA wal_checkpoint(PASSIVE)')
                last_trim = now
            free = shutil.disk_usage(state).free
            # SQLite can reuse expired pages even when the physical file no longer shrinks.
            used = (db.execute('PRAGMA page_count').fetchone()[0]-db.execute('PRAGMA freelist_count').fetchone()[0])*db.execute('PRAGMA page_size').fetchone()[0]
            limit = free < reserve or used > budget*.95
            backlog = False
            if limit:
                if not blocked:
                    with db:
                        rec.break_all('storage-hold')
                    blocked = True
                condition = 'storage-hold'
            else:
                if blocked:
                    # Do not catch up from an unbounded backlog after a storage hold.
                    source = FrameSource(config['raw_db'],cfg,rec,now) if local else RBXSource(config['vertex_data'],cfg,rec,trial)
                    blocked = False
                with db:
                    backlog = source.step(now)
                last = rec.meta('last_ok')
                condition = 'backfilling' if backlog else ('ok' if rec.ready and last and now-last<MAX_GAP else 'waiting-for-fresh-data')
                if last and now-last > 2*MAX_GAP and not backlog and rec.ready:
                    with db:
                        rec.break_all('gap')
            if trial:
                trial.after_commit(time.time())
            if now-last_health >= 30:
                atomic_json(state/'health.json', health(path,rec,cfg,now,condition)); last_health = now
            time.sleep(.1 if backlog else 2 if not local else 8)
    finally:
        db.close(); lk.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('host'); parser.add_argument('--config', type=Path, default=DEFAULT)
    arg = parser.parse_args(); config = read_json(arg.config)
    if arg.host not in config['hosts']:
        parser.error('unknown host')
    os.umask(0o077)
    run(config,arg.host)


if __name__=='__main__':
    def stop(*_):
        global STOP
        STOP = True
    signal.signal(signal.SIGTERM, stop); signal.signal(signal.SIGINT, stop)
    main()
