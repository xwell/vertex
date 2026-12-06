"""Compact per-host observations for upload forecasting. No HTTP, rule evaluation or torrent actions."""
import collections
import hashlib
import json
import math
import re

GIB = 1024 ** 3
HOUR = 3600
MAX_GAP = 90
WINDOWS = (300, 900, 3600)
SERVER = ('free_space_on_disk', 'up_info_speed', 'dl_info_speed', 'total_peer_connections', 'queued_io_jobs',
          'read_cache_overload', 'write_cache_overload', 'average_time_queue', 'total_queued_size', 'up_rate_limit', 'dl_rate_limit')
NUMERIC = ('size', 'completed', 'progress', 'upspeed', 'dlspeed', 'num_seeds', 'num_leechs', 'num_complete',
           'num_incomplete', 'availability', 'ratio', 'seeding_time', 'up_limit', 'dl_limit')
STATES = set('error missingFiles uploading pausedUP stoppedUP queuedUP stalledUP checkingUP forcedUP allocating '
             'downloading metaDL forcedMetaDL pausedDL stoppedDL queuedDL stalledDL checkingDL forcedDL '
             'checkingResumeData moving unknown'.split())
HISTORY = tuple(f'{k}_{w // 60}m' for w in WINDOWS for k in ('past_up_bytes', 'past_down_bytes', 'past_seconds'))
FEATURES = ('frame_id', 'day', 'content_key', 'segment_start', 'added_on', 'anchor', 'site_key', 'state', 'free_category',
            'shared_peers', 'uploaded', 'downloaded', *NUMERIC, *HISTORY)


def number(x):
    return x if type(x) in (int, float) and math.isfinite(x) and 0 <= x < 2 ** 63 else None


def encode(x):
    return json.dumps(x, ensure_ascii=True, separators=(',', ':'), sort_keys=True, allow_nan=False)


def pseudonym(key, text):
    return hashlib.blake2s(text.encode(), key=key, digest_size=16).hexdigest()


SCHEMA = f'''
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v REAL NOT NULL);
CREATE TABLE IF NOT EXISTS profiles(id TEXT PRIMARY KEY,host TEXT NOT NULL,source TEXT,policy TEXT,metadata TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS frames(id INTEGER PRIMARY KEY, at REAL NOT NULL UNIQUE, profile_id TEXT NOT NULL,
 torrent_count INTEGER NOT NULL, full_pool INTEGER NOT NULL, cadence TEXT NOT NULL,
 {','.join(k+' NUMERIC' for k in SERVER)});
CREATE INDEX IF NOT EXISTS frames_pool ON frames(at) WHERE full_pool=1;
CREATE TABLE IF NOT EXISTS samples(id INTEGER PRIMARY KEY, frame_id INTEGER NOT NULL, day INTEGER NOT NULL,
 content_key TEXT NOT NULL, segment_start REAL NOT NULL, added_on REAL NOT NULL, anchor TEXT NOT NULL,
 site_key TEXT, state TEXT, free_category INTEGER, shared_peers INTEGER, uploaded INTEGER NOT NULL, downloaded INTEGER NOT NULL,
 {','.join(k+' NUMERIC' for k in (*NUMERIC, *HISTORY))},
 label TEXT NOT NULL DEFAULT 'pending', future_upload_bytes INTEGER, future_download_bytes INTEGER, label_seconds REAL,
 UNIQUE(frame_id,content_key));
CREATE INDEX IF NOT EXISTS samples_pending ON samples(content_key) WHERE label='pending';
CREATE TABLE IF NOT EXISTS quality(day INTEGER,label TEXT,n INTEGER NOT NULL,PRIMARY KEY(day,label)) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS sample_new AFTER INSERT ON samples BEGIN
 INSERT INTO quality VALUES(new.day,new.label,1) ON CONFLICT(day,label) DO UPDATE SET n=n+1; END;
CREATE TRIGGER IF NOT EXISTS sample_label AFTER UPDATE OF label ON samples WHEN old.label<>new.label BEGIN
 UPDATE quality SET n=n-1 WHERE day=old.day AND label=old.label;
 INSERT INTO quality VALUES(new.day,new.label,1) ON CONFLICT(day,label) DO UPDATE SET n=n+1; END;
CREATE TABLE IF NOT EXISTS decisions(event_key TEXT PRIMARY KEY, at REAL NOT NULL, kind TEXT NOT NULL, sample_at REAL,
 content_key TEXT, rule_id TEXT, build TEXT, reason TEXT, direct_est_bytes INTEGER, free_gib REAL, target_gib REAL,
 return_key TEXT, pool_frame INTEGER, pool_age_s REAL);
CREATE INDEX IF NOT EXISTS decisions_at ON decisions(at);
CREATE VIEW IF NOT EXISTS training_1h AS SELECT p.host,p.source,p.policy,p.metadata AS profile_metadata,f.at AS feature_at,
 f.profile_id,f.torrent_count,f.cadence,{','.join('f.'+k for k in SERVER)},
 {','.join('s.'+k for k in FEATURES if k not in ('frame_id','day'))},
 CASE WHEN f.at>=s.added_on THEN f.at-s.added_on END AS age_seconds,
 json_extract(p.metadata,'$.upload_mbps') AS nominal_upload_mbps,
 json_extract(p.metadata,'$.download_mbps') AS nominal_download_mbps,s.future_upload_bytes AS target_upload_bytes
 FROM samples s JOIN frames f ON f.id=s.frame_id JOIN profiles p ON p.id=f.profile_id WHERE s.label='observed';
'''


class Track:
    def __init__(self, key, at, torrent):
        self.key, self.start = key, at
        self.revision = 0
        self.signature = constraint(torrent)
        self.history = collections.deque()
        self.pending = collections.deque()


def constraint(t):
    state = t.get('state')
    constrained = state not in ('uploading', 'stalledUP', 'forcedUP', 'downloading', 'stalledDL', 'forcedDL', 'metaDL', 'forcedMetaDL')
    return (constrained, number(t.get('up_limit')), number(t.get('dl_limit')))


def counters(t):
    return tuple(number(t.get(k)) for k in ('added_on', 'uploaded', 'downloaded'))


def history(track, at, up, down):
    values = []
    # Only preceding, actually sampled endpoints; preserve their elapsed times, never extrapolate.
    for w in WINDOWS:
        near = min(track.history, key=lambda x: abs(x[0] - (at - w)), default=None)
        if near and abs(at - w - near[0]) <= 45:
            values.extend((up - near[1], down - near[2], at - near[0]))
        else:
            values.extend((None, None, None))
    return values


class Recorder:
    """Single writer for ONE host. An unobserved interval never produces a zero label."""
    def __init__(self, db, key, host):
        self.db, self.key, self.host = db, key, host
        self.db.executescript(SCHEMA)
        self.db.execute("UPDATE samples SET label='restart' WHERE label='pending'")
        self.db.commit()
        self.book, self.tracks, self.server = {}, {}, {}
        self.ready = False
        self.last = self.minute = self.profile = None

    def meta(self, k):
        row = self.db.execute('SELECT v FROM meta WHERE k=?', (k,)).fetchone()
        return row[0] if row else None

    def mark(self, k, v):
        self.db.execute('INSERT INTO meta VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v', (k, v))

    def register(self, source, policy, metadata):
        encoded = encode(metadata)
        identity = hashlib.sha256(encode([self.host, source, policy, metadata]).encode()).hexdigest()
        self.db.execute('INSERT OR IGNORE INTO profiles VALUES(?,?,?,?,?)', (identity, self.host, source, policy, encoded))
        return identity

    def break_all(self, reason):
        changed = self.db.execute("UPDATE samples SET label=? WHERE label='pending'", (reason,)).rowcount
        self.book.clear(); self.tracks.clear(); self.server.clear()
        self.ready = False
        self.minute = self.last = None
        return changed  # exact direct updates; excludes the quality trigger's accounting rows

    def end(self, h, reason):
        track = self.tracks.pop(h, None)
        if track and track.pending:
            self.db.execute("UPDATE samples SET label=? WHERE label='pending' AND content_key=?", (reason, track.key))
        self.book.pop(h, None)

    def feed(self, at, full, patch, removed, server, profile, *, expected=None, pressure_below=None, emit=True):
        if self.last is not None and at <= self.last:
            return
        if self.last is not None and at - self.last > MAX_GAP:
            self.break_all('gap')
        if not full and not self.ready:
            return
        if expected is not None:
            n = len(patch.keys() - set(removed)) if full else len((self.book.keys() | patch.keys()) - set(removed))
            if expected != n:
                self.break_all('incomplete-snapshot')
                return
        if self.profile is not None and self.profile != profile:
            # A delta can still use the old source book, but no label crosses the decision-policy boundary.
            self.db.execute("UPDATE samples SET label='policy-change' WHERE label='pending'")
            self.tracks.clear(); self.minute = None
        self.profile = profile
        if full:
            for h in self.book.keys() - patch.keys():
                self.end(h, 'disappeared')
        for h in removed:
            self.end(h, 'disappeared')
        if full:
            self.server = {}
        self.server.update(server)
        for h, item in patch.items():
            if h in removed:
                continue
            old = self.book.get(h)
            new = dict(item) if full or old is None else {**old, **item}
            a, u, d = counters(new)
            tr = self.tracks.get(h)
            if old is not None and tr is not None:
                oa, ou, od = counters(old)
                if None in (a, u, d) or a <= 0:
                    self.end(h, 'missing-counter')
                elif a != oa or u < ou or d < od:
                    self.end(h, 'reset')
                else:
                    sig = constraint(new)
                    if sig != tr.signature:
                        tr.revision += 1; tr.signature = sig
            self.book[h] = new
        self.ready, self.last = True, at
        if not emit:
            return
        minute = int(at // 60)
        tick = self.minute != minute
        grid = tick and (self.minute is None or self.minute // 5 != minute // 5)
        free = number(self.server.get('free_space_on_disk'))
        pressure = tick and pressure_below is not None and free is not None and free < pressure_below
        cadence = 'grid' if grid else 'pressure' if pressure else 'minute' if tick else 'arrival'
        frame = None
        for h, t in self.book.items():
            tr = self.tracks.get(h)
            if tr is not None and not tick:
                continue
            a, u, d = counters(t)
            if None in (a, u, d) or a <= 0:
                continue
            first = tr is None
            if first:
                tr = self.tracks[h] = Track(pseudonym(self.key, h), at, t)
            while tr.pending and at >= tr.pending[0][1] + HOUR:
                sid, start, up, down, revision, paused = tr.pending.popleft()
                elapsed = at - start
                if elapsed > HOUR + MAX_GAP:
                    outcome = ('gap', None, None, None)
                else:
                    label = 'intervened' if paused or tr.revision != revision else 'observed'
                    outcome = (label, u-up, d-down, elapsed)
                self.db.execute('UPDATE samples SET label=?,future_upload_bytes=?,future_download_bytes=?,label_seconds=? WHERE id=?', (*outcome, sid))
            if first or grid or pressure:
                if frame is None:
                    frame = self._frame(at, profile, cadence, grid or pressure)
                flags = t.get('bufferStorage') or {}
                shared = number(flags.get('sharedPeers')) if flags.get('known') is True else None
                site = t.get('tracker')
                cat = t.get('category')
                free_cat = int('FREE' in re.split(r'[|,;\s]+', cat.upper())) if isinstance(cat, str) else None
                feat = (frame, int(at//86400), tr.key, tr.start, a, 'first' if first else cadence,
                        pseudonym(self.key, site) if site else None, t.get('state') if t.get('state') in STATES else None,
                        free_cat, shared, u, d, *(number(t.get(k)) for k in NUMERIC), *history(tr, at, u, d))
                cur = self.db.execute(INSERT_SAMPLE, feat)
                tr.pending.append((cur.lastrowid, at, u, d, tr.revision, tr.signature[0]))
            tr.history.append((at, u, d))
            while tr.history and tr.history[0][0] < at - HOUR - MAX_GAP:
                tr.history.popleft()
        if tick and frame is None:
            frame = self._frame(at, profile, cadence, grid or pressure)
        if (grid or pressure) and len(self.tracks) != len(self.book):
            self.db.execute('UPDATE frames SET full_pool=0 WHERE id=?', (frame,))
        self.minute = minute
        self.mark('last_ok', at)

    def _frame(self, at, profile, cadence, all_rows):
        return self.db.execute(INSERT_FRAME, (at, profile, len(self.book), int(all_rows), cadence,
                              *(number(self.server.get(k)) for k in SERVER))).lastrowid

    def decision(self, kind, event_id, ts, raw_hash, rule_id, build, e):
        returned = kind == 'policy-returned'
        at = number(e.get('sampleTime')) if returned else None
        pool = self.db.execute('SELECT id,at FROM frames WHERE full_pool=1 AND at<=? AND at>=? ORDER BY at DESC LIMIT 1',
                               (at, at-MAX_GAP)).fetchone() if at is not None else None
        cand = e.get('candidate', {})
        ret = e.get('eventId' if returned else 'returnEventId')
        values = (pseudonym(self.key, event_id), ts, kind, at, pseudonym(self.key, raw_hash) if raw_hash else None,
                  rule_id, build, cand.get('reason') if returned else e.get('action'), number((cand.get('storage') or {}).get('directReclaimBytes')),
                  number(e.get('freeGiB')), number(e.get('targetGiB')), pseudonym(self.key, ret) if ret else None,
                  pool[0] if pool else None, at-pool[1] if pool else None)
        self.db.execute('INSERT OR REPLACE INTO decisions VALUES('+','.join('?' for _ in values)+')', values)

    def trim(self, now, days):
        day = int(now // 86400) - days + 1
        self.db.execute('DELETE FROM samples WHERE frame_id IN (SELECT id FROM frames WHERE at<?)', (day*86400,))
        self.db.execute('DELETE FROM decisions WHERE at<?', (day*86400,))
        self.db.execute('UPDATE decisions SET pool_frame=NULL,pool_age_s=NULL WHERE pool_frame IN (SELECT id FROM frames WHERE at<?)', (day*86400,))
        self.db.execute('DELETE FROM frames WHERE at<?', (day*86400,))
        self.db.execute('DELETE FROM quality WHERE day<?', (day,))
        self.db.execute('DELETE FROM profiles WHERE id!=? AND id NOT IN (SELECT DISTINCT profile_id FROM frames)', (self.profile or '',))


INSERT_SAMPLE = 'INSERT INTO samples('+','.join(FEATURES)+') VALUES('+','.join('?' for _ in FEATURES)+')'
INSERT_FRAME = 'INSERT INTO frames(at,profile_id,torrent_count,full_pool,cadence,'+','.join(SERVER)+') VALUES('+','.join('?' for _ in range(5+len(SERVER)))+')'
