#!/usr/bin/env python3
"""Finite, opt-in diagnostics of the RBX training worker's OWN natural urllib requests."""
import argparse
import collections
import errno
import http.client
import json
import math
import os
from pathlib import Path
import re
import socket
import ssl
import sys
import time
import urllib.error
import urllib.request

from collector import atomic_json

CID = '2a9d2a55'
DIR = 'request-diag-24h'
PLAN = 'plan.json'
LEDGER = 'attempts.jsonl'
LIMIT = 4 * 1024**2
DAY = 86400


def window(path):
    p = json.loads((path/PLAN).read_bytes())
    start = p.get('start')
    if (p.get('host') != 'RBX' or p.get('client_id') != CID or type(start) is not int or start <= 0 or start % 60
            or type(p.get('end')) is not int or p['end'] != start+DAY):
        raise ValueError('invalid fixed RBX diagnostic window')
    return start, start+DAY


def ms(since):
    return round(max(0, time.monotonic()-since)*1000, 2)


def error_kind(exc):
    if isinstance(exc, urllib.error.HTTPError): return 'http-status'
    if isinstance(exc, urllib.error.URLError): exc = exc.reason
    for cls, name in ((socket.gaierror,'dns'), (ssl.SSLError,'tls'), (TimeoutError,'timeout'),
                      (http.client.IncompleteRead,'incomplete-body'), (http.client.RemoteDisconnected,'remote-closed'),
                      (ConnectionResetError,'reset'), (ConnectionRefusedError,'refused'), (BrokenPipeError,'broken-pipe'),
                      (http.client.HTTPException,'http-protocol')):
        if isinstance(exc,cls): return name
    if isinstance(exc,OSError):
        return {errno.ETIMEDOUT:'timeout',errno.ENETUNREACH:'unreachable',errno.EHOSTUNREACH:'unreachable'}.get(exc.errno,'other-io')
    return 'other-transport'


def operation(req):
    # Do NOT store selector, host, RID, username, authentication, headers or failed bodies.
    name = req.selector.rpartition('/api/v2/')[2]
    if re.fullmatch(r'sync/maindata\?rid=\d+', name): return 'sync-full' if name.endswith('=0') else 'sync-delta'
    return {'auth/login':'login','app/version':'version','app/webapiVersion':'webapi-version'}.get(name,'other')


class PhaseHandler:
    """Keep urllib's own HTTP(S), TLS, cookie & redirect semantics; time existing boundaries only."""
    def do_open(self, http_class, req, **options):
        s = self.probe.stage
        t0 = self.probe.stage_start

        class Timed(http_class):
            def connect(self):
                s['phase']='connect'  # includes DNS and TLS if applicable
                super().connect()
                s.update(connect_ms=ms(t0),phase='send')

            def getresponse(self):
                s['phase']='wait-headers'
                return super().getresponse()

        return super().do_open(Timed, req, **options)


class HTTP(PhaseHandler, urllib.request.HTTPHandler): pass
class HTTPS(PhaseHandler, urllib.request.HTTPSHandler): pass


class CountedBody:
    def __init__(self, response, stage, t0):
        self.response,self.s,self.t0=response,stage,t0
        self.status=response.status

    def __enter__(self):
        self.response.__enter__()
        return self

    def __exit__(self,*exc):
        return self.response.__exit__(*exc)

    def read(self, limit):
        # QB.request still applies its SAME 32MiB+1 sentinel and validates the result.
        # HTTPResponse.read1 de-chunks and honors Content-Length and the existing socket timeout.
        # Count delivered bytes even if the next socket read fails; never save their contents.
        if limit < 0: raise ValueError('bounded read required')
        out=bytearray(); s=self.s
        try:
            while len(out)<limit:
                chunk=self.response.read1(min(65536,limit-len(out)))
                if not chunk: break
                out.extend(chunk); s['body_bytes']=len(out)
            s['phase']='complete'
            return bytes(out)
        except Exception as e:
            s['error']=error_kind(e)
            raise
        finally:
            s['elapsed_ms']=ms(self.t0)


class NaturalOpener:
    def __init__(self, base, jar, no_redirect, probe):
        self.base,self.probe=base,probe
        http,https=HTTP(),HTTPS();http.probe=https.probe=probe
        self.traced=urllib.request.build_opener(urllib.request.ProxyHandler({}),no_redirect(),http,https,
                                                urllib.request.HTTPCookieProcessor(jar))

    def open(self, req, timeout):
        poll=self.probe.active
        if poll is None: return self.base.open(req,timeout=timeout)
        s={'operation':operation(req),'phase':'open','connect_ms':None,'headers_ms':None,'elapsed_ms':None,
           'status':None,'body_bytes':0,'error':None}
        poll['requests'].append(s); self.probe.stage=s
        t0=self.probe.stage_start=time.monotonic()
        try:
            r=self.traced.open(req,timeout=timeout)
        except Exception as e:
            s.update(error=error_kind(e),elapsed_ms=ms(t0))
            if isinstance(e,urllib.error.HTTPError):
                s.update(status=e.code,headers_ms=s['elapsed_ms'],phase='http-status')
            raise
        s.update(phase='body',status=r.status,headers_ms=ms(t0))
        return CountedBody(r,s,t0)


class Trial:
    def __init__(self, path):
        self.path=path; self.start,self.end=window(path)
        self.active=self.completed=self.stage=None; self.stage_start=0
        self.pid=os.getpid(); self.sequence=0; self.write_errors=0; self.finalized=(path/'final.json').exists()
        self.retry_report=0

    @classmethod
    def load(cls,state,host,cid):
        if host!='RBX' or cid!=CID: return None
        try: return cls(state/DIR)
        except FileNotFoundError: return None
        except (OSError,ValueError,TypeError,AttributeError):
            print('RBX diagnostics disabled: unreadable or invalid plan',file=sys.stderr,flush=True)
            return None

    def admits(self, now):
        if self.finalized or not self.start<=now<self.end: return False
        try: return not (self.path/'STOP').exists()
        except OSError: return False

    def begin(self, now, last_ok, rid):
        self.sequence+=1
        self.active={'v':1,'window_start':self.start,'pid':self.pid,'sequence':self.sequence,'started_at':now,'previous_ok_at':last_ok,
                     'requested':'delta' if rid else 'full','requests':[]}

    def finish(self, result, ready, censored):
        poll=self.active
        if poll is None:return
        stages=poll['requests']; last=stages[-1] if stages else {}; ok=result['ok']; prev=poll['previous_ok_at']
        error=phase=None
        if not ok:
            # QB may reject login, size, JSON, RID or maps AFTER a successful HTTP exchange.
            error=last.get('error') or {'JSONDecodeError':'invalid-json','UnicodeDecodeError':'invalid-encoding',
                                        'ValueError':'invalid-response'}.get(result.get('error'),'other-validation')
            if error=='invalid-response' and last.get('body_bytes')==32*1024**2+1: error='size-limit'
            phase=last.get('phase') if last.get('error') else ('validate' if last else 'prepare')
        poll.update(ended_at=result['ts'],elapsed_ms=round(result['ms'],2),
                    since_previous_ok_s=round(result['ts']-prev,3) if prev is not None and result['ts']>=prev else None,
                    outcome=('accepted' if ready else 'resync-needed') if ok else 'source-failure',
                    full_update=bool(result['full']) if ok else None, failed_phase=phase, error=error,
                    source_failure_labels=censored)
        self.active=self.stage=None;self.completed=poll

    def after_commit(self, now):
        # Only committed changes may be reported as actual censored labels. Never roll back the training transaction
        # because of a diagnostics failure. Abrupt termination between commit and append is explicitly not observable.
        poll,self.completed=self.completed,None
        if poll is not None:
            try:
                line=(json.dumps(poll,separators=(',',':'),allow_nan=False)+'\n').encode('ascii')
                with (self.path/LEDGER).open('ab',buffering=0) as f:
                    if len(line)>8192 or f.tell()+len(line)>LIMIT: raise ValueError('diagnostic budget')
                    if f.write(line)!=len(line): raise OSError('short diagnostic write')
            except (OSError,ValueError,TypeError):
                self.write_errors+=1
                if self.write_errors==1: print('RBX diagnostic append failed; training continues',file=sys.stderr,flush=True)
        if now>=self.end and not self.finalized and now>=self.retry_report:
            try:
                data=report(self.path,now);data['append_errors_this_process']=self.write_errors
                atomic_json(self.path/'final.json',data);self.finalized=True
            except (OSError,ValueError,TypeError,KeyError):
                print('RBX diagnostic final report unavailable; training continues',file=sys.stderr,flush=True)
                self.retry_report=now+300


def report(path, now=None):
    start,end=window(path);now=time.time() if now is None else now
    logs=path/LEDGER;rows=[];bad=0
    if logs.exists():
        if logs.stat().st_size>LIMIT: raise ValueError('invalid diagnostic ledger size')
        with logs.open('rb') as f:
            for line in f:
                try:
                    r=json.loads(line)
                    if (not line.endswith(b'\n') or r['v']!=1 or r['window_start']!=start or not start<=r['started_at']<end
                            or type(r['sequence']) is not int or r['sequence']<1 or r['outcome'] not in ('source-failure','accepted','resync-needed')
                            or not isinstance(r['requests'],list) or len(r['requests'])>4):
                        raise ValueError('incomplete or foreign attempt')
                    rows.append(r)
                except (KeyError,TypeError,ValueError):bad+=1
    outcomes=collections.Counter();errors=collections.Counter();stages=collections.Counter();minutes=set()
    failures=loss=body200=closed=closed_fails=within90=unlinked=0;episode=[];gaps=[];pids=set()
    timings=collections.defaultdict(list);body_bytes=collections.Counter();statuses=collections.Counter()
    sequence={};missing=0
    for r in rows:
        skip=r['sequence']-sequence.get(r['pid'],0)-1;sequence[r['pid']]=r['sequence'];missing+=max(0,skip)
        pids.add(r['pid']);minutes.add(int(r['started_at']//60));outcomes[r['outcome']]+=1
        stages.update(s['operation'] for s in r['requests'])
        for s in r['requests']:
            k=s['operation']+'/'+s['phase'];timings[k].append(s['elapsed_ms']);body_bytes[k]+=s['body_bytes']
            statuses[str(s['status']) if s['status'] is not None else 'no-headers']+=1
        # Match only consecutive failures with the same last accepted observation in the same worker.
        if episode and (skip or r['pid']!=episode[-1]['pid'] or r['previous_ok_at']!=episode[-1]['previous_ok_at']):
            unlinked+=len(episode);episode=[]
        if r['outcome']=='source-failure':
            episode.append(r);failures+=1;loss+=r['source_failure_labels'];s=r['requests'][-1] if r['requests'] else {}
            errors['/'.join((s.get('operation','none'),r['failed_phase'],r['error']))]+=1
            body200+=int(s.get('status')==200 and s.get('body_bytes',0)>0 and r['failed_phase']=='body')
        elif episode and r['outcome']=='accepted':
            if r['requested']=='full' and r['full_update'] and r['since_previous_ok_s'] is not None:
                closed+=1;closed_fails+=len(episode);gaps.append(r['since_previous_ok_s']);within90+=int(gaps[-1]<=90)
            else:unlinked+=len(episode)
            episode=[]
    return {'version':1,'host':'RBX','start':start,'end':end,'as_of':now,
            'state':'scheduled' if now<start else 'elapsed' if now>=end else 'collecting',
            'coverage_note':'Observed committed attempts only; missing minutes are not inferred failures. Phase connect includes DNS/TCP/TLS; HTTP body bytes count delivered data only.',
            'first_attempt_at':rows[0]['started_at'] if rows else None,'last_attempt_at':rows[-1]['started_at'] if rows else None,
            'attempts':len(rows),'represented_minutes':len(minutes),'planned_minutes':1440,'invalid_ledger_lines':bad,
            'missing_attempts_by_sequence':missing,'worker_count':len(pids),
            'outcomes':dict(outcomes),'requests_by_operation':dict(stages),'http_status_counts':dict(statuses),
            'request_phase_stats':{k:{'n':len(v),'p50_ms':sorted(v)[math.ceil(.5*len(v))-1],
                                      'p95_ms':sorted(v)[math.ceil(.95*len(v))-1],'body_bytes':body_bytes[k]} for k,v in timings.items()},
            'failure_operation_phase_error':dict(errors),
            'partial_http200_body_failures':body200,'source_failure_labels':loss,'failed_attempts':failures,
            'verified_full_recoveries':closed,'failed_attempts_in_recovered_episodes':closed_fails,'recoveries_within_90s':within90,
            'unmatched_failed_attempts':unlinked+len(episode),'open_failed_attempts_at_tail':len(episode),
            'recovery_gap_seconds_min_max':[min(gaps),max(gaps)] if gaps else None}


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('directory',type=Path)
    args=parser.parse_args();print(json.dumps(report(args.directory),indent=2,allow_nan=False))
