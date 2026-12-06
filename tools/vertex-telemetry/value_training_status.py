#!/usr/bin/env python3
"""Small read-only quality/capacity report. Uses daily counts, never scans the growing sample table."""
import argparse
import json
from pathlib import Path
import shutil
import time

from collector import atomic_json
from value_training import GIB, HOUR, MAX_GAP
from value_training_agent import DEFAULT, disk_bytes, read_json, ro
from value_training_shadow import DIRECTORY as SHADOW_DIR, SETTLE, VERSION as SHADOW_VERSION, hour


def inspect_host(config, host, now):
    state = Path(config['state_dir'])/host
    health = read_json(state/'health.json')
    path = state/'training.sqlite'; db = ro(path)
    try:
        db.execute('BEGIN')
        bounds = [db.execute('SELECT at FROM frames ORDER BY at '+direction+' LIMIT 1').fetchone() for direction in ('ASC','DESC')]
        first,last = [r[0] if r is not None else None for r in bounds]
        n = dict(db.execute('SELECT label,SUM(n) FROM quality GROUP BY label HAVING SUM(n)>0'))
        last_ok = db.execute("SELECT v FROM meta WHERE k='last_ok'").fetchone()
        used = (db.execute('PRAGMA page_count').fetchone()[0]-db.execute('PRAGMA freelist_count').fetchone()[0])*db.execute('PRAGMA page_size').fetchone()[0]
        profile = db.execute('''SELECT p.source,p.policy,json_extract(p.metadata,'$.buffer_mode') FROM frames f
                                JOIN profiles p ON p.id=f.profile_id ORDER BY f.at DESC LIMIT 1''').fetchone()
        events = list(db.execute('SELECT kind,count(*),count(pool_frame) FROM decisions WHERE at>=? GROUP BY kind', (now-86400,)))
    finally:
        db.close()
    all_n=sum(n.values()); resolved=all_n-n.get('pending',0); age=now-last_ok[0] if last_ok is not None else None
    fresh = (health['condition']=='ok' and age is not None and 0<=age<=150 and 0<=now-health['as_of']<=120)
    return {'fresh':fresh, 'heartbeat_state':health['condition'], 'last_ok_age_s':round(age,1) if age is not None else None,
            'source':profile[0] if profile else None, 'policy_id':profile[1] if profile else None,
            'buffer_mode':profile[2] if profile else None, 'first_feature_at':first, 'last_frame_at':last,
            'tracked_at_heartbeat':health['tracked_valid'],'anchors':all_n,'by_label':n,
            'eligible_fraction_of_resolved':round(n.get('observed',0)/resolved,4) if resolved else None,
            'db_used_mib':round(used/1024**2,2), 'sqlite_and_wal_mib':round(disk_bytes(path)/1024**2,2),
            'projected_30d_gib_at_mean_growth':round(used/GIB*30*86400/(last-first),2) if first and last-first>=86400 else None,
            'db_budget_gib':config['hosts'][host]['db_gib'],
            'events_last_24h':{kind:{'count':count,'has_prior_pool':matched} for kind,count,matched in events}}


def inspect_shadow(config, now):
    try:
        status = read_json(Path(config['state_dir'])/SHADOW_DIR/'latest.json')
        age = now-status['as_of']
        through = status.get('processed_feature_until_exclusive')
        due = hour(now-HOUR-MAX_GAP-SETTLE)
        lag = max(0, due-through)/HOUR if through is not None else None
        return {**status, 'age_seconds':round(age,1), 'due_lag_hours_now':lag,
                'fresh':status['condition']=='ok' and status.get('version')==SHADOW_VERSION and
                        lag is not None and lag<=1 and 0<=age<=75*60}
    except (OSError, KeyError, TypeError, ValueError) as e:
        return {'condition':'unavailable','fresh':False,'error':type(e).__name__}


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--config',type=Path,default=DEFAULT)
    p.add_argument('--output',type=Path);args=p.parse_args()
    cfg=read_json(args.config);now=time.time();hosts={}
    for host in cfg['hosts']:
        try:
            hosts[host]=inspect_host(cfg,host,now)
        except Exception as e:
            hosts[host]={'fresh':False,'error':type(e).__name__}
    result={'as_of':now,'free_gib':round(shutil.disk_usage(cfg['state_dir']).free/GIB,2),
            'reserve_gib':cfg['reserve_gib'],'hosts':hosts}
    if 'BHS' in hosts:
        result['bhs_single_gap_shadow']=inspect_shadow(cfg,now)
    diag = Path(cfg['state_dir'])/'RBX'/'request-diag-24h'
    if 'RBX' in hosts and (diag/'plan.json').is_file():
        try:
            from rbx_request_diag import report
            result['rbx_request_diagnostics'] = report(diag,now)
        except (OSError, KeyError, TypeError, ValueError) as exc:
            result['rbx_request_diagnostics'] = {'state':'unavailable','error':type(exc).__name__}
    if args.output:
        atomic_json(args.output,result)
    else:
        print(json.dumps(result,indent=2,allow_nan=False))
    return 0 if all(row['fresh'] for row in hosts.values()) and result.get('bhs_single_gap_shadow',{}).get('fresh',True) else 1


if __name__=='__main__':
    raise SystemExit(main())
