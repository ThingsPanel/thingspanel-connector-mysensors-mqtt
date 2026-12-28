#!/usr/bin/env python3
from lab_api import *
import datetime, sys
from math import isclose
admin,tenant=init()
state=read_private('p001-bound-ids.json')
assert set(state)=={'MYSENSORS'}
info=state['MYSENSORS']
assert 'offline_after_seconds' not in json.loads(info['voucher'])
def ts(v):
    if isinstance(v,(int,float)):return v/1000 if v>1e11 else v
    return datetime.datetime.fromisoformat(v.replace('Z','+00:00')).timestamp()
def eq(v,w):return not isinstance(v,bool) and isinstance(v,(int,float)) and isclose(v,w,rel_tol=0,abs_tol=1e-8)
def entry():
    return next(e for e in api('GET','/api/v1/plugin/catalog',admin) if e['id']=='mysensors-mqtt')
def until(f):
    for _ in range(40):
        try:
            v=f()
            if v:return v
        except (AssertionError,RuntimeError,KeyError,TypeError,urllib.error.URLError):pass
        time.sleep(5)
    raise RuntimeError('upgrade gate deadline')
def discovered(bound):
    d=api('GET','/api/v1/service/access/device/list',tenant,query={'voucher':info['voucher'],'page':1,'page_size':10})
    return any(r.get('device_number')==info['device_number'] and r.get('is_bind',False)==bound for r in d.get('list',[]))
def online():
    d=api('GET','/api/v1/device/online/status/'+info['device_id'],tenant)
    return d.get('is_online')==1 and d.get('device_status')==1
def rows():
    d=api('GET','/api/v1/telemetry/datas/current/'+info['device_id'],tenant)
    return {r['key']:r for r in d if r.get('device_id')==info['device_id'] and r.get('ts') is not None}
def hist(key):
    now=int(time.time())
    return [r for r in api('GET','/api/v1/telemetry/datas/history',tenant,query={'device_id':info['device_id'],'key':key,'start_time':now-900,'end_time':now+2}) if r.get('device_id')==info['device_id'] and r.get('key')==key and r.get('ts') is not None]
phase=sys.argv[1]
if phase=='before':
    e=entry()['installation'];assert e['state']=='enabled' and e['version']=='1.0.0'
    def capture():
        assert discovered(True) and online()
        r=rows();assert all(eq(r[k]['value'],v) for k,v in info['expected'].items())
        h={k:max((i for i in hist(k) if eq(i['value'],v)),key=lambda i:ts(i['ts']))['ts'] for k,v in info['expected'].items()}
        return h
    prior=until(capture)
    save_private('upgrade-prior.json',{'installation_id':e['id'],'generation':e['generation'],'samples':prior,'device_id':info['device_id'],'voucher':info['voucher']})
elif phase=='apply':
    old=read_private('upgrade-prior.json');e=until(lambda: entry() if entry()['version']=='1.1.0' else None)
    assert e['installation']['id']==old['installation_id']
    r=api('PUT','/api/v1/plugin/installs/'+old['installation_id']+'/config',admin,{'config':{}});assert r['id']==old['installation_id']
    def installed():
        r=api('GET','/api/v1/plugin/installs/'+old['installation_id'],admin)
        return r.get('state')=='enabled' and r.get('version')=='1.1.0' and r['generation']>old['generation']
    until(installed)
elif phase=='after':
    old=read_private('upgrade-prior.json')
    assert info['device_id']==old['device_id'] and info['voucher']==old['voucher']
    def check():
        assert discovered(True) and online()
        r=rows();assert eq(r['temperature_c']['value'],26.5) and eq(r['humidity_pct']['value'],52)
        for k,t in old['samples'].items():
            assert ts(r[k]['ts'])>ts(t)
            assert any(abs(ts(i['ts'])-ts(t))<.001 and eq(i['value'],info['expected'][k]) for i in hist(k))
        return True
    until(check)
elif phase=='quiet_and_unbind':
    until(online)
    end=time.monotonic()+9
    while time.monotonic()<end:
        assert online()
        time.sleep(1)
    api('DELETE','/api/v1/device/'+info['device_id'],tenant)
    # Discovery needs fresh fixture data; resume only the local isolated simulator.
    import subprocess
    project=os.environ['TP819_PROJECT'];assert project.startswith('tp819-ci-')
    subprocess.run(['docker','exec',project+'-simulator','wget','-qO-','--post-data=','http://127.0.0.1:8080/resume'],check=True,capture_output=True,timeout=10)
    until(lambda:discovered(False))
else:raise ValueError('invalid phase')
