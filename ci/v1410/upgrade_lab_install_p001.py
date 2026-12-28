#!/usr/bin/env python3
from lab_api import *
admin,tenant=init()
catalog=api('GET','/api/v1/plugin/catalog',admin)
entries=[c for c in catalog if c.get('id')=='mysensors-mqtt']
assert len(entries)==1 and entries[0].get('version')=='1.0.0','signed candidate catalog entry absent'
entry=entries[0]
print('Verified P001 listed from signed Agent catalog', {'id':entry.get('id'),'version':entry.get('version'),'service_identifier':entry.get('service_identifier')})
previous=entry.get('installation')
if previous:
    print('Reusing existing P001 install observation',previous.get('state'));row=previous
    if row.get('state')=='failed':
        raise RuntimeError('Fresh-run installation unexpectedly already failed')
else:
    row=api('POST','/api/v1/plugin/installs',admin,{'plugin_id':'mysensors-mqtt','config':{}},headers={'Idempotency-Key':'tp819-lab-p001-install-20261227'})
    print('P001 install accepted')
assert row.get('id')
for i in range(60):
    row=api('GET','/api/v1/plugin/installs/'+row['id'],admin)
    view={k:row.get(k) for k in ('id','plugin_id','state','desired','health','version','generation','op_step','error_code')}
    print('P001 install',view,flush=True)
    if row.get('state')=='enabled':
        assert row.get('version')=='1.0.0'
        save_private('p001-install-evidence.json',view)
        break
    if row.get('state') in ('failed','disabled','error'):
        raise RuntimeError('P001 installation failed: '+str(view))
    time.sleep(5)
else: raise RuntimeError('P001 install deadline reached without enabled status')
