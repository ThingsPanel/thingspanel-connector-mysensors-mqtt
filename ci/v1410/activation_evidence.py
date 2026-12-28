"""Read-only diagnostic: compare official Agent ledger and same-ID Docker state; no secrets."""
import json,os,re,subprocess
agent='tp-agent-'+os.environ['TP819_PROJECT']
def cmd(*args):
    return subprocess.check_output(args,stderr=subprocess.DEVNULL,text=True,timeout=30)
try:
    ledger=json.loads(cmd('docker','exec',agent,'cat','/run/agent/state/state.json.activation'))
    row=ledger.get('instances',{}).get('mysensors-mqtt',{})
    cid=row.get('container_id',''); name=row.get('container_name','')
    if not re.fullmatch('[0-9a-f]{64}',cid) or not re.fullmatch('tp-agent-prepared-[0-9a-f]{40}',name):
        print('Agent activation ledger: no verified prepared container ID'); raise SystemExit(0)
    fields={k:row.get(k) for k in ('generation','start_intent','started','stop_intent','revoked')}
    print('Agent activation ledger',fields)
    summary=json.loads(cmd('docker','inspect','--format','{{json .State}}',cid))
    observed=cmd('docker','inspect','--format','{{.Id}}',cid).strip()
    print('Docker same ID',observed==cid,'running',summary.get('Running'),'started_at',summary.get('StartedAt'),'exit_code',summary.get('ExitCode'))
    hc=json.loads(cmd('docker','inspect','--format','{{json .HostConfig}}',cid))
    print('Docker root filesystem read-only',bool(hc.get('ReadonlyRootfs')),'tmpfs path count',len(hc.get('Tmpfs') or {}),'mount count',len(hc.get('Mounts') or []))
    logs=subprocess.run(['docker','logs','--tail','100',cid],capture_output=True,text=True,timeout=10)
    for label,pattern in [('journal-unavailable','command journal unavailable'),('missing-managed-CIDR','HTTP_POLL_ALLOWED_CIDRS is required'),('missing-runtime-identity','CONNECTOR_SERVICE_IDENTIFIER and CONNECTOR_INSTANCE_ID are required'),('permission-denied','permission denied'),('read-only-filesystem','read-only file system')]:
        if pattern in logs.stdout+logs.stderr: print('DIAG connector',label)
    if summary.get('Running') and observed==cid:
        health=json.loads(cmd('docker','exec',cid,'wget','-qO-','http://127.0.0.1:9001/health'))
        print('P001 direct container health',health.get('status')=='ok' and health.get('serviceIdentifier')=='mysensors-mqtt')
except (subprocess.SubprocessError,ValueError,KeyError,TypeError):
    print('Agent activation diagnostics unavailable (no state or container, or timeout); no success inferred')
