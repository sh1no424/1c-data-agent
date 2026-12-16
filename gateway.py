import os, secrets, time, threading
from datetime import date
from uuid import uuid4
from fastapi import FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict

app = FastAPI(title="AIConnector EPF demo", docs_url=None, redoc_url=None, openapi_url=None)
lock = threading.Lock()
jobs = {}
last_seen = None
TTL = 1800
LEASE = 300
ACTIONS = {'ping', 'list_reports', 'describe_report', 'execute_report'}

class JobIn(BaseModel):
    model_config = ConfigDict(extra='forbid')
    action: str
    args: dict = {}

class ResultIn(BaseModel):
    model_config = ConfigDict(extra='forbid')
    job_id: str
    ok: bool
    data: dict | None = None
    error: str | None = None

@app.middleware('http')
async def max_size(request: Request, call_next):
    if request.method == 'POST':
        try: length = int(request.headers.get('content-length', '-1'))
        except ValueError: length = -1
        if not 0 <= length <= 16_000_000:
            from fastapi.responses import JSONResponse
            return JSONResponse({'detail':'invalid or oversized body'}, status_code=413)
    response = await call_next(request)
    response.headers['Cache-Control'] = 'no-store'
    return response

def auth(header, role):
    key = os.getenv('CONNECTOR_' + role + '_TOKEN', '')
    other = os.getenv('CONNECTOR_' + ('AGENT' if role == 'WORKER' else 'WORKER') + '_TOKEN', '')
    if len(key) < 24 or key == other:
        raise HTTPException(503, 'configure separate tokens (24+ characters)')
    if not secrets.compare_digest((header or '').encode(), ('Bearer ' + key).encode()):
        raise HTTPException(401, 'unauthorized')

def cleanup():
    now = time.monotonic()
    for id, j in list(jobs.items()):
        if j['status'] in {'running', 'queued'} and now - j['updated'] > LEASE:
            j.update(status='failed', error='worker timeout; job not retried', updated=now)
        elif now - j['updated'] > TTL:
            del jobs[id]

def validate(j):
    a = j.args
    if j.action not in ACTIONS: raise HTTPException(400, 'unsupported action')
    if j.action in {'ping','list_reports'}:
        if a: raise HTTPException(400, 'no arguments allowed')
        return {}
    if not isinstance(a.get('report'), str) or not 1 <= len(a['report']) <= 160:
        raise HTTPException(400, 'report technical name required')
    if j.action == 'describe_report':
        if set(a) != {'report'}: raise HTTPException(400, 'unexpected arguments')
        return a
    if set(a) - {'report','date_from','date_to'}: raise HTTPException(400, 'unexpected arguments')
    try:
        end = date.fromisoformat(a['date_to'])
        if end.isoformat() != a['date_to']: raise ValueError()
        start = date.fromisoformat(a['date_from']) if a.get('date_from') is not None else None
        if start is not None and (start.isoformat() != a['date_from'] or not 0 <= (end-start).days <= 365): raise ValueError()
    except (ValueError, TypeError, KeyError): raise HTTPException(400, 'invalid dates; use YYYY-MM-DD, max 366 days')
    return {'report':a['report'], 'date_from':a.get('date_from'), 'date_to':a['date_to']}

@app.get('/health')
def health(): return {'status':'ok'}

@app.get('/agent/status')
def status(authorization: str | None = Header(None)):
    auth(authorization, 'AGENT')
    with lock:
        return {'worker_seen':last_seen is not None, 'seconds_since_poll': None if last_seen is None else round(time.monotonic()-last_seen,1)}

@app.post('/agent/jobs')
def create(body: JobIn, authorization: str | None = Header(None)):
    auth(authorization, 'AGENT'); args = validate(body)
    with lock:
        cleanup()
        if len(jobs) >= 20: raise HTTPException(429, 'job capacity reached; delete finished jobs or wait for expiry')
        id = str(uuid4()); jobs[id] = {'job_id':id,'action':body.action,'args':args,'status':'queued','updated':time.monotonic()}
        return {'job_id':id,'status':'queued'}

@app.post('/worker/poll')
def poll(authorization: str | None = Header(None)):
    global last_seen
    auth(authorization, 'WORKER')
    with lock:
        cleanup(); last_seen = time.monotonic()
        if any(j['status']=='running' for j in jobs.values()): return {'has_job':False}
        for j in jobs.values():
            if j['status']=='queued':
                j.update(status='running',updated=time.monotonic())
                return {'has_job':True, **{k:j[k] for k in ('job_id','action','args')}}
        return {'has_job':False}

@app.post('/worker/result')
def result(body: ResultIn, authorization: str | None = Header(None)):
    auth(authorization, 'WORKER')
    with lock:
        cleanup(); j = jobs.get(body.job_id)
        if j is None or j['status'] != 'running': raise HTTPException(409, 'job no longer running')
        if body.ok and body.data is None: raise HTTPException(400, 'data required')
        j.update(status='done' if body.ok else 'failed', updated=time.monotonic(), data=body.data if body.ok else None, error=None if body.ok else '1C execution failed; inspect worker form')
        return {'accepted':True}

@app.get('/agent/jobs/{id}')
def get_job(id: str, authorization: str | None = Header(None)):
    auth(authorization, 'AGENT')
    with lock:
        cleanup(); j=jobs.get(id)
        if j is None: raise HTTPException(404,'unknown job')
        d={k:v for k,v in j.items() if k not in ('updated','data')}
        if j['status']=='done':
            data=j['data']; d['data']={k:v for k,v in data.items() if k!='rows'}
            if j['action']=='execute_report': d['data']['result_id']=id
        return d

@app.get('/agent/jobs/{id}/rows')
def rows(id: str, offset: int=0, limit: int=20, authorization: str | None = Header(None)):
    auth(authorization,'AGENT')
    if offset<0 or not 1<=limit<=100: raise HTTPException(400,'offset >= 0; limit 1..100')
    with lock:
        cleanup(); j=jobs.get(id)
        if not j or j['status']!='done' or j['action']!='execute_report': raise HTTPException(404,'report result unavailable')
        data=j['data']; r=data.get('rows',[])
        return {'result_id':id,'offset':offset,'total':len(r),'columns':data.get('columns',[]),'rows':r[offset:offset+limit], 'aggregation_safe':False}

@app.delete('/agent/jobs/{id}')
def delete(id: str, authorization: str | None = Header(None)):
    auth(authorization,'AGENT')
    with lock:
        cleanup(); j=jobs.get(id)
        if not j: raise HTTPException(404,'unknown job')
        if j['status'] not in {'done','failed'}: raise HTTPException(409,'job still active')
        del jobs[id]; return {'deleted':True}
