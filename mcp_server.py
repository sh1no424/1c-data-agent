import os, time
import httpx
from mcp.server.fastmcp import FastMCP
mcp = FastMCP('1c-reports')

def request(method, path, **kwargs):
    url=os.getenv('CONNECTOR_URL','http://127.0.0.1:8765').rstrip('/')
    token=os.environ['CONNECTOR_AGENT_TOKEN']
    with httpx.Client(timeout=15, headers={'Authorization':'Bearer '+token}) as c:
        r=c.request(method,url+path,**kwargs); r.raise_for_status(); return r.json()

def run(action, args):
    job=request('POST','/agent/jobs',json={'action':action,'args':args}); id=job['job_id']
    until=time.monotonic()+55
    while time.monotonic()<until:
        job=request('GET',f'/agent/jobs/{id}')
        if job['status'] in ('done','failed'): return job
        time.sleep(1)
    return {'job_id':id,'status':'pending','message':'Call get_job_status later; do not submit a duplicate.'}

#Чекнуть 1ску 
@mcp.tool()
def ping() -> dict:
    return run('ping',{})

#Получить список очтетов
@mcp.tool()
def list_reports() -> dict:
    return run('list_reports',{})

#изучение структуры отчёта
@mcp.tool()
def describe_report(report: str) -> dict:
    return run('describe_report',{'report':report})

#формирование отчёта
@mcp.tool()
def execute_report(report: str, date_to: str, date_from: str | None = None) -> dict:
    return run('execute_report',{'report':report,'date_to':date_to,'date_from':date_from})

#проверка состояния задачи
@mcp.tool()
def get_job_status(job_id: str) -> dict:
    return request('GET',f'/agent/jobs/{job_id}')

#получение данных отчёта
@mcp.tool()
def get_report_rows(result_id: str, offset: int=0, limit: int=20) -> dict:
    return request('GET',f'/agent/jobs/{result_id}/rows',params={'offset':offset,'limit':limit})

if __name__=='__main__': mcp.run(transport='stdio')
