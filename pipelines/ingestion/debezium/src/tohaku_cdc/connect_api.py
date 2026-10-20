"""Bounded Connect REST protocol; never expose server bodies or stack traces."""
import time
from urllib.parse import quote
import httpx
from .settings import CdcError, ConnectorStatus

def remaining_time(deadline, maximum=10):
    remaining=maximum if deadline is None else min(maximum,deadline-time.monotonic())
    if remaining<=0: raise CdcError("TIMEOUT","Connector readiness deadline exceeded")
    return remaining

class ConnectClient:
    def __init__(self, base_url: str, client: httpx.Client):
        self.base_url=base_url.rstrip("/")
        self.client=client

    def _request(self, method, path, *, deadline=None, **kwargs):
        deadline=min(deadline,time.monotonic()+30) if deadline is not None else time.monotonic()+30
        while True:
            try:
                response=self.client.request(method,self.base_url+path,timeout=remaining_time(deadline),**kwargs)
            except httpx.HTTPError:
                remaining_time(deadline)
                raise CdcError("DEPENDENCY","Connect API unavailable; mutation outcome may be unknown") from None
            if response.status_code!=409:
                return response
            if time.monotonic()>=deadline:
                raise CdcError("TIMEOUT","Connect rebalance retry deadline exceeded")
            time.sleep(min(.5,max(0,deadline-time.monotonic())))

    def _json(self,response):
        try:
            response.raise_for_status()
            return response.json()
        except (httpx.HTTPError,ValueError):
            raise CdcError("DEPENDENCY","Invalid Connect API response") from None

    def validate(self,config):
        data=self._json(self._request("PUT","/connector-plugins/"+quote(config["connector.class"],safe="")+"/config/validate",json=config))
        try:
            errors=any(item["value"].get("errors") for item in data["configs"]) or data.get("error_count",0)>0
        except (KeyError,TypeError,AttributeError):
            raise CdcError("DEPENDENCY","Invalid Connect validation response") from None
        return ["Connector configuration validation failed"] if errors else []

    def get_config(self,name):
        response=self._request("GET","/connectors/"+quote(name,safe="")+"/config")
        if response.status_code==404: return None
        data=self._json(response)
        if not isinstance(data,dict) or not all(isinstance(k,str) and isinstance(v,str) for k,v in data.items()):
            raise CdcError("DEPENDENCY","Invalid Connect configuration response")
        return data

    def put_config(self,name,config):
        response=self._request("PUT","/connectors/"+quote(name,safe="")+"/config",json=config)
        if not response.is_success: raise CdcError("DEPENDENCY","Connect configuration update failed")

    def get_status(self,name,*,deadline=None):
        data=self._json(self._request("GET","/connectors/"+quote(name,safe="")+"/status",deadline=deadline))
        try:
            state=data["connector"]["state"]
            tasks=tuple(t["state"] for t in data["tasks"])
            if not isinstance(state,str) or not all(isinstance(t,str) for t in tasks): raise TypeError()
        except (KeyError,TypeError):
            raise CdcError("DEPENDENCY","Invalid Connect status response") from None
        running=state=="RUNNING" and bool(tasks) and all(t=="RUNNING" for t in tasks)
        return ConnectorStatus(state,tasks,None,None,None,None,None if running else "Connector or task is not RUNNING")
