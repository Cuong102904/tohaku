from tohaku_cdc.status import lsn_value
from tohaku_cdc.settings import CdcError
import pytest

def test_lsn_comparison(): assert lsn_value("1/0") > lsn_value("0/FFFFFFFF")
def test_invalid_lsn():
    with pytest.raises(CdcError): lsn_value("unknown")

from tohaku_cdc.settings import Settings, ConnectorStatus
from tohaku_cdc.connect_api import ConnectClient
from tohaku_cdc.status import read_status,wait_ready
import httpx

def test_missing_metrics_never_ready(tmp_path):
    api=ConnectClient("http://connect:8083",httpx.Client(transport=httpx.MockTransport(lambda r:httpx.Response(200,json={"connector":{"state":"RUNNING"},"tasks":[{"state":"RUNNING"}]}))))
    s=read_status(Settings("source",5432,"p_test","cdc",tmp_path/"secret"),api)
    assert s.caught_up is None and s.reason

def test_wait_ready_uses_fixed_target_and_all_signals(tmp_path,monkeypatch):
    from tohaku_cdc import status
    settings=Settings("source",5432,"p_test","cdc",tmp_path/"secret")
    monkeypatch.setattr(status,"_source_progress",lambda s:{"target":"0/10"})
    calls=[]
    def read(s,api,target):
        calls.append(target)
        return ConnectorStatus("RUNNING",("RUNNING",),False,True,0,True,None)
    monkeypatch.setattr(status,"_read_status",read)
    assert wait_ready(settings,None,1).caught_up
    assert calls==["0/10"]

def test_live_metrics_and_slot_progress(tmp_path,monkeypatch):
    from tohaku_cdc import status
    settings=Settings("source",5432,"p_test","cdc",tmp_path/"secret")
    metrics='tohaku_cdc_snapshot_running{server="tohaku.oltp"} 0\ntohaku_cdc_stream_connected{server="tohaku.oltp"} 1\ntohaku_cdc_source_lag_seconds{server="tohaku.oltp"} 0.2\n'
    def handler(r):
        if r.url.port==9404: return httpx.Response(200,text=metrics)
        return httpx.Response(200,json={"connector":{"state":"RUNNING"},"tasks":[{"state":"RUNNING"}]})
    api=ConnectClient("http://connect:8083",httpx.Client(transport=httpx.MockTransport(handler)))
    monkeypatch.setattr(status,"_source_progress",lambda s:{"target":"0/10","confirmed":"0/F","active":True})
    assert read_status(settings,api).caught_up is False
    monkeypatch.setattr(status,"_source_progress",lambda s:{"target":"0/10","confirmed":"0/10","active":True})
    result=read_status(settings,api)
    assert result.reason is None and result.caught_up is True and result.source_lag_ms==200
