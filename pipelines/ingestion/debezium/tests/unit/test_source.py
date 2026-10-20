from tohaku_cdc.source import evaluate_source
from tohaku_cdc.policy import ColumnPolicy, ColumnRule
import pytest
POLICY = ColumnPolicy({"public.payment_intent": (ColumnRule("id", "integer", False, True, "key"),)}, {"public.payment_intent": ("id",)})
def valid():
    return dict(version=170011,encoding="UTF8",recovery=False,wal_level="logical",plugins="pgoutput",slots=4,senders=4,slot_count=0,sender_count=0,wal_budget="1GB",columns=POLICY.tables,keys=POLICY.keys,identities={"public.payment_intent":"f"},privileges=True,publication=True,heartbeat=True,slot=True,slot_compatible=True,lsn="0/123")
@pytest.mark.parametrize("field,value,code",[("version",170010,"VERSION"),("wal_level","replica","WAL_LEVEL"),("plugins","other","PGOUTPUT"),("keys",{},"PRIMARY_KEY"),("slot_compatible",False,"SLOT_OWNERSHIP"),("privileges",False,"PRIVILEGES"),("slots",0,"SLOT_CAPACITY"),("senders",0,"SENDER_CAPACITY")])
def test_invalid(field,value,code):
    state=valid(); state[field]=value
    assert any(c.code==code and not c.ok for c in evaluate_source(state,POLICY,phase="ready").checks)
def test_prepare():
    state=valid();state.update(publication=False,slot=False,heartbeat=False,privileges=False,identities={})
    assert evaluate_source(state,POLICY,phase="prepare").ok
    assert not evaluate_source(state,POLICY,phase="ready").ok
@pytest.mark.parametrize("kind",["bytea","jsonb"])
def test_new_column(kind):
    state=valid();state["columns"]={"public.payment_intent":POLICY.tables["public.payment_intent"]+(ColumnRule("new",kind,True,False,"unknown"),)}
    assert not evaluate_source(state,POLICY,phase="prepare").ok

from dataclasses import replace
from pathlib import Path
from tohaku_cdc.settings import Settings, CdcError
from tohaku_cdc import bootstrap, source

def test_connection_uses_admin_before_runtime_exists(monkeypatch,tmp_path):
    password=tmp_path/"admin";password.write_text("admin-secret\n")
    settings=Settings("source",5432,"payments_test",'cdc"user',tmp_path/"missing-runtime",admin_user="admin",admin_password_file=password)
    captured={}
    monkeypatch.setattr(source.psycopg,"connect",lambda **kw:captured.update(kw))
    source.connect_source(settings,admin=True)
    assert captured["user"]=="admin" and captured["password"]=="admin-secret"

def test_connection_error_redacted(monkeypatch,tmp_path):
    password=tmp_path/"pw";password.write_text("secret")
    settings=Settings("source",5432,"payments_test","cdc",password)
    def fail(*a,**kw):raise source.psycopg.OperationalError("password=secret")
    monkeypatch.setattr(source,"connect_source",fail)
    with pytest.raises(CdcError) as caught:source.inspect_source(settings,POLICY,phase="ready")
    assert caught.value.code=="DEPENDENCY" and "secret" not in str(caught.value)

def test_bootstrap_rejects_schema_before_ddl(monkeypatch,tmp_path):
    class Connection:
        calls=[]
        def __enter__(self):return self
        def __exit__(self,*a):pass
        def execute(self,q,args=None):self.calls.append(q)
    conn=Connection()
    settings=Settings("source",5432,"payments_test",'cdc"user',tmp_path/"pw")
    state=valid();state["columns"]={}
    monkeypatch.setattr(bootstrap,"connect_source",lambda *a,**k:conn)
    monkeypatch.setattr(bootstrap,"inspect_connection",lambda *a,**k:source.evaluate_source(state,POLICY,phase="prepare"))
    assert not bootstrap.bootstrap_source(settings,POLICY).ok
    assert len(conn.calls)==1 and "pg_advisory_lock" in conn.calls[0]

def test_quote_identifiers_are_literal():
    from psycopg import sql
    assert sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(sql.Identifier("public",'a";DROP TABLE x;--')).as_string()=='ALTER TABLE "public"."a"";DROP TABLE x;--" REPLICA IDENTITY FULL'
