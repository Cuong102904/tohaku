from dataclasses import replace
from pathlib import Path
import pytest
from support import TestContext, validate_handoff
from tohaku_cdc.settings import Settings, CdcError

def settings():
    return Settings("source",5432,"payments_test","reader",Path("secret"),test_run_id="abc",connector_name="tohaku-payments-cdc-abc",slot_name="tohaku_payments_cdc_abc",publication_name="tohaku_payments_pub_abc",topic_prefix="tohaku.oltp.abc")

def test_safe_namespace():
    TestContext(settings(),"abc").assert_safe()

@pytest.mark.parametrize("field,value", [("source_database","dev"),("test_run_id","other"),("topic_prefix","tohaku.oltp"),("slot_name","other"),("publication_name","other"),("connector_name","other")])
def test_unsafe_namespace(field,value):
    with pytest.raises(CdcError): TestContext(replace(settings(),**{field:value}),"abc").assert_safe()

def test_long_run_rejected():
    with pytest.raises(CdcError): TestContext(settings(),"a"*25).assert_safe()

def test_handoff_missing_or_mismatch(tmp_path):
    with pytest.raises(CdcError,match="handoff"): validate_handoff(settings(),None)
    file=tmp_path/"handoff.json"
    file.write_text('{"host":"wrong","port":5432,"database":"payments_test","system_identifier":"1"}')
    with pytest.raises(CdcError,match="handoff"): validate_handoff(settings(),file)


def test_mutation_requires_verified_handoff():
    context=TestContext(settings(),"abc")
    with pytest.raises(CdcError,match="verified"):
        context.insert_pair("abc_p","abc_m")

def test_cleanup_deletes_only_owned_keys():
    context=TestContext(settings(),"abc")
    context.verified=True
    class DB:
        def __init__(self): self.calls=[]
        def execute(self,query,args=None): self.calls.append((str(query),args)); return self
        def fetchone(self): return None
    context.db=DB()
    context.owned={("abc_p","abc_m")}
    deleted=[]
    context.delete_pair=lambda *key: deleted.append(key)
    context.cleanup()
    assert deleted==[("abc_p","abc_m")]
    assert all("TRUNCATE" not in query and "DROP DATABASE" not in query for query,_ in context.db.calls)

def test_wrapper_blocks_before_docker_without_handoff():
    import os, subprocess
    wrapper=Path(__file__).parents[2]/"scripts/test-stack.sh"
    env={k:v for k,v in os.environ.items() if k!="TOHAKU_SOURCE_HANDOFF_FILE"}
    result=subprocess.run(["bash",str(wrapper),"source"],env=env,capture_output=True,text=True)
    assert result.returncode==3 and "BLOCKED" in result.stderr
