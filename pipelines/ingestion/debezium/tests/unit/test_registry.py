import httpx
import pytest

from tohaku_cdc import registry
from tohaku_cdc.settings import CdcError


class Fake:
    """Registry stand-in recording requests; modes: global and per-subject override."""

    def __init__(self, level="FULL_TRANSITIVE", down=False):
        self.level, self.overrides, self.calls, self.down = level, {}, [], down

    def __call__(self, request: httpx.Request) -> httpx.Response:
        if self.down:
            raise httpx.ConnectError("refused http://registry:8080")
        path = request.url.path
        self.calls.append((request.method, path, request.content.decode()))
        if path == "/apis/ccompat/v7/subjects":
            return httpx.Response(200, json=getattr(self, "subjects", []))
        if path == "/apis/ccompat/v7/config":
            if request.method == "PUT":
                self.level = httpx.Response(200, content=request.content).json()["compatibility"]
            return httpx.Response(
                200, json={"compatibilityLevel": self.level, "compatibility": self.level}
            )
        if path.startswith("/apis/ccompat/v7/config/"):
            subject = path.rsplit("/", 1)[1]
            if request.method == "PUT":
                self.overrides[subject] = httpx.Response(200, content=request.content).json()[
                    "compatibility"
                ]
            return httpx.Response(
                200, json={"compatibilityLevel": self.overrides.get(subject, self.level)}
            )
        if request.method == "DELETE" and path.endswith("/rules/COMPATIBILITY"):
            subject = path.split("/artifacts/")[1].split("/")[0]
            return httpx.Response(204) if self.overrides.pop(subject, None) else httpx.Response(404)
        return httpx.Response(200, json={})


def client(fake):
    return httpx.Client(base_url="http://registry:8080", transport=httpx.MockTransport(fake))


def test_ensure_global_mode_is_idempotent():
    fake = Fake(level="NONE")
    registry.ensure_global_mode(client(fake))
    registry.ensure_global_mode(client(fake))
    puts = [c for c in fake.calls if c[0] == "PUT"]
    assert len(puts) == 1 and '"FULL_TRANSITIVE"' in puts[0][2] and fake.level == "FULL_TRANSITIVE"


def test_check_registry_ok():
    check = registry.check_registry(client(Fake()))
    assert check.ok and check.code == "REGISTRY"


def test_check_registry_fails_when_mode_not_full_transitive():
    check = registry.check_registry(client(Fake(level="NONE")))
    assert not check.ok and "FULL_TRANSITIVE" in check.message


def test_check_registry_fails_when_unreachable():
    check = registry.check_registry(client(Fake(down=True)))
    assert not check.ok and "registry:8080" not in check.message


def test_unreachable_is_dependency_error():
    with pytest.raises(CdcError) as error:
        registry.global_mode(client(Fake(down=True)))
    assert error.value.code == "DEPENDENCY" and "registry:8080" not in error.value.public_message


def test_effective_mode_defaults_to_global():
    fake = Fake(level="FULL_TRANSITIVE")
    registry.set_subject_mode(client(fake), "t.Value", "NONE")
    assert registry.effective_mode(client(fake), "t.Value") == "NONE"
    assert registry.effective_mode(client(fake), "other") == "FULL_TRANSITIVE"


def test_clear_override_uses_native_api():
    fake = Fake()
    registry.set_subject_mode(client(fake), "t.Value", "NONE")
    registry.clear_subject_override(client(fake), "t.Value")
    assert (
        "DELETE",
        "/apis/registry/v3/groups/default/artifacts/t.Value/rules/COMPATIBILITY",
        "",
    ) in fake.calls
    assert not any(m == "DELETE" and "/ccompat/" in p for m, p, _ in fake.calls)
    assert registry.effective_mode(client(fake), "t.Value") == "FULL_TRANSITIVE"
    registry.clear_subject_override(client(fake), "t.Value")  # already clear: no error


class Versioned(Fake):
    """Fake that also answers the native version search used for backup metadata."""

    def __init__(self, max_id=10, count=4, **kw):
        super().__init__(**kw)
        self.max_id, self.count = max_id, count

    def __call__(self, request):
        if request.url.path == "/apis/registry/v3/search/versions":
            versions = [{"globalId": self.max_id, "contentId": self.max_id}] if self.count else []
            return httpx.Response(200, json={"count": self.count, "versions": versions})
        return super().__call__(request)


def test_registry_stats_reads_newest_global_id_and_count():
    assert registry.registry_stats(client(Versioned(max_id=12, count=5))) == (12, 5)
    assert registry.registry_stats(client(Versioned(count=0))) == (0, 0)


def test_backup_meta_roundtrip(tmp_path):
    meta = tmp_path / "dump.sql.meta.json"
    registry.write_backup_meta(client(Versioned(max_id=10, count=4)), meta)
    data = registry.read_backup_meta(meta)
    assert data["max_id"] == 10 and data["versions"] == 4 and data["taken_at"]


def test_stale_backup_detected(tmp_path):
    meta = tmp_path / "dump.sql.meta.json"
    registry.write_backup_meta(client(Versioned(max_id=10)), meta)
    assert not registry.backup_is_stale(client(Versioned(max_id=10)), meta)
    assert registry.backup_is_stale(client(Versioned(max_id=12)), meta)


def test_unreadable_backup_meta_is_config_error(tmp_path):
    (tmp_path / "bad.json").write_text("{")
    with pytest.raises(CdcError) as error:
        registry.read_backup_meta(tmp_path / "bad.json")
    assert error.value.code == "CONFIG"
    with pytest.raises(CdcError):
        registry.read_backup_meta(tmp_path / "missing.json")


def test_missing_schema_ids_are_reported():
    class Ids(Fake):
        def __call__(self, request):
            if request.url.path.startswith("/apis/ccompat/v7/schemas/ids/"):
                return httpx.Response(
                    200 if request.url.path.endswith(("/1", "/3")) else 404, json={}
                )
            return super().__call__(request)

    assert registry.missing_schema_ids(client(Ids()), {1, 2, 3, 4}) == [2, 4]


def test_check_registry_fails_when_a_subject_override_weakens_the_mode():
    """Important: a NONE override left behind after the runbook must keep preflight red."""
    fake = Fake()
    fake.subjects = [
        "tohaku.oltp.public.payment_intent-key",
        "tohaku.oltp.public.payment_intent.Value",
        "other.prefix.t-value",
    ]
    registry.set_subject_mode(client(fake), "tohaku.oltp.public.payment_intent.Value", "NONE")
    check = registry.check_registry(client(fake), "tohaku.oltp")
    assert not check.ok and "payment_intent.Value" in check.message
    registry.clear_subject_override(client(fake), "tohaku.oltp.public.payment_intent.Value")
    assert registry.check_registry(client(fake), "tohaku.oltp").ok


def test_check_registry_ignores_overrides_outside_the_connector_prefix():
    fake = Fake()
    fake.subjects = ["tohaku.oltp.public.payment_intent.Value", "unrelated.topic-value"]
    registry.set_subject_mode(client(fake), "unrelated.topic-value", "NONE")
    assert registry.check_registry(client(fake), "tohaku.oltp").ok


def test_check_registry_covers_the_shared_envelope_subjects():
    fake = Fake()
    fake.subjects = ["io.debezium.connector.postgresql.Source", "event.block"]
    registry.set_subject_mode(client(fake), "event.block", "NONE")
    assert not registry.check_registry(client(fake), "tohaku.oltp").ok
