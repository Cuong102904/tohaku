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
        if path == "/apis/ccompat/v7/config":
            if request.method == "PUT":
                self.level = httpx.Response(200, content=request.content).json()["compatibility"]
            return httpx.Response(200, json={"compatibilityLevel": self.level, "compatibility": self.level})
        if path.startswith("/apis/ccompat/v7/config/"):
            subject = path.rsplit("/", 1)[1]
            if request.method == "PUT":
                self.overrides[subject] = httpx.Response(200, content=request.content).json()["compatibility"]
            return httpx.Response(200, json={"compatibilityLevel": self.overrides.get(subject, self.level)})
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
    assert ("DELETE", "/apis/registry/v3/groups/default/artifacts/t.Value/rules/COMPATIBILITY", "") in fake.calls
    assert not any(m == "DELETE" and "/ccompat/" in p for m, p, _ in fake.calls)
    assert registry.effective_mode(client(fake), "t.Value") == "FULL_TRANSITIVE"
    registry.clear_subject_override(client(fake), "t.Value")   # already clear: no error
