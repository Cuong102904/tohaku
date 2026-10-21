import json

import httpx

from tohaku_cdc import cli


def test_registry_meta_and_freshness_commands(monkeypatch, tmp_path, capsys):
    state = {"max": 10}

    def handler(request):
        return httpx.Response(
            200,
            json={"count": 3, "versions": [{"globalId": state["max"], "contentId": state["max"]}]},
        )

    real = httpx.Client
    monkeypatch.setattr(
        httpx, "Client", lambda **kw: real(transport=httpx.MockTransport(handler), **kw)
    )
    monkeypatch.setenv("TOHAKU_REGISTRY_URL", "http://registry:8080")
    meta = tmp_path / "b.meta.json"
    assert cli.main(["registry-meta", "--output", str(meta)]) == 0
    assert json.loads(meta.read_text())["max_id"] == 10
    assert cli.main(["registry-freshness", "--meta", str(meta)]) == 0
    state["max"] = 11
    assert cli.main(["registry-freshness", "--meta", str(meta)]) == 2
    assert "STALE" in capsys.readouterr().out
    meta.write_text("{")
    assert cli.main(["registry-freshness", "--meta", str(meta)]) == 2
