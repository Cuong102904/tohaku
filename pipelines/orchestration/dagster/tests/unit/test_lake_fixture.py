"""LakeFixture names are derived from the run id alone (no stack needed)."""

from support.lake import LakeFixture

RID = "abc123"


def test_namespaces_are_prefixed_per_run():
    lake = LakeFixture(RID, lakekeeper_url="http://unused")
    assert lake.prefix == f"test_{RID}_"
    assert lake.namespaces == (
        f"test_{RID}_raw",
        f"test_{RID}_events",
        f"test_{RID}_core",
        f"test_{RID}_marts",
    )
    assert lake.raw_namespace == f"test_{RID}_raw"
