from tohaku_sim.checks.summary import md_table


def test_md_table():
    assert md_table(["a", "b"], [[1, "x"], [2, "y"]]) == "| a | b |\n|---|---|\n| 1 | x |\n| 2 | y |"


def test_md_table_formats_floats():
    assert md_table(["share"], [[0.123456]]) == "| share |\n|---|\n| 0.1235 |"
