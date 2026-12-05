from datetime import date

from tohaku_sim.world.calendar import HOLIDAYS, is_business_day
from tohaku_sim.world.mcc import parse_mcc_codes_csv


def test_parse_mcc_preserves_leading_zero_and_fallback_description_and_group():
    raw = (
        "mcc,edited_description,combined_description,usda_description,irs_description,irs_reportable\n"
        '0742,"Veterinary Services","Veterinary Services","","",Yes\n'
        '5399,"","Misc General Merchandise","Misc General Merchandise","",Yes\n'
        '9999,"","","","Unknown Custom Code",No\n'
    ).encode("utf-8")
    rows = {r.mcc: r for r in parse_mcc_codes_csv(raw)}
    assert "0742" in rows
    assert rows["0742"].description == "Veterinary Services"
    assert rows["0742"].mcc_group == "other"
    assert rows["5399"].description == "Misc General Merchandise"
    assert rows["5399"].mcc_group == "retail"
    assert rows["9999"].description == "Unknown Custom Code"
    assert rows["9999"].mcc_group == "other"
    assert rows["0742"].data_origin == "real"


def test_calendar_covers_2027_holidays():
    assert date(2027, 1, 1) in HOLIDAYS
    assert date(2027, 2, 6) in HOLIDAYS
    assert not is_business_day(date(2027, 1, 1))
