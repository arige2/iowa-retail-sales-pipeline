"""Unit tests for the cleaning rules in src/load_postgres.py (no database needed)."""
import pandas as pd

from load_postgres import SOURCE_COLUMNS, clean_month


def make_row(**changes) -> dict:
    row = {c: "" for c in SOURCE_COLUMNS}
    row.update({
        "invoice_id": "INV-1", "item_no": "100", "ordered_on": "2025-07-01", "store_no": "5000",
        "store_name": "  STORE A ", "county_fips_code": "19153", "county_name": "POLK",
        "pack": "12", "bottle_volume_ml": "750", "state_bottle_cost": "10.00",
        "state_bottle_retail": "15.00", "sales_bottles": "2", "sales_dollars": "30.00",
    })
    row.update(changes)
    return row


def run(rows: list[dict]):
    return clean_month(pd.DataFrame(rows))


def test_clean_row_is_loaded_with_types_and_liters():
    good, rejects, stats = run([make_row()])
    assert stats["loaded"] == 1 and stats["rejected"] == 0
    row = good.iloc[0]
    assert row["store_name"] == "STORE A"
    assert row["sales_bottles"] == 2
    assert row["sales_liters"] == 1.5
    assert not row["is_return"]


def test_exact_duplicates_are_removed():
    _, _, stats = run([make_row(), make_row()])
    assert stats["exact_dups"] == 1
    assert stats["loaded"] == 1


def test_same_key_keeps_first_row():
    good, _, stats = run([make_row(), make_row(sales_bottles="3", sales_dollars="45.00")])
    assert stats["key_dups"] == 1
    assert good.iloc[0]["sales_bottles"] == 2


def test_bad_rows_are_rejected_with_a_reason():
    rows = [
        make_row(invoice_id="A", sales_bottles="0", sales_dollars="0"),
        make_row(invoice_id="B", sales_dollars="-30.00"),
        make_row(invoice_id="", item_no="7"),
        make_row(invoice_id="D", ordered_on="not a date"),
    ]
    good, rejects, stats = run(rows)
    assert stats["rejected"] == 4 and len(good) == 0
    assert set(rejects["reason"]) == {"zero_bottles", "sign_mismatch", "missing_invoice_id", "missing_ordered_on"}


def test_returns_and_flags():
    rows = [
        make_row(invoice_id="R", sales_bottles="-1", sales_dollars="-15.00"),
        make_row(invoice_id="C", county_fips_code="", county_name=""),
        make_row(invoice_id="P", state_bottle_cost="", state_bottle_retail=""),
        make_row(invoice_id="M", sales_dollars="99.00"),
    ]
    good, _, stats = run(rows)
    flags = good.set_index("invoice_id")
    assert flags.loc["R", "is_return"]
    assert flags.loc["C", "flag_missing_county"]
    assert flags.loc["P", "flag_missing_price"] and not flags.loc["P", "flag_dollars_mismatch"]
    assert flags.loc["M", "flag_dollars_mismatch"]
    assert stats["returns"] == 1
