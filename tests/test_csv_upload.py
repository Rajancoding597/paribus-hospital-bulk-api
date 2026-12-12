"""Pure parser boundary cases; no HTTP or hospital records are involved."""
import pytest

from app.csv_upload import MAX_FILE_BYTES, InvalidCSV, parse_csv
from tests.conftest import csv_rows


@pytest.mark.parametrize("count", [1, 20])
def test_allowed_row_counts(count):
    assert len(parse_csv(csv_rows(count))) == count


def test_normalization_quotes_unicode_bom_blank_lines_extra_columns_and_phone():
    content = '\ufeff\n name , address ,phone,extra\r\n\r\n Hôpital 医院 ," Road, Unit 1 ", +00123 ,ignored\r\nSecond,Street,,ignored\r\n'
    rows = parse_csv(content.encode())
    assert [(r.row, r.name, r.address, r.phone) for r in rows] == [
        (1, "Hôpital 医院", "Road, Unit 1", "+00123"), (2, "Second", "Street", None),
    ]


def test_phone_is_optional_and_duplicate_rows_are_preserved():
    rows = parse_csv(b"name,address\nHospital,Road\nHospital,Road\n")
    assert len(rows) == 2 and all(row.phone is None for row in rows)


def test_leading_zero_phone_is_not_coerced():
    assert parse_csv(b"name,address,phone\nHospital,Road,001234\n")[0].phone == "001234"


@pytest.mark.parametrize("content", [
    b"", b"\xef\xbb\xbf", b"\n\n", b"name,address\n", b"name,phone\nA,123\n",
    b"address\nRoad\n", b"name,name,address\nA,B,Road\n", b"name,address,\nA,Road,x\n",
    b"name,address\nA,Road,extra\n", b"name,address,phone\nA,Road\n",
    b'name,address\n"Hospital,Road\n', b'name,address\n"Hospital"bad,Road\n',
    b"name,address\n,Road\n", b"name,address\nA,   \n", b"name,address\n   ,Road\n",
    b"name,address\n,\n", b"name,address\nA,\xff\n", b"name,address\nA,Ro\x00ad\n",
    csv_rows(21),
])
def test_invalid_files(content):
    with pytest.raises(InvalidCSV):
        parse_csv(content)


def test_size_limit():
    with pytest.raises(InvalidCSV, match="1 MiB"):
        parse_csv(b"x" * (MAX_FILE_BYTES + 1))
