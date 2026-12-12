"""Validation-only responses and proof that parsing never calls the upstream directory."""
import asyncio

import pytest

from tests.conftest import app_client, csv_rows
from app.upload_limits import MAX_ACTIVE_VALIDATIONS

PATH = "/hospitals/bulk/validate"


@pytest.mark.parametrize("count", [1, 20])
def test_validation_returns_normalized_rows_without_upstream_calls(directory, upload, count):
    response = upload(directory, csv_rows(count), path=PATH)
    assert response.status_code == 200
    assert response.json() == {
        "valid": True, "total_hospitals": count,
        "hospitals": [{"row": i + 1, "name": f"Hospital{i}", "address": "Road", "phone": f"+00{i}"}
                      for i in range(count)],
    }
    assert not directory.calls


def test_validation_reuses_csv_normalization_and_preserves_duplicate_rows(directory, upload):
    content = '\ufeff\n name ,address,phone,extra\n Hôpital 医院 ," Road, Unit 1 ", 00123 ,ignored\n Hôpital 医院 ," Road, Unit 1 ", 00123 ,ignored\n'
    response = upload(directory, content.encode(), path=PATH)
    assert response.status_code == 200
    rows = response.json()["hospitals"]
    assert rows == [{"row": i, "name": "Hôpital 医院", "address": "Road, Unit 1", "phone": "00123"}
                    for i in [1, 2]]
    assert not directory.calls


@pytest.mark.parametrize("content", [b"name,address\nHospital,Road\n", b"name,address,phone\nHospital,Road,\n"])
def test_validation_phone_is_optional(directory, upload, content):
    response = upload(directory, content, path=PATH)
    assert response.status_code == 200
    assert response.json()["hospitals"][0]["phone"] is None
    assert not directory.calls


@pytest.mark.parametrize("content", [
    b"", b"name,address\n", b"name,phone\nHospital,123\n",
    b"name,name,address\nA,B,Road\n", b"name,address\nA,Road,extra\n",
    b'name,address\n"Hospital,Road\n', b"name,address\nA,   \n",
    b"name,address\nA,\xff\n", b"name,address\nA,Ro\x00ad\n", csv_rows(21),
])
def test_invalid_validation_uploads_make_no_upstream_calls(directory, upload, content):
    response = upload(directory, content, path=PATH)
    assert response.status_code == 422
    assert response.json()["detail"][0]["type"] == "value_error.csv"
    assert not directory.calls


def test_validation_error_has_the_same_row_location_as_bulk_creation(directory, upload):
    content = b"name,address\nGood,Road\nBad,\n"
    validation = upload(directory, content, path=PATH)
    creation = upload(directory, content)
    assert validation.status_code == creation.status_code == 422
    assert validation.json() == creation.json()
    assert validation.json()["detail"][0]["loc"] == ["body", "file", "row", 2]
    assert not directory.calls


def test_missing_validation_file_and_repeated_errors_release_capacity(directory):
    async def scenario():
        async with app_client(directory) as client:
            for _ in range(MAX_ACTIVE_VALIDATIONS + 1):
                assert (await client.post(PATH)).status_code == 422
                response = await client.post(PATH, files={"file": ("bad.csv", b"name,address\nBad,\n")})
                assert response.status_code == 422
            assert (await client.post(PATH, files={"file": ("good.csv", csv_rows(1))})).status_code == 200
    asyncio.run(scenario())
    assert not directory.calls


def test_validation_is_documented_with_the_shared_upload_errors(directory):
    async def scenario():
        async with app_client(directory) as client:
            schema = (await client.get("/openapi.json")).json()
        operation = schema["paths"][PATH]["post"]
        assert set(operation["responses"]) >= {"200", "400", "413", "422", "503"}
        assert operation["responses"]["200"]["content"]["application/json"]["schema"]["$ref"].endswith("/CSVValidationReport")
    asyncio.run(scenario())
    assert not directory.calls
