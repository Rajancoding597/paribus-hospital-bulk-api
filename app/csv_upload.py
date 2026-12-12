"""Shared, side-effect-free CSV boundary for validation and hospital creation."""
import csv
import io

from app.models import HospitalRow

MAX_FILE_BYTES = 1024 * 1024
MAX_HOSPITALS = 20


class InvalidCSV(ValueError):
    """Carry a readable validation error and an optional data-record number."""
    def __init__(self, message: str, row: int | None = None):
        """Keep structured row context so both upload routes report the same error."""
        self.detail = {"message": message, "row": row}
        super().__init__(message)


def parse_csv(content: bytes) -> list[HospitalRow]:
    """Normalize a complete UTF-8 CSV or reject it before any upstream mutation is possible."""
    if len(content) > MAX_FILE_BYTES:
        raise InvalidCSV("File content exceeds 1 MiB.")
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise InvalidCSV("CSV must use UTF-8 encoding.") from exc
    if "\x00" in text:
        raise InvalidCSV("CSV contains a NUL character.")
    try:
        reader = csv.reader(io.StringIO(text, newline=""), strict=True)
        headers = next((record for record in reader if record), None)
        if headers is None:
            raise InvalidCSV("CSV is empty; a header and 1–20 hospitals are required.")
        headers = [header.strip() for header in headers]
        if any(not header for header in headers) or len(set(headers)) != len(headers):
            raise InvalidCSV("Column headers must be nonempty and unique.")
        if not {"name", "address"}.issubset(headers):
            raise InvalidCSV("Required column headers: name,address. The phone column is optional.")
        rows = []
        for record in reader:
            if not record:
                continue
            # Data-record numbers stay stable even when the file has blank lines.
            row_number = len(rows) + 1
            if row_number > MAX_HOSPITALS:
                raise InvalidCSV("A CSV may contain at most 20 hospitals.", row_number)
            if len(record) != len(headers):
                raise InvalidCSV("Row has a different number of fields than the header.", row_number)
            values = dict(zip(headers, (value.strip() for value in record)))
            if not values["name"] or not values["address"]:
                raise InvalidCSV("Name and address must not be empty or whitespace only.", row_number)
            rows.append(HospitalRow(row_number, values["name"], values["address"], values.get("phone") or None))
        if not rows:
            raise InvalidCSV("CSV must contain at least one hospital.")
        return rows
    except csv.Error as exc:
        raise InvalidCSV("Malformed CSV: " + str(exc)) from exc
