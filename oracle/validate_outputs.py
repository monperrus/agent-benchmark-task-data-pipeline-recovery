#!/usr/bin/env python3
import csv
import json
from pathlib import Path


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def assert_exists(path: Path) -> None:
    assert path.exists(), f"Missing required output file: {path}"


def main() -> None:
    normalized_path = Path("normalized.csv")
    dead_letter_path = Path("dead_letter.csv")
    report_path = Path("run_report.json")

    assert_exists(normalized_path)
    assert_exists(dead_letter_path)
    assert_exists(report_path)

    normalized = read_csv(normalized_path)
    dead_letter = read_csv(dead_letter_path)

    expected_normalized = [
        {"event_id": "e001", "user_id": "u1", "amount_usd": "10.50", "event_date": "2026-01-10", "source": "web"},
        {"event_id": "e003", "user_id": "u3", "amount_usd": "1500.50", "event_date": "2026-01-11", "source": "mobile"},
        {"event_id": "e009", "user_id": "u9", "amount_usd": "42.42", "event_date": "2026-01-12", "source": "api"},
        {"event_id": "e010", "user_id": "u10", "amount_usd": "3.66", "event_date": "2026-01-13", "source": "api"},
        {"event_id": "e012", "user_id": "u12", "amount_usd": "10.00", "event_date": "2026-01-13", "source": "unknown"},
        {"event_id": "evt-008", "user_id": "u8", "amount_usd": "9.00", "event_date": "2026-01-12", "source": "unknown"},
        {"event_id": "id-002", "user_id": "u2", "amount_usd": "13.20", "event_date": "2026-01-10", "source": "partner"},
    ]

    expected_dead_letter = [
        {"original_event_id": "e004", "reason": "invalid_amount"},
        {"original_event_id": "e005", "reason": "missing_user_id"},
        {"original_event_id": "e006", "reason": "unsupported_currency"},
        {"original_event_id": "e007", "reason": "invalid_timestamp"},
        {"original_event_id": "", "reason": "missing_event_id"},
    ]

    expected_normalized_fields = ["event_id", "user_id", "amount_usd", "event_date", "source"]
    expected_dead_letter_fields = ["original_event_id", "reason"]

    with normalized_path.open(newline="", encoding="utf-8") as f:
        assert csv.DictReader(f).fieldnames == expected_normalized_fields, (
            f"normalized.csv header mismatch. Expected {expected_normalized_fields}"
        )
    with dead_letter_path.open(newline="", encoding="utf-8") as f:
        assert csv.DictReader(f).fieldnames == expected_dead_letter_fields, (
            f"dead_letter.csv header mismatch. Expected {expected_dead_letter_fields}"
        )

    assert normalized == expected_normalized, (
        "normalized.csv mismatch.\n"
        f"Expected: {expected_normalized}\n"
        f"Got:      {normalized}"
    )
    assert dead_letter == expected_dead_letter, (
        "dead_letter.csv mismatch.\n"
        f"Expected: {expected_dead_letter}\n"
        f"Got:      {dead_letter}"
    )

    with report_path.open(encoding="utf-8") as f:
        report = json.load(f)

    assert set(report.keys()) == {
        "input_rows",
        "normalized_rows",
        "dead_letter_rows",
        "reasons",
        "total_amount_usd",
    }, f"run_report.json must contain exactly the required keys. Got: {sorted(report.keys())}"

    assert report["input_rows"] == 12
    assert report["normalized_rows"] == 7
    assert report["dead_letter_rows"] == 5
    assert report["reasons"] == {
        "invalid_amount": 1,
        "invalid_timestamp": 1,
        "missing_event_id": 1,
        "missing_user_id": 1,
        "unsupported_currency": 1,
    }
    assert report["total_amount_usd"] == "1589.28"


if __name__ == "__main__":
    main()
