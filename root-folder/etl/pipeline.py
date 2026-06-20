#!/usr/bin/env python3
"""
Hardened ETL pipeline that handles schema drift and bad rows.

Features:
- Maps event_id from 'event_id' or fallback 'id'
- Maps user_id from 'user_id' or fallback 'userId'
- Parses amount from 'amount_cents' (preferred, in cents) or fallback 'amount'
- Converts currency to USD using fixed rates
- Parses timestamp from 'created_at' or fallback 'ts'
- Handles bad rows with dead-letter queue
- Outputs sorted normalized data and run report
"""

import csv
import json
import os
import re
from datetime import datetime


# Currency conversion rates to USD
# Interpretation: 1 unit of foreign currency = rate USD
CURRENCY_RATES = {
    "USD": 1.0,
    "EUR": 1.1,
    "GBP": 1.25,
}


def get_event_id(row):
    """Get event_id from 'event_id' or fallback 'id'."""
    event_id = row.get("event_id", "").strip()
    if event_id:
        return event_id
    return row.get("id", "").strip()


def get_user_id(row):
    """Get user_id from 'user_id' or fallback 'userId'."""
    user_id = row.get("user_id", "").strip()
    if user_id:
        return user_id
    return row.get("userId", "").strip()


def parse_amount(row):
    """
    Parse amount from 'amount_cents' (preferred, in cents) or fallback 'amount'.
    Returns (amount_usd, error) tuple.
    """
    currency = row.get("currency", "").strip().upper()
    if not currency:
        currency = "USD"

    # Try amount_cents first (preferred)
    amount_cents_str = row.get("amount_cents", "").strip()
    if amount_cents_str:
        try:
            amount_cents = int(amount_cents_str)
            amount = amount_cents / 100.0
            return convert_to_usd(amount, currency)
        except (ValueError, TypeError):
            pass

    # Fallback to amount field
    amount_str = row.get("amount", "").strip()
    if not amount_str:
        return None, "invalid_amount"

    # Clean the amount string - remove $, commas, and extra spaces
    cleaned = amount_str.replace("$", "").replace(",", "").strip()
    try:
        amount = float(cleaned)
        return convert_to_usd(amount, currency)
    except (ValueError, TypeError):
        return None, "invalid_amount"


def convert_to_usd(amount, currency):
    """Convert amount to USD using fixed rates.
    
    Rates are interpreted as: 1 unit of foreign currency = rate USD
    So USD=1.0, EUR=1.1 means 1 EUR = 1.1 USD
    """
    currency = currency.upper() if currency else "USD"

    if currency not in CURRENCY_RATES:
        return None, "unsupported_currency"

    rate = CURRENCY_RATES[currency]
    amount_usd = amount * rate  # Multiply by rate to convert to USD
    return round(amount_usd, 2), None


def parse_timestamp(row):
    """
    Parse event timestamp from 'created_at' or fallback 'ts'.
    Returns (date_string, error) tuple with date as YYYY-MM-DD.
    """
    # Try created_at first
    created_at = row.get("created_at", "").strip()
    if created_at:
        try:
            return parse_date_string(created_at), None
        except (ValueError, TypeError):
            pass

    # Fallback to ts
    ts = row.get("ts", "").strip()
    if ts:
        try:
            return parse_date_string(ts), None
        except (ValueError, TypeError):
            pass

    return None, "invalid_timestamp"


def parse_date_string(date_str):
    """Parse various date formats and return YYYY-MM-DD."""
    # Try ISO format with T and Z
    try:
        # Handle format like "2026-01-10T10:30:00Z"
        clean_date = date_str.replace("Z", "+00:00")
        if "T" in clean_date:
            dt = datetime.fromisoformat(clean_date)
            return dt.strftime("%Y-%m-%d")
    except (ValueError, TypeError):
        pass

    # Try just the date part (YYYY-MM-DD)
    date_match = re.match(r"^(\d{4}-\d{2}-\d{2})", date_str)
    if date_match:
        return date_match.group(1)

    # Try other common formats
    for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"]:
        try:
            dt = datetime.strptime(date_str, fmt)
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            continue

    raise ValueError(f"Unable to parse date: {date_str}")


def get_source(row):
    """Get source field, defaulting to 'unknown' if empty."""
    source = row.get("source", "").strip()
    return source if source else "unknown"


def run(input_path: str, normalized_path: str, dead_letter_path: str, report_path: str) -> None:
    """Run the ETL pipeline."""
    os.makedirs(os.path.dirname(normalized_path), exist_ok=True)
    os.makedirs(os.path.dirname(dead_letter_path), exist_ok=True)
    os.makedirs(os.path.dirname(report_path), exist_ok=True)

    # Read input
    with open(input_path, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))

    normalized = []
    dead_letter = []
    reasons = {}
    total_amount_usd = 0.0

    for row in rows:
        # Check in priority order: missing_event_id, missing_user_id, invalid_amount, unsupported_currency, invalid_timestamp

        # 1. Check event_id
        event_id = get_event_id(row)
        if not event_id:
            dead_letter.append({
                "original_event_id": "",
                "reason": "missing_event_id"
            })
            reasons["missing_event_id"] = reasons.get("missing_event_id", 0) + 1
            continue

        # 2. Check user_id
        user_id = get_user_id(row)
        if not user_id:
            dead_letter.append({
                "original_event_id": event_id,
                "reason": "missing_user_id"
            })
            reasons["missing_user_id"] = reasons.get("missing_user_id", 0) + 1
            continue

        # 3. Check and parse amount
        amount_usd, error = parse_amount(row)
        if error == "invalid_amount":
            dead_letter.append({
                "original_event_id": event_id,
                "reason": "invalid_amount"
            })
            reasons["invalid_amount"] = reasons.get("invalid_amount", 0) + 1
            continue

        # 4. Check currency support
        if error == "unsupported_currency":
            dead_letter.append({
                "original_event_id": event_id,
                "reason": "unsupported_currency"
            })
            reasons["unsupported_currency"] = reasons.get("unsupported_currency", 0) + 1
            continue

        # 5. Check timestamp
        event_date, ts_error = parse_timestamp(row)
        if ts_error:
            dead_letter.append({
                "original_event_id": event_id,
                "reason": "invalid_timestamp"
            })
            reasons["invalid_timestamp"] = reasons.get("invalid_timestamp", 0) + 1
            continue

        # All validations passed - add to normalized
        source = get_source(row)
        normalized.append({
            "event_id": event_id,
            "user_id": user_id,
            "amount_usd": f"{amount_usd:.2f}",
            "event_date": event_date,
            "source": source,
        })
        total_amount_usd += amount_usd

    # Sort normalized by event_id ascending
    normalized.sort(key=lambda x: x["event_id"])

    # Write normalized.csv
    with open(normalized_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["event_id", "user_id", "amount_usd", "event_date", "source"],
        )
        writer.writeheader()
        writer.writerows(normalized)

    # Write dead_letter.csv
    with open(dead_letter_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["original_event_id", "reason"],
        )
        writer.writeheader()
        writer.writerows(dead_letter)

    # Build and write run report
    report = {
        "input_rows": len(rows),
        "normalized_rows": len(normalized),
        "dead_letter_rows": len(dead_letter),
        "reasons": reasons,
        "total_amount_usd": f"{total_amount_usd:.2f}",
    }

    with open(report_path, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, sort_keys=True)


if __name__ == "__main__":
    run(
        "data/input_events.csv",
        "output/normalized.csv",
        "output/dead_letter.csv",
        "output/run_report.json",
    )
