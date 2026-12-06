#!/usr/bin/env python3
"""Validate gps.json against the invariants the site's build steps rely on.

The rules here are deliberately set at the standard the dataset already meets,
so the check passes on main today and catches regressions from tomorrow. A
required check that is red on arrival just blocks the repository.

Coordinates are validated when present but not required: roughly half the
records currently have no lat/lng, so requiring them would fail every run.
Tighten this once the geocoding coverage improves.

Exits non-zero on the first failure.

Usage: python scripts/validate_data.py [gps.json]
"""
import json
import os
import sys

DEFAULT_PATH = 'gps.json'

# Keys every record must carry.
REQUIRED_KEYS = ['ods_code', 'name', 'postcode']

# Greater London, generously bounded. A coordinate outside this is almost
# always a geocoding failure rather than a real practice.
LAT_RANGE = (51.20, 51.75)
LNG_RANGE = (-0.55, 0.35)


def fail(message):
    print(f"Validation error: {message}")
    sys.exit(1)


def validate(path):
    if not os.path.exists(path):
        fail(f"data file {path} not found.")

    with open(path, encoding='utf-8') as f:
        try:
            records = json.load(f)
        except json.JSONDecodeError as exc:
            fail(f"{path} is not valid JSON: {exc}")

    if not isinstance(records, list):
        fail(f"{path} should contain a list, found {type(records).__name__}.")
    if not records:
        fail(f"{path} is empty.")

    seen_codes = {}
    without_coords = 0

    for index, record in enumerate(records):
        where = f"record {index}"

        if not isinstance(record, dict):
            fail(f"{where}: expected an object, found {type(record).__name__}.")

        name = str(record.get('name') or '').strip()
        if name:
            where = f"{where} ({name})"

        for key in REQUIRED_KEYS:
            if key not in record:
                fail(f"{where}: missing required key '{key}'.")
            value = record.get(key)
            if value is None or not str(value).strip():
                fail(f"{where}: empty value for '{key}'.")

        code = str(record['ods_code']).strip().upper()
        if code in seen_codes:
            fail(f"{where}: duplicate ods_code '{code}', first seen at record {seen_codes[code]}.")
        seen_codes[code] = index

        lat, lng = record.get('lat'), record.get('lng')
        if lat in (None, '') or lng in (None, ''):
            without_coords += 1
            continue

        for key, raw, (low, high) in (('lat', lat, LAT_RANGE), ('lng', lng, LNG_RANGE)):
            try:
                coord = float(raw)
            except (TypeError, ValueError):
                fail(f"{where}: '{key}' is not a number ({raw!r}).")
            if not low <= coord <= high:
                fail(f"{where}: '{key}' of {coord} falls outside Greater London ({low} to {high}).")

    print(f"Success: validated {len(records)} records in {path}.")
    print(f"Note: {without_coords} records have no coordinates ({without_coords * 100 // len(records)}%).")


if __name__ == '__main__':
    validate(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_PATH)
