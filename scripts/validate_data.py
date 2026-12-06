#!/usr/bin/env python3
"""Validate the directory dataset against its expected schema.

Exits non-zero on the first validation failure, so it can be wired up as a
required status check on the default branch.

Usage: python scripts/validate_data.py [path/to/data.csv]
"""
import csv
import os
import sys

REQUIRED_COLUMNS = ['name', 'postcode', 'url']
DEFAULT_PATH = 'data/londongp.csv'


def validate_data(file_path):
    if not os.path.exists(file_path):
        print(f"Error: data file {file_path} not found.")
        sys.exit(1)

    with open(file_path, mode='r', encoding='utf-8', newline='') as f:
        reader = csv.DictReader(f)
        headers = reader.fieldnames

        missing = [c for c in REQUIRED_COLUMNS if not headers or c not in headers]
        if missing:
            print(f"Validation error: missing required columns {missing}. Found: {headers}")
            sys.exit(1)

        last_line = 1
        # start=2 so the number matches the line in the file, header included
        for last_line, row in enumerate(reader, start=2):
            for col in REQUIRED_COLUMNS:
                # DictReader gives None for a short row, so .get(col, '') is not enough
                value = row.get(col) or ''
                if not value.strip():
                    print(f"Validation error: line {last_line}: empty value for '{col}'.")
                    sys.exit(1)

    print(f"Success: validated {max(last_line - 1, 0)} rows against the schema.")


if __name__ == '__main__':
    validate_data(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_PATH)
