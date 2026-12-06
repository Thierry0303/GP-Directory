#!/usr/bin/env python3
"""Fetch the latest directory data and write it to the dataset file.

The API key is read from the environment and never from a file in the repo.
That separation is the point: the key lives in an Actions secret, so the only
way it reaches the repository is by mistake — which is what push protection
is there to catch.

Usage: DIRECTORY_API_KEY=... python scripts/refresh_data.py [path/to/data.csv]
"""
import os
import sys

DEFAULT_PATH = 'data/londongp.csv'


def refresh(target_path):
    api_key = os.environ.get('DIRECTORY_API_KEY')
    if not api_key:
        print("Error: DIRECTORY_API_KEY is not set.")
        sys.exit(1)

    # TODO: call the real data source and write the CSV to target_path.
    # Two things worth getting right when you do:
    #   - keep the column order and row order stable, or every refresh
    #     produces an unreadable diff and the pull request is useless
    #   - write to a temporary file and move it into place, so a failed
    #     fetch cannot leave a half-written dataset behind
    print(f"Would refresh {target_path} using the configured API key.")


if __name__ == '__main__':
    refresh(sys.argv[1] if len(sys.argv) > 1 else DEFAULT_PATH)
