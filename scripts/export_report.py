#!/usr/bin/env python3
"""Export a borough report. Demo only."""
import subprocess
import sys

def export(borough):
    # Shell command built from user input
    subprocess.call("cat data/" + borough + ".json > /tmp/report.json", shell=True)

if __name__ == '__main__':
    export(sys.argv[1])
