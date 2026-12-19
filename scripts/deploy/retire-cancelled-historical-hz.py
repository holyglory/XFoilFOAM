#!/usr/bin/env python3
"""Manually release complete cancelled historical HZ job directories.

Stdin: exact [job, assignment signature] rows for a read-only preview. Applying
requires the reviewed [job, assignment signature, plan] rows and --discard SHA
from that preview. Fresh full Google reads, signed report equivalence, complete
local archive/member reads and both database/native fences are mandatory.
Unknown or untransferable evidence keeps the entire job. Redundant result and
continuation JSON requires semantic equivalence with Google-held full reports.
Disposable runtime/control JSON is discarded; no history is moved or copied.
Nothing is scheduled automatically and no database history is deleted.
"""
import argparse
import json
from pathlib import Path
import runpy
import sys

import cancelled_historical_receipts as historical


def controller():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--discard', help='digest of the reviewed [job,assignment,plan] list; also resumes its journal')
    args = parser.parse_args()
    values = json.load(sys.stdin)
    historical.require(type(values) is list and all(type(row) is list for row in values), 'input')
    folder = Path(__file__).parent
    native = runpy.run_path(str(folder / 'retire-cancelled-delivered-hz.py'))
    source = (folder / 'retire-cancelled-delivered-hz.py').read_text().split('# operator entry point\n')[0]
    source = source.replace('exec(shared_code(), N)', 'exec(' + repr(native['shared_code']()) + ', N)', 1)
    source = source.replace('def checkpoint_hold():', 'def checkpoint_hold():\n    return ' + repr(native['checkpoint_hold']()), 1)
    historical.controller(native, (folder / 'cancelled_historical_receipts.py').read_text(), source,
                          values, args.discard, (folder / 'cancelled_historical_directory.py').read_text())


if __name__ == '__main__':
    controller()
