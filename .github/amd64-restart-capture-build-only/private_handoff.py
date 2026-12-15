#!/usr/bin/env python3
"""Internal protected-job builder. Handoff only in the caller's private scratch."""
import json
import os
import platform
import re
import subprocess
import sys
import tarfile
from pathlib import Path

from build_only import Refused, build_in_scratch, require, verify_closure

# Bound messages even on the private child channel; never expose HTTP exception text.
SAFE = re.compile(r'[a-z0-9][a-z0-9 -]{0,110}')


def main():
    os.umask(0o077)
    reason = 'bounded-input-or-tool-failure'
    try:
        require(len(sys.argv)==3, 'bad-private-handoff-arguments')
        require((platform.system(),platform.machine())==('Linux','x86_64'), 'native-linux-amd64-required')
        work=Path(sys.argv[1])
        require(work.is_absolute(), 'private-handoff-needs-absolute-scratch')
        verify_closure(sys.argv[2])
        receipt=build_in_scratch(work,'linux-amd64')
        print(json.dumps(receipt,sort_keys=True))
        return 0
    except Refused as err:
        if SAFE.fullmatch(str(err)):
            reason=str(err)
    except (OSError,ValueError,TypeError,KeyError,tarfile.TarError,subprocess.SubprocessError):
        pass
    print(json.dumps({'failure':reason}))
    return 1


if __name__ == '__main__':
    sys.exit(main())
