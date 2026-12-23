"""Run the bundled topology tool with the interpreter that installed Mooncake."""

import os
from pathlib import Path
import sys


def main():
    archive = Path(__file__).with_name("mooncake_topo.pyz")
    # Print portable console commands in serve and verify instructions.
    env = dict(os.environ, _MOONCAKE_TOPO_BUNDLED="1")
    os.execve(sys.executable, [sys.executable, str(archive), *sys.argv[1:]], env)


if __name__ == "__main__":
    main()
