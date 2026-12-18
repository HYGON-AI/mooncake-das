"""Print runtime/env.sh so a shell can source it: `. <(python3 -m ...env)`."""

import os
import sys


def main():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "env.sh")
    with open(path, "r", encoding="utf-8") as f:
        sys.stdout.write(f.read())
    return 0


if __name__ == "__main__":
    sys.exit(main())
