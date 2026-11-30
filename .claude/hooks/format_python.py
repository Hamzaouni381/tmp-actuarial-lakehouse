"""PostToolUse hook: after Claude edits a .py file, format and lint it with ruff.

Claude Code sends a JSON event on stdin, e.g.
{"tool_name": "Edit", "tool_input": {"file_path": "C:/.../src/x.py", ...}, ...}

Exit codes:
  0 -> all good (or not a Python file)
  2 -> lint errors remain: stderr is sent back to Claude so it fixes them
"""

import json
import subprocess
import sys
from pathlib import Path


def main() -> int:
    event = json.load(sys.stdin)
    file_path = event.get("tool_input", {}).get("file_path", "")
    if not file_path.endswith(".py") or not Path(file_path).exists():
        return 0

    ruff = ["uv", "run", "--no-sync", "ruff"]
    subprocess.run([*ruff, "format", "--quiet", file_path], check=False)
    lint = subprocess.run(
        [*ruff, "check", "--fix", "--quiet", file_path],
        capture_output=True,
        text=True,
        check=False,
    )
    if lint.returncode != 0:
        print(f"ruff found issues it could not auto-fix in {file_path}:", file=sys.stderr)
        print(lint.stdout or lint.stderr, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
