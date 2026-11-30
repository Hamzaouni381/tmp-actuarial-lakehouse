"""PreToolUse hook: block shell commands that modify the protected "golden" data.

Protected folders (never modified by the AI):
  data/raw/            -> raw source files, regenerated only by the generator
  sas_legacy/outputs/  -> SAS reference outputs for non-regression tests

Permission "deny" rules only cover the Edit/Write tools, not the shell.
This hook closes that gap for Bash and PowerShell commands.

Exit codes:
  0 -> command allowed
  2 -> command blocked: stderr explains why to Claude
"""

import json
import re
import sys

PROTECTED = re.compile(r"(data[\\/]raw|sas_legacy[\\/]outputs)", re.IGNORECASE)

# Shell verbs and operators that delete, move or overwrite files
WRITE_OPS = re.compile(
    r"(\brm\b|\bdel\b|\bmv\b|\bmove\b|\bcp\b|\bcopy\b|\btruncate\b|\bsed\s+-i\b"
    r"|Remove-Item|Move-Item|Copy-Item|Set-Content|Add-Content|Clear-Content|Out-File"
    r"|>>?)",
    re.IGNORECASE,
)


def main() -> int:
    event = json.load(sys.stdin)
    command = event.get("tool_input", {}).get("command", "")
    if PROTECTED.search(command) and WRITE_OPS.search(command):
        print(
            "Blocked by guard_protected.py: data/raw/ and sas_legacy/outputs/ are "
            "read-only golden data. Read them, never modify them. "
            "Regenerate raw data with the generator instead.",
            file=sys.stderr,
        )
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
