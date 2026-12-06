"""python -m datasets <command>

commands: download | profile | adapt | register | check | compare | summary | realchecks | fixtures
"""

import sys


def main() -> int:
    cmds = (
        "download",
        "profile",
        "adapt",
        "register",
        "check",
        "compare",
        "summary",
        "realchecks",
        "fixtures",
    )
    if len(sys.argv) < 2 or sys.argv[1] not in cmds:
        print(__doc__)
        return 2
    cmd, argv = sys.argv[1], sys.argv[2:]
    if cmd == "download":
        from datasets.download import main as m

        return m(argv or None)
    mod = __import__(f"datasets.{cmd}", fromlist=["main"])
    return mod.main(argv)


if __name__ == "__main__":
    raise SystemExit(main())
