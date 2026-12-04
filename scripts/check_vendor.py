"""Checks that every vendored front-end file matches its SHA-256 in CHECKSUMS and that no file is unlisted (ADR 0029).

Usage: python3 -I scripts/check_vendor.py web/static/vendor
"""
import hashlib
import pathlib
import sys

EXEMPT = {"CHECKSUMS", "SOURCES.md"}


def main(root):
    root = pathlib.Path(root)
    listed = {}
    for number, line in enumerate((root / "CHECKSUMS").read_text().splitlines(), 1):
        digest, _, name = line.partition("  ")
        if len(digest) != 64 or not name:
            return f"CHECKSUMS line {number} is malformed"
        listed[pathlib.PurePosixPath(name).as_posix().removeprefix("./")] = digest
    present = {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_file() and p.name not in EXEMPT}
    problems = [f"not in CHECKSUMS: {n}" for n in sorted(present - listed.keys())]
    problems += [f"listed but missing: {n}" for n in sorted(listed.keys() - present)]
    for name in sorted(present & listed.keys()):
        if hashlib.sha256((root / name).read_bytes()).hexdigest() != listed[name]:
            problems.append(f"checksum differs: {name}")
    return "\n".join(problems)


if __name__ == "__main__":
    error = main(sys.argv[1])
    if error:
        print("error: vendored assets do not match CHECKSUMS\n" + error, file=sys.stderr)
        sys.exit(1)
    print("vendored assets: every file matches CHECKSUMS")
