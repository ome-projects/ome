"""Compare the test file exceptions with the branch a change will join."""

import os
import subprocess
import tempfile
from pathlib import Path


def initial_exceptions(git, commit, candidates, roots, inventory):
    """Read the original Go packages when the branch has no list for this rule yet."""
    with tempfile.TemporaryDirectory() as tmp:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(tmp) / "index"))
        subprocess.run([*git, "read-tree", commit], env=env, check=True)
        tracked = subprocess.check_output([*git, "ls-files", "-z", "--", *roots], env=env)
        paths = {os.fsdecode(p) for p in tracked.split(b"\0") if p.endswith(b".go")}
        directories = {Path(p).parent for p in candidates & paths}
        needed = [os.fsencode(p) for p in paths if Path(p).parent in directories]
        if not needed:
            return set()
        tree = Path(tmp) / "files"
        subprocess.run([*git, "checkout-index", "-z", "--stdin", f"--prefix={tree}/"],
                       input=b"\0".join(needed) + b"\0", env=env, check=True)
        return set(inventory(str(tree), roots))


def new_entries(repo, baseline, ref, entries, roots, inventory):
    git = ["git", "-C", str(repo)]
    commit = subprocess.check_output([*git, "merge-base", ref, "HEAD"], text=True).strip()
    guard = "hack/rolloutspec/layout_baseline.py"
    files = subprocess.check_output([*git, "ls-tree", "--name-only", "-z", commit, "--", guard, baseline])
    paths = set(os.fsdecode(files).split("\0"))
    previous = subprocess.check_output([*git, "show", f"{commit}:{baseline}"], text=True) if baseline in paths else ""
    added = set(entries) - {line.strip() for line in previous.splitlines() if not line.startswith("#")}
    if added and guard not in paths:
        added -= initial_exceptions(git, commit, added, roots, inventory)
    return sorted(added)
