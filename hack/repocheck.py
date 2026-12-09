"""What the repository checkers share: the checkout they scan, its tracked
files, the paths a pre-commit hook hands them, the generated trees they skip,
and a baseline file that only shrinks.

A checker puts this directory on sys.path before importing the module, because
`python3 -I` keeps a script's own directory off it.
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Iterable

# Generated output is fixed at its generator, so a checker that reads file
# contents skips these trees and the zz_generated files.
GENERATED_PREFIXES = ("pkg/client/", "pkg/openapi/", "config/crd/", "charts/ome-crd/templates/")


def is_generated(rel: str) -> bool:
    return rel.startswith(GENERATED_PREFIXES) or "zz_generated" in os.path.basename(rel)


def repo_root() -> str:
    """The top of the git checkout the current directory is in."""
    return subprocess.run(["git", "rev-parse", "--show-toplevel"], check=True,
                          capture_output=True, text=True).stdout.strip()


def tracked_files(root: str | os.PathLike) -> list[str]:
    """Every path git tracks under root, relative to it, with forward slashes."""
    out = subprocess.run(["git", "-C", str(root), "ls-files", "-z"], check=True, capture_output=True).stdout
    return [p for p in out.decode("utf-8", "replace").split("\0") if p]


def paths_from_args(files: Iterable[str], root: str) -> list[str]:
    """The paths a hook passes, as repo-relative paths with forward slashes. An
    absolute path is read against root; a relative one is already repo-relative,
    as pre-commit runs from the root."""
    rels = []
    for f in files:
        rel = os.path.relpath(os.path.abspath(f), root) if os.path.isabs(f) else os.path.normpath(f)
        rels.append(rel.replace(os.sep, "/"))
    return rels


class ShrinkingBaseline:
    """A committed list of entries that only shrinks: a listed entry passes, an
    unlisted one is a finding, and a listed entry that no longer applies is a
    finding until its line goes. The leading `#` lines are the header, kept on
    rewrite; blank lines and later comments are not entries."""

    def __init__(self, path: str):
        self.path = path
        self.header: list[str] = []
        self.entries: list[str] = []
        with open(path, encoding="utf-8") as fh:
            lines = fh.readlines()
        for line in lines:
            if not line.startswith("#"):
                break
            self.header.append(line)
        for line in lines:
            entry = line.strip()
            if entry and not entry.startswith("#"):
                self.entries.append(entry)

    def unlisted(self, current: Iterable[str]) -> list[str]:
        """The current entries the baseline does not list, sorted."""
        return sorted(set(current) - set(self.entries))

    def stale(self, current: Iterable[str]) -> list[str]:
        """The listed entries that no longer apply, sorted."""
        return sorted(set(self.entries) - set(current))

    def rewrite(self, current: Iterable[str]) -> int:
        """Write the header and the listed entries that still apply, sorted; add
        none. Returns how many lines were dropped."""
        kept = sorted(set(self.entries) & set(current))
        with open(self.path, "w", encoding="utf-8") as fh:
            fh.writelines(self.header)
            fh.writelines(entry + "\n" for entry in kept)
        return len(set(self.entries)) - len(kept)
