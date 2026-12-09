"""Unit tests for hack/repocheck.py (run: python3 -m unittest hack/repocheck_test.py)."""

import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import repocheck  # noqa: E402


class GeneratedPaths(unittest.TestCase):
    def test_generated_trees_and_files(self):
        for rel in ("pkg/client/clientset/versioned/clientset.go", "pkg/openapi/openapi_generated.go",
                    "config/crd/full/ome.io_basemodels.yaml", "charts/ome-crd/templates/ome.io_basemodels.yaml",
                    "pkg/apis/ome/v1beta1/zz_generated.deepcopy.go"):
            self.assertTrue(repocheck.is_generated(rel), rel)

    def test_hand_written_paths_are_not(self):
        for rel in ("pkg/apis/ome/v1beta1/inferenceservice_types.go", "pkg/clientx/x.go",
                    "charts/ome-resources/templates/deployment.yaml", "config/configmap/inferenceservice.yaml"):
            self.assertFalse(repocheck.is_generated(rel), rel)


class PathsFromArgs(unittest.TestCase):
    def test_absolute_and_relative_forms_read_the_same(self):
        rels = repocheck.paths_from_args(["/repo/pkg/x/x.go", "pkg/y/y.go", "./hack/../hack/z.py"], "/repo")
        self.assertEqual(rels, ["pkg/x/x.go", "pkg/y/y.go", "hack/z.py"])

    def test_a_path_outside_the_root_stays_outside(self):
        self.assertEqual(repocheck.paths_from_args(["/elsewhere/a.go"], "/repo"), ["../elsewhere/a.go"])


class GitCheckout(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        subprocess.run(["git", "-C", self.root, "init", "-q"], check=True)
        os.makedirs(os.path.join(self.root, "pkg", "x"))
        for rel in ("pkg/x/x.go", "README.md", "untracked.txt"):
            with open(os.path.join(self.root, rel), "w", encoding="utf-8") as fh:
                fh.write("x\n")
        subprocess.run(["git", "-C", self.root, "add", "--", "pkg/x/x.go", "README.md"], check=True)

    def tearDown(self):
        self.tmp.cleanup()

    def test_tracked_files_lists_what_git_tracks(self):
        self.assertEqual(sorted(repocheck.tracked_files(self.root)), ["README.md", "pkg/x/x.go"])

    def test_repo_root_is_the_checkout_of_the_current_directory(self):
        before = os.getcwd()
        os.chdir(os.path.join(self.root, "pkg", "x"))
        try:
            self.assertEqual(os.path.realpath(repocheck.repo_root()), os.path.realpath(self.root))
        finally:
            os.chdir(before)


class ShrinkingBaselineTest(unittest.TestCase):
    TEXT = ("# header one\n# header two\npkg/x/gone_test.go\n\n  pkg/x/kept_test.go  \n"
            "# a comment after the header\npkg/x/other_test.go\npkg/x/gone_test.go\n")

    def baseline(self, text=TEXT):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = os.path.join(tmp.name, "baseline.txt")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(text)
        return path

    def test_header_and_entries(self):
        recorded = repocheck.ShrinkingBaseline(self.baseline())
        self.assertEqual(recorded.header, ["# header one\n", "# header two\n"])
        self.assertEqual(recorded.entries,
                         ["pkg/x/gone_test.go", "pkg/x/kept_test.go", "pkg/x/other_test.go", "pkg/x/gone_test.go"])

    def test_a_blank_line_ends_the_header(self):
        recorded = repocheck.ShrinkingBaseline(self.baseline("# one\n\n# two\npkg/x/a_test.go\n"))
        self.assertEqual(recorded.header, ["# one\n"])
        self.assertEqual(recorded.entries, ["pkg/x/a_test.go"])

    def test_unlisted_and_stale_entries_are_sorted(self):
        recorded = repocheck.ShrinkingBaseline(self.baseline())
        current = ["pkg/x/other_test.go", "pkg/x/new_test.go", "pkg/x/kept_test.go", "pkg/a/new_test.go"]
        self.assertEqual(recorded.unlisted(current), ["pkg/a/new_test.go", "pkg/x/new_test.go"])
        self.assertEqual(recorded.stale(current), ["pkg/x/gone_test.go"])

    def test_rewrite_keeps_the_header_drops_the_stale_lines_and_adds_none(self):
        path = self.baseline()
        recorded = repocheck.ShrinkingBaseline(path)
        self.assertEqual(recorded.rewrite(["pkg/x/other_test.go", "pkg/x/kept_test.go", "pkg/x/new_test.go"]), 1)
        with open(path, encoding="utf-8") as fh:
            self.assertEqual(fh.read(), "# header one\n# header two\npkg/x/kept_test.go\npkg/x/other_test.go\n")


if __name__ == "__main__":
    unittest.main()
