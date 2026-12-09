#!/usr/bin/env python3
import subprocess
import tempfile
import unittest
from pathlib import Path

import check_test_layout


def repo(files, root=check_test_layout.WORKLOAD_ROOT):
    """Build a throwaway repo whose tree under `root` holds `files`.

    Keys are paths under root (the workload tree by default; "" for paths
    from the repo root); values are file bodies. Returns the
    TemporaryDirectory (the caller keeps it alive).
    """
    tmp = tempfile.TemporaryDirectory()
    baseline = Path(tmp.name) / check_test_layout.BASELINE
    baseline.parent.mkdir(parents=True)
    baseline.write_text("")
    base = Path(tmp.name) / root
    base.mkdir(parents=True, exist_ok=True)
    for rel, body in files.items():
        path = base / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body)
    return tmp


FUNC = "package p\n\nfunc Do() {}\n"
DECL_ONLY = "package p\n\ntype T struct{}\n\nconst X = 1\n"
TEST = "package p\n\nimport \"testing\"\n\nfunc TestDo(t *testing.T) {}\n"
EXTERNAL_TEST = "package p_test\n\nimport \"testing\"\n\nfunc TestDoAsAConsumer(t *testing.T) {}\n"

WORKLOAD_ONLY = (check_test_layout.ROOTS[0],)
ADAPTER_ONLY = (check_test_layout.ROOTS[1],)


class LayoutTest(unittest.TestCase):
    def violations(self, files):
        tmp = repo(files)
        self.addCleanup(tmp.cleanup)
        return check_test_layout.check_layout(tmp.name, WORKLOAD_ONLY)

    def test_one_test_file_per_production_file_passes(self):
        self.assertEqual(self.violations({"do.go": FUNC, "do_test.go": TEST}), [])

    def test_production_file_with_no_test_file_fails(self):
        (violation,) = self.violations({"do.go": FUNC})
        self.assertIn("do.go", violation)
        self.assertIn("no do_test.go", violation)

    def test_declaration_only_file_is_exempt(self):
        self.assertEqual(self.violations({"kinds.go": DECL_ONLY}), [])

    def test_test_file_naming_no_production_file_fails(self):
        (violation,) = self.violations(
            {"do.go": FUNC, "do_test.go": TEST, "corrective_recovery_test.go": TEST}
        )
        self.assertIn("corrective_recovery_test.go", violation)
        self.assertIn("names no production file", violation)

    def test_forced_internal_and_external_split_is_allowed(self):
        self.assertEqual(
            self.violations(
                {"do.go": FUNC, "do_test.go": TEST, "do_external_test.go": EXTERNAL_TEST}
            ),
            [],
        )

    def test_a_third_test_file_for_one_production_file_fails(self):
        (violation,) = self.violations(
            {
                "do.go": FUNC,
                "do_test.go": TEST,
                "do_external_test.go": EXTERNAL_TEST,
                "do_extra_test.go": TEST,
            }
        )
        self.assertIn("do_extra_test.go", violation)

    def test_helpers_files_are_exempt_and_do_not_satisfy_anything(self):
        self.assertEqual(
            self.violations(
                {
                    "do.go": FUNC,
                    "do_test.go": TEST,
                    "helpers_test.go": TEST,
                    "helpers_external_test.go": EXTERNAL_TEST,
                }
            ),
            [],
        )
        (violation,) = self.violations({"do.go": FUNC, "helpers_test.go": TEST})
        self.assertIn("no do_test.go", violation)
        (extra,) = self.violations(
            {"do.go": FUNC, "do_test.go": TEST, "helpers_external_test.go": TEST}
        )
        self.assertIn("helpers_external_test.go", extra)

    def test_a_production_file_named_external_owns_its_own_test(self):
        self.assertEqual(
            self.violations({"do_external.go": FUNC, "do_external_test.go": TEST}), []
        )
        (missing,) = self.violations(
            {"do.go": FUNC, "do_external.go": FUNC, "do_external_test.go": EXTERNAL_TEST}
        )
        self.assertIn("no do_test.go", missing)

    def test_both_packages_keep_their_tests_in_the_matching_file(self):
        topics = {
            "do_crash_test.go": TEST,
            "do_crash_external_test.go": EXTERNAL_TEST,
            "do_scale_external_test.go": EXTERNAL_TEST,
        }
        violations = self.violations(
            {"do.go": FUNC, "do_test.go": TEST, "do_external_test.go": EXTERNAL_TEST, **topics}
        )
        self.assertEqual(len(violations), len(topics))
        for name, violation in zip(sorted(topics), violations):
            self.assertIn(name, violation)

    def test_the_external_half_uses_a_separate_package(self):
        for plain, external in (
            (TEST, TEST),
            (EXTERNAL_TEST, EXTERNAL_TEST),
            (TEST, EXTERNAL_TEST.replace("package p_test", "package other_test")),
        ):
            with self.subTest(plain=plain, external=external):
                (violation,) = self.violations(
                    {"do.go": FUNC, "do_test.go": plain, "do_external_test.go": external}
                )
                self.assertIn("do_external_test.go", violation)

    def test_an_external_file_can_supply_the_required_test(self):
        self.assertEqual(
            self.violations({"do.go": FUNC, "do_external_test.go": EXTERNAL_TEST}), []
        )

    def test_a_topic_file_alone_leaves_the_required_test_missing(self):
        extra, missing = self.violations({"do.go": FUNC, "do_crash_test.go": TEST})
        self.assertIn("do_crash_test.go", extra)
        self.assertIn("no do_test.go", missing)

    def test_a_topic_file_whose_stem_is_no_production_file_fails(self):
        (violation,) = self.violations(
            {"do.go": FUNC, "do_test.go": TEST, "done_crash_test.go": TEST}
        )
        self.assertIn("done_crash_test.go", violation)
        self.assertIn("names no production file", violation)

    def test_each_source_with_a_common_prefix_owns_its_exact_match(self):
        (violation,) = self.violations(
            {"pairing.go": FUNC, "pairing_drain.go": FUNC, "pairing_drain_test.go": TEST}
        )
        self.assertIn("no pairing_test.go", violation)
        (extra,) = self.violations(
            {
                "pairing.go": FUNC,
                "pairing_drain.go": FUNC,
                "pairing_test.go": TEST,
                "pairing_drain_test.go": TEST,
                "pairing_drain_fleet_test.go": TEST,
            }
        )
        self.assertIn("pairing_drain_fleet_test.go", extra)
        self.assertIn("pairing_drain_test.go", extra)

    def test_a_stem_matches_only_at_an_underscore(self):
        (violation,) = self.violations(
            {"status.go": FUNC, "status_test.go": TEST, "statuses_test.go": TEST}
        )
        self.assertIn("statuses_test.go", violation)

    def test_package_test_support_files_need_no_production_file(self):
        self.assertEqual(
            self.violations(
                {
                    "do.go": FUNC,
                    "do_test.go": TEST,
                    "export_test.go": TEST,
                    "harness_recovery_test.go": TEST,
                    "harness_recovery_external_test.go": EXTERNAL_TEST,
                    "setup_test.go": 'package p\nimport t "testing"\nfunc TestMain(\n m *t.M,\n) {}\n',
                }
            ),
            [],
        )

    def test_shared_files_leave_the_required_test_missing(self):
        for shared in ("harness_do_test.go", "export_test.go", "helpers_test.go"):
            with self.subTest(shared=shared):
                violations = self.violations({"run.go": FUNC, shared: TEST})
                self.assertEqual(len(violations), 1, violations)
                self.assertIn("no run_test.go", violations[0])

    def test_a_lock_file_needs_an_exact_production_stem(self):
        self.assertEqual(
            self.violations({"inventory.go": FUNC, "inventory_test.go": TEST}), []
        )
        for name in (
            "harness_test.go", "harness__test.go", "do_cells_test.go",
            "pass_model_test.go", "inventory_test.go",
        ):
            with self.subTest(name=name):
                (extra,) = self.violations({"do.go": FUNC, "do_test.go": TEST, name: TEST})
                self.assertIn(name, extra)

    def test_only_a_test_main_declaration_grants_the_exception(self):
        setup = 'package p\nimport "testing"\nfunc TestMain(*testing.M) () {}\n'
        self.assertEqual(
            self.violations({"do.go": FUNC, "do_test.go": TEST, "setup_test.go": setup}), []
        )
        for text in (
            "/*\nfunc TestMain(m *testing.M) {}\n*/",
            "var example = `\nfunc TestMain(m *testing.M) {}\n`",
            "func TestMain(t *testing.T) {}",
        ):
            with self.subTest(text=text):
                (extra,) = self.violations(
                    {"do.go": FUNC, "do_test.go": TEST, "setup_test.go": TEST + text}
                )
                self.assertIn("setup_test.go", extra)

    def test_testdata_is_not_a_package(self):
        self.assertEqual(
            self.violations({
                "do.go": FUNC, "do_test.go": TEST,
                "testdata/fixture.go": FUNC, "testdata/something_test.go": TEST,
            }),
            [],
        )

    def test_each_package_is_checked_on_its_own(self):
        violations = self.violations(
            {"do.go": FUNC, "do_test.go": TEST, "ops/run.go": FUNC}
        )
        self.assertEqual(len(violations), 1)
        self.assertIn("ops", violations[0])

    def test_a_missing_tree_is_reported_rather_than_passing_silently(self):
        tmp = repo({}, root="")
        self.addCleanup(tmp.cleanup)
        (missing,) = check_test_layout.check_layout(tmp.name, WORKLOAD_ONLY)
        self.assertIn(check_test_layout.WORKLOAD_ROOT, missing)


class AdapterLayoutTest(unittest.TestCase):
    """The adapter tree is held to the same layout rule as the engine."""

    def violations(self, files):
        tmp = repo(files, check_test_layout.ADAPTER_ROOT)
        self.addCleanup(tmp.cleanup)
        return check_test_layout.check_layout(tmp.name, ADAPTER_ONLY)

    def test_one_test_file_per_production_file_passes(self):
        self.assertEqual(
            self.violations(
                {"reconciler.go": FUNC, "reconciler_test.go": TEST, "helpers_test.go": TEST}
            ),
            [],
        )

    def test_a_scenario_named_test_file_fails(self):
        (violation,) = self.violations(
            {"reconciler.go": FUNC, "reconciler_test.go": TEST, "gang_loss_restart_test.go": TEST}
        )
        self.assertIn(check_test_layout.ADAPTER_ROOT, violation)
        self.assertIn("gang_loss_restart_test.go", violation)
        self.assertIn("names no production file", violation)

    def test_a_second_test_file_for_one_production_file_fails(self):
        (extra,) = self.violations(
            {"status.go": FUNC, "status_test.go": TEST, "status_contract_test.go": TEST}
        )
        self.assertIn("status_contract_test.go", extra)

    def test_a_production_file_without_a_test_file_fails(self):
        (violation,) = self.violations({"manager.go": FUNC})
        self.assertIn("no manager_test.go", violation)

    def test_both_trees_are_checked_by_default(self):
        tmp = repo({"do.go": FUNC, "do_test.go": TEST})
        self.addCleanup(tmp.cleanup)
        violations = check_test_layout.check_layout(tmp.name)
        self.assertEqual(len(violations), 1)
        self.assertIn(check_test_layout.ADAPTER_ROOT, violations[0])
        self.assertIn("no such directory", violations[0])


class TreeWideNamingTest(unittest.TestCase):
    """The list of existing extra files applies across all four roots."""

    def tree(self, files, baseline):
        files = dict(files)
        files[check_test_layout.BASELINE] = "".join(line + "\n" for line in baseline)
        tmp = repo(files, root="")
        self.addCleanup(tmp.cleanup)
        return tmp.name

    def violations(self, files, baseline=()):
        return check_test_layout.check_names_tree_wide(self.tree(files, baseline))

    def test_new_topic_file_fails(self):
        violations = self.violations(
            {"pkg/x/foo.go": FUNC, "pkg/x/foo_test.go": TEST, "pkg/x/foo_bar_test.go": TEST}
        )
        self.assertEqual(len(violations), 1, violations)
        self.assertIn("pkg/x/foo_bar_test.go", violations[0])
        self.assertIn("foo_test.go", violations[0])

    def test_a_listed_scenario_named_file_passes(self):
        self.assertEqual(
            self.violations(
                {"pkg/x/do.go": FUNC, "pkg/x/do_test.go": TEST, "pkg/x/all_resume_test.go": TEST},
                baseline=["pkg/x/all_resume_test.go"],
            ),
            [],
        )

    def test_a_new_scenario_named_file_fails(self):
        (violation,) = self.violations(
            {"pkg/x/do.go": FUNC, "pkg/x/do_test.go": TEST, "pkg/x/all_resume_test.go": TEST}
        )
        self.assertIn("pkg/x/all_resume_test.go", violation)
        self.assertIn("names no production file", violation)

    def test_only_the_listed_path_can_keep_the_extra_name(self):
        for tree in ("cmd", "internal", "pkg", "scheduler"):
            with self.subTest(tree=tree):
                extra = f"{tree}/a/do_extra_test.go"
                other = f"{tree}/b/do_extra_test.go"
                (violation,) = self.violations(
                    {f"{tree}/a/do.go": FUNC, extra: TEST, f"{tree}/b/do.go": FUNC, other: TEST},
                    baseline=[extra],
                )
                self.assertIn(other, violation)

    def test_only_packages_with_production_files_in_the_four_roots_are_checked(self):
        files = {"tests/x/do.go": FUNC, "tests/x/do_topic_test.go": TEST}
        for tree in ("cmd", "internal", "pkg", "scheduler"):
            files[f"{tree}/only/topics_test.go"] = TEST
        self.assertEqual(self.violations(files), [])

    def test_files_go_ignores_do_not_count_as_package_members(self):
        files = {
            "pkg/only/_example.go": FUNC,
            "pkg/only/.copy.go": FUNC,
            "pkg/only/cases_test.go": TEST,
            "pkg/normal/do.go": FUNC,
            "pkg/normal/_extra_test.go": TEST,
            "pkg/normal/.extra_test.go": TEST,
        }
        self.assertEqual(self.violations(files), [])
        files["pkg/only/do.go"] = FUNC
        (extra,) = self.violations(files)
        self.assertIn("pkg/only/cases_test.go", extra)

    def test_a_production_file_without_a_test_is_not_a_finding_here(self):
        self.assertEqual(self.violations({"pkg/x/do.go": FUNC}), [])

    def test_a_listed_file_that_is_gone_fails(self):
        (violation,) = self.violations({"pkg/x/do.go": FUNC}, baseline=["pkg/x/gone_test.go"])
        self.assertIn("pkg/x/gone_test.go", violation)
        self.assertIn("remove the line", violation)

    def test_a_list_with_the_same_file_twice_fails(self):
        extra = "pkg/x/do_extra_test.go"
        (problem,) = self.violations({"pkg/x/do.go": FUNC, extra: TEST}, [extra, extra])
        self.assertIn(extra, problem)
        self.assertIn("one line", problem)

    def test_a_new_exception_must_already_belong_to_the_base(self):
        existing = "pkg/x/do_extra_test.go"
        new = "pkg/x/do_other_test.go"
        for installed in (False, True):
            with self.subTest(installed=installed):
                files = {"pkg/x/do.go": FUNC, existing: TEST, "pkg/x/run.go": FUNC, "pkg/x/run_test.go": TEST}
                if installed:
                    files["hack/rolloutspec/layout_baseline.py"] = ""
                root = Path(self.tree(files, [existing] if installed else []))
                git = ["git", "-C", str(root), "-c", "user.name=Test",
                       "-c", "user.email=test@users.noreply.github.com", "-c", "commit.gpgsign=false"]
                subprocess.run([*git, "init", "-q"], check=True)
                subprocess.run([*git, "add", "."], check=True)
                subprocess.run([*git, "commit", "-qm", "Create the base"], check=True)
                (root / new).write_text(TEST)
                (root / "pkg/x/run.go").unlink()
                baseline = root / check_test_layout.BASELINE
                baseline.write_text(f"{existing}\n{new}\npkg/x/run_test.go\n")
                subprocess.run([*git, "add", "-A"], check=True)
                subprocess.run([*git, "commit", "-qm", "Add tests and edit the list"], check=True)
                problems = check_test_layout.check_names_tree_wide(str(root), base="HEAD^")
                self.assertEqual([p.split(":")[0] for p in problems], [new, "pkg/x/run_test.go"])
                (root / new).unlink()
                (root / existing).unlink()
                (root / "pkg/x/run.go").write_text(FUNC)
                baseline.write_text("")
                self.assertEqual(check_test_layout.check_names_tree_wide(str(root), base="HEAD^"), [])

    def test_a_listed_file_that_names_a_production_file_now_fails(self):
        (violation,) = self.violations(
            {"pkg/x/resume.go": FUNC, "pkg/x/all_resume_test.go": TEST, "pkg/x/all_resume.go": FUNC},
            baseline=["pkg/x/all_resume_test.go"],
        )
        self.assertIn("all_resume_test.go", violation)
        self.assertIn("remove the line", violation)

    def test_a_listed_topic_in_the_engine_or_adapter_still_needs_its_plain_file(self):
        for rule in check_test_layout.ROOTS:
            with self.subTest(tree=rule.path):
                topic = rule.path + "/do_topic_test.go"
                plain = rule.path + "/do_test.go"
                root = self.tree({rule.path + "/do.go": FUNC, plain: TEST, topic: TEST}, [topic])
                self.assertEqual(check_test_layout.check_layout(root, (rule,)), [])
                (Path(root) / plain).unlink()
                (violation,) = check_test_layout.check_layout(root, (rule,))
                self.assertIn("no do_test.go", violation)

    def test_a_missing_baseline_file_is_reported(self):
        tmp = repo({"pkg/x/do.go": FUNC}, root="")
        self.addCleanup(tmp.cleanup)
        (violation,) = check_test_layout.check_names_tree_wide(tmp.name, baseline="missing.txt")
        self.assertIn("no such file", violation)

    def test_update_baseline_drops_stale_lines_and_adds_none(self):
        root = self.tree(
            {"pkg/x/do.go": FUNC, "pkg/x/do_kept_test.go": TEST, "pkg/x/do_new_test.go": TEST},
            baseline=["pkg/x/do_gone_test.go", "pkg/x/do_kept_test.go"],
        )
        self.assertEqual(check_test_layout.main(["--repo", root, "--update-baseline"]), 0)
        baseline = Path(root) / check_test_layout.BASELINE
        self.assertEqual(baseline.read_text(), "pkg/x/do_kept_test.go\n")
        (violation,) = check_test_layout.check_names_tree_wide(root)
        self.assertIn("pkg/x/do_new_test.go", violation)
        (Path(root) / "pkg/x/do_kept_test.go").unlink()
        self.assertEqual(check_test_layout.update_baseline(root), 1)
        self.assertEqual(baseline.read_text(), "")


ROW_WRITE = (
    "package p\n\nfunc write() {\n\t_ = func(s *types.InstanceStatus) bool { return true }\n}\n"
)
ROW_WRITE_MULTILINE = (
    "package p\n\nfunc write() {\n\t_ = func(\n\t\ts *types.InstanceStatus,\n\t) bool {\n"
    "\t\treturn true\n\t}\n}\n"
)
ROW_TYPE_DECL = (
    "package p\n\ntype Input struct {\n"
    "\tMutateInstance func(idx int32, mutate func(s *InstanceStatus) bool) error\n}\n"
)
ROW_CALLBACK_PARAMETER = (
    "package p\n\nfunc (s *Store) MutateInstance(idx int32, mutate func(*InstanceStatus) bool) error {\n"
    "\treturn nil\n}\n"
)
ROW_NOOP_PREFLIGHT = (
    "package p\n\nfunc confirm() {\n\t_ = func(*types.InstanceStatus) bool { return false }\n}\n"
)


class RowWriterTest(unittest.TestCase):
    def violations(self, files):
        tmp = repo(files)
        self.addCleanup(tmp.cleanup)
        return check_test_layout.check_row_writers(tmp.name, WORKLOAD_ONLY)

    def test_the_status_package_may_author_the_closure(self):
        self.assertEqual(self.violations({"status/decision.go": ROW_WRITE}), [])
        self.assertEqual(self.violations({"status/create.go": ROW_WRITE_MULTILINE}), [])

    def test_the_reconcile_root_may_not(self):
        (violation,) = self.violations({"reconcile.go": ROW_WRITE})
        self.assertIn("reconcile.go", violation)
        self.assertIn("row-mutation", violation)

    def test_an_operation_pass_may_not(self):
        (violation,) = self.violations({"ops/create.go": ROW_WRITE})
        self.assertIn("create.go", violation)
        self.assertIn("row-mutation", violation)

    def test_the_escalation_pass_may_not(self):
        (violation,) = self.violations({"escalation/refresh.go": ROW_WRITE})
        self.assertIn("refresh.go", violation)
        self.assertIn("row-mutation", violation)

    def test_a_reading_package_may_not(self):
        (violation,) = self.violations({"evidence/crashloop.go": ROW_WRITE})
        self.assertIn("crashloop.go", violation)
        self.assertIn("row-mutation", violation)

    def test_a_closure_spread_over_lines_is_still_a_closure(self):
        (violation,) = self.violations({"ops/create.go": ROW_WRITE_MULTILINE})
        self.assertIn("create.go", violation)

    def test_declaring_the_callback_type_is_not_authoring_one(self):
        self.assertEqual(self.violations({"types/input.go": ROW_TYPE_DECL}), [])

    def test_taking_the_callback_as_a_parameter_is_not_authoring_one(self):
        self.assertEqual(self.violations({"replay/rowstore.go": ROW_CALLBACK_PARAMETER}), [])

    def test_a_closure_that_cannot_name_the_row_is_not_a_write(self):
        self.assertEqual(self.violations({"ops/migrate.go": ROW_NOOP_PREFLIGHT}), [])

    def test_a_subpackage_of_a_writer_is_checked(self):
        self.assertTrue(self.violations({"ops/inner/x.go": ROW_WRITE}))


class AdapterRowWriterTest(unittest.TestCase):
    """The adapter authors no row-mutation closure: its allow-list is empty,
    so the closure is a violation anywhere under it, its own status writer
    included."""

    def violations(self, files):
        tmp = repo(files, check_test_layout.ADAPTER_ROOT)
        self.addCleanup(tmp.cleanup)
        return check_test_layout.check_row_writers(tmp.name, ADAPTER_ONLY)

    def test_the_adapter_root_may_not(self):
        (violation,) = self.violations({"reset_instances.go": ROW_WRITE})
        self.assertIn("reset_instances.go", violation)
        self.assertIn("row-mutation", violation)
        self.assertIn("none under", violation)

    def test_the_adapters_status_writer_is_not_a_row_writer(self):
        (violation,) = self.violations({"status_writer.go": ROW_WRITE})
        self.assertIn("status_writer.go", violation)

    def test_taking_the_callback_as_a_parameter_is_still_not_authoring_one(self):
        self.assertEqual(self.violations({"convert.go": ROW_CALLBACK_PARAMETER}), [])

    def test_test_files_are_not_checked(self):
        self.assertEqual(self.violations({"convert_test.go": ROW_WRITE}), [])


if __name__ == "__main__":
    unittest.main()
