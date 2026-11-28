"""Release custody and workflow contracts without a database or network."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

import verify_bulk_attestation as proof


ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = ROOT / ".github/workflows"
RELEASE = (WORKFLOWS / "release.yml").read_text()


class WorkflowContractTest(unittest.TestCase):
    def test_continuous_integration_and_release_use_only_database_free_tests(self):
        all_workflows = "\n".join(p.read_text() for p in WORKFLOWS.glob("*.y*ml"))
        for forbidden in ("services:", "environment: bulk-neon", "bulk_neon_gate.py", "neon-gate", "NEON_API_KEY",
                          "BULK_NEON_", "neon@", "postgres:17", "pull_request_target", "versions:set", "skipTests"):
            with self.subTest(forbidden=forbidden):
                self.assertNotIn(forbidden, all_workflows)
        self.assertIn("mvn -B -P ci-smoke-unit test", (WORKFLOWS / "ci.yml").read_text())
        prepare, rest = RELEASE.split("\n  create_tag:\n")
        promote, publish = rest.split("\n  release:\n")
        self.assertLess(prepare.index("--attestation"), prepare.index('git checkout --detach "$source_sha"'))
        self.assertLess(prepare.index('git checkout --detach "$source_sha"'), prepare.index("python3 -m unittest"))
        self.assertIn("release,ci-smoke-unit -Dgpg.skip=true clean package", prepare)
        self.assertIn("needs: validate_candidate", promote)
        self.assertIn('git tag -a "v$VERSION" "$SOURCE_SHA"', promote)
        self.assertIn('"Bulk-Release-Attestation: $GITHUB_SHA"', promote)
        self.assertIn('git push origin "refs/tags/v$VERSION"', promote)
        self.assertLess(publish.index("--tag"), publish.index("GPG_PRIVATE_KEY"))
        self.assertIn("release,ci-smoke-unit -Dgpg.skip=false", publish)
        self.assertNotIn("secrets.", prepare)
        self.assertNotIn("RELEASE_PAT", prepare + publish)

    def test_separate_local_database_and_ci_surefire_profiles(self):
        xml = ET.parse(ROOT / "pom.xml")
        ns = {"m": "http://maven.apache.org/POM/4.0.0"}
        configs = {}
        for profile in xml.findall("m:profiles/m:profile", ns):
            config = profile.find("m:build/m:plugins/m:plugin[m:artifactId='maven-surefire-plugin']/m:configuration", ns)
            if config is not None:
                configs[profile.findtext("m:id", namespaces=ns)] = config
        unit, neon = configs["ci-smoke-unit"], configs["neon-gate"]
        self.assertEqual("unit,smoke", unit.findtext("m:groups", namespaces=ns))
        self.assertIn("neon", unit.findtext("m:excludedGroups", namespaces=ns).split(","))
        self.assertEqual("neon", neon.findtext("m:groups", namespaces=ns))
        self.assertEqual({"**/*NeonIT.java", "**/JdbcBulkStorePostgresIT.java"},
                         {node.text for node in neon.findall("m:includes/m:include", ns)})
        self.assertEqual("true", neon.findtext("m:failIfNoTests", namespaces=ns))
        self.assertEqual("${project.build.directory}/surefire-neon-reports", neon.findtext("m:reportsDirectory", namespaces=ns))
        self.assertIsNone(unit.find("m:reportsDirectory", ns))


class ReleaseReceiptTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        initial = os.getcwd()
        self.addCleanup(os.chdir, initial)
        os.chdir(self.folder.name)
        self.env = patch.dict(os.environ, GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")
        self.env.start()
        self.addCleanup(self.env.stop)
        self.git("init", "-q")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.invalid")
        Path("pom.xml").write_text('<project xmlns="http://maven.apache.org/POM/4.0.0"><version>1.0.0</version></project>')
        inventory_file = Path(proof.INVENTORY)
        inventory_file.parent.mkdir(parents=True)
        inventory_file.write_text((ROOT / proof.INVENTORY).read_text())
        self.git("add", ".")
        self.git("commit", "-qm", "Tested source")
        self.source = proof.git("rev-parse", "HEAD")
        self.receipt_path = Path(f"docs/release-evidence/bulk-neon/{self.source}.json")
        self.receipt_path.parent.mkdir(parents=True)
        self.receipt = {"status": "passed", "commit": self.source, "tree": proof.git("rev-parse", "HEAD^{tree}"),
                        "tests": json.loads(inventory_file.read_text()), "test_counts": dict(tests=18, skipped=0, errors=0, failures=0),
                        "cleanup": dict(branch_absent=True, endpoints_absent=True), "pg_version_num": 170005,
                        "owner": "owner", "runtime": "runtime", "database": "db",
                        "started_utc": "2026-11-28T12:00:00.823+00:00", "finished_utc": "2026-11-28T12:08:00Z",
                        "expires_at": "2026-11-28T13:30:00Z", "tls": "verify-full", "project_id": "project", "parent_id": "br-parent",
                        "branch_id": "br-child", "endpoint_id": "ep-child"}

    @staticmethod
    def git(*args):
        subprocess.run(["git", *args], check=True, capture_output=True)

    def attest(self, **changes):
        self.receipt_path.write_text(json.dumps(dict(self.receipt, **changes)))
        self.git("add", ".")
        self.git("commit", "-qm", "Reviewed receipt")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")
        return proof.git("rev-parse", "HEAD")

    def test_reviewed_child_attests_only_its_parent_and_matching_pom(self):
        attestation = self.attest()
        self.assertEqual(self.source, proof.source_and_receipt(attestation, "1.0.0"))
        self.git("tag", "-a", "v1.0.0", self.source, "-m", "Release", "-m", f"{proof.TRAILER}: {attestation}")
        self.git("checkout", "-q", "--detach", self.source)
        self.assertEqual((attestation, self.source), proof.proof_from_tag("v1.0.0"))
        self.assertEqual(self.source, proof.source_and_receipt(attestation, "1.0.0", tagged=self.source))
        with self.assertRaises(proof.AttestationError):
            proof.source_and_receipt(attestation, "1.0.1")
        with self.assertRaises(proof.AttestationError):
            proof.source_and_receipt(attestation, "1.0.0", tagged=attestation)

    def test_unreviewed_parent_and_additional_files_are_rejected(self):
        Path("unrelated").write_text("change")
        attestation = self.attest()
        with self.assertRaises(proof.AttestationError):
            proof.source_and_receipt(attestation, "1.0.0")
        self.git("update-ref", "refs/remotes/origin/main", self.source)
        with self.assertRaises(subprocess.CalledProcessError):
            proof.source_and_receipt(attestation, "1.0.0")

    def test_lightweight_or_ambiguous_tag_is_rejected(self):
        attestation = self.attest()
        self.git("tag", "v1.0.0", self.source)
        with self.assertRaises(proof.AttestationError):
            proof.proof_from_tag("v1.0.0")
        self.git("tag", "-d", "v1.0.0")
        self.git("tag", "-a", "v1.0.0", self.source, "-m",
                 f"Release\n\n{proof.TRAILER}: {attestation}\n{proof.TRAILER}: {attestation}")
        self.git("checkout", "-q", "--detach", self.source)
        with self.assertRaises(proof.AttestationError):
            proof.proof_from_tag("v1.0.0")

    def test_incomplete_failed_skipped_or_foreign_receipt_is_rejected(self):
        inventory = self.receipt["tests"].copy()
        inventory.pop(next(iter(inventory)))
        for changes in (dict(tests=inventory), dict(test_counts=dict(tests=18, skipped=1, errors=0, failures=0)),
                        dict(test_counts=dict(tests=18, skipped=False, errors=0, failures=0)),
                        dict(status="failed"), dict(tree="a" * 40), dict(commit="b" * 40), dict(tls="require"),
                        dict(owner="runtime"), dict(runtime=""), dict(started_utc="2026-11-28T12:00:00"),
                        dict(finished_utc="2026-11-28T13:31:00Z"), dict(expires_at="2026-11-28T15:00:00Z"),
                        dict(branch_id="br-parent"), dict(cleanup=dict(branch_absent=True, endpoints_absent=False))):
            with self.subTest(changes=list(changes)):
                attestation = self.attest(**changes)
                with self.assertRaises(proof.AttestationError):
                    proof.source_and_receipt(attestation, "1.0.0")
                self.git("checkout", "-q", "--detach", self.source)
                self.receipt_path.parent.mkdir(parents=True, exist_ok=True)


class GitHubReviewTest(unittest.TestCase):
    def setUp(self):
        self.repo = "example/bulk"
        self.sha, self.head, self.tree = "a" * 40, "b" * 40, "c" * 40
        self.pr = dict(merged_at="2026-11-24T12:00:00Z", merge_commit_sha=self.sha, number=13,
                       base=dict(repo={"full_name": self.repo}, ref="main"), head=dict(sha=self.head), user={"login": "author"})
        self.detail = dict(self.pr, merged=True, merged_by=dict(login="author", type="User"))
        base = "repos/" + self.repo
        self.api = {f"{base}/commits/{self.sha}/pulls?per_page=100": [self.pr], f"{base}/pulls/13": self.detail,
                    f"{base}/git/commits/{self.head}": {"tree": {"sha": self.tree}},
                    f"{base}/collaborators/author/permission": {"permission": "write"}}

    def verify(self):
        with patch.object(proof, "api", side_effect=lambda path, paginate=False: self.api[path]):
            proof.verify_review(self.repo, self.sha, self.tree)

    def test_accepts_single_maintainer_merging_their_exact_receipt_tree(self):
        self.verify()
        self.assertNotEqual(self.sha, self.head)

    def test_rejects_foreign_forged_or_unendorsed_evidence(self):
        for path, changes in ((f"git/commits/{self.head}", dict(tree={"sha": "d" * 40})),
                              ("collaborators/author/permission", dict(permission="read")),
                              ("pulls/13", dict(merged=False)), ("pulls/13", dict(merged_by=dict(type="Bot")))):
            with self.subTest(path=path), patch.dict(self.api[f"repos/{self.repo}/{path}"], changes):
                with self.assertRaises(proof.AttestationError):
                    self.verify()
        for changes in (dict(merged_at=None), dict(merge_commit_sha=self.head),
                        dict(base=dict(repo={"full_name": "other/repo"}, ref="main"))):
            with self.subTest(changes=changes), patch.dict(self.pr, changes):
                with self.assertRaises(proof.AttestationError):
                    self.verify()
        self.api[f"repos/{self.repo}/commits/{self.sha}/pulls?per_page=100"] = []
        with self.assertRaises(proof.AttestationError):
            self.verify()
