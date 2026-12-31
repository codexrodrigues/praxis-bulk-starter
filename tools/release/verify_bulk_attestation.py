"""Authenticate the reviewed local test receipt before tagging and again before signing."""

import argparse
from datetime import datetime, timedelta
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET


TRAILER = "Bulk-Release-Attestation"
INVENTORY = "tools/release/bulk-neon-tests.json"
SHA = re.compile(r"[0-9a-f]{40}")
VERSION = re.compile(r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?")


class AttestationError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise AttestationError(message)


def git(*args):
    return subprocess.check_output(["git", *args], text=True).rstrip("\n")


def api(path, paginate=False):
    options = ["--paginate", "--slurp"] if paginate else []
    data = json.loads(subprocess.check_output(["gh", "api", *options, path]))
    return [item for page in data for item in page] if paginate else data


def verify_review(repository, attestation, parents, tree):
    repo = f"repos/{repository}"
    pulls = api(f"{repo}/commits/{attestation}/pulls?per_page=100", paginate=True)
    matches = [pr for pr in pulls if pr.get("merged_at") and pr["merge_commit_sha"] == attestation
               and pr["base"]["repo"]["full_name"] == repository and pr["base"]["ref"] == "main"]
    require(len(matches) == 1, "Expected the merged receipt PR for this attestation on main.")
    pr = api(f"{repo}/pulls/{matches[0]['number']}")
    require(pr.get("merged") is True and pr["merge_commit_sha"] == attestation
            and pr["base"]["repo"]["full_name"] == repository and pr["base"]["ref"] == "main",
            "The PR must have merged this exact receipt commit into this repository's main.")
    head = pr["head"]["sha"]
    require(len(parents) == 1 or parents[1] == head, "The merge's second parent must be the endorsed PR head.")
    reviewed = api(f"{repo}/git/commits/{head}")
    require(pr["commits"] == 1 and [p["sha"] for p in reviewed["parents"]] == [parents[0]],
            "The receipt PR must contain one commit directly on the tested main commit.")
    require(reviewed["tree"]["sha"] == tree, "Merged tree differs from the receipt PR head.")
    merger = pr["merged_by"]
    require(merger["type"] == "User", "A maintainer must endorse the receipt by merging its PR.")
    permission = api(f"{repo}/collaborators/{merger['login']}/permission")["permission"]
    require(permission in {"admin", "maintain", "write"}, "The receipt PR merger must have repository write permission.")


def utc_time(value):
    require(isinstance(value, str), "Expected an explicit UTC timestamp.")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(parsed.utcoffset() == timedelta(0), "Expected an explicit UTC timestamp.")
    return parsed


def verify_receipt(attestation, version, tagged=None):
    require(SHA.fullmatch(attestation), "Expected the full attestation commit SHA.")
    require(VERSION.fullmatch(version), "Provide the explicit release version already present in the candidate POM.")
    revision, *parents = git("rev-list", "--parents", "-1", attestation).split()
    require(revision == attestation and len(parents) in (1, 2),
            "Expected a linear receipt commit or a two-parent receipt PR merge.")
    source = parents[0]
    require(tagged is None or source == tagged, "The annotated release tag must point directly to the tested source.")
    subprocess.run(["git", "merge-base", "--is-ancestor", attestation, "refs/remotes/origin/main"], check=True)
    path = f"docs/release-evidence/bulk-neon/{source}.json"
    require(git("diff-tree", "--no-commit-id", "--name-status", "--no-renames", "-r", source, attestation) == f"A\t{path}",
            "The attestation commit must add only the receipt named for the tested source.")
    require(git("ls-tree", attestation, "--", path).startswith("100644 blob "), "Expected a regular receipt file.")
    pom = ET.fromstring(git("show", f"{source}:pom.xml"))
    require(pom.findtext("{http://maven.apache.org/POM/4.0.0}version") == version,
            "The requested version must already be committed in the tested source POM. Prepare and test that commit first.")
    receipt = json.loads(git("show", f"{attestation}:{path}"))
    inventory = json.loads(git("show", f"{source}:{INVENTORY}"))
    require(receipt["commit"] == source and receipt["tree"] == git("rev-parse", f"{source}^{{tree}}"),
            "Receipt commit or tree differs from the tested source.")
    require(receipt["status"] == "passed" and receipt["cleanup"]["branch_absent"] is True
            and receipt["cleanup"]["endpoints_absent"] is True, "The database run or its physical cleanup was incomplete.")
    for field in ("project_id", "parent_id", "branch_id", "endpoint_id", "owner", "runtime", "database"):
        require(isinstance(receipt[field], str) and receipt[field].strip(), f"Missing receipt identity: {field}")
    require(receipt["owner"] != receipt["runtime"], "Owner and runtime identities must be distinct.")
    start, finish, expires = (utc_time(receipt[k]) for k in ("started_utc", "finished_utc", "expires_at"))
    require(start <= finish <= expires and start < expires <= start + timedelta(minutes=90),
            "Expected a completed UTC campaign within the assigned child TTL of up to 90 minutes.")
    require(receipt["branch_id"] != receipt["parent_id"], "A dedicated child is required.")
    require(type(receipt["pg_version_num"]) is int and receipt["pg_version_num"] // 10000 == 17
            and receipt["tls"] == "verify-full", "Expected a PostgreSQL 17 run with verified TLS.")
    expected = {name: sorted(methods) for name, methods in inventory.items()}
    observed = {name: sorted(methods) for name, methods in receipt["tests"].items()}
    expected_count = sum(map(len, expected.values()))
    require(expected_count >= 18 and all(len(set(v)) == len(v) for v in expected.values())
            and observed == expected, f"The {expected_count} required test methods must match the source inventory.")
    counts = receipt["test_counts"]
    require(isinstance(counts, dict) and all(type(value) is int for value in counts.values())
            and counts == {"tests": expected_count, "skipped": 0, "errors": 0, "failures": 0},
            f"Expected {expected_count} successful tests, zero skipped, errors or failures.")
    return parents


def proof_from_tag(tag):
    require(tag.startswith("v") and VERSION.fullmatch(tag[1:]), "Expected a release tag.")
    ref = f"refs/tags/{tag}"
    require(git("cat-file", "-t", ref) == "tag", "Expected an annotated release tag.")
    attestation = git("for-each-ref", f"--format=%(contents:trailers:key={TRAILER},valueonly)", ref)
    require(SHA.fullmatch(attestation), "Expected a single full attestation SHA in the tag trailer.")
    header = git("cat-file", "-p", ref).split("\n\n", 1)[0].splitlines()
    require(len(header) >= 2 and header[1] == "type commit", "The tag must point directly to a commit.")
    target = git("rev-parse", f"{ref}^{{commit}}")
    require(git("rev-parse", "HEAD") == target, "The publishing checkout must be the tagged revision.")
    return attestation, target


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--attestation")
    mode.add_argument("--tag")
    args = parser.parse_args()
    if args.tag:
        require(args.tag == "v" + args.version, "Tag differs from the explicit release version.")
        attestation, tagged = proof_from_tag(args.tag)
    else:
        attestation, tagged = args.attestation, None
        require(git("rev-parse", "refs/remotes/origin/main") == attestation,
                "Dispatch on the reviewed receipt commit at the tip of main.")
    parents = verify_receipt(attestation, args.version, tagged)
    verify_review(os.environ["GITHUB_REPOSITORY"], attestation, parents, git("rev-parse", f"{attestation}^{{tree}}"))
    print(parents[0])


if __name__ == "__main__":
    try:
        main()
    except (AttestationError, KeyError, TypeError, ValueError, AttributeError, ET.ParseError, subprocess.CalledProcessError) as error:
        sys.exit(f"Release attestation rejected: {error}")
