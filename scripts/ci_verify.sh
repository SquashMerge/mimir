#!/bin/sh
# Verify the captured commit on GitHub, never the latest run on a moving branch.
# Requires git, gh and the Python environment installed by factory bootstrap.
# Outage policy (reading the push destination included): exit 75 and pause. NEVER fall back to a local heavy/full run.
# 0 = every required check succeeded; 1 = secret check refusal or failed CI; 75 = unavailable.
# CI_VERIFY_TIMEOUT_SECONDS defaults to 170 minutes, below factory's 180 minutes.
# CI_VERIFY_START_TIMEOUT_SECONDS (10 minutes) bounds waiting for any required
# check to appear; CI_VERIFY_POLL_SECONDS (30 seconds) controls polling frequency.
# Network commands retry up to 10 consecutive transient failures within the
# deadline (each attempt at most 60 seconds); success resets the count.
# Cleanup has a separate 15-second bound.

python="${UV_PROJECT_ENVIRONMENT:-.venv}/bin/python"
if [ ! -x "$python" ]; then
    echo "CI verify refused: could not complete the secret check (bootstrap Python unavailable)" >&2
    exit 1
fi

# exec: a signal to this process must reach the code that pushes.
exec "$python" - "$0" <<'PY_VERIFY'
import atexit
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
from uuid import uuid4


def refused(reason):
    print("CI verify refused: " + reason, file=sys.stderr)
    raise SystemExit(1)


def interrupted(_signum, _frame):
    raise SystemExit(75)


for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
    signal.signal(sig, interrupted)

# Bootstrap installs Mimir's dependencies, including PyYAML. Cultivate need
# not be installed: this module and its package are available in the checkout.
root = Path(sys.argv[1]).resolve().parents[1]
sys.path[:0] = [str(root), str(root / "plugins/cultivate")]
try:
    from mimir_cultivate.worklink.publication_secrets import (
        CommittedSecretRefused, SecretScanIncomplete, check_push_secrets,
    )
except Exception:
    refused("could not complete the secret check (scanner unavailable)")

REQUIRED_CHECKS = (
    "pytest (3.11)",
    "pytest (3.12)",
    "pytest (3.13)",
    "pytest-macos (3.11)",
    "pytest-macos (3.12)",
    "pytest-macos (3.13)",
    "pytest-worker-uid",
    "pytest-enforced",
    "pytest-fresh-resolve",
    "skill-conformance",
    "frontend",
    "claude-code-extra-smoke",
    "package",
    "chainlink-cli-audit",
    "worklink-image-identity",
)


def unavailable(reason):
    print("CI verify unavailable: " + reason, file=sys.stderr)
    raise SystemExit(75)


def seconds(name, default):
    try:
        value = float(os.environ.get(name, default))
    except ValueError:
        unavailable(name + " must be a positive number")
    if not math.isfinite(value) or value <= 0:
        unavailable(name + " must be a positive number")
    return value


started = time.monotonic()
budget = seconds("CI_VERIFY_TIMEOUT_SECONDS", 170 * 60)
# Even an override cannot run into factory's 180-minute kill timeout.
if budget > 170 * 60:
    unavailable("deadline must not exceed 170 minutes")
deadline = started + budget
start_budget = seconds("CI_VERIFY_START_TIMEOUT_SECONDS", 600)
poll_seconds = seconds("CI_VERIFY_POLL_SECONDS", 30)
git_env = {
    **os.environ, "GIT_TERMINAL_PROMPT": "0", "GH_PROMPT_DISABLED": "1", "GIT_NO_LAZY_FETCH": "1",
}


def remaining():
    left = deadline - time.monotonic()
    if left <= 0:
        unavailable("deadline reached")
    return left


MAX_CONSECUTIVE_TRANSIENT_FAILURES = 10
TRANSIENT_ERRORS = re.compile(
    r"error connecting to api[.]github[.]com|could not resolve host|"
    r"connection reset|timed out|"
    r"(?:HTTP(?:/\d(?:[.]\d)?)?\s+|returned error:\s*)5\d\d\b",
    re.IGNORECASE,
)
PERMANENT_HTTP_ERRORS = re.compile(
    r"(?:HTTP(?:/\d(?:[.]\d)?)?\s+|returned error:\s*)4\d\d\b", re.IGNORECASE,
)


def command(*args, until=None, input=None):
    # This counter spans retries of one operation, not the lifetime of verify:
    # returning successfully resets it before the next push/poll operation.
    consecutive = 0
    command_deadline = min(deadline, until) if until is not None else deadline
    while True:
        left = remaining()
        if until is not None:
            left = min(left, command_deadline - time.monotonic())
        if left <= 0:
            unavailable("no required checks started before command timeout")
        try:
            result = subprocess.run(
                args, check=True, capture_output=True, text=True, input=input,
                timeout=min(left, 60), env=git_env,
            )
            remaining()
            return result.stdout
        except subprocess.TimeoutExpired:
            # A bounded network attempt timing out is transient, but cannot
            # extend either the overall deadline or the initial-start bound.
            pass
        except subprocess.CalledProcessError as exc:
            evidence = (exc.stderr or "") + "\n" + (exc.stdout or "")
            if PERMANENT_HTTP_ERRORS.search(evidence) or not TRANSIENT_ERRORS.search(evidence):
                unavailable(f"{args[0]} failed with a non-transient error")
        except (OSError, UnicodeError, subprocess.SubprocessError) as exc:
            unavailable(f"{args[0]} could not run ({type(exc).__name__})")
        remaining()
        if until is not None and time.monotonic() >= command_deadline:
            unavailable("no required checks started before command timeout")
        consecutive += 1
        if consecutive >= MAX_CONSECUTIVE_TRANSIENT_FAILURES:
            unavailable("consecutive transient failure limit reached")
        print(
            f"Retrying {args[0]} after transient failure {consecutive}/"
            f"{MAX_CONSECUTIVE_TRANSIENT_FAILURES}", file=sys.stderr, flush=True,
        )
        time.sleep(min(poll_seconds, remaining(), max(0, command_deadline - time.monotonic())))


# origin's fetch URL is a local sandbox path; only its push URL identifies GitHub.
push_url = command("git", "remote", "get-url", "--push", "--all", "origin").removesuffix("\n")
match = re.fullmatch(
    r"(?:https://github[.]com/|ssh://git@github[.]com/|git@github[.]com:)"
    r"([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+?)(?:[.]git)?/?",
    push_url,
)
if match is None:
    unavailable("cannot derive owner/name from origin push URL")
REPO = match.group(1)

# Use the captured URL for both operations. A command-local remote with an
# explicit pushurl prevents pushInsteadOf from selecting a different target.
destination = "mimir-qualify-" + uuid4().hex
git = (
    "git", "-c", f"remote.{destination}.url={push_url}", "-c", f"remote.{destination}.pushurl={push_url}",
)


def fetch_new_branches(advertised):
    """Get branch tips that moved after this checkout was made, without writing a ref.

    Without them, commits that are already public count as new, and a refusal
    of those is nothing a repair of the code can fix.
    """
    tips = {oid for oid, _, ref in (line.partition("\t") for line in advertised.splitlines())
            if ref.startswith("refs/heads/") and re.fullmatch("[0-9a-f]{40}|[0-9a-f]{64}", oid)}
    known = scan_git("--no-replace-objects", "cat-file", "--batch-check=%(objectname) %(objecttype)",
                     input="".join(f"{oid}\n" for oid in sorted(tips)).encode())
    missing = [row.split()[0].decode() for row in known.stdout.splitlines() if row.endswith(b" missing")]
    if missing:
        command(
            *git, "--no-replace-objects", "-c", "maintenance.auto=false", "-c", "gc.auto=0", "fetch",
            "--quiet", "--no-tags", "--no-write-fetch-head", "--recurse-submodules=no", "--stdin",
            "--", destination, input="".join(f"{oid}\n" for oid in missing),
        )


def scan_git(*args, input=None):
    # A slow or overloaded host is an outage; no repair of the code can fix it.
    try:
        return subprocess.run(
            [*git, *args], input=input, capture_output=True, timeout=min(remaining(), 60), env=git_env,
        )
    except subprocess.TimeoutExpired:
        unavailable("the secret check timed out")


# Network requests stay outside the check: they are retried, and a failure is
# an outage. Only what the check finds in local history needs a repair.
advertised = command(*git, "--no-replace-objects", "ls-remote", "--", destination)
fetch_new_branches(advertised)
try:
    sha = check_push_secrets(scan_git, destination, advertised=advertised.encode())
except (CommittedSecretRefused, SecretScanIncomplete) as exc:
    refused(str(exc))

ref = f"refs/heads/qualify/factory-{sha}"
push = (*git, "--no-replace-objects", "push", "--no-follow-tags", "--recurse-submodules=no", "--", destination)


def cleanup():
    # A second signal must not leave the qualification branch behind.
    for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, signal.SIG_IGN)
    try:
        subprocess.run(
            [*push, ":" + ref], timeout=15, env=git_env, capture_output=True, check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        pass


# Cleanup is needed even if the push times out after updating the remote.
# A preflight refusal must never push anything, including a deletion.
atexit.register(cleanup)
command(*push, f"{sha}^{{commit}}:{ref}")
start_deadline = min(deadline, time.monotonic() + start_budget)
seen_required = False


def rows(path, key):
    """Every row of a paginated GitHub list; a malformed answer never passes."""
    # Explicit pagination avoids dropping superseded or late-page rows.
    raw = command(
        "gh", "api", f"repos/{REPO}/{path}", "--paginate", "--slurp",
        until=None if seen_required else start_deadline,
    )
    remaining()
    pages = json.loads(raw)
    if not isinstance(pages, list) or not pages:
        raise ValueError(f"expected paginated {key} objects")
    if not all(isinstance(page, dict) and isinstance(page.get(key), list) for page in pages):
        raise ValueError(f"expected {key} list")
    return [row for page in pages for row in page[key]]


while True:
    remaining()
    if not seen_required and time.monotonic() >= start_deadline:
        unavailable("no required checks started")
    try:
        # Other events can test the same commit. A pull request even reports
        # pytest-macos (3.11) and (3.12) without running them. Only count the runs
        # that a push to this commit's own ref started; a rerun keeps its check suite.
        branch = f"qualify/factory-{sha}"
        suites = {
            run["check_suite_id"]
            for run in rows(
                f"actions/runs?event=push&branch={branch}&head_sha={sha}&per_page=100", "workflow_runs",
            )
            if (run["event"], run["head_branch"], run["head_sha"]) == ("push", branch, sha)
        }
        newest = {}
        for check in rows(f"commits/{sha}/check-runs?per_page=100&filter=all", "check_runs"):
            if check["head_sha"] != sha or check["name"] not in REQUIRED_CHECKS:
                continue
            if check["check_suite"]["id"] not in suites:
                continue
            # GitHub check-run IDs increase on reruns. API ordering is not
            # authoritative, including when a rerun crosses a page boundary.
            name = check["name"]
            if name not in newest or check["id"] > newest[name]["id"]:
                newest[name] = check
        completed = {
            name: check["conclusion"]
            for name, check in newest.items() if check["status"] == "completed"
        }
    except (ValueError, KeyError, TypeError):
        unavailable("invalid workflow-runs or check-runs response")

    seen_required = seen_required or bool(newest)
    failures = [name for name, result in completed.items() if result in ("failure", "timed_out")]
    if failures:
        print("CI checks failed: " + ", ".join(failures), file=sys.stderr)
        raise SystemExit(1)
    if any(result != "success" for result in completed.values()):
        unavailable("required check cancelled, skipped, or otherwise inconclusive")
    if all(completed.get(name) == "success" for name in REQUIRED_CHECKS):
        print(f"All {len(REQUIRED_CHECKS)} required checks succeeded on {sha}")
        raise SystemExit(0)
    if not seen_required and time.monotonic() >= start_deadline:
        unavailable("no required checks started")
    pending = [name for name in REQUIRED_CHECKS if completed.get(name) != "success"]
    print("Waiting for: " + ", ".join(pending), file=sys.stderr, flush=True)
    wait = min(poll_seconds, remaining())
    if not seen_required:
        wait = min(wait, max(0, start_deadline - time.monotonic()))
    time.sleep(wait)
PY_VERIFY
