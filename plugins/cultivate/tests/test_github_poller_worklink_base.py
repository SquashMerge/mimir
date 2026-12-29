"""PR repair admission with the separate checkouts created by Cultivate setup."""

import json
from pathlib import Path

import pytest

from mimir import access_control
from mimir.plugins.core import policy_scope
from mimir_cultivate import forge, policy, repository
from mimir_cultivate.worklink import pr_ownership, pr_publish
from tests.test_pr_checkout_lease import _git

# Reuse the shipped poller tests' offline GitHub transport and tool middleware.
with pytest.MonkeyPatch.context() as imports:
    imports.syspath_prepend(str(Path(forge.__file__).parent / "defaults/skills/github-poller/tests"))
    from test_github_poller_own_feedback import (
        BOT, PR_URL, REPO, _dispatch_tool, _fork_review_controller, _review_tool, poller,
    )


@pytest.fixture
def split_worklink_checkouts(monkeypatch, tmp_path):
    resolve_binding = access_control._canonical_repo_binding_resolution
    api = _fork_review_controller(monkeypatch, tmp_path)
    # Use the real inventory instead of the offline controller's binding stub.
    monkeypatch.setattr(access_control, "_canonical_repo_binding_resolution", resolve_binding)
    api.pr["user"]["login"] = BOT
    api.pr["head"]["repo"]["full_name"] = REPO
    api.pr["head"]["ref"] = _git(api.source, "branch", "--show-current")
    base_parent = tmp_path / "worklink" / "base"
    base_parent.mkdir(parents=True)
    api.worklink_base = base_parent / "repo"
    _git(base_parent, "clone", "-q", "-b", "main", str(api.bare), str(api.worklink_base))
    origin = f"https://github.com/{REPO}.git"
    _git(api.worklink_base, "remote", "set-url", "origin", origin)
    api.inventory = {
        "repositories": [{
            "slug": REPO, "root": str(api.source), "mode": "rw", "origin": origin,
            "base_branch": "main", "worklink_base": str(api.worklink_base), "test_command": "git --version",
        }],
        "allowed_roots": [{"root": str(base_parent), "mode": "rw"}],
    }
    api.inventory_path = api.home / "repositories.yaml"
    api.inventory_path.write_text(json.dumps(api.inventory), encoding="utf-8")
    monkeypatch.setenv("WORKLINK_REPO", str(api.source))

    fire = api.fire

    async def fire_with_inventory(*args, **kwargs):
        with policy_scope(api.policy):
            return await fire(*args, **kwargs)

    api.fire = fire_with_inventory
    return api


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["worklink_base", "source"], ids=["dedicated-base", "repository-root"])
async def test_finished_leaf_change_request_dispatches_repair(split_worklink_checkouts, monkeypatch, capsys, target):
    api = split_worklink_checkouts
    monkeypatch.setenv("WORKLINK_REPO", str(getattr(api, target)))
    branch = api.pr["head"]["ref"]
    pr_ownership.begin_leaf_publication(api.home, REPO, branch, 38, 1, head_repo=REPO)
    pr_ownership.bind_leaf_publication(api.home, 38, 1, PR_URL)
    pr_ownership.finish_leaf_publication(api.home, 38, 1, PR_URL)

    _, endpoint = api.feedback("pr_review")
    review = api.records[endpoint]
    review["state"] = "CHANGES_REQUESTED"
    api.review_rows = [review]

    def read(endpoint, token, **kwargs):
        if endpoint == f"repos/{REPO}/pulls?state=open&sort=updated&direction=desc":
            return [api.pr]
        if endpoint == f"repos/{REPO}/pulls/372/reviews":
            return api.review_rows
        return api.http(endpoint, token, **kwargs)[1]

    monkeypatch.setattr(poller, "STATE_DIR", api.persist)
    monkeypatch.setattr(poller, "_gh_api", read)
    token = api.config.env["GITHUB_TOKEN"]
    assert poller._check_pr_reviews(REPO, api.stamp(api.now - 60), token, BOT) == 1
    [item] = map(json.loads, capsys.readouterr().out.splitlines())
    assert item["event_type"] == "pr_review" and item["state"] == "CHANGES_REQUESTED"
    assert item["pr_remediation_review"] is True
    event, auth = await api.fire(item)
    state = auth.repo_review_state
    assert state is not None, event.content
    binding = state.dispatch_binding
    assert binding.candidate_id is not None and binding.candidate_id in event.content, event.content
    assert binding.delivery_transport and binding.actor == "collaborator"
    assert state.action_scope.canonical_root == str(api.source.resolve())
    with policy_scope(api.policy):
        assert policy.pr_remediation_repo_target(REPO) is True
        assert policy.pr_remediation_dispatch_state(auth, binding.candidate_id, api.home) is state

    checkout, _ = await _review_tool(api, auth, "repo_checkout", {"repository": REPO, "pull_request": 372})
    try:
        assert checkout.status == "success", checkout.content
        assert json.loads(checkout.content)["head_sha"] == api.head
        response, effects = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
        assert effects and response.status == "success", response.content
        assert response.content.endswith(": queued")
        assert pr_publish.drain_needed(api.home)
        delivery = pr_ownership.read_pr_ledger(api.home)["deliveries"][binding.delivery_id]
        assert delivery["status"] == "queued"
        assert delivery["order"]["head_oid"] == api.head
        assert delivery["order"]["reviews"][0]["provider_id"] == review["id"]
        assert delivery["order"]["suite_ids"] == ["default"]
    finally:
        with policy_scope(api.policy):
            repository.cleanup_deferred_pr_checkouts(auth)


@pytest.mark.asyncio
@pytest.mark.parametrize("target", ["unrelated", "other_repository_base", "read_only_base"])
async def test_pr_remediation_refuses_untrusted_worklink_base(split_worklink_checkouts, monkeypatch, target):
    api = split_worklink_checkouts
    _, auth = await api.fire(api.feedback("pr_review")[0])
    candidate = auth.repo_review_state.dispatch_binding.candidate_id
    assert candidate is not None  # The turn was offered while Worklink selected the repository root.

    base = api.worklink_base
    if target == "unrelated":
        base = base.with_name("undeclared")
        base.mkdir()
    elif target == "other_repository_base":
        base = base.with_name("other")
        base.mkdir()
        other_root = api.source.parent / "other"
        other_root.mkdir()
        api.inventory["repositories"].append({
            "slug": "owner/other", "root": str(other_root), "mode": "rw",
            "origin": "https://github.com/owner/other.git", "base_branch": "main", "worklink_base": str(base),
        })
    else:
        api.inventory["allowed_roots"][0]["mode"] = "ro"
        writable_sibling = base.parent / "unrelated-writable-root"
        writable_sibling.mkdir()
        api.inventory["allowed_roots"].append({"root": str(writable_sibling), "mode": "rw"})
    api.inventory_path.write_text(json.dumps(api.inventory), encoding="utf-8")
    monkeypatch.setenv("WORKLINK_REPO", str(base))

    with policy_scope(api.policy):
        eligible = policy.pr_remediation_repo_target(REPO)
        dispatch = policy.pr_remediation_dispatch_state(auth, candidate, api.home)
    assert (eligible, dispatch) == (False, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["root", "origin", "removed"])
async def test_pr_remediation_worklink_base_does_not_extend_an_old_scope(split_worklink_checkouts, monkeypatch, change):
    api = split_worklink_checkouts
    _, auth = await api.fire(api.feedback("pr_review")[0])
    candidate = auth.repo_review_state.dispatch_binding.candidate_id
    assert candidate is not None

    if change == "root":
        new_root = api.source.with_name("new-root")
        new_root.mkdir()
        api.inventory["repositories"][0]["root"] = str(new_root)
    elif change == "origin":
        api.inventory["repositories"][0]["origin"] = f"git@github.com:{REPO}.git"
    else:
        api.inventory["repositories"].clear()
    api.inventory_path.write_text(json.dumps(api.inventory), encoding="utf-8")
    monkeypatch.setenv("WORKLINK_REPO", str(api.worklink_base))
    with policy_scope(api.policy):
        expected = None if change == "removed" else True
        assert policy.pr_remediation_repo_target(REPO) is expected
        assert policy.pr_remediation_dispatch_state(auth, candidate, api.home) is None


def test_pr_remediation_defers_when_inventory_changes_between_reads(split_worklink_checkouts, monkeypatch):
    api = split_worklink_checkouts
    monkeypatch.setenv("WORKLINK_REPO", str(api.worklink_base))
    resolve = access_control._canonical_repo_binding_resolution
    edited = False

    def edit_after_first_resolution(repo):
        nonlocal edited
        result = resolve(repo)
        if not edited:
            api.inventory["repositories"][0]["origin"] = f"git@github.com:{REPO}.git"
            api.inventory_path.write_text(json.dumps(api.inventory), encoding="utf-8")
            edited = True
        return result

    monkeypatch.setattr(access_control, "_canonical_repo_binding_resolution", edit_after_first_resolution)
    with policy_scope(api.policy):
        assert policy.pr_remediation_repo_target(REPO) is None
        assert edited
        assert policy.pr_remediation_repo_target(REPO) is True


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["invalid_yaml", "unreadable"])
async def test_pr_remediation_worklink_base_defers_unavailable_inventory(split_worklink_checkouts, monkeypatch, failure):
    api = split_worklink_checkouts
    monkeypatch.setenv("WORKLINK_REPO", str(api.worklink_base))
    item, _ = api.feedback("pr_review")

    def break_inventory():
        if failure == "invalid_yaml":
            api.inventory_path.write_text("repositories: [", encoding="utf-8")
        else:
            api.inventory_path.unlink()
            api.inventory_path.mkdir()  # Deterministic read failure even when the test runs as root.

    break_inventory()
    await api.fire(item, expected=0)

    if failure == "unreadable":
        api.inventory_path.rmdir()
    api.inventory_path.write_text(json.dumps(api.inventory), encoding="utf-8")
    _, auth = await api.fire(item)
    assert auth.repo_review_state.dispatch_binding.candidate_id is not None
    break_inventory()
    response, _ = await _dispatch_tool(api, auth, "code_change", requested_changes="Update file.txt")
    assert response.status == "error" and response.content.startswith("worklink_run deferred:"), response.content
