"""Secret checks for the exact Git history Worklink is about to publish."""

from __future__ import annotations

import codecs
import json
import os
import re
import subprocess
from typing import Iterable, Literal, Protocol

from mimir.redaction import redact_text
from mimir.secret_scan import secret_matches

_OID = re.compile(rb"[0-9a-f]{40}|[0-9a-f]{64}")
_QUOTED_GIT_PATH = re.compile(rb'"(?:[^"\\\n]|\\[0-3][0-7]{2}|\\[abfnrtv"\\])*"')
# Walk actual commit objects. Legacy grafts can hide parents even with
# replacement refs disabled; Git warns about them when reading the graph.
_HISTORY = ("-c", "core.commitGraph=false", "-c", "advice.graftFileDeprecated=true", "rev-list")


class GitBytes(Protocol):
    def __call__(self, *args: str, input: bytes | None = None) -> subprocess.CompletedProcess[bytes]: ...


class SecretScanIncomplete(RuntimeError):
    """Only a fixed diagnostic may escape a failed Git read."""


class CommittedSecretRefused(RuntimeError):
    def __init__(
        self, message: str, file: str | None = None, *, kind: Literal["content", "message", "name"] = "content",
    ) -> None:
        super().__init__(message)
        self.file = file
        self.kind = kind


def secret_in_git_paths(text: str) -> bool:
    """Look at names before and after Git's C-style quoting."""
    return bool(secret_matches(text)) or any(
        secret_matches(_text(codecs.escape_decode(match[0][1:-1])[0]))
        for match in _QUOTED_GIT_PATH.finditer(os.fsencode(text))
    )


def display_path(path: str, matches: Iterable[str] = ()) -> str | None:
    """Return a safe path for a refusal, checking it before escaping or shortening."""
    if secret_matches(path) or redact_text(path) != path:
        return None
    # A name alone may not match but can still show part of the detected value.
    fragment_length = 8
    path_fragments = {path[i:i + fragment_length] for i in range(len(path) - fragment_length + 1)}
    if any(value[i:i + fragment_length] in path_fragments
           for value in matches for i in range(len(value) - fragment_length + 1)):
        return None
    # ASCII JSON quotes control characters and unusual Git path bytes. Escape
    # characters that could break code spans or be interpreted by GitHub.
    escaped = json.dumps(path, ensure_ascii=True)[1:-1].translate(str.maketrans({
        "`": r"\u0060", "<": r"\u003c", ">": r"\u003e", "@": r"\u0040", "&": r"\u0026",
    }))
    return escaped if len(escaped) <= 240 else f"{escaped[:118]}...{escaped[-119:]}"


def _read(
    git: GitBytes, kind: str, *args: str, input: bytes | None = None, missing: bool = False, warnings: bool = False,
) -> bytes:
    reason = f"could not complete the secret check ({kind})"
    try:
        result = git("--no-replace-objects", *args, input=input)
    except (OSError, RuntimeError, TypeError, ValueError, subprocess.SubprocessError):
        raise SecretScanIncomplete(reason) from None
    if result.stderr and not warnings:
        raise SecretScanIncomplete(reason)
    if missing and result.returncode == 1:
        return b""
    if result.returncode != 0 or not isinstance(result.stdout, bytes):
        raise SecretScanIncomplete(reason)
    return result.stdout


def _text(data: bytes) -> str:
    return data.decode("utf-8", errors="surrogateescape")


def _parent_has_value(git: GitBytes, parents: Iterable[str], value: str) -> bool:
    needle = value.encode("utf-8", errors="surrogateescape")
    first_line, newline, _ = needle.partition(b"\n")
    # Pass the value on stdin, never in a command line or a diagnostic. -l
    # produces an output record for a hit; -q can hide errors after a match.
    for parent in parents:
        hits = _read(
            git, "existing values in required parents",
            "grep", "-laFz", "-f", "-", parent, "--",
            input=first_line + b"\n", missing=True,
        )
        if hits and not newline:
            return True
        # Git grep treats each line as a separate pattern. Verify the complete
        # multiline value in the matching blobs before trusting a hit.
        for selector in hits.split(b"\0")[:-1]:
            if needle in _read(git, "parent file content", "cat-file", "blob", os.fsdecode(selector)):
                return True
    return False


def new_content_matches(git: GitBytes, parents: tuple[str, ...], path: str, matches: set[str]) -> set[str]:
    """Keep existing values editable, including a merge carrying one across a rename."""
    for parent in parents:
        # A missing path is normal; an unreadable tree or blob is not.
        entry = _parent_entry(git, parent, path)
        if entry:
            _, kind, oid = entry.split(b"\t", 1)[0].split()
            if kind == b"blob":
                matches -= secret_matches(_text(_read(git, "parent file content", "cat-file", "blob", oid.decode())))
    if len(parents) > 1:
        matches = {value for value in matches if not _parent_has_value(git, parents, value)}
    return matches


def _parent_entry(git: GitBytes, parent: str, path: str) -> bytes:
    return _read(
        git, "required parent paths",
        "--literal-pathspecs", "ls-tree", "--full-tree", "-z", parent, "--", path,
    )


def _own_parents(headers: bytes) -> tuple[str, ...]:
    """The parent lines directly follow the tree line; later headers can quote others."""
    parents = []
    for line in headers.split(b"\n")[1:]:
        if not line.startswith(b"parent "):
            break
        parents.append(line.removeprefix(b"parent ").decode())
    return tuple(parents)


def check_push_secrets(git: GitBytes, destination: str, *, advertised: bytes | None = None) -> str:
    """Check HEAD against the push destination and return the exact commit to send.

    A caller that retries network requests itself passes the output of
    ``git ls-remote`` for the same destination as ``advertised``.
    """
    try:
        head = _read(git, "publication commit", "rev-parse", "--verify", "HEAD^{commit}").removesuffix(b"\n")
        if not _OID.fullmatch(head):
            raise SecretScanIncomplete("could not complete the secret check (publication commit)")

        if advertised is None:
            # SSH and redirects can warn although the list is complete.
            advertised = _read(git, "push destination refs", "ls-remote", "--", destination, warnings=True)
        tips = set()
        for line in advertised.splitlines():
            oid, tab, ref = line.partition(b"\t")
            if not _OID.fullmatch(oid) or not tab or not ref:
                raise SecretScanIncomplete("could not complete the secret check (push destination refs)")
            tips.add(oid)

        published = []
        if tips:
            # A remote tip we cannot read locally cannot exclude any history.
            # Its absence can only widen the scan, up to the full history.
            ordered = sorted(tips)
            objects = _read(
                git, "push destination commits", "cat-file", "--batch-check=%(objectname) %(objecttype)",
                input=b"\n".join(ordered) + b"\n",
            )
            for expected, row in zip(ordered, objects.splitlines(), strict=True):
                oid, _, kind = row.partition(b" ")
                if oid != expected or kind not in {b"commit", b"tag", b"blob", b"tree", b"missing"}:
                    raise SecretScanIncomplete("could not complete the secret check (push destination commits)")
                if kind == b"commit":
                    published.append(oid.decode("ascii"))

        candidate = head.decode("ascii")
        _check_history(git, candidate, published)
        return candidate
    except (CommittedSecretRefused, SecretScanIncomplete):
        raise
    except Exception:
        # Error details from Git parsing may contain commit messages or paths.
        raise SecretScanIncomplete("could not complete the secret check (Git history)") from None


def check_committed_secrets(git: GitBytes, candidate: str, parents: Iterable[str]) -> None:
    """Scan all unpublished commits, including work a later commit removes."""
    parents = tuple(dict.fromkeys(parents))
    if not parents:
        raise SecretScanIncomplete("could not complete the secret check (publication commits)")
    _check_history(git, candidate, parents, parents)


def _check_history(
    git: GitBytes, candidate: str, published: Iterable[str], required_parents: tuple[str, ...] | None = None,
) -> None:
    """Scan what ``published`` doesn't reach.

    Values and names in ``required_parents`` may stay. Without them, each
    commit is compared with its own parents: those are published or scanned
    here too. Unrelated published branches must not decide what may stay.
    """
    published = tuple(published)
    if any(not _OID.fullmatch(os.fsencode(oid)) for oid in (candidate, *published)):
        raise SecretScanIncomplete("could not complete the secret check (publication commits)")
    shallow = _read(git, "history completeness", "rev-parse", "--is-shallow-repository")
    if shallow != b"false\n":
        raise SecretScanIncomplete("could not complete the secret check (incomplete Git history)")
    exclusions = ("--not", *published) if published else ()
    commits = _read(git, "commit history", *_HISTORY, candidate, *exclusions).splitlines()
    if not commits:
        return

    # Reusing a blob already reachable from a required parent publishes no
    # new content. Its path still needs checking, even for an exact rename.
    blobs = set(_read(
        git, "new blobs", *_HISTORY, "--objects", "--no-object-names",
        "--filter=object:type=blob", candidate, *exclusions,
    ).splitlines())
    blobs.discard(candidate.encode())  # Git always lists the explicitly provided positive commit.
    remaining = blobs.copy()
    for oid in commits:
        commit = _read(git, "commit message", "cat-file", "commit", oid.decode())
        headers, separator, _ = commit.partition(b"\n\n")
        if not separator:
            raise SecretScanIncomplete("could not complete the secret check (invalid commit)")
        # The whole object is published, also author names and merged tag messages.
        if secret_matches(_text(commit)):
            raise CommittedSecretRefused(
                "the secret check refused a commit message or other commit metadata", kind="message",
            )

        # A first-parent comparison finds everything that did not already
        # exist at this path in that parent. All unpublished parents are
        # visited separately. With renames disabled, destinations are adds.
        own_parents = _own_parents(headers)
        first_parent = own_parents[:1]
        parents = own_parents if required_parents is None else required_parents
        changes = _read(
            git, "commit paths", "diff-tree", "--root",
            "--no-commit-id", "--no-relative", "--no-renames", "--diff-filter=AMT",
            "--raw", "--no-abbrev", "-r", "-z", *first_parent, oid.decode(), "--",
        )
        records = changes.split(b"\0")
        if records[-1] or len(records) % 2 != 1:
            raise SecretScanIncomplete("could not complete the secret check (invalid commit paths)")
        for header, raw_path in zip(records[:-1:2], records[1::2], strict=True):
            _, _, _, blob, status = header.split()
            path = os.fsdecode(raw_path)
            if status == b"A" and secret_matches(path) and not any(_parent_entry(git, p, path) for p in parents):
                raise CommittedSecretRefused(
                    "the secret check refused a new or renamed file name (file name withheld)", kind="name",
                )
            if blob in blobs:
                remaining.discard(blob)
                matches = secret_matches(_text(_read(git, "file content", "cat-file", "blob", blob.decode())))
                if matches and (matches := new_content_matches(git, parents, path, matches)):
                    file = display_path(path, matches)
                    location = f"`{file}`" if file is not None else "(file name withheld)"
                    raise CommittedSecretRefused(f"the secret check refused changes in {location}", file)
    if remaining:
        raise SecretScanIncomplete("could not complete the secret check (unverified file content)")
