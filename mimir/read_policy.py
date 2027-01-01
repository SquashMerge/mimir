"""Shared confidentiality policy for non-admin filesystem reads."""

from __future__ import annotations

import errno
import os
import re
import stat
import threading
import unicodedata
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from functools import cached_property, lru_cache
from itertools import takewhile
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .memory_proposals import is_protected_model_path, protected_model_targets, same_model_target
from .plugins.core import policy_membership
from .secret_scan import iter_secret_patterns

if TYPE_CHECKING:
    from .tools.refusals import ToolPolicyRefusal

_read_policy_refusal_capture: ContextVar[list[ToolPolicyRefusal] | None] = ContextVar(
    "read_policy_refusal_capture", default=None,
)
_LogRootRoutes = tuple[Path, tuple[tuple[Path, Path], ...]]
_reserved_log_roots: ContextVar[dict[str, _LogRootRoutes] | None] = ContextVar(
    "reserved_log_roots", default=None,
)
_TRAVERSAL_DENIAL_EVENT_LIMIT = 10
_RootStamp = tuple[int, int, int, int, int]
_ServiceRootStamp = tuple[tuple[_RootStamp | None, ...], tuple[_RootStamp | None, ...], Path | None]


@dataclass
class _TraversalDenials:
    tool: str
    lock: threading.Lock = field(default_factory=threading.Lock)
    counts: dict[str, int] = field(default_factory=dict)
    closed: bool = False


_traversal_denials: ContextVar[_TraversalDenials | None] = ContextVar("traversal_denials", default=None)

_PEM_PRIVATE_KEY_PATTERN = re.compile(
    r"-----BEGIN [^-\r\n]*PRIVATE KEY-----", re.IGNORECASE,
)
_BASIC_AUTH_URL_PATTERN = re.compile(
    r"\b[a-z][a-z0-9+.-]*://[^\s/@:]+:[^\s/@]+@", re.IGNORECASE,
)
DEFAULT_FILE_SCAN_LIMIT_MIB = 10
_SECRET_SCAN_LIMIT_BYTES = DEFAULT_FILE_SCAN_LIMIT_MIB * 1024 * 1024
_SECRET_SCAN_BLOCK_BYTES = 64 * 1024
SECRET_SCAN_TOO_LARGE = "secret_scan_too_large"


READ_RESOURCE_OPERATIONS = policy_membership("read_resource_operations")


@lru_cache(maxsize=1)
def _framework_large_tool_results_prefix() -> Path:
    # Deepagents does not export the computed prefix. Read it from the same
    # middleware instance that owns eviction so upstream prefix changes follow.
    from deepagents.middleware.filesystem import FilesystemMiddleware

    prefix = Path(FilesystemMiddleware()._large_tool_results_prefix)
    if not prefix.is_absolute() or ".." in prefix.parts:
        raise RuntimeError("deepagents returned an invalid artifact prefix")
    return prefix


def framework_large_tool_results_root(home: Path | None = None) -> Path | None:
    """Map deepagents' own artifact prefix into Mimir's filesystem backend."""
    if home is None:
        home_raw = os.environ.get("MIMIR_HOME", "").strip()
        if not home_raw:
            return None
        home = Path(home_raw)

    prefix = _framework_large_tool_results_prefix()
    return (home.resolve() / Path(*prefix.parts[1:])).resolve()


def is_large_tool_results_path(path: Path, *, resolved: Path | None = None) -> bool:
    """Return whether a path qualifies for the framework artifact exemption."""
    root = _artifact_root_for_read(resolved)
    if root is None:
        return False
    try:
        resolved = resolved if resolved is not None else path.resolve()
    except (OSError, RuntimeError):
        return False
    return resolved.is_relative_to(root) and not is_operator_secret_read_path(resolved)


def _artifact_root_for_read(resolved: Path | None, home: Path | None = None) -> Path | None:
    policy = _glob_read_policy.get()
    if resolved is not None and policy is not None and policy.home is not None:
        prefix = _framework_large_tool_results_prefix()
        try:
            return policy.resolve_root(policy.home.joinpath(*prefix.parts[1:]))
        except FileNotFoundError:
            # An existing operand cannot be inside an absent artifact root.
            return None
        except (OSError, RuntimeError):
            pass
    return framework_large_tool_results_root(home)


def resolve_large_tool_results_target(raw_path: str) -> Path | None:
    """Resolve a physical or backend-virtual path within the artifact prefix."""
    root = framework_large_tool_results_root()
    home = _resolved_mimir_home()
    if root is None or home is None:
        return None
    candidate = Path(raw_path)
    candidates = (candidate, home / raw_path.lstrip("/"))
    for possible in candidates:
        try:
            resolved = possible.resolve()
        except (OSError, RuntimeError):
            continue
        if resolved == root or resolved.is_relative_to(root):
            return resolved
    return None


def requested_read_target_from_arguments(
    tool_name: str,
    arguments: dict[str, Any] | None,
) -> Any:
    """Return the caller-supplied read selector without validating it."""
    args = arguments if isinstance(arguments, dict) else {}
    if tool_name in {"read_file", "aread"}:
        return args.get("file_path") or args.get("path")
    if tool_name in {"ls", "als", "glob", "aglob", "grep", "agrep"}:
        return args.get("path")
    if tool_name == "file_search":
        return args.get("path_prefix") if "path_prefix" in args else args.get("scope")
    if tool_name == "get_turn":
        return args.get("turn_id")
    return None


def resolved_read_target_from_arguments(
    tool_name: str,
    arguments: dict[str, Any] | None,
) -> str | None:
    """Resolve a read selector for diagnostics without applying read policy."""
    args = arguments if isinstance(arguments, dict) else {}
    home = _resolved_mimir_home()
    if home is None:
        return None

    if tool_name == "file_search":
        prefix = args.get("path_prefix")
        scope = str(args.get("scope") or "all").strip().lower()
        raw_path = prefix if isinstance(prefix, str) and prefix.strip() else scope
        if not isinstance(raw_path, str) or not raw_path.strip() or "\x00" in raw_path:
            return None
        candidate = Path(raw_path.strip())
        if candidate.is_absolute():
            return str(candidate.resolve(strict=False))
        if scope in {"memory", "state"} and candidate.parts[:1] != (scope,):
            candidate = Path(scope) / candidate
        return str((home / candidate).resolve(strict=False))

    raw_path = requested_read_target_from_arguments(tool_name, args)
    if not isinstance(raw_path, str) or not raw_path.strip() or "\x00" in raw_path:
        return None
    candidate = Path(raw_path)
    if not candidate.is_absolute():
        return str((home / candidate).resolve(strict=False))

    # Composite filesystem routes preserve configured absolute paths. Other
    # absolute spellings are backend-virtual paths rooted at MIMIR_HOME.
    try:
        if _relative_to_same_target(candidate, home, lexical_route=True) is not None or any(
            _relative_to_same_target(candidate, root, lexical_route=True) is not None
            for root in configured_non_admin_read_roots()
        ):
            return str(candidate.resolve(strict=False))
    except (OSError, RuntimeError):
        return None
    return str((home / raw_path.lstrip("/")).resolve(strict=False))


def emit_hard_read_denial(
    tool: str, target: Any, reason: str, *, remapped_candidate: str | None = None,
    omitted_count: int | None = None,
) -> None:
    """Record a protected result that the backend actually withheld."""
    from ._context import get_current_turn
    from .tools.budget_gate import _emit_hard_boundary_denied

    turn_context = get_current_turn()
    event_fields: dict[str, Any] = {}
    if remapped_candidate is not None and remapped_candidate != target:
        event_fields["remapped_candidate"] = remapped_candidate
    if omitted_count is not None:
        event_fields["omitted_count"] = omitted_count
    _emit_hard_boundary_denied(
        tool=tool,
        boundary="protected_read_policy",
        reason=reason,
        target=target,
        auth_context=getattr(turn_context, "auth_context", None),
        turn_context=turn_context,
        event_fields=event_fields,
    )


@contextmanager
def limit_traversal_read_denials(tool: str) -> Iterator[None]:
    """Share the event limit across routes and workers for one search."""
    active = _traversal_denials.get()
    if (active is not None and active.tool == tool) or not non_admin_read_filter_enabled():
        yield
        return
    denials = _TraversalDenials(tool)
    token = _traversal_denials.set(denials)
    try:
        yield
    finally:
        _traversal_denials.reset(token)
        with denials.lock:
            # A worker blocked in a filesystem syscall may outlive the search.
            denials.closed = True
        for reason, count in denials.counts.items():
            if count > _TRAVERSAL_DENIAL_EVENT_LIMIT:
                emit_hard_read_denial(
                    tool, None, reason, omitted_count=count - _TRAVERSAL_DENIAL_EVENT_LIMIT,
                )


def emit_traversal_read_denial(tool: str, target: str, reason: str) -> None:
    denials = _traversal_denials.get()
    if denials is None or denials.tool != tool:
        emit_hard_read_denial(tool, target, reason)
        return
    with denials.lock:
        if denials.closed:
            return
        count = denials.counts[reason] = denials.counts.get(reason, 0) + 1
        if count <= _TRAVERSAL_DENIAL_EVENT_LIMIT:
            emit_hard_read_denial(tool, target, reason)


def begin_read_policy_refusal_capture() -> Token[list[ToolPolicyRefusal] | None]:
    """Capture typed pre-execution read refusals for one tool call."""
    return _read_policy_refusal_capture.set([])


def record_read_policy_refusal(message: str) -> None:
    """Publish a typed refusal without changing the backend result contract."""
    from .tools.refusals import ToolPolicyRefusal

    capture = _read_policy_refusal_capture.get()
    if capture is not None:
        capture.append(ToolPolicyRefusal(message))


def end_read_policy_refusal_capture(
    token: Token[list[ToolPolicyRefusal] | None],
) -> ToolPolicyRefusal | None:
    """Return the captured refusal and restore any enclosing capture."""
    captured = _read_policy_refusal_capture.get()
    _read_policy_refusal_capture.reset(token)
    return captured[-1] if captured else None

_PROTECTED_BASENAMES = frozenset({
    ".env",
    ".envrc",
    "compose.env",
    "credentials.json",
    "credentials.yaml",
    "credentials.yml",
    "identities.json",
    "identities.yaml",
    "identities.yml",
    "pairing_lockout.json",
    "secrets.json",
    "secrets.yaml",
    "secrets.yml",
    "id_rsa",
    "id_ed25519",
    "id_ecdsa",
    "id_dsa",
    ".netrc",
    ".pypirc",
    ".npmrc",
    ".outbound-privacy-key",
    "private-terms.txt",
})
_PROTECTED_DIR_NAMES = frozenset({"credentials", "identities"})
_PROTECTED_SUFFIXES = frozenset({".key", ".pem", ".p12", ".pfx"})
_TEMPLATE_SUFFIXES = frozenset({".example", ".sample", ".template", ".dist"})


def _current_read_auth_context() -> Any:
    from ._context import get_current_turn

    return getattr(get_current_turn(), "auth_context", None)


def _needs_read_filter(auth_context: Any) -> bool:
    if auth_context is None:
        return False
    roles = getattr(auth_context, "roles", ()) or ()
    authority = getattr(auth_context, "service_authority", None)
    service_has_read_scope = bool(
        getattr(authority, "filesystem_read_roots", ())
        or getattr(auth_context, "is_service", False)
    )
    return "admin" not in roles and (
        not getattr(auth_context, "is_service", False) or service_has_read_scope
    )


def non_admin_read_filter_enabled() -> bool:
    """Return whether the current tool caller needs protected-read filtering."""
    policy = _glob_read_policy.get()
    return policy.filter_enabled if policy is not None else _needs_read_filter(_current_read_auth_context())


class _GlobReadPolicy:
    """Call-local inputs to the policy; discovered files are always checked live."""

    def __init__(self) -> None:
        from ._context import get_current_turn

        self.turn = get_current_turn()
        self.auth_context = getattr(self.turn, "auth_context", None)
        self.filter_enabled = _needs_read_filter(self.auth_context)
        self.resolved_roots: dict[Path, tuple[_RootStamp, tuple[tuple[int, int], ...]]] = {}
        self._service_root_stamp: _ServiceRootStamp | None = None
        self._service_roots: tuple[Path, ...] = ()

    @cached_property
    def home(self) -> Path | None:
        return _load_mimir_home()

    @cached_property
    def ci_log_root(self) -> Path | None:
        from .ci_job_logs import LOG_ROOT

        raw_home = os.environ.get("MIMIR_HOME")
        return Path(raw_home).resolve() / LOG_ROOT if raw_home else None

    @cached_property
    def _service_root_inputs(self) -> tuple[tuple[Path, ...], tuple[Path, ...]]:
        from .access_control import _valid_turn_scratch_id

        authority = getattr(self.auth_context, "service_authority", None)
        configured = tuple(Path(root) for root in authority.filesystem_read_roots)
        if self.home is None:
            return configured, configured
        scratch = self.home / "scratch"
        turns = scratch / "turns"
        turn_id = getattr(self.turn, "turn_id", None)
        scratch_entries = (scratch, turns)
        if _valid_turn_scratch_id(turn_id):
            scratch_entries += (turns / turn_id,)
        return (*configured, scratch), (*configured, *scratch_entries)

    def service_roots(self) -> tuple[Path, ...]:
        from .access_control import service_filesystem_read_roots

        authority = getattr(self.auth_context, "service_authority", None)
        if authority is None:
            return ()
        followed, entries = self._service_root_inputs
        try:
            stamp = (
                tuple(_root_stamp(path, follow_symlinks=True) for path in followed),
                tuple(_root_stamp(path, follow_symlinks=False) for path in entries),
                getattr(self.turn, "turn_scratch_path", None),
            )
        except OSError:
            return service_filesystem_read_roots(authority, auth_context=self.auth_context)
        # The static root list excludes the shared scratch area and may include
        # the turn's private one. Re-evaluate those grants if a route changes.
        if stamp != self._service_root_stamp:
            self._service_roots = service_filesystem_read_roots(authority, auth_context=self.auth_context)
            self._service_root_stamp = stamp
        return self._service_roots

    def resolve_root(self, root: Path) -> Path:
        # A folder above the root can be moved and linked back, which leaves the
        # root itself unchanged. Compare the route too; home is fixed for the call.
        parents = takewhile(lambda parent: parent != self.home, root.parents)
        route = (parent.stat(follow_symlinks=False) for parent in parents)
        stamp = (
            _root_identity(root.stat(follow_symlinks=False)),
            tuple((info.st_dev, info.st_ino) for info in route),
        )
        if self.resolved_roots.get(root) == stamp:
            return root
        resolved = root.resolve(strict=True)
        # Only memoize already canonical directories. A symlinked root must
        # still resolve live, even when its new destination has the old inode.
        if resolved == root:
            self.resolved_roots[root] = stamp
        else:
            self.resolved_roots.pop(root, None)
        return resolved


def _root_identity(info: os.stat_result) -> _RootStamp:
    return info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_ctime_ns


def _root_stamp(path: Path, *, follow_symlinks: bool) -> _RootStamp | None:
    try:
        info = path.stat(follow_symlinks=follow_symlinks)
    except (FileNotFoundError, NotADirectoryError):
        return None
    return _root_identity(info)


_glob_read_policy: ContextVar[_GlobReadPolicy | None] = ContextVar("glob_read_policy", default=None)


@contextmanager
def glob_read_policy_scope() -> Iterator[None]:
    """Prepare one glob's policy inputs, shared by its routed backends."""
    if _glob_read_policy.get() is not None:
        yield
        return
    token = _glob_read_policy.set(_GlobReadPolicy())
    try:
        yield
    finally:
        _glob_read_policy.reset(token)


def _read_auth_context() -> Any:
    policy = _glob_read_policy.get()
    return policy.auth_context if policy is not None else _current_read_auth_context()


def _service_read_routes(auth_context: Any) -> tuple[tuple[Path, ...], Callable[[Path], Path]]:
    from .access_control import service_filesystem_read_roots

    policy = _glob_read_policy.get()
    authority = getattr(auth_context, "service_authority", None)
    if (
        policy is not None and policy.auth_context is auth_context
        and getattr(authority, "authority_profile", None) not in {"github", "research"}
        and getattr(authority, "trigger", None) != "upgrade"
        and getattr(auth_context, "proposal_revision", None) is None
    ):
        return policy.service_roots(), policy.resolve_root
    # Roots derived from a live checkout or proposal are grants, not config.
    return service_filesystem_read_roots(authority, auth_context=auth_context), _resolve_read_root


def _resolve_read_root(root: Path) -> Path:
    return root.resolve(strict=True)


def is_model_read_path_protected(path: Path, *, resolved: Path | None = None) -> bool:
    """Screen model-owned paths, with a live identity fast path for glob."""
    policy = _glob_read_policy.get()
    if policy is None or policy.home is None:
        return is_protected_model_path(path)
    try:
        resolved = resolved if resolved is not None else path.resolve(strict=True)
        identity = resolved.stat()
        ancestors = None
        for target, recursive in protected_model_targets(policy.home):
            try:
                protected = target.stat()
            except FileNotFoundError:
                # A currently existing entry cannot alias an absent target.
                continue
            if os.path.samestat(identity, protected):
                return True
            if recursive:
                if ancestors is None:
                    ancestors = [parent.stat() for parent in resolved.parents]
                if any(os.path.samestat(parent, protected) for parent in ancestors):
                    return True
        return False
    except (OSError, RuntimeError, ValueError):
        # Use the full model guard for missing/unverifiable operands, including
        # its protected-name fallback and fail-closed lookup behavior.
        return is_protected_model_path(path)


def _operator_secret_paths() -> tuple[Path, ...]:
    """Return exact secret/config files whose locations are operator supplied."""
    paths: list[Path] = []
    for variable in ("MIMIR_MCP_SERVERS_PATH",):
        raw = os.environ.get(variable, "").strip()
        if raw:
            try:
                path = Path(raw).expanduser().absolute()
            except (OSError, RuntimeError):
                continue
            try:
                path = _resolve_for_protected_name_check(path)
            except (OSError, RuntimeError):
                # Keep the configured name for a live identity check even if
                # canonicalization could not verify it.
                pass
            paths.append(path)
    return tuple(paths)


def _is_dev_fd_operand(path: Path) -> bool:
    return path.parent == Path("/dev/fd") and path.name.isascii() and path.name.isdecimal()


def _resolve_for_protected_name_check(path: Path) -> Path:
    """Resolve available components for a name check without requiring a live target."""
    try:
        return path.resolve()
    except OSError as exc:
        if exc.errno == errno.EBADF and _is_dev_fd_operand(path):
            # Some systems report a closed descriptor here rather than ENOENT.
            return path
        if not isinstance(exc, PermissionError) and exc.errno != errno.ELOOP:
            raise
    except RuntimeError:
        # Before Python 3.13, Path.resolve reports symlink loops this way.
        pass
    # Keep any resolvable prefix (including symlinks to the unavailable name).
    return Path(os.path.realpath(path, strict=False))


def _secret_entry_is_missing(path: Path) -> bool:
    # Unlike Path.exists(), stat distinguishes absence from a failed lookup.
    try:
        path.stat()
    except FileNotFoundError:
        return True
    return False


def _same_secret_target(path: Path, secret: Path) -> bool:
    while True:
        try:
            try:
                return path.samefile(secret)
            except FileNotFoundError:
                if path != secret and (
                    not _secret_entry_is_missing(path) or not _secret_entry_is_missing(secret)
                ):
                    # One absent name cannot alias a known live entry.
                    return False
        except OSError as exc:
            if not isinstance(exc, PermissionError) and exc.errno != errno.ELOOP:
                raise
        if path == secret:
            return True
        # Missing or uninspectable names can still be case/normalization
        # aliases. Walk only matching components, without probing the disk
        # with writes in the operator's secret directory.
        if (
            not path.name
            or unicodedata.normalize("NFC", path.name.casefold())
            != unicodedata.normalize("NFC", secret.name.casefold())
        ):
            return False
        path, secret = path.parent, secret.parent


def is_operator_secret_read_path(path: Path) -> bool:
    """Return whether a path names an operator-configured secret file."""
    secrets = _operator_secret_paths()
    if not secrets or "\x00" in str(path):
        return False
    try:
        operand = path if _is_dev_fd_operand(path) else _resolve_for_protected_name_check(path)
        if _is_dev_fd_operand(operand):
            # /dev/fd/N can stat as a device node rather than the open file.
            try:
                opened = os.fstat(int(operand.name))
            except (ValueError, OverflowError):
                return False
            except OSError as exc:
                if exc.errno == errno.EBADF:
                    return False
                raise
            if operand in secrets:
                return True
            for secret in secrets:
                try:
                    if os.path.samestat(opened, secret.stat()):
                        return True
                except (FileNotFoundError, NotADirectoryError):
                    continue
            return False
        return any(_same_secret_target(operand, secret) for secret in secrets)
    except NotADirectoryError:
        # A path below a regular file cannot name the configured file.
        return False
    except OSError as exc:
        # The shell operand screen also sees literal arguments that cannot be
        # filenames. Other lookup failures leave possible identity unverified.
        return exc.errno != errno.ENAMETOOLONG
    except RuntimeError:
        return True


def _load_mimir_home() -> Path | None:
    home_raw = os.environ.get("MIMIR_HOME", "").strip()
    if not home_raw:
        return None
    try:
        return Path(home_raw).resolve()
    except (OSError, RuntimeError):
        return None


def _resolved_mimir_home() -> Path | None:
    policy = _glob_read_policy.get()
    return policy.home if policy is not None else _load_mimir_home()


def is_mimir_home_root(path: Path, *, resolved: Path | None = None) -> bool:
    """Return whether ``path`` is the home node traversed to reach ``state``."""
    home = _resolved_mimir_home()
    if home is None:
        return False
    try:
        resolved = resolved if resolved is not None else path.resolve()
        return _relative_to_same_target(resolved, home) == Path(".")
    except (OSError, RuntimeError):
        return False


def is_protected_read_path(path: Path) -> bool:
    """Check names, home roots, and channel scope for indexed search results."""
    from ._context import get_current_turn

    auth_context = getattr(get_current_turn(), "auth_context", None)
    return (
        _memory_read_path_denied(path, auth_context)
        or _is_generally_protected_read_path(path)
        or is_current_service_protected_read_path(path)
    )


def _is_generally_protected_read_path(
    path: Path, *, resolved: Path | None = None, model_checked: bool = False,
) -> bool:
    """Check protected names and the general home boundary."""
    try:
        resolved = resolved if resolved is not None else path.resolve()
        home = _resolved_mimir_home()
        home_relative = _relative_to_same_target(resolved, home) if home is not None else None
    except (OSError, RuntimeError):
        return True

    if not model_checked and is_protected_model_path(path):
        return True

    if _has_protected_read_name(resolved, resolved=resolved if model_checked else None):
        return True

    if home is not None and home_relative is not None:
        state = home / "state"
        memory = home / "memory"
        docs = home / "docs"
        skills = home / "skills"
        builtin_skills = home / ".mimir_builtin_skills"
        # Only the fetch cache, not all of `attachments/`: `attachments/inbound`
        # holds uploads from whichever channel sent them, and a generic home
        # root would expose one channel's files to a turn on another.
        attachments = home / "attachments" / "fetch-cache"
        artifact_root = _artifact_root_for_read(resolved if model_checked else None, home)
        from .access_control import current_turn_scratch_root

        turn_scratch = current_turn_scratch_root()
        if not (
            resolved == state
            or resolved.is_relative_to(state)
            or resolved.is_relative_to(memory)
            or resolved == docs
            or resolved.is_relative_to(docs)
            or resolved == skills
            or resolved.is_relative_to(skills)
            or resolved == builtin_skills
            or resolved.is_relative_to(builtin_skills)
            or resolved == attachments
            or resolved.is_relative_to(attachments)
            or artifact_root is not None
            and (resolved == artifact_root or resolved.is_relative_to(artifact_root))
            or turn_scratch is not None
            and (resolved == turn_scratch or resolved.is_relative_to(turn_scratch))
        ):
            try:
                # Recognize another spelling of memory/, without making a
                # distinct HOME directory generally readable through a symlink.
                return _relative_to_same_target(resolved, memory, lexical_route=True) is None
            except (OSError, RuntimeError):
                return True
    return False


def _has_protected_read_name(path: Path, *, resolved: Path | None = None) -> bool:
    """Return whether a path matches the protected-name portion of policy."""
    try:
        resolved = resolved if resolved is not None else _resolve_for_protected_name_check(path)
    except (OSError, RuntimeError):
        return False
    name = resolved.name.casefold()
    suffix = resolved.suffix.casefold()
    return (
        # Template markers exempt only the basename, never its enclosing path.
        suffix not in _TEMPLATE_SUFFIXES
        and (
            name in _PROTECTED_BASENAMES
            or name.startswith(".env.")
            or suffix in _PROTECTED_SUFFIXES
        )
        or any(part.casefold() in _PROTECTED_DIR_NAMES for part in resolved.parts)
        or is_operator_secret_read_path(path)
    )


def _relative_to_same_target(
    path: Path, root: Path, *, lexical_route: bool = False,
) -> Path | None:
    """Match a root spelling by live prefix identity, without probing missing names."""
    if path.is_relative_to(root):
        return path.relative_to(root)
    if not path.is_absolute() or len(path.parts) < len(root.parts):
        return None
    prefix = Path(*path.parts[:len(root.parts)])
    try:
        if not prefix.samefile(root):
            return None
        if lexical_route:
            # Symlinks can bring a path under additional restrictions, but a
            # different symlink cannot establish a lexical grant to this root.
            for actual, expected in zip((prefix, *prefix.parents), (root, *root.parents)):
                if actual == expected:
                    break
                if (actual.is_symlink() or expected.is_symlink()) and not os.path.samestat(
                    actual.lstat(), expected.lstat(),
                ):
                    return None
    except (FileNotFoundError, NotADirectoryError):
        return None
    return path.relative_to(prefix)


def _matches_reserved_root(path: Path, root: Path) -> bool:
    if not path.is_absolute() or len(path.parts) < len(root.parts):
        return False
    prefix = Path(*path.parts[:len(root.parts)])
    while prefix != root:
        try:
            return prefix.samefile(root)
        except (FileNotFoundError, NotADirectoryError):
            # A reservation must also cover an alias of a not-yet-created root.
            # Compare missing components without creating a probe on disk.
            if (
                not prefix.name
                or unicodedata.normalize("NFC", prefix.name.casefold())
                != unicodedata.normalize("NFC", root.name.casefold())
            ):
                return False
            prefix, root = prefix.parent, root.parent
    return True


@contextmanager
def reserved_log_read_scope() -> Iterator[None]:
    """Reuse directory routes within one bounded listing or search."""
    token = _reserved_log_roots.set({})
    try:
        yield
    finally:
        _reserved_log_roots.reset(token)


def _resolve_log_route(path: Path) -> Path:
    try:
        return path.resolve(strict=True)
    except (FileNotFoundError, NotADirectoryError):
        # Missing paths still have a reservation; all other errors fail closed.
        return path.resolve(strict=False)


def _resolve_log_directory(path: Path) -> Path:
    """Check one directory entry under an already resolved parent."""
    try:
        if stat.S_ISLNK(path.lstat().st_mode):
            return _resolve_log_route(path)
    except (FileNotFoundError, NotADirectoryError):
        pass
    return path


def _github_log_roots(home_raw: str) -> _LogRootRoutes:
    from .ci_job_logs import LOG_ROOT
    from .repo_test_jobs import LIVE_OUTPUT_ROOT

    cache = _reserved_log_roots.get()
    if cache is not None and home_raw in cache:
        return cache[home_raw]
    home = _resolve_log_route(Path(home_raw))
    state = _resolve_log_directory(home / "state")
    worklink = _resolve_log_directory(state / "worklink")
    routes = (home, (
        (home / LOG_ROOT, _resolve_log_directory(state / LOG_ROOT.name)),
        (home / LIVE_OUTPUT_ROOT, _resolve_log_directory(state / LIVE_OUTPUT_ROOT.name)),
        (home / "state/worklink/transcripts", _resolve_log_directory(worklink / "transcripts")),
    ))
    if cache is not None:
        cache[home_raw] = routes
    return routes


def is_memory_read_path(path: Path, *, resolved: Path | None = None) -> bool:
    """Return whether ``path`` lexically or physically targets this home's memory."""
    home = _resolved_mimir_home()
    if home is None:
        return False
    memory = home / "memory"
    try:
        return (
            _relative_to_same_target(path, memory) is not None
            or _relative_to_same_target(
                resolved if resolved is not None else path.resolve(), _resolve_memory_root(memory, resolved),
            ) is not None
        )
    except (OSError, RuntimeError):
        # If identity could not be checked, keep the channel check in force.
        return True


def _resolve_memory_root(memory: Path, resolved_operand: Path | None) -> Path:
    policy = _glob_read_policy.get()
    if policy is not None and resolved_operand is not None:
        try:
            return policy.resolve_root(memory)
        except (FileNotFoundError, NotADirectoryError):
            pass
    return memory.resolve()


def _channel_memory_read_allowed(root: Path, relative: Path, channel_id: str | None) -> bool:
    if len(relative.parts) < 2:
        return True
    namespace, requested_id = relative.parts[:2]
    requested_root = root / namespace
    channels = root / "channels"
    if requested_root != channels and not same_model_target(requested_root, channels):
        return True
    if requested_id == channel_id:
        return True
    if not channel_id or Path(channel_id).name != channel_id or channel_id in {".", ".."}:
        return False
    requested = requested_root / requested_id
    own = channels / channel_id
    # In the lexical check, keep symlinks from transferring channel ownership.
    # Distinct case-sensitive directory entries also have distinct identities.
    # If both channel folders are absent, same_model_target creates and removes
    # a private probe under the nearest existing parent (normally memory/channels).
    return (
        not requested.is_symlink()
        and not own.is_symlink()
        and same_model_target(requested, own)
    )


def is_memory_read_path_allowed(
    path: Path, auth_context: Any, *, resolved: Path | None = None,
) -> bool:
    """Apply channel scope to memory reads, except for job-bound scheduled ticks.

    A missing path gets the answer it would get if it existed. "Not found" then
    reaches only turns that may read the path, and a refusal does not disclose
    whether another channel has the file.
    """
    home = _resolved_mimir_home()
    channel_id = getattr(auth_context, "channel_id", None)
    authority = getattr(auth_context, "service_authority", None)
    is_job_bound_tick = (
        getattr(authority, "canonical", None) == "scheduler"
        and getattr(authority, "trigger", None) == "scheduled_tick"
        and bool(getattr(authority, "channel_memory_directory", None))
    )
    if home is None:
        return False
    memory = home / "memory"
    try:
        if resolved is None:
            try:
                resolved = path.resolve(strict=True)
            except (FileNotFoundError, NotADirectoryError):
                resolved = Path(os.path.realpath(path))
                # A link through a missing folder can still lead to an existing file.
                if os.path.lexists(resolved):
                    return False
        resolved_memory = _resolve_memory_root(memory, resolved)
        relative = _relative_to_same_target(resolved, resolved_memory)
        if relative is None:
            return False
        if is_job_bound_tick:
            return True
        lexical = _relative_to_same_target(path, memory)
        return _channel_memory_read_allowed(resolved_memory, relative, channel_id) and (
            lexical is None or _channel_memory_read_allowed(memory, lexical, channel_id)
        )
    except (OSError, RuntimeError):
        return False


def _memory_read_path_denied(path: Path, auth_context: Any, resolved: Path | None = None) -> bool:
    return is_memory_read_path(path, resolved=resolved) and not is_memory_read_path_allowed(
        path, auth_context, resolved=resolved,
    )


def protected_read_denial_reason(
    path: Path, *, allow_log_file: bool = True, resolved: Path | None = None, model_checked: bool = False,
) -> str | None:
    """Name the path-policy rule that withholds ``path``, if any."""
    auth_context = _read_auth_context()
    log_access = service_reserved_log_access(path, auth_context, allow_file=allow_log_file)
    return _protected_read_denial_reason(
        path, auth_context, log_access, resolved=resolved, model_checked=model_checked,
    )


def _protected_read_denial_reason(
    path: Path, auth_context: Any, log_access: bool | None,
    *, resolved: Path | None = None, model_checked: bool = False,
) -> str | None:
    # Glob passes a resolution from this verification pass. In the traversal
    # prefilter the model boundary has already been checked on that operand.
    if not model_checked and is_model_read_path_protected(path, resolved=resolved):
        return "protected_name_match"
    if log_access is False:
        return "service_scoped_read_boundary"
    service_scoped = (
        _is_service_scoped_read_path(path, auth_context, resolved=resolved) if log_access is None else log_access
    )
    authority = getattr(auth_context, "service_authority", None)
    # The backend route spans the lease directory, not just this turn's lease.
    # Recheck the live grant so sibling or revoked checkouts cannot be read
    # merely because an earlier authorization admitted the tool call.
    if (
        getattr(auth_context, "is_service", False)
        and getattr(authority, "authority_profile", None) == "github"
        and not service_scoped
    ):
        return "service_scoped_read_boundary"
    memory_scope_denied = _memory_read_path_denied(path, auth_context, resolved)
    service_name_protected = is_current_service_protected_read_path(
        path, resolved=resolved, model_checked=resolved is not None,
    )
    protected_name = _has_protected_read_name(path, resolved=resolved)
    general_protected = _is_generally_protected_read_path(
        path, resolved=resolved, model_checked=resolved is not None,
    )
    # A service root may widen the general home boundary, but it must not erase
    # a protected component consumed by that root.
    if service_scoped and not (service_name_protected or protected_name):
        general_protected = False
    if not (
        memory_scope_denied
        or general_protected
        or service_name_protected
        or protected_name
    ):
        return None
    if (
        getattr(auth_context, "is_service", False)
        and getattr(authority, "filesystem_read_roots", ())
        and (memory_scope_denied or not service_scoped)
    ):
        return "service_scoped_read_boundary"
    if service_name_protected or protected_name:
        return "protected_name_match"
    return "mimir_home_read_boundary"


def is_current_service_protected_read_path(
    path: Path, *, resolved: Path | None = None, model_checked: bool = False,
) -> bool:
    """Apply stricter protected names within service roots and all turns' memory."""
    auth_context = _read_auth_context()
    authority = getattr(auth_context, "service_authority", None)

    roots, resolve_root = _service_read_routes(auth_context)
    home = _resolved_mimir_home()
    if home is not None:
        roots += (home / "memory",)
    if not roots:
        return False
    if is_operator_secret_read_path(path):
        return True
    # Keep authorization and read-boundary enforcement on one security list.
    # Import lazily to avoid a module cycle: access_control imports this module
    # from the authorization path that scans individual file contents.
    from .access_control import _is_service_protected_read_path, _is_trigger_service_protected_read_path

    def is_protected(root: Path, relative: Path) -> bool:
        target = root / relative
        if _glob_read_policy.get() is None or _is_trigger_service_protected_read_path(target):
            return _is_service_protected_read_path(authority, root, relative)
        return not (model_checked and target in (path, resolved)) and is_model_read_path_protected(target)

    for root in roots:
        try:
            lexical = _relative_to_same_target(path, root)
            if lexical is not None and is_protected(root, lexical):
                return True
        except (OSError, RuntimeError, ValueError):
            continue
    try:
        # A missing leaf can still be reached through a symlink to a protected
        # directory. Keep the same policy decision before and after creation.
        resolved = resolved if resolved is not None else path.resolve(strict=False)
    except (OSError, RuntimeError, ValueError):
        return False
    for root in roots:
        try:
            resolved_root = resolve_root(root)
            relative = _relative_to_same_target(resolved, resolved_root)
            if relative is not None and is_protected(resolved_root, relative):
                return True
        except (OSError, RuntimeError, ValueError):
            # Read roots, including the artifact root, may be created lazily.
            # One absent root must not deny a target inside another valid root.
            continue
    return False


def is_github_service(auth_context: Any) -> bool:
    authority = getattr(auth_context, "service_authority", None)
    return bool(getattr(auth_context, "is_service", False)) and (
        getattr(authority, "authority_profile", None) == "github"
    )


def service_reserved_log_access(
    path: Path, auth_context: Any, *, allow_file: bool = True,
) -> bool | None:
    """Apply the GitHub reservation before considering general read grants."""
    if not is_github_service(auth_context):
        return None

    from .ci_job_logs import LOG_ROOT, ci_job_log_lease
    from .repo_test_jobs import LIVE_OUTPUT_ROOT, repo_test_output_lease

    home_raw = os.environ.get("MIMIR_HOME", "").strip()
    if not home_raw:
        return None
    try:
        home, roots = _github_log_roots(home_raw)
        resolved = _resolve_log_route(path)
        state = home / "state"
        requested_in_state = _matches_reserved_root(path, state)
        resolved_in_state = resolved != path and _matches_reserved_root(resolved, state)
        # Outside state, only displaced roots can match. Keep those routes even
        # if the request names the symlink's target directly.
        matched = [
            root for root, target in roots
            if (requested_in_state and _matches_reserved_root(path, root))
            or (resolved_in_state and _matches_reserved_root(resolved, root))
            or (target != root and _matches_reserved_root(resolved, target))
        ]
    except (OSError, RuntimeError):
        return False
    if not matched:
        return None
    if not allow_file:
        return False
    if matched == [home / LOG_ROOT]:
        return ci_job_log_lease(path, auth_context, home=home) is not None
    if matched == [home / LIVE_OUTPUT_ROOT]:
        return repo_test_output_lease(path, auth_context, home=home) is not None
    return False


def is_current_service_scoped_read_path(path: Path) -> bool:
    """Return whether the current turn has a service read grant for the path."""
    auth_context = _read_auth_context()
    log_access = service_reserved_log_access(path, auth_context)
    if log_access is not None:
        return log_access
    return _is_service_scoped_read_path(path, auth_context)


def _is_service_scoped_read_path(
    path: Path, auth_context: Any, *, resolved: Path | None = None,
) -> bool:
    from .access_control import service_filesystem_read_roots

    authority = getattr(auth_context, "service_authority", None)
    if getattr(authority, "authority_profile", None) == "github":
        roots = service_filesystem_read_roots(authority, auth_context=auth_context)
        home = _resolved_mimir_home()
        if home is not None:
            roots = (*roots, home / "memory")
        try:
            root = max(
                (
                    root for root in roots
                    if _relative_to_same_target(path, root, lexical_route=True) is not None
                ),
                key=lambda root: len(root.parts),
            )
            resolved_root = root.resolve(strict=True)
            try:
                resolved = path.resolve(strict=True)
            except (FileNotFoundError, NotADirectoryError):
                # Only missing targets beneath an existing, in-root ancestor
                # may reach the backend's ordinary not-found result. In
                # particular, a symlinked ancestor must not escape this root.
                ancestor = path.parent
                while True:
                    try:
                        resolved_ancestor = ancestor.resolve(strict=True)
                        break
                    except (FileNotFoundError, NotADirectoryError):
                        if ancestor == ancestor.parent:
                            return False
                        ancestor = ancestor.parent
                if _relative_to_same_target(resolved_ancestor, resolved_root) is None:
                    return False
                resolved = path.resolve(strict=False)
            if _relative_to_same_target(resolved, resolved_root) is None:
                return False
            return not is_memory_read_path(path) or is_memory_read_path_allowed(path, auth_context)
        except (OSError, RuntimeError, ValueError):
            return False
    # Main's CI-log check can withhold a scoped grant. The ordinary backend
    # read policy (e.g. access to state/) still applies for other profiles.
    from .ci_job_logs import service_ci_job_log_access

    ci_access = (
        service_ci_job_log_access(path, auth_context)
        if _may_match_ci_log_root(path, resolved) else None
    )
    if ci_access is not None:
        return ci_access
    if is_memory_read_path_allowed(path, auth_context, resolved=resolved):
        return True
    roots, resolve_root = _service_read_routes(auth_context)
    for root in roots:
        try:
            root = resolve_root(root)
            physical = resolved if resolved is not None else path.resolve(strict=True)
            if _relative_to_same_target(physical, root) is not None:
                return True
        except (OSError, RuntimeError):
            continue
    return False


def _may_match_ci_log_root(path: Path, resolved: Path | None) -> bool:
    policy = _glob_read_policy.get()
    if policy is None or resolved != path:
        return True
    try:
        root = policy.ci_log_root
        return root is not None and _matches_reserved_root(path, root)
    except (OSError, RuntimeError):
        # An unverified lookup must still go through the reservation check.
        return True


def _read_secret_patterns(path: Path | None) -> Iterator[re.Pattern[str]]:
    yield from iter_secret_patterns()
    yield _PEM_PRIVATE_KEY_PATTERN
    if path is not None and path.name.lower() == "config" and path.parent.name.lower() == ".git":
        yield _BASIC_AUTH_URL_PATTERN


def text_contains_secret(text: str, *, path: Path | None = None) -> bool:
    """Detect protected credential bodies, including path-specific config forms."""
    return any(pattern.search(text) for pattern in _read_secret_patterns(path))


def _file_secret_denial_reason(
    path: Path, *, check_deadline: Callable[[], None] | None = None,
) -> str | None:
    """Return a denial for a secret or an incomplete scan; propagate deadline aborts."""
    if check_deadline is not None:
        check_deadline()
    try:
        # No read-ahead, and don't wait for a writer if the path became a FIFO.
        with open(
            path, "rb", buffering=0,
            opener=lambda name, flags: os.open(name, flags | getattr(os, "O_NONBLOCK", 0)),
        ) as handle:
            metadata = os.fstat(handle.fileno())
            if not stat.S_ISREG(metadata.st_mode):
                return "protected_read_result"
            # A file at the cap also leaves no room for an EOF check.
            if metadata.st_size >= _SECRET_SCAN_LIMIT_BYTES:
                return SECRET_SCAN_TOO_LARGE
            if check_deadline is not None:
                check_deadline()
            raw = bytearray()
            while len(raw) < _SECRET_SCAN_LIMIT_BYTES:
                block = handle.read(min(_SECRET_SCAN_BLOCK_BYTES, _SECRET_SCAN_LIMIT_BYTES - len(raw)))
                if check_deadline is not None:
                    check_deadline()
                if block is None:
                    return "protected_read_result"
                if not block:
                    break
                raw.extend(block)
            else:
                # At the cap, we cannot confirm EOF without reading more bytes.
                return SECRET_SCAN_TOO_LARGE
    except (OSError, RuntimeError):
        return "protected_read_result"

    # Preserve read_text's UTF-8 replacement and universal newline handling.
    text = raw.decode("utf-8", errors="replace").replace("\r\n", "\n").replace("\r", "\n")
    for pattern in _read_secret_patterns(path):
        if check_deadline is not None:
            check_deadline()
        if pattern.search(text):
            return "protected_read_result"
    if check_deadline is not None:
        check_deadline()
    return None


def file_contains_secret(path: Path) -> bool:
    """Return True for a secret match or a file that could not be fully checked."""
    return _file_secret_denial_reason(path) is not None


def is_tracked_file_in_current_pr_lease(path: Path) -> bool:
    """Allow published content only in the service turn's exact active PR lease.

    The shared lease resolver and containment check fix the reported refusal of a
    tracked, secret-shaped test file when the turn carries repository-scoped PR
    state. Git index membership remains the publication proof: untracked or
    ignored files, protected path names, symlinks, and paths outside the exact
    active lease remain subject to the content veto.
    """
    from ._context import get_current_turn
    from .access_control import (
        _target_within_active_pr_checkout_lease,
        resolve_repository_review_state,
    )
    from .plugins.core import selected_policy_registry

    auth_context = getattr(get_current_turn(), "auth_context", None)
    if not getattr(auth_context, "is_service", False):
        return False
    state, refusal = resolve_repository_review_state(auth_context, path=str(path))
    if refusal is not None or state is None:
        return False
    registry = getattr(auth_context, "repo_pr_scope_registry", None)
    discovered = getattr(auth_context, "server_discovered_pr_states", None)
    policy = selected_policy_registry()
    bound = any(
        constructors is not None and (
            type(registry) is constructors.registry
            or (type(discovered) is constructors.discovered
                and discovered.resolve(state.repo, state.pr_number) is state)
        )
        for protocol in policy.scoped_actions.values()
        if (constructors := getattr(protocol, "trusted_scope", None)) is not None
    )
    if (
        not bound
        and getattr(auth_context, "repo_pr_action_scope", None)
        is not getattr(state, "action_scope", None)
    ):
        return False
    if not _target_within_active_pr_checkout_lease(str(path), state):
        return False
    hooks = policy.policy_consumer_hooks
    return hooks.tracked_file(state, path) if hooks is not None else False


def protected_read_result_reason(
    path: Path, *, text: str | None = None, allow_log_file: bool = True, resolved: Path | None = None,
    check_deadline: Callable[[], None] | None = None,
) -> str | None:
    """Name the path or content rule that withholds one resolved result."""
    auth = _read_auth_context()
    log_access = service_reserved_log_access(path, auth, allow_file=allow_log_file)
    if log_access is False:
        return "service_scoped_read_boundary"
    if is_large_tool_results_path(path, resolved=resolved):
        return None
    path_reason = _protected_read_denial_reason(path, auth, log_access, resolved=resolved)
    if path_reason is not None:
        return path_reason
    reason = None
    if text is not None:
        if text_contains_secret(text, path=path):
            reason = "protected_read_result"
    elif path.is_file():
        reason = _file_secret_denial_reason(path, check_deadline=check_deadline)
    if reason is not None:
        if check_deadline is not None:
            check_deadline()
        if not is_tracked_file_in_current_pr_lease(path):
            return reason
    return None


def result_is_protected(path: Path, *, text: str | None = None) -> bool:
    """Check a result, exempting only published files in an authorized PR lease."""
    return protected_read_result_reason(path, text=text) is not None


def derived_pr_checkout_read_root() -> Path | None:
    """Return the selected plugin's lease routing root, not an authorization grant.

    Unlike lease provisioning, policy discovery must not create directories.
    Keep home/protected-system roots out using the file-tool root validator.
    """
    from .plugins.core import selected_policy_registry
    from .plugins.registry import selected_first_party_available

    if (selected_policy_registry().policy_consumer_hooks is None
            and not selected_first_party_available()):
        return None
    home = _resolved_mimir_home()
    raw = os.environ.get("MIMIR_PR_CHECKOUT_LEASE_ROOT", "").strip()
    if home is None or not raw or "\x00" in raw:
        return None
    from .access_control import _configured_pr_checkout_lease_root
    from .config import _parse_file_tool_roots

    try:
        root = _configured_pr_checkout_lease_root()
        if root is None:
            return None
        validated = _parse_file_tool_roots(raw, home, always_rw=())
    except (OSError, RuntimeError, ValueError):
        return None
    return root if any(Path(path) == root for path, _mode in validated) else None


def configured_non_admin_read_roots() -> tuple[Path, ...]:
    """Return narrow home roots, configured source roots, and /tmp."""
    home_raw = os.environ.get("MIMIR_HOME", "").strip()
    if not home_raw:
        return ()
    try:
        home = Path(home_raw).resolve()
    except (OSError, RuntimeError):
        return ()

    from .config import _parse_file_tool_roots

    raw_configured = os.environ.get("MIMIR_FILE_TOOL_ROOTS", "")
    configured = _parse_file_tool_roots(raw_configured, home)
    configured_paths = [Path(path) for path, _mode in configured]
    configured_path_set = set(configured_paths)
    artifact_root = framework_large_tool_results_root(home)
    from .access_control import current_turn_scratch_root

    turn_scratch = current_turn_scratch_root()
    lease_root = derived_pr_checkout_read_root()
    roots = [
        home / "state",
        home / "memory",
        home / "docs",
        home / "skills",
        home / ".mimir_builtin_skills",
        home / "attachments" / "fetch-cache",
        *((artifact_root,) if artifact_root is not None else ()),
        *((turn_scratch,) if turn_scratch is not None else ()),
        *((lease_root,) if lease_root is not None else ()),
        *configured_paths,
    ]

    # The shared parser intentionally returns canonical paths. Retain any
    # validated spelling supplied by the operator for lexical root selection.
    for entry in raw_configured.split(","):
        path_part, separator, mode_part = entry.strip().rpartition(":")
        has_mode = separator and mode_part.strip().lower() in {"ro", "rw"}
        raw_path = path_part if has_mode else entry
        root = Path(raw_path.strip())
        if not root.is_absolute():
            continue
        try:
            accepted = root.resolve() in configured_path_set
        except (OSError, RuntimeError):
            accepted = False
        if accepted and root not in roots:
            roots.append(root)
    if lease_root is not None:
        # Preserve the validated operator spelling when a parent is a symlink.
        # Containment still binds lexical selection to its physical root below.
        lexical_lease_root = Path(os.environ["MIMIR_PR_CHECKOUT_LEASE_ROOT"].strip())
        if lexical_lease_root not in roots:
            roots.append(lexical_lease_root)
    tmp = Path("/tmp")
    if tmp.is_dir() and tmp not in roots:
        roots.append(tmp)
    return tuple(roots)


def resolve_non_admin_read_target(
    raw_path: Any,
    *,
    scan_file: bool = False,
    allow_home_root: bool = False,
) -> Path | None:
    """Resolve one absolute target within the non-admin read roots.

    ``allow_home_root`` lets a collection operation use HOME as a routing node.
    The backend still filters its descendants. Single-file reads never set it
    and therefore cannot read the home directory itself.
    """
    if not isinstance(raw_path, str) or not raw_path.strip() or "\x00" in raw_path:
        return None
    candidate = Path(raw_path)
    if not candidate.is_absolute():
        return None
    from ._context import get_current_turn
    from .access_control import service_filesystem_read_roots

    auth_context = getattr(get_current_turn(), "auth_context", None)
    authority = getattr(auth_context, "service_authority", None)
    # Execution-only roots must not enter the configured-root list: shell cwd
    # selection also consumes that list. The service resolver validates leases.
    service_roots = service_filesystem_read_roots(authority, auth_context=auth_context)
    root_pairs: list[tuple[Path, Path]] = []
    for root in (*configured_non_admin_read_roots(), *service_roots):
        try:
            resolved_root = root.resolve(strict=True)
        except (OSError, RuntimeError):
            resolved_root = root
        root_pairs.append((root, resolved_root))
    home_raw = os.environ.get("MIMIR_HOME", "").strip()
    try:
        home = Path(home_raw).resolve(strict=True)
        state = (home / "state").resolve(strict=True)
        memory = (home / "memory").resolve(strict=False)
        docs = (home / "docs").resolve(strict=False)
        skills = (home / "skills").resolve(strict=False)
        builtin_skills = (home / ".mimir_builtin_skills").resolve(strict=False)
        attachments = (home / "attachments" / "fetch-cache").resolve(strict=False)
        artifact_root = framework_large_tool_results_root(home)
        from .access_control import current_turn_scratch_root

        turn_scratch = current_turn_scratch_root()
    except (OSError, RuntimeError):
        return None

    def matching_roots(path: Path) -> list[tuple[Path, Path]]:
        return [
            (root, resolved_root) for root, resolved_root in root_pairs
            if _relative_to_same_target(path, root, lexical_route=True) is not None
        ]

    if allow_home_root and all(
        resolved_root != home for _root, resolved_root in root_pairs
    ):
        root_pairs.append((home, home))
    try:
        lexical_roots = matching_roots(candidate)
        if not lexical_roots:
            from .readonly_backend import _RootAwareFilesystemBackend

            candidate = _RootAwareFilesystemBackend(
                root_dir=home, virtual_mode=True,
            )._resolve_path(raw_path)
            lexical_roots = matching_roots(candidate)
        if not lexical_roots:
            return None
        resolved = candidate.resolve(strict=True)
        inside_memory = _relative_to_same_target(resolved, memory) is not None
        home_relative = _relative_to_same_target(resolved, home)
        # Bind the call to the most specific root named by the caller. A repo
        # path cannot escape into the broader /tmp allowance through a symlink.
        _, selected_root = max(lexical_roots, key=lambda pair: len(pair[0].parts))
        if _relative_to_same_target(resolved, selected_root) is None:
            return None
    except (OSError, RuntimeError, ValueError):
        return None
    # /tmp commonly contains MIMIR_HOME in tests and local deployments. The
    # narrower home carve-out wins so /tmp never accidentally exposes all home.
    at_home = home_relative == Path(".")
    if at_home:
        if not allow_home_root:
            return None
    elif home_relative is not None and not (
        resolved == state
        or resolved.is_relative_to(state)
        or inside_memory
        or resolved == docs
        or resolved.is_relative_to(docs)
        or resolved == skills
        or resolved.is_relative_to(skills)
        or resolved == builtin_skills
        or resolved.is_relative_to(builtin_skills)
        or resolved == attachments
        or resolved.is_relative_to(attachments)
        or artifact_root is not None
        and (resolved == artifact_root or resolved.is_relative_to(artifact_root))
        or turn_scratch is not None
        and (resolved == turn_scratch or resolved.is_relative_to(turn_scratch))
        or is_current_service_scoped_read_path(resolved)
    ):
        return None
    if (
        protected_read_denial_reason(candidate) is not None
        and not is_large_tool_results_path(resolved)
        and not (allow_home_root and at_home)
    ):
        return None
    if is_memory_read_path(candidate) and not is_memory_read_path_allowed(
        candidate, auth_context,
    ):
        return None
    if scan_file and (
        not resolved.is_file()
        or protected_read_result_reason(resolved) is not None
    ):
        return None
    return resolved


def read_target_from_arguments(tool_name: str, arguments: dict[str, Any] | None) -> Path | None:
    """Resolve only a call's root; never enumerate collection descendants."""
    args = arguments if isinstance(arguments, dict) else {}
    if tool_name in {"read_file", "aread"}:
        return resolve_non_admin_read_target(
            args.get("file_path") or args.get("path"), scan_file=True
        )
    if tool_name in {"ls", "als", "glob", "aglob", "grep", "agrep"}:
        return resolve_non_admin_read_target(
            args.get("path"), allow_home_root=True,
        )
    if tool_name == "file_search":
        if str(args.get("scope") or "all").strip().lower() != "state":
            return None
        prefix = args.get("path_prefix")
        if prefix is not None and (not isinstance(prefix, str) or Path(prefix).is_absolute()):
            return None
        parts = Path(prefix or ".").parts
        if parts[:1] == ("state",):
            parts = parts[1:]
        if ".." in parts:
            return None
        home = os.environ.get("MIMIR_HOME", "").strip()
        if not home:
            return None
        return resolve_non_admin_read_target(str(Path(home) / "state" / Path(*parts)))
    if tool_name == "get_turn":
        if not isinstance(args.get("turn_id"), str) or not args["turn_id"].strip():
            return None
        from .tools.extra import _TURN_STATE

        path = _TURN_STATE.get("turns_log_path")
        return resolve_non_admin_read_target(str(path)) if path is not None else None
    return None
