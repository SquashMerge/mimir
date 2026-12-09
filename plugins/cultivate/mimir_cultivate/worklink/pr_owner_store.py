"""Controller-private PR lifecycle state. An owner is not a publication grant."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterable, Iterator
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from enum import StrEnum
import fcntl
import hashlib
import os
from pathlib import Path
import re
import sqlite3
import stat
from typing import TypeVar

from mimir.github_identity import same_github_repo


class OwnershipRefused(RuntimeError):
    """Ownership, posture or recovery could not be verified."""


class PRPosture(StrEnum):
    LEGACY = "legacy"
    SOAK = "soak"
    RETIRED = "retired"
    HOLD = "hold"


class PROwnerKind(StrEnum):
    LEGACY = "legacy"
    WORKLINK = "worklink"
    REMEDIATION = "remediation"


def _repository(value: str) -> str:
    if not same_github_repo(value, value) or any(part in {".", ".."} for part in value.split("/")):
        raise ValueError("invalid PR repository")
    return value.lower()


def _head_ref(ref: str) -> str:
    if not isinstance(ref, str):
        raise ValueError("invalid full PR head ref")
    parts = ref.split("/")
    if (not ref.startswith("refs/heads/") or any(
        not part or part.startswith(".") or part.endswith(".lock") for part in parts
    ) or ref.endswith(".") or ".." in ref or "@{" in ref
        or re.search(r"[\x00-\x20\x7f~^:?*\[\\]", ref)):
        raise ValueError("invalid full PR head ref")
    return ref


@dataclass(frozen=True, order=True)
class PRKey:
    repo: str
    number: int

    def __post_init__(self) -> None:
        object.__setattr__(self, "repo", _repository(self.repo))
        if type(self.number) is not int or not 0 < self.number < 2**63:
            raise ValueError("invalid PR number")


@dataclass(frozen=True, order=True)
class PRRef:
    repo: str
    ref: str

    def __post_init__(self) -> None:
        object.__setattr__(self, "repo", _repository(self.repo))
        _head_ref(self.ref)


@dataclass(frozen=True)
class PROwner:
    destination: PRRef
    pr: PRKey | None
    kind: PROwnerKind
    owner_id: str
    generation: int


@dataclass(frozen=True)
class OwnerRecord:
    owner: PROwner
    phase: str
    checkpoint: str | None
    checkout: str | None
    reservation: str | None


@dataclass(frozen=True)
class OwnerSeed:
    """A controller-validated, non-authorizing migration record."""

    destination: PRRef
    pr: PRKey | None
    owner_id: str
    kind: PROwnerKind = PROwnerKind.WORKLINK
    phase: str = "parked"
    checkpoint: str | None = None
    checkout: str | None = None
    reservation: str | None = None


@dataclass(frozen=True)
class PRTriage:
    pr: PRKey
    source: str
    event_id: str
    version: str
    head: str

    def __post_init__(self) -> None:
        for value in (self.source, self.event_id, self.version):
            _identity(value)
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", self.head):
            raise ValueError("invalid triage head")


@dataclass(frozen=True)
class TriageDisposition:
    status: str
    sequence: int | None = None
    generation: int | None = None


def _identity(value: str) -> None:
    if not isinstance(value, str) or not value.strip() or len(value) > 1024 or "\0" in value:
        raise ValueError("invalid controller identity")


_SCHEMA = """
CREATE TABLE settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    posture TEXT NOT NULL CHECK (posture IN ('legacy', 'soak', 'retired', 'hold')),
    next_fresh TEXT NOT NULL CHECK (next_fresh IN ('leaf', 'remediation')),
    pending_leaf TEXT
) STRICT;
INSERT INTO settings VALUES (1, 'legacy', 'leaf', NULL);
CREATE TABLE owners (
    generation INTEGER PRIMARY KEY AUTOINCREMENT,
    repo TEXT NOT NULL,
    ref TEXT NOT NULL,
    pr INTEGER CHECK (pr > 0),
    kind TEXT NOT NULL CHECK (kind IN ('legacy', 'worklink', 'remediation')),
    owner_id TEXT NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN ('held', 'reserved', 'running', 'parked', 'uncertain', 'released')),
    checkpoint TEXT,
    checkout TEXT,
    reservation TEXT,
    release_proof TEXT,
    CHECK (pr IS NOT NULL OR kind = 'worklink'),
    CHECK (phase != 'parked' OR (checkpoint IS NOT NULL AND pr IS NOT NULL)),
    CHECK (phase NOT IN ('reserved', 'running') OR kind = 'remediation'),
    CHECK ((phase = 'released') = (release_proof IS NOT NULL))
) STRICT;
CREATE UNIQUE INDEX current_pr ON owners(repo, pr) WHERE phase != 'released';
CREATE UNIQUE INDEX current_ref ON owners(repo, ref) WHERE phase != 'released';
CREATE UNIQUE INDEX current_owner_id ON owners(kind, owner_id) WHERE phase != 'released';
CREATE TABLE triage (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    repo TEXT NOT NULL,
    pr INTEGER NOT NULL CHECK (pr > 0),
    source TEXT NOT NULL,
    event_id TEXT NOT NULL,
    version TEXT NOT NULL,
    head TEXT NOT NULL,
    ref TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'dormant', 'revoked', 'attached', 'granted', 'cancelled')),
    generation INTEGER REFERENCES owners(generation),
    CHECK ((status IN ('attached', 'granted')) = (generation IS NOT NULL)),
    UNIQUE(repo, pr, source, event_id, version)
) STRICT;
PRAGMA user_version = 1;
"""

_T = TypeVar("_T")
ParkedCheck = Callable[[OwnerRecord], bool]
TriageEligibility = Callable[[PRTriage, PRRef], bool | None]


class PROwnerStore:
    """All instances for a home share the same DB and OS lock files.

    Lock order is posture, sorted PR/ref locks, Chainlink claim mutex (for slot
    accounting), then a short DB transaction. Never hold a SQLite write
    transaction across a delegated effect. Callbacks must not reenter fences.
    Blocking fence methods must run off an event loop that may own an async
    effect; use run_effect_async for async delegates and offload synchronous
    effects, transfer and posture transitions for their full duration.
    """

    def __init__(self, home: Path) -> None:
        self.home = home.resolve()
        self.directory = self.home / "state" / "worklink" / "pr-owners"
        self.path = self.directory / "owners.sqlite3"

    @staticmethod
    def _check_private(info: os.stat_result, *, directory: bool = False) -> None:
        if (info.st_uid != os.geteuid()
                or stat.S_IMODE(info.st_mode) != (0o700 if directory else 0o600)
                or not (stat.S_ISDIR(info.st_mode) if directory else stat.S_ISREG(info.st_mode))
                or (not directory and info.st_nlink != 1)):
            raise OwnershipRefused("PR owner state is not controller-private")

    @contextmanager
    def _lock(self, name: str, flags: int) -> Iterator[None]:
        self._check_private(self.directory.lstat(), directory=True)
        path = self.directory / f"{name}.lock"
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            self._check_private(os.fstat(fd))
            fcntl.flock(fd, flags)
            yield
        finally:
            os.close(fd)

    @contextmanager
    def _claim_fence(self) -> Iterator[None]:
        from .claims import _CLAIM_CRITICAL_SECTION
        from .control import _claim_mutex

        with _claim_mutex(self.home):
            token = _CLAIM_CRITICAL_SECTION.set(True)
            try:
                yield
            finally:
                _CLAIM_CRITICAL_SECTION.reset(token)

    def initialize(self) -> None:
        """Explicit first provisioning, never recreate a missing database."""
        try:
            self.directory.mkdir(mode=0o700, parents=True)
        except FileExistsError:
            with self._lock("posture", fcntl.LOCK_SH), self._db():
                return
        self.directory.chmod(0o700)
        with self._lock("posture", fcntl.LOCK_EX):
            fd = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_RDWR | os.O_NOFOLLOW, 0o600)
            os.close(fd)
            with closing(sqlite3.connect(self.path)) as db:
                db.execute("PRAGMA synchronous = EXTRA")
                db.executescript(f"BEGIN IMMEDIATE;\n{_SCHEMA}\nCOMMIT;")
            for directory in (self.directory, self.directory.parent, self.home / "state", self.home):
                fd = os.open(directory, os.O_DIRECTORY | os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)

    @contextmanager
    def _db(self, *, write: bool = False) -> Iterator[sqlite3.Connection]:
        try:
            self._check_private(self.directory.lstat(), directory=True)
            self._check_private(self.path.lstat())
            # SQLite opens the DB itself; the containing directory is private.
            with closing(sqlite3.connect(f"{self.path.as_uri()}?mode=rw", uri=True)) as db:
                db.row_factory = sqlite3.Row
                db.execute("PRAGMA foreign_keys = ON")
                db.execute("PRAGMA synchronous = EXTRA")
                with db:
                    db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                    if db.execute("PRAGMA user_version").fetchone()[0] != 1:
                        raise OwnershipRefused("unsupported PR owner state version")
                    self._settings(db)
                    yield db
        except (OSError, sqlite3.Error) as exc:
            raise OwnershipRefused("PR owner state unavailable") from exc

    @staticmethod
    def _settings(db: sqlite3.Connection) -> sqlite3.Row:
        row = db.execute("SELECT posture, next_fresh, pending_leaf FROM settings WHERE id = 1").fetchone()
        if row is None or row["next_fresh"] not in {"leaf", "remediation"}:
            raise OwnershipRefused("PR owner settings unavailable")
        PRPosture(row["posture"])
        return row

    @staticmethod
    def _record(row: sqlite3.Row) -> OwnerRecord:
        destination = PRRef(row["repo"], row["ref"])
        pr = PRKey(row["repo"], row["pr"]) if row["pr"] is not None else None
        return OwnerRecord(
            PROwner(destination, pr, PROwnerKind(row["kind"]), row["owner_id"], row["generation"]),
            row["phase"], row["checkpoint"], row["checkout"], row["reservation"],
        )

    @staticmethod
    def _check_scope(destination: PRRef, pr: PRKey | None) -> None:
        if pr is not None and pr.repo != destination.repo:
            raise OwnershipRefused("PR and head ref are not in the same repository")

    @contextmanager
    def _fence(
        self, prs: Iterable[PRKey], refs: Iterable[PRRef] = (), *, nonblocking: bool = False,
    ) -> Iterator[None]:
        flag = fcntl.LOCK_NB if nonblocking else 0
        with ExitStack() as stack:
            stack.enter_context(self._lock("posture", fcntl.LOCK_SH | flag))
            keys = [f"pr:{key.repo}:{key.number}" for key in sorted(set(prs))]
            keys += [f"ref:{ref.repo}:{ref.ref}" for ref in sorted(set(refs))]
            for key in keys:
                name = hashlib.sha256(key.encode()).hexdigest()
                stack.enter_context(self._lock(name, fcntl.LOCK_EX | flag))
            yield

    def lookup(self, pr: PRKey) -> OwnerRecord | None:
        """Read canonical ownership. Unknown storage raises, never returns free."""
        with self._db() as db:
            row = db.execute(
                "SELECT * FROM owners WHERE repo = ? AND pr = ? AND phase != 'released'", (pr.repo, pr.number),
            ).fetchone()
            return self._record(row) if row is not None else None

    def posture(self) -> PRPosture:
        with self._db() as db:
            return PRPosture(self._settings(db)["posture"])

    def find(self, destination: PRRef, pr: PRKey) -> OwnerRecord | None:
        """Including a provisional owner of this ref; for observations, not effects."""
        self._check_scope(destination, pr)
        with self._db() as db:
            return self._occupant(db, destination, pr)

    def worklink_owners(self) -> tuple[OwnerRecord, ...]:
        with self._db() as db:
            return tuple(self._record(row) for row in db.execute(
                "SELECT * FROM owners WHERE kind = 'worklink' AND phase != 'released' ORDER BY generation",
            ))

    def recover_provisional(
        self, destination: PRRef, *, owner_id: str, verify: Callable[[], bool],
    ) -> PROwner:
        """Recover a conventional generation by ref and exact claim, not by PR number."""
        with self._fence((), (destination,)):
            with self._db() as db:
                current = self._occupant(db, destination, None)
            if (current is None or current.owner.pr is not None or current.owner.kind != PROwnerKind.WORKLINK
                    or current.owner.owner_id != owner_id or current.phase not in {"held", "uncertain"}
                    or verify() is not True):
                raise OwnershipRefused("provisional ref and exact Worklink claim could not be recovered")
            return current.owner

    def _occupant(self, db: sqlite3.Connection, destination: PRRef, pr: PRKey | None) -> OwnerRecord | None:
        rows = db.execute(
            "SELECT * FROM owners WHERE repo = ? AND (ref = ? OR pr = ?) AND phase != 'released'",
            (destination.repo, destination.ref, pr.number if pr is not None else None),
        ).fetchall()
        if len(rows) > 1:
            raise OwnershipRefused("conflicting PR and ref owners")
        return self._record(rows[0]) if rows else None

    def _exact(self, db: sqlite3.Connection, owner: PROwner) -> OwnerRecord:
        row = db.execute("SELECT * FROM owners WHERE generation = ?", (owner.generation,)).fetchone()
        if row is None or (record := self._record(row)).owner != owner or record.phase == "released":
            raise OwnershipRefused("PR owner generation is no longer current")
        return record

    def _insert(
        self, db: sqlite3.Connection, destination: PRRef, pr: PRKey | None,
        kind: PROwnerKind, owner_id: str, phase: str, checkpoint: str | None = None,
        checkout: str | None = None, reservation: str | None = None,
    ) -> PROwner:
        _identity(owner_id)
        if checkout is not None and not Path(checkout).is_absolute():
            raise OwnershipRefused("owner checkout must be an absolute path")
        generation = db.execute(
            "INSERT INTO owners(repo, ref, pr, kind, owner_id, phase, checkpoint, checkout, reservation) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (destination.repo, destination.ref, pr.number if pr else None, kind, owner_id, phase,
             checkpoint, checkout, reservation),
        ).lastrowid
        assert generation is not None
        return PROwner(destination, pr, kind, owner_id, generation)

    @staticmethod
    def _check_posture(posture: PRPosture, kind: PROwnerKind) -> None:
        if ((kind == PROwnerKind.LEGACY and posture not in {PRPosture.LEGACY, PRPosture.SOAK})
                or (kind == PROwnerKind.REMEDIATION and posture not in {PRPosture.SOAK, PRPosture.RETIRED})):
            raise OwnershipRefused("PR owner kind is disabled in the current posture")

    def acquire(
        self, destination: PRRef, pr: PRKey | None, *, kind: PROwnerKind, owner_id: str,
        checkout: Path | None = None,
    ) -> PROwner:
        """Reserve a PR or, for conventional publication, its not-yet-bound ref."""
        self._check_scope(destination, pr)
        kind = PROwnerKind(kind)
        if kind not in {PROwnerKind.LEGACY, PROwnerKind.WORKLINK} or (pr is None and kind != PROwnerKind.WORKLINK):
            raise OwnershipRefused("owner must be admitted through its lifecycle")
        with self._fence((pr,) if pr else (), (destination,)), self._claim_fence(), self._db(write=True) as db:
            self._check_posture(PRPosture(self._settings(db)["posture"]), kind)
            if self._occupant(db, destination, pr):
                raise OwnershipRefused("PR or its exact head ref is already owned")
            return self._insert(db, destination, pr, kind, owner_id, "held",
                                checkout=str(checkout) if checkout is not None else None)

    def provisional_publication(self, owner: PROwner, operation: Callable[[], _T]) -> _T:
        """Record uncertainty before any push/create. Only promotion or drain can settle it."""
        if owner.pr is not None or owner.kind != PROwnerKind.WORKLINK:
            raise OwnershipRefused("publication has no provisional ref owner")
        with self._fence((), (owner.destination,)):
            with self._db(write=True) as db:
                if self._exact(db, owner).phase != "held":
                    raise OwnershipRefused("provisional publication needs reconciliation")
                db.execute("UPDATE owners SET phase = 'uncertain' WHERE generation = ?", (owner.generation,))
            return operation()

    def promote(self, owner: PROwner, pr: PRKey, *, verify: Callable[[], bool]) -> PROwner:
        """Bind authoritative live PR/ref facts without ever dropping the ref fence."""
        self._check_scope(owner.destination, pr)
        if owner.pr is not None or owner.kind != PROwnerKind.WORKLINK:
            raise OwnershipRefused("publication has no provisional ref owner")
        with self._fence((pr,), (owner.destination,)):
            with self._db() as db:
                record = self._exact(db, owner)
                if (record.phase not in {"held", "uncertain"}
                        or self._occupant(db, owner.destination, pr) != record):
                    raise OwnershipRefused("provisional publication no longer owns its destination")
            if verify() is not True:
                raise OwnershipRefused("provisional publication could not be reconciled")
            with self._claim_fence(), self._db(write=True) as db:
                db.execute(
                    "UPDATE owners SET pr = ?, phase = 'held' WHERE generation = ?", (pr.number, owner.generation),
                )
            return PROwner(owner.destination, pr, owner.kind, owner.owner_id, owner.generation)

    @contextmanager
    def _effect(
        self, owners: tuple[PROwner, ...], *, nonblocking: bool = False,
    ) -> Iterator[None]:
        if not owners or any(owner.pr is None for owner in owners):
            raise OwnershipRefused("PR effects require bound owners")
        with self._fence((owner.pr for owner in owners if owner.pr is not None), nonblocking=nonblocking):
            with self._db() as db:
                posture = PRPosture(self._settings(db)["posture"])
                for owner in owners:
                    self._check_posture(posture, owner.kind)
                    if self._exact(db, owner).phase not in {"held", "running"}:
                        raise OwnershipRefused("PR owner must be active for effects")
            yield

    @contextmanager
    def effect(self, *owners: PROwner) -> Iterator[None]:
        """Preflight the entire batch and hold exact fences through delegation."""
        with self._effect(owners):
            yield

    @contextmanager
    def drain(self, owner: PROwner) -> Iterator[OwnerRecord]:
        """Hold a verified exact owner for system recovery, not normal writes."""
        with self._fence((owner.pr,) if owner.pr else (), (owner.destination,)):
            with self._db() as db:
                record = self._exact(db, owner)
            yield record

    async def run_effect_async(
        self, owners: tuple[PROwner, ...], operation: Callable[[], Awaitable[_T]],
    ) -> _T:
        """Keep every fence until the delegated operation settles, even on cancellation."""
        with ExitStack() as stack:
            while True:
                try:
                    stack.enter_context(self._effect(owners, nonblocking=True))
                except BlockingIOError:
                    await asyncio.sleep(0.01)
                else:
                    break
            pending = asyncio.ensure_future(operation())
            try:
                return await asyncio.shield(pending)
            except asyncio.CancelledError:
                while not pending.done():
                    try:
                        await asyncio.shield(pending)
                    except asyncio.CancelledError:
                        continue
                    except Exception:
                        break
                if not pending.cancelled():
                    pending.exception()
                raise

    def transition(
        self, target: PRPosture, *,
        reconcile: Callable[[PRPosture, PRPosture, tuple[OwnerRecord, ...]], Iterable[OwnerSeed] | None],
    ) -> None:
        """Quiesce writers and commit the reconciled posture and seeds together.

        The migration caller checks writer compatibility, foundation health and
        retained work. Returning None (including unknown disposition) refuses
        selection; a conflicting seed never evicts a live owner.
        """
        target = PRPosture(target)
        with self._lock("posture", fcntl.LOCK_EX), self._claim_fence():
            with self._db() as db:
                if ([row[0] for row in db.execute("PRAGMA quick_check")] != ["ok"]
                        or db.execute("PRAGMA foreign_key_check").fetchone() is not None):
                    raise OwnershipRefused("PR owner store integrity could not be verified")
                previous = PRPosture(self._settings(db)["posture"])
                owners = tuple(self._record(row) for row in db.execute(
                    "SELECT * FROM owners WHERE phase != 'released' ORDER BY generation",
                ))
            if ((target == PRPosture.LEGACY and previous not in {PRPosture.HOLD, PRPosture.LEGACY})
                or (target == PRPosture.RETIRED and previous not in {PRPosture.SOAK, PRPosture.RETIRED})
                or (target == PRPosture.LEGACY and any(
                    record.owner.kind == PROwnerKind.REMEDIATION for record in owners
                ))):
                raise OwnershipRefused("PR posture requires staged reconciliation")
            # Persist the hold first: an interruption in external reconciliation
            # must not restore either route using only the old posture.
            with self._db(write=True) as db:
                db.execute("UPDATE settings SET posture = 'hold' WHERE id = 1")
            seeds = reconcile(previous, target, owners)
            if seeds is None:
                raise OwnershipRefused("PR posture reconciliation unavailable")
            verified_seeds = tuple(seeds)
            with self._db(write=True) as db:
                for seed in verified_seeds:
                    self._seed(db, seed)
                db.execute("UPDATE settings SET posture = ? WHERE id = 1", (target,))

    def _seed(self, db: sqlite3.Connection, seed: OwnerSeed) -> PROwner:
        self._check_scope(seed.destination, seed.pr)
        if (seed.kind not in {PROwnerKind.LEGACY, PROwnerKind.WORKLINK}
                or seed.phase not in {"held", "parked", "uncertain"}
                or (seed.phase == "parked" and (seed.kind != PROwnerKind.WORKLINK or not seed.checkpoint))
                or (seed.phase != "parked" and seed.checkpoint is not None)):
            raise OwnershipRefused("invalid PR owner migration disposition")
        if seed.checkpoint is not None:
            _identity(seed.checkpoint)
        current = self._occupant(db, seed.destination, seed.pr)
        if current is None:
            return self._insert(
                db, seed.destination, seed.pr, seed.kind, seed.owner_id, seed.phase, seed.checkpoint,
                seed.checkout, seed.reservation,
            )
        if (current.owner.kind != seed.kind or current.owner.owner_id != seed.owner_id
                or current.owner.pr != seed.pr or current.owner.destination != seed.destination
                or current.phase != seed.phase or current.checkpoint != seed.checkpoint
                or current.checkout != seed.checkout or current.reservation != seed.reservation):
            raise OwnershipRefused("migration conflicts with current PR owner")
        return current.owner

    def adopt_parked(
        self, seed: OwnerSeed, *, verify: Callable[[], bool],
    ) -> PROwner:
        """Adopt an already durable checkpoint, revalidated under the same fence."""
        if seed.pr is None or seed.phase != "parked":
            raise OwnershipRefused("parked adoption requires a bound checkpoint")
        with self._fence((seed.pr,), (seed.destination,)), self._claim_fence():
            if verify() is not True:
                raise OwnershipRefused("parked checkpoint changed before adoption")
            with self._db(write=True) as db:
                return self._seed(db, seed)

    def park(self, owner: PROwner, checkpoint: str, *, checkout: str, reservation: str | None,
             verify: Callable[[], bool]) -> None:
        """Persist parking only after the exact checkpoint and quiescence are verified."""
        _identity(checkpoint)
        if owner.pr is None or owner.kind != PROwnerKind.WORKLINK:
            raise OwnershipRefused("only a bound Worklink CI owner can park")
        with self._fence((owner.pr,)), self._claim_fence():
            with self._db() as db:
                record = self._exact(db, owner)
                if record.phase != "held" or record.checkout not in {None, checkout}:
                    raise OwnershipRefused("owner cannot park in its current phase")
            if verify() is not True:
                raise OwnershipRefused("PR owner parking is unconfirmed")
            with self._db(write=True) as db:
                db.execute(
                    "UPDATE owners SET phase = 'parked', checkpoint = ?, checkout = ?, reservation = ? "
                    "WHERE generation = ?", (checkpoint, checkout, reservation, owner.generation),
                )

    def bind_parked_reservation(self, owner: PROwner, *, verify: Callable[[OwnerRecord], str]) -> None:
        """Bind a verified new physical borrow, still without effect authority."""
        if owner.pr is None or owner.kind != PROwnerKind.WORKLINK:
            raise OwnershipRefused("not a Worklink CI owner")
        with self._fence((owner.pr,)), self._claim_fence():
            with self._db() as db:
                record = self._exact(db, owner)
                if record.phase != "parked":
                    raise OwnershipRefused("owner is not parked")
            reservation = verify(record)
            _identity(reservation)
            with self._db(write=True) as db:
                db.execute("UPDATE owners SET reservation = ? WHERE generation = ?", (reservation, owner.generation))

    def resume_parked(self, owner: PROwner, *, verify: ParkedCheck) -> bool:
        """Resume the same owner after the caller verifies and reacquires the CI claim."""
        if owner.pr is None or owner.kind != PROwnerKind.WORKLINK:
            raise OwnershipRefused("not a Worklink CI owner")
        with self._fence((owner.pr,)), self._claim_fence():
            with self._db() as db:
                record = self._exact(db, owner)
                if record.phase not in {"parked", "held"} or record.checkpoint is None:
                    raise OwnershipRefused("owner is not parked")
            if verify(record) is not True:
                return False
            if record.phase == "parked":
                with self._db(write=True) as db:
                    db.execute("UPDATE owners SET phase = 'held' WHERE generation = ?", (owner.generation,))
            return True

    def release(self, owner: PROwner, *, proof: str, verify: Callable[[OwnerRecord], bool]) -> None:
        """Release exactly one generation after verifying durable terminal facts."""
        from .control import _claim_mutex

        _identity(proof)
        # No remote I/O inside a SQLite write transaction. The per-PR fence
        # still spans verification and the durable retirement.
        with self._fence((owner.pr,) if owner.pr else (), (owner.destination,)):
            with self._db() as db:
                if self._released(db, owner, proof):
                    return
                record = self._exact(db, owner)
            if verify(record) is not True:
                raise OwnershipRefused("PR owner release is unconfirmed")
            with _claim_mutex(self.home), self._db(write=True) as db:
                db.execute(
                    "UPDATE owners SET phase = 'released', release_proof = ? WHERE generation = ?",
                    (proof, owner.generation),
                )

    def released(self, owner: PROwner, proof: str) -> bool:
        """Distinguish a durably retired exact generation from a missing owner."""
        with self._db() as db:
            return self._released(db, owner, proof)

    def publication_release_confirmed(self, owner: PROwner, proof: str) -> bool:
        """An old sidecar cannot cover a newer claim or a current writer."""
        with self._db() as db:
            return (self._released(db, owner, proof)
                    and self._occupant(db, owner.destination, owner.pr) is None
                    and db.execute(
                        "SELECT 1 FROM owners WHERE kind = ? AND owner_id = ? AND generation > ?",
                        (owner.kind, owner.owner_id, owner.generation),
                    ).fetchone() is None)

    def _released(self, db: sqlite3.Connection, owner: PROwner, proof: str) -> bool:
        row = db.execute("SELECT * FROM owners WHERE generation = ?", (owner.generation,)).fetchone()
        return (row is not None and self._record(row).owner == owner and row["phase"] == "released"
                and row["release_proof"] == proof)

    def _existing_triage(self, db: sqlite3.Connection, event: PRTriage, destination: PRRef) -> sqlite3.Row | None:
        row = db.execute(
            "SELECT * FROM triage WHERE repo = ? AND pr = ? AND source = ? AND event_id = ? AND version = ?",
            (event.pr.repo, event.pr.number, event.source, event.event_id, event.version),
        ).fetchone()
        if row is not None and (row["head"], row["ref"]) != (event.head, destination.ref):
            raise OwnershipRefused("triage replay changed scope")
        return row

    @staticmethod
    def _disposition(row: sqlite3.Row) -> TriageDisposition:
        return TriageDisposition(row["status"], row["sequence"], row["generation"])

    def _triage(
        self, event: PRTriage, destination: PRRef, *, queue: bool, check_parked: ParkedCheck | None,
    ) -> TriageDisposition:
        self._check_scope(destination, event.pr)
        with self._fence((event.pr,), (destination,)), ExitStack() as stack:
            if queue:
                stack.enter_context(self._claim_fence())
            with self._db() as db:
                replay = self._existing_triage(db, event, destination)
                if replay is not None:
                    return self._disposition(replay)
                current = self._occupant(db, destination, event.pr)
                if current is None and queue:
                    self._check_posture(PRPosture(self._settings(db)["posture"]), PROwnerKind.REMEDIATION)
            if current is None and not queue:
                return TriageDisposition("unowned")
            if current is not None:
                if (current.owner.pr != event.pr or current.owner.destination != destination
                        or current.phase == "uncertain"):
                    raise OwnershipRefused("PR publication identity is unresolved")
                if current.phase == "parked" and (check_parked is None or check_parked(current) is not True):
                    raise OwnershipRefused("parked PR checkpoint could not be verified")
            status = "attached" if current is not None else "queued"
            generation = current.owner.generation if current is not None else None
            with self._db(write=True) as db:
                sequence = db.execute(
                    "INSERT INTO triage(repo, pr, source, event_id, version, head, ref, status, generation) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (event.pr.repo, event.pr.number, event.source, event.event_id, event.version,
                     event.head, destination.ref, status, generation),
                ).lastrowid
            return TriageDisposition(status, sequence, generation)

    def attach(
        self, event: PRTriage, destination: PRRef, *, check_parked: ParkedCheck | None = None,
    ) -> TriageDisposition:
        return self._triage(event, destination, queue=False, check_parked=check_parked)

    def queue_remediation(
        self, event: PRTriage, destination: PRRef, *, check_parked: ParkedCheck | None = None,
    ) -> TriageDisposition:
        """Queue independently eligible triage; attach instead if its PR is owned."""
        # Queue mutations participate in the same claim mutex as grant decisions.
        return self._triage(event, destination, queue=True, check_parked=check_parked)

    def cancel_queued(self, sequence: int) -> bool:
        from .control import _claim_mutex

        with _claim_mutex(self.home), self._db(write=True) as db:
            return db.execute(
                "UPDATE triage SET status = 'cancelled' WHERE sequence = ? AND status IN ('queued', 'dormant')",
                (sequence,),
            ).rowcount == 1

    def _remediation_slots(self, db: sqlite3.Connection) -> int:
        return db.execute(
            "SELECT count(*) FROM owners WHERE kind = 'remediation' AND phase IN ('reserved', 'running', 'uncertain')",
        ).fetchone()[0]

    def remediation_slots(self) -> int:
        """Retained local reservations count across restart; no PID/TTL inference."""
        with self._db() as db:
            return self._remediation_slots(db)

    def _set_queue_eligibility(self, sequence: int, verdict: bool | None) -> None:
        status = "queued" if verdict is True else "revoked" if verdict is False else "dormant"
        with self._db(write=True) as db:
            db.execute(
                "UPDATE triage SET status = ? WHERE sequence = ? AND status IN ('queued', 'dormant')",
                (status, sequence),
            )

    @staticmethod
    def _queue_verdict(assess: Callable[[], bool | None]) -> bool | None:
        try:
            return assess()
        except (OSError, OwnershipRefused):
            return None

    def _eligible_head(self, assess: TriageEligibility) -> int | None:
        with self._db() as db:
            rows = db.execute("SELECT * FROM triage WHERE status IN ('queued', 'dormant') ORDER BY sequence").fetchall()
        for row in rows:
            pr = PRKey(row["repo"], row["pr"])
            ref = PRRef(pr.repo, row["ref"])
            event = PRTriage(pr, row["source"], row["event_id"], row["version"], row["head"])
            with self._db() as db:
                occupied = db.execute(
                    "SELECT 1 FROM owners WHERE repo = ? AND (ref = ? OR pr = ?) AND phase != 'released'",
                    (pr.repo, ref.ref, pr.number),
                ).fetchone() is not None
            # Attachment is not a fresh grant. Recheck this row next time even
            # if the current owner is provisional, fenced, or unverifiable.
            verdict = None if occupied else self._queue_verdict(lambda: assess(event, ref))
            if verdict is True:
                if row["status"] != "queued":
                    self._set_queue_eligibility(row["sequence"], True)
                return row["sequence"]
            if verdict is False or row["status"] != "dormant":
                self._set_queue_eligibility(row["sequence"], verdict)
        return None

    def leaf_turn(self, assess: TriageEligibility) -> bool:
        """Called under the existing claim mutex, after physical capacity and CI checks."""
        with self._db() as db:
            settings = self._settings(db)
            self._check_fresh_recovery(settings)
        return (settings["posture"] not in {PRPosture.SOAK, PRPosture.RETIRED}
                or settings["next_fresh"] == "leaf" or self._eligible_head(assess) is None)

    @staticmethod
    def _check_fresh_recovery(settings: sqlite3.Row) -> None:
        if settings["pending_leaf"] is not None:
            raise OwnershipRefused("fresh leaf grant requires exact claim reconciliation")

    def begin_leaf_grant(self, claim: str) -> bool:
        """Journal the external claim's exact identity before mutating labels/comments."""
        with self._db(write=True) as db:
            settings = self._settings(db)
            self._check_fresh_recovery(settings)
            if settings["posture"] not in {PRPosture.SOAK, PRPosture.RETIRED}:
                return False
            db.execute("UPDATE settings SET pending_leaf = ? WHERE id = 1", (claim,))
            return True

    def confirm_leaf_grant(self, claim: str) -> None:
        """Advance the durable fresh turn before returning the external claim."""
        with self._db(write=True) as db:
            if self._settings(db)["pending_leaf"] != claim:
                raise OwnershipRefused("fresh leaf grant does not match pending claim")
            db.execute("UPDATE settings SET pending_leaf = NULL, next_fresh = 'remediation' WHERE id = 1")

    def reconcile_leaf_grant(self, observe: Callable[[str], bool | None]) -> None:
        """Classify a pending exact grant as committed, not committed, or unknown."""
        with self._claim_fence():
            with self._db() as db:
                pending = self._settings(db)["pending_leaf"]
            if pending is None:
                return
            observed = observe(pending)
            if observed is True:
                self.confirm_leaf_grant(pending)
            elif observed is False:
                with self._db(write=True) as db:
                    db.execute("UPDATE settings SET pending_leaf = NULL WHERE id = 1")
            else:
                raise OwnershipRefused("fresh leaf grant requires exact claim reconciliation")

    def reserve_remediation(
        self, sequence: int, event: PRTriage, destination: PRRef, *, owner_id: str, cap: int,
        capacity: Callable[[], tuple[int, bool, bool]], revalidate: Callable[[], bool | None],
        assess: TriageEligibility,
        check_parked: ParkedCheck | None = None,
    ) -> PROwner | None:
        """Hard admission via claims: capacity returns (local leaves, CI waiting, leaf eligible)."""
        self._check_scope(destination, event.pr)
        with self._fence((event.pr,), (destination,)), self._claim_fence():
            with self._db() as db:
                settings = self._settings(db)
                self._check_posture(PRPosture(settings["posture"]), PROwnerKind.REMEDIATION)
                self._check_fresh_recovery(settings)
                row = self._existing_triage(db, event, destination)
                if row is None or row["sequence"] != sequence or row["status"] not in {"queued", "dormant"}:
                    return None
                try:
                    current = self._occupant(db, destination, event.pr)
                except OwnershipRefused:
                    conflict = True
                    current = None
                else:
                    conflict = False
                slots = self._remediation_slots(db)
            verdict = self._queue_verdict(revalidate)
            if verdict is not True or conflict:
                self._set_queue_eligibility(sequence, verdict if verdict is False else None)
                return None
            if current is not None:
                if (current.owner.pr != event.pr or current.owner.destination != destination
                        or current.phase == "uncertain" or (current.phase == "parked"
                        and (check_parked is None or check_parked(current) is not True))):
                    self._set_queue_eligibility(sequence, None)
                    return None
                with self._db(write=True) as db:
                    db.execute(
                        "UPDATE triage SET status = 'attached', generation = ? WHERE sequence = ?",
                        (current.owner.generation, sequence),
                    )
                return None
            first = self._eligible_head(lambda candidate, ref: (
                True if candidate == event and ref == destination else assess(candidate, ref)
            ))
            if first != sequence:
                return None
            active, ci_waiting, leaf_eligible = capacity()
            if active + slots >= cap or ci_waiting or (leaf_eligible and settings["next_fresh"] == "leaf"):
                return None
            with self._db(write=True) as db:
                owner = self._insert(db, destination, event.pr, PROwnerKind.REMEDIATION, owner_id, "reserved")
                db.execute(
                    "UPDATE triage SET status = 'granted', generation = ? WHERE sequence = ?",
                    (owner.generation, sequence),
                )
                db.execute("UPDATE settings SET next_fresh = 'leaf' WHERE id = 1")
                return owner

    def start_remediation(self, owner: PROwner) -> None:
        """Convert the exact reservation to running without taking another slot."""
        if owner.pr is None or owner.kind != PROwnerKind.REMEDIATION:
            raise OwnershipRefused("not a remediation reservation")
        with self._fence((owner.pr,)), self._db(write=True) as db:
            self._check_posture(PRPosture(self._settings(db)["posture"]), owner.kind)
            if self._exact(db, owner).phase != "reserved":
                raise OwnershipRefused("remediation reservation is not pending")
            db.execute("UPDATE owners SET phase = 'running' WHERE generation = ?", (owner.generation,))
