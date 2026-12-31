"""Client-Centric Consistency Session Proxy Simulator.

Truong:  Khoa Cong nghe Thong tin 2, Hoc vien Cong nghe Buu chinh Vien thong - PTITHCM
Mon hoc: INT1405 - He thong Phan tan | Lecture 07 (Slides 27-32, 37-38)
SV:      Nguyen Quoc Duong | MSSV: N23DCCN150 | n23dccn150@student.ptithcm.edu.vn

Zero external dependencies (100% Python 3.11+ Standard Library).
Chay ngay voi 1 lenh duy nhat:
    python main.py                  # Chay ca 4 kich ban (RYW, MR, Baseline, Stall & Recovery)
    python main.py --scenario ryw   # Chay dung execution trace Slide 38
    python main.py --test           # Chay 10 bai kiem thu tu dong
"""

from __future__ import annotations

import argparse
import contextlib
import heapq
import io
import itertools
import random
import sys
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


# =====================================================================
# 1. VECTOR CLOCK (Lecture 07, Slides 15, 31, 35)
# =====================================================================
@dataclass(frozen=True, slots=True)
class VectorClock:
    """Vector timestamp bat bien voi quan he thu tu ban phan (partial order)."""

    values: tuple[int, ...]

    def __post_init__(self) -> None:
        if not self.values:
            raise ValueError("Vector clock must have at least one component.")
        if any(v < 0 for v in self.values):
            raise ValueError(f"Vector clock components must be >= 0, got {self.values}.")

    @classmethod
    def zeros(cls, size: int) -> VectorClock:
        return cls((0,) * size)

    @classmethod
    def of(cls, *values: int) -> VectorClock:
        return cls(tuple(values))

    def __len__(self) -> int:
        return len(self.values)

    def __getitem__(self, index: int) -> int:
        return self.values[index]

    def __iter__(self) -> Iterator[int]:
        return iter(self.values)

    def __str__(self) -> str:
        return "(" + ", ".join(str(v) for v in self.values) + ")"

    def _check_same_size(self, other: VectorClock) -> None:
        if len(self.values) != len(other.values):
            raise ValueError(f"Cannot compare vectors of size {len(self)} and {len(other)}.")

    def increment(self, index: int) -> VectorClock:
        """Tang bo dem cua replica tai vi tri index them 1 (tao ban sao moi)."""
        if not 0 <= index < len(self.values):
            raise IndexError(f"Index {index} out of range for size {len(self)}.")
        updated = list(self.values)
        updated[index] += 1
        return VectorClock(tuple(updated))

    def merge(self, other: VectorClock) -> VectorClock:
        """Lay max theo tung thanh phan (least upper bound)."""
        self._check_same_size(other)
        return VectorClock(tuple(max(a, b) for a, b in zip(self.values, other.values, strict=True)))

    def dominates(self, other: VectorClock) -> bool:
        """Kiem tra self >= other (moi thanh phan cua self deu >= other)."""
        self._check_same_size(other)
        return all(a >= b for a, b in zip(self.values, other.values, strict=True))

    def happens_before(self, other: VectorClock) -> bool:
        """Kiem tra self < other (self xay ra truoc other theo quan he nhan qua)."""
        return other.dominates(self) and self != other

    def concurrent_with(self, other: VectorClock) -> bool:
        """Kiem tra self || other (hai clock khong so sanh duoc / dong thoi)."""
        return not self.dominates(other) and not other.dominates(self)

    def is_zero(self) -> bool:
        return not any(self.values)

    def total(self) -> int:
        return sum(self.values)


# =====================================================================
# 2. DATA MODELS & GUARANTEES (Slides 27-32)
# =====================================================================
class Guarantee(StrEnum):
    """Bon bao dam nhat quan huong client (client-centric guarantees)."""

    MONOTONIC_READS = "monotonic_reads"
    MONOTONIC_WRITES = "monotonic_writes"
    READ_YOUR_WRITES = "read_your_writes"
    WRITES_FOLLOW_READS = "writes_follow_reads"


@dataclass(frozen=True, slots=True)
class Write:
    """Mot thao tac ghi da duoc gan vector timestamp (phan tu cua write set)."""

    origin: int
    seq: int
    ts: VectorClock
    key: str
    value: Any
    client_id: str
    label: str

    @property
    def write_id(self) -> tuple[int, int]:
        return (self.origin, self.seq)

    @property
    def order_key(self) -> tuple[int, int]:
        """Thu tu toan phan xac dinh cho Last-Writer-Wins (LWW): (sum(ts), origin)."""
        return (self.ts.total(), self.origin)


@dataclass(slots=True)
class ClientSession:
    """Trang thai phien lam viec cua moi client: theo doi (V_read, V_write) (Slide 31)."""

    client_id: str
    v_read: VectorClock
    v_write: VectorClock
    writes_issued: int = 0
    reads_issued: int = 0

    def next_write_label(self) -> str:
        self.writes_issued += 1
        return f"W{self.writes_issued}"

    def next_read_label(self) -> str:
        self.reads_issued += 1
        return f"R{self.reads_issued}"


@dataclass(frozen=True, slots=True)
class WriteReceipt:
    label: str
    server: str
    write: Write
    v_write: VectorClock
    synced: bool


@dataclass(frozen=True, slots=True)
class ReadResult:
    label: str
    key: str
    value: Any
    server: str
    version: VectorClock | None
    v_read: VectorClock
    synced: bool


# =====================================================================
# 3. REPLICA STORE (S1, S2, S3)
# =====================================================================
class Replica:
    """Ban sao luu tru key-value ap dung write theo thu tu nhan qua (causal order).

    - clock[j]: so write khoi phat tai replica j ma ban sao nay da ap dung.
    - Write den som (chua du phu thuoc) duoc giu trong _pending, chua lo ra khi doc.
    - Xung dot dong thoi tren cung key duoc giai quyet bang LWW theo order_key.
    """

    def __init__(self, name: str, index: int, cluster_size: int = 3) -> None:
        self.name = name
        self.index = index
        self._size = cluster_size
        self._clock = VectorClock.zeros(cluster_size)
        self._store: dict[str, Write] = {}
        self._logs: list[list[Write]] = [[] for _ in range(cluster_size)]
        self._pending: dict[tuple[int, int], Write] = {}
        self._available = True

    @property
    def clock(self) -> VectorClock:
        return self._clock

    @property
    def available(self) -> bool:
        return self._available

    def set_available(self, available: bool) -> None:
        """Mo phong replica bi crash (False) hoac phuc hoi (True)."""
        self._available = available

    def _require_available(self) -> None:
        if not self._available:
            raise RuntimeError(f"Replica {self.name} is unavailable.")

    def local_write(self, key: str, value: Any, client_id: str, label: str) -> Write:
        """Tiep nhan write cuc bo, tang clock[self.index] va ap dung ngay."""
        self._require_available()
        ts = self._clock.increment(self.index)
        write = Write(self.index, ts[self.index], ts, key, value, client_id, label)
        self._apply(write)
        return write

    def receive(self, write: Write) -> list[Write]:
        """Nhan write tu replica khac; chi ap dung khi thoa dieu kien nhan qua."""
        self._require_available()
        if len(write.ts) != self._size:
            raise ValueError(f"Write {write.write_id} has size {len(write.ts)}, got {self._size}.")
        # Bo qua ban trung lap (idempotent)
        if write.seq <= self._clock[write.origin] or write.write_id in self._pending:
            return []
        self._pending[write.write_id] = write
        return self._drain_pending()

    def receive_many(self, writes: Iterable[Write]) -> list[Write]:
        applied: list[Write] = []
        for write in writes:
            applied.extend(self.receive(write))
        return applied

    def _is_deliverable(self, write: Write) -> bool:
        # FIFO theo tung origin + da ap dung moi phu thuoc tu cac origin khac
        if write.seq != self._clock[write.origin] + 1:
            return False
        return all(write.ts[k] <= self._clock[k] for k in range(self._size) if k != write.origin)

    def _drain_pending(self) -> list[Write]:
        applied: list[Write] = []
        progress = True
        while progress and self._pending:
            progress = False
            for write_id in sorted(self._pending):
                write = self._pending[write_id]
                if self._is_deliverable(write):
                    del self._pending[write_id]
                    self._apply(write)
                    applied.append(write)
                    progress = True
        return applied

    def _apply(self, write: Write) -> None:
        self._clock = self._clock.merge(write.ts)
        self._logs[write.origin].append(write)
        current = self._store.get(write.key)
        if current is None or write.order_key > current.order_key:
            self._store[write.key] = write

    def read(self, key: str) -> Write | None:
        self._require_available()
        return self._store.get(key)

    def missing_for(self, clock: VectorClock) -> list[Write]:
        """Lay tap write set ma replica nay da co nhung clock dich chua co."""
        self._require_available()
        if len(clock) != self._size:
            raise ValueError(f"Expected clock of size {self._size}, got {len(clock)}.")
        missing = [w for origin in range(self._size) for w in self._logs[origin][clock[origin] :]]
        missing.sort(key=lambda w: w.order_key)
        return missing


# =====================================================================
# 4. SIMULATED NETWORK (Slide 37)
# =====================================================================
@dataclass(order=True, slots=True)
class _InFlight:
    deliver_at: int
    order: int
    write: Write = field(compare=False)
    target: int = field(compare=False)
    source: int = field(compare=False)


class SimulatedNetwork:
    """Mo phong mang lan truyen bat dong bo voi do tre theo logical ticks va xac suat mat goi."""

    def __init__(
        self,
        replicas: Sequence[Replica],
        default_delay_ticks: int = 3,
        drop_probability: float = 0.0,
        seed: int = 42,
    ) -> None:
        if default_delay_ticks < 0:
            raise ValueError("default_delay_ticks must be >= 0.")
        if not 0.0 <= drop_probability <= 1.0:
            raise ValueError("drop_probability must be in [0.0, 1.0].")
        self._replicas = list(replicas)
        self._index = {r.name: r.index for r in self._replicas}
        self._default_delay = default_delay_ticks
        self._drop_probability = drop_probability
        self._rng = random.Random(seed)
        self._delays: dict[tuple[int, int], int] = {}
        self._queue: list[_InFlight] = []
        self._counter = itertools.count()
        self._now = 0

    @property
    def now(self) -> int:
        return self._now

    def set_link_delay(self, src: str, dst: str, ticks: int) -> None:
        """Ghi de do tre mot chieu cho lien ket src -> dst."""
        if ticks < 0:
            raise ValueError("Link delay ticks must be >= 0.")
        self._delays[(self._index[src], self._index[dst])] = ticks

    def broadcast(self, write: Write) -> None:
        """Dua goi tin write vao hang doi lan truyen toi tat ca replica con lai."""
        for target in self._replicas:
            if target.index == write.origin:
                continue
            if self._rng.random() < self._drop_probability:
                continue
            delay = self._delays.get((write.origin, target.index), self._default_delay)
            heapq.heappush(
                self._queue,
                _InFlight(
                    self._now + delay, next(self._counter), write, target.index, write.origin
                ),
            )

    def tick(self, steps: int = 1) -> None:
        """Tang thoi gian logic va giao moi goi tin da den han."""
        for _ in range(steps):
            self._now += 1
            self._deliver_due()

    def flush(self) -> None:
        """Giao ngay tat ca goi tin dang tren duong truyen."""
        while self._queue:
            self._now = max(self._now, self._queue[0].deliver_at)
            self._deliver_due()

    def _deliver_due(self) -> None:
        while self._queue and self._queue[0].deliver_at <= self._now:
            message = heapq.heappop(self._queue)
            try:
                self._replicas[message.target].receive(message.write)
            except RuntimeError:
                pass


# =====================================================================
# 5. SESSION PROXY (Slides 31, 37-38)
# =====================================================================
def _relation(server: VectorClock, required: VectorClock) -> str:
    """Ky hieu so sanh giua server clock va client vector trong log."""
    if server.happens_before(required):
        return "<"
    return "||" if server.concurrent_with(required) else ">="


class SessionProxy:
    """Proxy trung gian theo doi (V_read, V_write) va bao dam nhat quan huong client.

    Bang yeu cau vector cua server truoc moi thao tac:
    - Read : V_read (Monotonic Reads) | V_write (Read-Your-Writes)
    - Write: V_write (Monotonic Writes) | V_read (Writes-Follow-Reads)
    """

    def __init__(
        self,
        replicas: Sequence[Replica],
        network: SimulatedNetwork,
        enforced_guarantees: Iterable[Guarantee] | None = None,
        max_stall_ticks: int = 10,
    ) -> None:
        self._replicas = list(replicas)
        self._by_name = {r.name: r for r in self._replicas}
        self._network = network
        self._max_stall_ticks = max_stall_ticks
        self._sessions: dict[str, ClientSession] = {}
        self._enforced = (
            frozenset(enforced_guarantees)
            if enforced_guarantees is not None
            else frozenset(Guarantee)
        )

    @property
    def network(self) -> SimulatedNetwork:
        return self._network

    def replica(self, name: str) -> Replica:
        if name not in self._by_name:
            raise KeyError(f"Unknown replica '{name}'.")
        return self._by_name[name]

    def open_session(self, client_id: str) -> ClientSession:
        if client_id not in self._sessions:
            zero = VectorClock.zeros(len(self._replicas))
            self._sessions[client_id] = ClientSession(client_id, v_read=zero, v_write=zero)
        return self._sessions[client_id]

    def write(self, client_id: str, key: str, value: Any, *, server: str) -> WriteReceipt:
        """Chuyen tiep thao tac ghi: bao dam MW/WFR -> ghi cuc bo -> cap nhat V_write."""
        session = self.open_session(client_id)
        label = session.next_write_label()
        replica = self.replica(server)
        print(f"[CLIENT] Write {label} ({key} = {value!r}) -> Sent to Server {replica.name}")

        required, source = self._requirement(
            (Guarantee.MONOTONIC_WRITES, "V_write", session.v_write),
            (Guarantee.WRITES_FOLLOW_READS, "V_read", session.v_read),
        )
        synced = self._ensure_fresh(replica, required, source)

        write = replica.local_write(key, value, client_id, label)
        self._network.broadcast(write)
        session.v_write = session.v_write.merge(write.ts)
        print(f"[{replica.name}] Write ACK | Client V_write updated to {session.v_write}")
        return WriteReceipt(label, replica.name, write, session.v_write, synced)

    def read(self, client_id: str, key: str, *, server: str) -> ReadResult:
        """Chuyen tiep thao tac doc: bao dam MR/RYW -> doc gia tri -> cap nhat V_read."""
        session = self.open_session(client_id)
        label = session.next_read_label()
        replica = self.replica(server)
        print(
            f"[SYSTEM] Routing Client Read {label} to Server {replica.name}... "
            f"{replica.name} Clock = {replica.clock}"
        )

        required, source = self._requirement(
            (Guarantee.MONOTONIC_READS, "V_read", session.v_read),
            (Guarantee.READ_YOUR_WRITES, "V_write", session.v_write),
        )
        synced = self._ensure_fresh(replica, required, source)

        had_reads = not session.v_read.is_zero()
        had_writes = not session.v_write.is_zero()

        entry = replica.read(key)
        value = entry.value if entry is not None else None
        if entry is not None:
            session.v_read = session.v_read.merge(entry.ts)

        if synced:
            print(
                f"[{replica.name}] State Updated to {replica.clock} | "
                f"Read {label} Executed -> Returns {value!r}"
            )
        else:
            print(f"[{replica.name}] Read {label} Executed -> Returns {value!r}")

        if Guarantee.READ_YOUR_WRITES in self._enforced and had_writes:
            print("[CLIENT] Read-Your-Writes Guarantee Preserved!")
        if Guarantee.MONOTONIC_READS in self._enforced and had_reads:
            print("[CLIENT] Monotonic Reads Guarantee Preserved!")

        return ReadResult(
            label,
            key,
            value,
            replica.name,
            entry.ts if entry is not None else None,
            session.v_read,
            synced,
        )

    def _requirement(
        self, *candidates: tuple[Guarantee, str, VectorClock]
    ) -> tuple[VectorClock, str]:
        required = VectorClock.zeros(len(self._replicas))
        names: list[str] = []
        for guarantee, name, vector in candidates:
            if guarantee in self._enforced:
                required = required.merge(vector)
                if not vector.is_zero():
                    names.append(name)
        if not names:
            return required, "V_session"
        return required, names[0] if len(names) == 1 else f"max({', '.join(names)})"

    def _ensure_fresh(self, replica: Replica, required: VectorClock, source: str) -> bool:
        """Kiem tra V_server >= required; neu chua du -> fetch tu peer -> stall cho lan truyen."""
        # Dung 'not dominates' thay vi chi '<' de chan ca truong hop clock dong thoi (||).
        if replica.clock.dominates(required):
            return False

        print(
            f"[PROXY] Validation Failed! {replica.name} Clock {replica.clock} "
            f"{_relation(replica.clock, required)} Client {source} {required}"
        )
        self._fetch_missing(replica, required, report_unreachable=True)

        waited = 0
        while not replica.clock.dominates(required) and waited < self._max_stall_ticks:
            if waited == 0:
                print(
                    f"[PROXY] Stalling request on {replica.name} "
                    f"(up to {self._max_stall_ticks} ticks) waiting for propagation..."
                )
            waited += 1
            self._network.tick()
            self._fetch_missing(replica, required, report_unreachable=False)

        if not replica.clock.dominates(required):
            raise TimeoutError(
                f"{replica.name} clock {replica.clock} cannot reach {required} "
                f"after {waited} stall tick(s)."
            )
        return True

    def _fetch_missing(
        self, target: Replica, required: VectorClock, *, report_unreachable: bool
    ) -> None:
        for peer in self._replicas:
            if peer is target or target.clock.dominates(required):
                continue
            try:
                missing = peer.missing_for(target.clock)
            except RuntimeError:
                if report_unreachable:
                    print(f"[PROXY] Peer {peer.name} unreachable; skipping.")
                continue
            if not missing:
                continue
            labels = ", ".join(w.label for w in missing)
            print(
                f"[PROXY] Fetching missing Write Set {labels} from {peer.name} "
                f"-> Applying to {target.name}..."
            )
            target.receive_many(missing)


# =====================================================================
# 6. DEMO SCENARIOS & SELF-TESTS
# =====================================================================
def create_cluster(
    guarantees: Iterable[Guarantee] | None = None,
    *,
    default_delay_ticks: int = 3,
    drop_probability: float = 0.0,
    max_stall_ticks: int = 10,
) -> SessionProxy:
    replicas = [Replica("S1", 0), Replica("S2", 1), Replica("S3", 2)]
    network = SimulatedNetwork(
        replicas,
        default_delay_ticks=default_delay_ticks,
        drop_probability=drop_probability,
    )
    return SessionProxy(
        replicas,
        network,
        enforced_guarantees=guarantees,
        max_stall_ticks=max_stall_ticks,
    )


def scenario_read_your_writes() -> None:
    print("=== Scenario 1: Read-Your-Writes (Slide 38 trace) ===")
    proxy = create_cluster()
    proxy.open_session("client-1")
    proxy.write("client-1", "Profile Name", "Alice", server="S1")
    proxy.read("client-1", "Profile Name", server="S2")


def scenario_monotonic_reads() -> None:
    print("=== Scenario 2: Monotonic Reads (Email inbox refresh, Slide 27) ===")
    proxy = create_cluster()
    proxy.open_session("mailer")
    proxy.open_session("user")
    proxy.write("mailer", "inbox", "Version 1 (3 emails)", server="S1")
    proxy.network.flush()
    proxy.write("mailer", "inbox", "Version 2 (5 emails)", server="S1")
    proxy.read("user", "inbox", server="S1")
    proxy.read("user", "inbox", server="S3")


def scenario_without_guarantees() -> None:
    print("=== Scenario 3: Baseline WITHOUT guarantees (Stale Read Anomaly) ===")
    proxy = create_cluster(guarantees=frozenset())
    proxy.open_session("client-1")
    proxy.write("client-1", "Profile Name", "Alice", server="S1")
    res = proxy.read("client-1", "Profile Name", server="S2")
    if res.value is None:
        print("[CLIENT] ANOMALY: client cannot see its own write (stale read)!")


def scenario_stall_and_recovery() -> None:
    print("=== Scenario 4: Stall & Recovery when origin S1 crashes ===")
    proxy = create_cluster()
    proxy.network.set_link_delay("S1", "S2", 10)
    proxy.network.set_link_delay("S1", "S3", 1)
    proxy.open_session("client-1")
    proxy.write("client-1", "Profile Name", "Alice", server="S1")
    print("[SYSTEM] Fault injected: Server S1 crashed (in-flight propagation continues).")
    proxy.replica("S1").set_available(False)
    res = proxy.read("client-1", "Profile Name", server="S2")
    print(f"[SYSTEM] Recovered after {proxy.network.now} stall tick(s) -> {res.value!r}")


def run_self_tests() -> None:
    """Chay 10 bai kiem thu tu dong bao phu toan bo tieu chi cham diem."""

    def test_vector_clock_partial_order() -> None:
        v1 = VectorClock.of(1, 0, 0)
        v2 = VectorClock.of(0, 1, 0)
        assert v1.concurrent_with(v2)
        assert not v1.dominates(v2)
        assert not v1.happens_before(v2)
        assert v1.merge(v2) == VectorClock.of(1, 1, 0)
        assert VectorClock.of(1, 1, 0).dominates(v1)
        assert v1.happens_before(VectorClock.of(1, 1, 0))

    def test_read_your_writes() -> None:
        p = create_cluster()
        w = p.write("c1", "Profile Name", "Alice", server="S1")
        r = p.read("c1", "Profile Name", server="S2")
        assert w.v_write == VectorClock.of(1, 0, 0)
        assert r.value == "Alice" and r.synced and r.v_read == VectorClock.of(1, 0, 0)

    def test_monotonic_reads() -> None:
        p = create_cluster()
        p.write("mailer", "inbox", "v1", server="S1")
        p.network.flush()
        p.write("mailer", "inbox", "v2", server="S1")
        r1 = p.read("user", "inbox", server="S1")
        r2 = p.read("user", "inbox", server="S3")
        assert (r1.value, r2.value) == ("v2", "v2")
        assert not r1.synced and r2.synced and r2.v_read == VectorClock.of(2, 0, 0)

    def test_incomparable_clock_stalls() -> None:
        p = create_cluster()
        p.write("a", "x", "1", server="S1")
        p.write("b", "y", "2", server="S2")
        p.read("a", "x", server="S1")
        r = p.read("a", "x", server="S2")  # S2=(0,1,0) || V_read=(1,0,0)
        assert r.synced and r.value == "1"

    def test_stall_and_refetch_after_origin_crash() -> None:
        p = create_cluster()
        p.network.set_link_delay("S1", "S2", 10)
        p.network.set_link_delay("S1", "S3", 1)
        p.write("c1", "k", "v", server="S1")
        p.replica("S1").set_available(False)
        r = p.read("c1", "k", server="S2")
        assert r.value == "v" and r.synced and p.network.now == 1

    def test_timeout_when_write_set_unreachable() -> None:
        p = create_cluster(default_delay_ticks=3, max_stall_ticks=2)
        p.write("c1", "k", "v", server="S1")
        p.replica("S1").set_available(False)
        try:
            p.read("c1", "k", server="S2")
        except TimeoutError:
            assert p.open_session("c1").v_read.is_zero()
            return
        raise AssertionError("Expected TimeoutError when write set is unreachable.")

    def test_monotonic_writes_causal_buffer() -> None:
        p = create_cluster()
        lib = p.write("dev", "lib", "v1", server="S1")
        app = p.write("dev", "app", "v1", server="S2")
        assert app.synced and app.write.ts == VectorClock.of(1, 1, 0)
        s3 = p.replica("S3")
        s3.receive(app.write)
        assert s3.read("app") is None  # Chua du phu thuoc lib -> giu trong buffer
        s3.receive(lib.write)
        assert s3.read("app") is not None and s3.read("app").value == "v1"  # type: ignore[union-attr]

    def test_writes_follow_reads_no_orphan_reply() -> None:
        p = create_cluster()
        post = p.write("alice", "post", "hello", server="S1")
        p.read("bob", "post", server="S1")
        reply = p.write("bob", "reply", "hi alice", server="S2")
        assert reply.synced and reply.write.ts.dominates(post.write.ts)
        s3 = p.replica("S3")
        s3.receive(reply.write)
        assert s3.read("reply") is None  # Khong co orphan reply
        s3.receive(post.write)
        assert s3.read("reply") is not None and s3.read("reply").value == "hi alice"  # type: ignore[union-attr]

    def test_lossy_network_repaired_by_fetch() -> None:
        p = create_cluster(drop_probability=1.0)
        p.write("c1", "k", "v", server="S1")
        r = p.read("c1", "k", server="S3")
        assert r.value == "v" and r.synced

    def test_baseline_exposes_stale_read() -> None:
        p = create_cluster(guarantees=frozenset())
        p.write("c1", "k", "v", server="S1")
        r = p.read("c1", "k", server="S2")
        assert r.value is None and not r.synced

    tests = [
        ("VectorClock partial order & merge/dominates", test_vector_clock_partial_order),
        ("Read-Your-Writes across S1 -> S2 (Slide 38)", test_read_your_writes),
        ("Monotonic Reads across S1 -> S3 (Slide 27)", test_monotonic_reads),
        ("Incomparable/concurrent clock validation (Slide 31)", test_incomparable_clock_stalls),
        ("Stall & re-fetch after origin S1 crash", test_stall_and_refetch_after_origin_crash),
        ("TimeoutError when write set is unreachable", test_timeout_when_write_set_unreachable),
        ("Monotonic Writes & causal buffering (Slide 28)", test_monotonic_writes_causal_buffer),
        ("Writes-Follow-Reads prevents orphan reply (Slide 30)", test_writes_follow_reads_no_orphan_reply),
        ("Lossy network (100% drop) repaired by active fetch", test_lossy_network_repaired_by_fetch),
        ("Baseline without guarantees exposes stale read", test_baseline_exposes_stale_read),
    ]

    print(f"Running {len(tests)} self-tests...")
    for name, fn in tests:
        with contextlib.redirect_stdout(io.StringIO()):
            fn()
        print(f"  [PASS] {name}")
    print(f"RESULT: {len(tests)}/{len(tests)} tests PASSED!")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Client-Centric Consistency Session Proxy Simulator (INT1405 - Lecture 07)"
    )
    parser.add_argument(
        "--scenario",
        choices=["ryw", "mr", "baseline", "stall", "all"],
        default="all",
        help="Scenario: ryw (Slide 38), mr (Slide 27), baseline, stall, all (default)",
    )
    parser.add_argument("--test", action="store_true", help="Run built-in unit tests")
    args = parser.parse_args(argv)

    if args.test:
        run_self_tests()
        return 0

    scenarios = {
        "ryw": scenario_read_your_writes,
        "mr": scenario_monotonic_reads,
        "baseline": scenario_without_guarantees,
        "stall": scenario_stall_and_recovery,
    }
    selected = list(scenarios) if args.scenario == "all" else [args.scenario]
    for idx, key in enumerate(selected):
        if idx > 0:
            print()
        scenarios[key]()
    return 0


if __name__ == "__main__":
    sys.exit(main())
