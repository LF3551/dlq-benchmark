"""Shared scenario: N ordered messages, one of them can never be processed."""
import json
import time

N = 200            # messages 0..N-1, published in order
POISON = 50        # this id always fails in the consumer
KEYS = 5           # entity key = id % KEYS, so 55, 60, 65... share the poison's key


def body(i: int) -> bytes:
    return json.dumps({"id": i, "key": i % KEYS}).encode()


class Recorder:
    """Records every delivery the consumer sees and prints the same report for each broker."""

    def __init__(self, name: str):
        self.name = name
        self.t0 = time.monotonic()
        self.events = []      # (seconds, id, "ok" | "fail")
        self.dead = None      # seconds when the poison reached the dead-letter destination

    def now(self) -> float:
        return time.monotonic() - self.t0

    def handle(self, raw: bytes) -> bool:
        """The business handler. Returns False for the poison message."""
        i = json.loads(raw)["id"]
        ok = i != POISON
        self.events.append((self.now(), i, "ok" if ok else "fail"))
        return ok

    def done(self) -> int:
        return len({i for _, i, s in self.events if s == "ok"})

    def report(self, note: str = "") -> None:
        fails = [t for t, i, s in self.events if s == "fail"]
        oks = [(t, i) for t, i, s in self.events if s == "ok"]
        first = fails[0] if fails else None
        last = fails[-1] if fails else None
        end = self.dead if self.dead is not None else last
        during = [i for t, i in oks if first is not None and end is not None and first < t <= end]
        same_key = [i for i in during if i % KEYS == POISON % KEYS]
        order = [i for _, i in oks]
        per_key = [[i for i in order if i % KEYS == k] for k in range(KEYS)]
        in_order = all(seq == sorted(seq) for seq in per_key)
        dup = len(order) - len(set(order))
        print(f"## {self.name}")
        print(f"attempts on the poison message : {len(fails)}")
        if first is not None:
            print(f"first failure at               : {first:.2f} s")
            print(f"last failure at                : {last:.2f} s")
        print(f"reached dead-letter destination: {'never' if self.dead is None else f'{self.dead:.2f} s'}")
        print(f"good messages processed        : {len(set(order))} of {N - 1}  (duplicates: {dup})")
        print(f"good ones done while it retried: {len(during)}  (same key as the poison: {len(same_key)})")
        print(f"order kept within each key     : {in_order}")
        if note:
            print(f"note                           : {note}")
        print()
