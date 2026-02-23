import csv
import os
import random
from typing import List, Tuple

random.seed(42)

CLUSTERS = {
    1: (1, 3000),
    2: (3001, 6000),
    3: (6001, 9000),
}


def pick_account(cluster: int, skew: bool = False) -> int:
    lo, hi = CLUSTERS[cluster]
    if not skew:
        return random.randint(lo, hi)
    return lo + random.randint(0, min(19, hi - lo))


def random_cluster(exclude: int = None) -> int:
    choices = [c for c in CLUSTERS if c != exclude]
    return random.choice(choices)


def make_ops(
    total: int, rw_ratio: float, cross_ratio: float, skew: bool
) -> List[str]:
    rw = int(total * rw_ratio)
    cross = int(rw * cross_ratio)
    intra = rw - cross
    read_only = total - rw
    ops: List[str] = []
    for _ in range(cross):
        sender_cluster = random_cluster()
        recv_cluster = random_cluster(exclude=sender_cluster)
        s = pick_account(sender_cluster, skew)
        r = pick_account(recv_cluster, skew)
        amt = random.randint(1, 10)
        ops.append(f"({s},{r},{amt})")
    for _ in range(intra):
        cluster = random_cluster()
        s = pick_account(cluster, skew)
        r = pick_account(cluster, skew)
        while r == s:
            r = pick_account(cluster, skew)
        amt = random.randint(1, 10)
        ops.append(f"({s},{r},{amt})")

    for _ in range(read_only):
        cluster = random_cluster()
        acct = pick_account(cluster, skew)
        ops.append(f"({acct})")

    random.shuffle(ops)
    return ops


def write_csv(path: str, ops: List[str]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["set", "operation", "live_nodes"])
        for i, op in enumerate(ops):
            set_num = 1 if i == 0 else ""
            live = "[]" if i == 0 else ""
            writer.writerow([set_num, op, live])


def main() -> None:
    bench1_ops = make_ops(total=200, rw_ratio=0.8, cross_ratio=0.10, skew=False)
    bench2_ops = make_ops(total=1000, rw_ratio=0.8, cross_ratio=0.20, skew=True)
    bench3_ops = make_ops(total=10000, rw_ratio=1.0, cross_ratio=0.0, skew=False)

    write_csv("testdata/bench1.csv", bench1_ops)
    write_csv("testdata/bench2.csv", bench2_ops)
    write_csv("testdata/bench3.csv", bench3_ops)


if __name__ == "__main__":
    main()
