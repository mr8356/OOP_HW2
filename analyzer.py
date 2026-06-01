"""Pod log analyzer: a tiny generator pipeline.

Demonstrates three OOP concepts from class:
  1. Context manager (__enter__/__exit__) for safe k8s stream cleanup
  2. Generator pipeline with yield / yield from
  3. Callable filter object (__call__) composable via | operator
"""
import re, sys, time, argparse
from collections import Counter
from kubernetes import client, config

LINE_RE = re.compile(r"^\S+\s+(INFO|WARN|ERROR)\s+(.+)$")


class PodLogStream:
    """Context manager wrapping kubernetes follow-log stream."""
    def __init__(self, pod, namespace="default"):
        self.pod, self.namespace = pod, namespace
        self._resp = None

    def __enter__(self):
        config.load_kube_config()
        v1 = client.CoreV1Api()
        self._resp = v1.read_namespaced_pod_log(
            name=self.pod, namespace=self.namespace,
            follow=True, _preload_content=False, tail_lines=0,
        )
        return self

    def __exit__(self, *exc):
        if self._resp: self._resp.close()

    def __iter__(self):
        for chunk in self._resp.stream():
            for line in chunk.decode().splitlines():
                if line: yield line


class LevelFilter:
    """Callable filter: keep only records whose level is in levels."""
    def __init__(self, *levels): self.levels = set(levels)
    def __call__(self, record): return record[0] in self.levels


def parse(lines):
    for line in lines:
        m = LINE_RE.match(line)
        if m: yield (m.group(1), m.group(2))   # (level, message)


def apply_filter(records, predicate):
    yield from (r for r in records if predicate(r))


def pipeline(stream, predicate):
    """Compose stages: raw lines -> parsed -> filtered."""
    yield from apply_filter(parse(stream), predicate)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pod", default="noisy")
    ap.add_argument("--duration", type=int, default=60)
    args = ap.parse_args()

    flt = LevelFilter("WARN", "ERROR")
    counts = Counter()
    deadline = time.time() + args.duration

    with PodLogStream(args.pod) as stream:
        for level, msg in pipeline(stream, flt):
            counts[(level, msg)] += 1
            if time.time() > deadline: break

    print(f"\n=== Report (last {args.duration}s) ===")
    print(f"Total WARN/ERROR records: {sum(counts.values())}\n")
    print("Top patterns:")
    for (lvl, msg), n in counts.most_common(5):
        print(f"  [{n:4d}] {lvl:5s} {msg}")

if __name__ == "__main__":
    main()
