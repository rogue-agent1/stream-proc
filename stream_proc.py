#!/usr/bin/env python3
"""Stream processing engine with windowing, aggregation, and pipelines."""
import sys, time, threading, collections
from collections import defaultdict

class Event:
    def __init__(self, key, value, ts=None):
        self.key = key; self.value = value; self.ts = ts or time.time()

class Window:
    def __init__(self, size_sec, slide_sec=None):
        self.size = size_sec; self.slide = slide_sec or size_sec
        self.buffers = defaultdict(list)

    def add(self, event):
        self.buffers[event.key].append(event)
        cutoff = time.time() - self.size
        self.buffers[event.key] = [e for e in self.buffers[event.key] if e.ts > cutoff]

    def get(self, key): return self.buffers.get(key, [])
    def all_keys(self): return list(self.buffers.keys())

class StreamProcessor:
    def __init__(self):
        self.stages = []; self.outputs = []; self.stats = {"processed": 0, "emitted": 0}

    def filter(self, predicate):
        self.stages.append(("filter", predicate)); return self

    def map(self, fn):
        self.stages.append(("map", fn)); return self

    def flatmap(self, fn):
        self.stages.append(("flatmap", fn)); return self

    def window(self, size_sec, agg_fn):
        w = Window(size_sec)
        self.stages.append(("window", (w, agg_fn))); return self

    def group_by(self, key_fn, agg_fn):
        self.stages.append(("group", (key_fn, agg_fn))); return self

    def output(self, fn):
        self.outputs.append(fn); return self

    def process(self, event):
        events = [event]; self.stats["processed"] += 1
        for stage_type, stage_fn in self.stages:
            next_events = []
            for e in events:
                if stage_type == "filter":
                    if stage_fn(e): next_events.append(e)
                elif stage_type == "map":
                    result = stage_fn(e)
                    next_events.append(Event(e.key, result, e.ts))
                elif stage_type == "flatmap":
                    for v in stage_fn(e): next_events.append(Event(e.key, v, e.ts))
                elif stage_type == "window":
                    w, agg = stage_fn; w.add(e)
                    vals = [ev.value for ev in w.get(e.key)]
                    if vals: next_events.append(Event(e.key, agg(vals), e.ts))
            events = next_events
        for e in events:
            for out_fn in self.outputs: out_fn(e)
            self.stats["emitted"] += 1

def main():
    print("=== Stream Processor ===\n")
    results = []
    proc = StreamProcessor()
    proc.filter(lambda e: e.value > 0)
    proc.map(lambda e: e.value * 2)
    proc.output(lambda e: results.append((e.key, e.value)))

    print("Pipeline: filter(>0) -> map(*2)")
    for v in [-1, 5, 0, 3, -2, 7]:
        proc.process(Event("test", v))
    print(f"Input:  [-1, 5, 0, 3, -2, 7]")
    print(f"Output: {[v for _, v in results]}")
    print(f"Stats: {proc.stats}")

    print("\nWindowed aggregation (sum over 1s window):")
    results2 = []
    proc2 = StreamProcessor()
    proc2.window(1.0, sum)
    proc2.output(lambda e: results2.append((e.key, e.value)))
    base = time.time()
    for i in range(10):
        proc2.process(Event("sensor", i + 1, base + i * 0.1))
    print(f"Window sums: {[v for _, v in results2[-3:]]}")

if __name__ == "__main__": main()
