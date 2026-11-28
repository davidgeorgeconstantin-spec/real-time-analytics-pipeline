import random
import statistics
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import List, Optional

@dataclass
class Event:
    timestamp: datetime
    metric: str
    value: float
    source: str = "sensor"

@dataclass
class WindowResult:
    window_start: datetime
    window_end: datetime
    metric: str
    count: int
    avg: float
    min_val: float
    max_val: float
    anomaly: bool = False

class SlidingWindow:
    def __init__(self, window_seconds: int = 60):
        self.window_seconds = window_seconds
        self.events: deque = deque()

    def add(self, event: Event) -> None:
        self.events.append(event)
        cutoff = event.timestamp - timedelta(seconds=self.window_seconds)
        while self.events and self.events[0].timestamp < cutoff:
            self.events.popleft()

    def aggregate(self, metric: str) -> Optional[WindowResult]:
        relevant = [e for e in self.events if e.metric == metric]
        if not relevant:
            return None
        values = [e.value for e in relevant]
        return WindowResult(
            window_start=relevant[0].timestamp,
            window_end=relevant[-1].timestamp,
            metric=metric,
            count=len(values),
            avg=round(statistics.mean(values), 2),
            min_val=min(values),
            max_val=max(values),
        )

class AnomalyDetector:
    def __init__(self, threshold: float = 2.0):
        self.threshold = threshold
        self.history: List[float] = []

    def check(self, value: float) -> bool:
        self.history.append(value)
        if len(self.history) < 10:
            return False
        mean = statistics.mean(self.history)
        stdev = statistics.stdev(self.history)
        if stdev == 0:
            return False
        z = abs(value - mean) / stdev
        return z > self.threshold

class AnalyticsPipeline:
    def __init__(self):
        self.window = SlidingWindow(window_seconds=30)
        self.detector = AnomalyDetector(threshold=2.5)
        self.alerts: List[str] = []

    def ingest(self, event: Event) -> None:
        self.window.add(event)
        result = self.window.aggregate(event.metric)
        if result:
            is_anomaly = self.detector.check(result.avg)
            result.anomaly = is_anomaly
            if is_anomaly:
                alert = f"ANOMALY detected on '{event.metric}': avg={result.avg}"
                self.alerts.append(alert)
                print(f"  !! {alert}")

    def report(self) -> None:
        print(f"\n--- Pipeline Report ---")
        print(f"Total alerts: {len(self.alerts)}")
        for a in self.alerts[-5:]:
            print(f"  {a}")

def simulate_stream(pipeline: AnalyticsPipeline, n: int = 50):
    base = datetime.utcnow()
    for i in range(n):
        ts = base + timedelta(seconds=i)
        value = random.gauss(100, 10)
        if i == 35:
            value = 250  # inject anomaly
        event = Event(timestamp=ts, metric="cpu_usage", value=round(value, 2))
        pipeline.ingest(event)
        if i % 10 == 0:
            result = pipeline.window.aggregate("cpu_usage")
            if result:
                print(f"[{i:02d}] Window avg={result.avg} | count={result.count} | anomaly={result.anomaly}")

def main():
    print("=== Real-Time Analytics Pipeline ===\n")
    pipeline = AnalyticsPipeline()
    simulate_stream(pipeline)
    pipeline.report()

if __name__ == "__main__":
    main()
