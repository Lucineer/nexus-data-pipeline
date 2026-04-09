'''Nexus Data Pipeline — telemetry ingestion, compression, storage, ETL.'''
import time, json, zlib, hashlib, random
from dataclasses import dataclass, field
from typing import List, Dict, Optional, Callable

@dataclass
class TelemetryPoint:
    timestamp: float; source: str; sensor: str; value: float
    quality: float = 1.0; metadata: Dict = field(default_factory=dict)

class TelemetryIngestor:
    def __init__(self, buffer_size: int = 10000):
        self.buffer: List[TelemetryPoint] = []; self.buffer_size = buffer_size
        self.count = 0
    def ingest(self, point: TelemetryPoint) -> None:
        self.buffer.append(point); self.count += 1
        if len(self.buffer) > self.buffer_size:
            self.buffer = self.buffer[-self.buffer_size:]
    def query(self, source: str = None, sensor: str = None,
              since: float = 0) -> List[TelemetryPoint]:
        results = self.buffer
        if source: results = [p for p in results if p.source == source]
        if sensor: results = [p for p in results if p.sensor == sensor]
        if since: results = [p for p in results if p.timestamp >= since]
        return results
    def stats(self, sensor: str) -> Dict:
        points = [p for p in self.buffer if p.sensor == sensor]
        if not points: return {"count": 0}
        values = [p.value for p in points]
        return {"count": len(values), "min": min(values), "max": max(values),
                "mean": sum(values)/len(values)}

class Compressor:
    @staticmethod
    def compress(data: str) -> bytes:
        return zlib.compress(data.encode(), level=6)
    @staticmethod
    def decompress(data: bytes) -> str:
        return zlib.decompress(data).decode()
    @staticmethod
    def delta_encode(values: List[float]) -> List[float]:
        if not values: return []
        return [values[0]] + [values[i]-values[i-1] for i in range(1, len(values))]

class Pipeline:
    def __init__(self):
        self.stages: List[Callable] = []; self.transforms = {}
    def add_stage(self, name: str, fn: Callable) -> 'Pipeline':
        self.stages.append(fn); self.transforms[name] = fn; return self
    def execute(self, data) -> any:
        for stage in self.stages: data = stage(data)
        return data

class TimeSeriesStore:
    def __init__(self):
        self.series: Dict[str, list] = {}
    def append(self, key: str, timestamp: float, value: float) -> None:
        if key not in self.series: self.series[key] = []
        self.series[key].append((timestamp, value))
    def get_range(self, key: str, start: float, end: float) -> list:
        return [(t,v) for t,v in self.series.get(key, []) if start <= t <= end]
    def downsample(self, key: str, factor: int = 10) -> list:
        points = self.series.get(key, [])
        return [(points[i][0], points[i][1]) for i in range(0, len(points), factor)]

def demo():
    print("=== Data Pipeline ===")
    ingestor = TelemetryIngestor()
    now = time.time()
    for i in range(100):
        ingestor.ingest(TelemetryPoint(now-i, "auv_1", "depth", 5.0+random.gauss(0,0.5)))
    stats = ingestor.stats("depth")
    print(f"  Ingested: {ingestor.count} points, depth stats: {stats}")
    comp = Compressor()
    data = json.dumps([{"t": i, "v": 5.0+random.gauss(0,0.3)} for i in range(100)])
    compressed = comp.compress(data)
    print(f"  Compression: {len(data)}B -> {len(compressed)}B ({len(compressed)/len(data)*100:.0f}%)")
    pipeline = Pipeline()
    pipeline.add_stage("filter", lambda d: [p for p in d if p.quality > 0.5])
    pipeline.add_stage("sort", lambda d: sorted(d, key=lambda p: p.timestamp))
    result = pipeline.execute(ingestor.buffer)
    print(f"  Pipeline: {len(ingestor.buffer)} -> {len(result)} points")
    store = TimeSeriesStore()
    for i in range(50): store.append("temp", now-i, 25+random.gauss(0,1))
    downsampled = store.downsample("temp", 5)
    print(f"  TimeSeries: 50 points -> {len(downsampled)} downsampled")

if __name__ == "__main__": demo()
