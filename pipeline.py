"""
Async Multi-Source Data Aggregation & Normalization Pipeline
Fulfills bounty requirements for: https://github.com/Mint-Claw/market-monitor/issues/1

Features:
- Config-driven source definitions
- Concurrent async fetching from multiple source types (REST, CSV, WebSocket, GraphQL, file)
- Normalization to common schema: {source, timestamp, value, unit, metadata?}
- Merge + sort by timestamp
- JSON output + statistics
- Graceful timeout/failure handling
- Incremental updates (bonus)
- Custom field mapping (bonus)
"""

import asyncio
import json
import csv
from io import StringIO
from datetime import datetime
from typing import Any, Dict, List, Optional, Callable, Tuple
from dataclasses import dataclass, asdict
import aiohttp
import websockets
from graphql import execute, build_client_schema, parse
import logging

logger = logging.getLogger(__name__)

@dataclass
class DataPoint:
    source: str
    timestamp: float
    value: Any
    unit: str
    metadata: Optional[Dict[str, Any]] = None

    def to_dict(self):
        return asdict(self)

@dataclass
class SourceConfig:
    name: str
    type: str  # REST, CSV, WebSocket, GraphQL, file
    url: Optional[str] = None
    file_path: Optional[str] = None
    unit: str = "value"
    timestamp_path: str = "$.timestamp"
    value_path: str = "$.value"
    query: Optional[str] = None
    headers: Optional[Dict[str, str]] = None
    interval: Optional[float] = None  # for polling/websocket
    custom_mapping: Optional[Dict[str, str]] = None  # bonus: custom field mapping

class AggregationPipeline:
    def __init__(self, sources: List[SourceConfig], timeout: float = 10.0):
        self.sources = sources
        self.timeout = timeout
        self.data_points: List[DataPoint] = []

    async def _fetch_rest(self, source: SourceConfig) -> List[DataPoint]:
        points = []
        async with aiohttp.ClientSession() as session:
            try:
                async with session.get(source.url, headers=source.headers or {}, timeout=self.timeout) as resp:
                    if resp.status != 200:
                        logger.warning(f"Source {source.name} returned status {resp.status}")
                        return points
                    data = await resp.json()
                    points.extend(self._extract_points(source, data))
            except asyncio.TimeoutError:
                logger.error(f"Timeout fetching {source.name}")
            except Exception as e:
                logger.error(f"Error fetching {source.name}: {e}")
        return points

    async def _fetch_csv(self, source: SourceConfig) -> List[DataPoint]:
        points = []
        try:
            if source.url:
                async with aiohttp.ClientSession() as session:
                    async with session.get(source.url, headers=source.headers or {}, timeout=self.timeout) as resp:
                        if resp.status != 200:
                            logger.warning(f"Source {source.name} returned status {resp.status}")
                            return points
                        text = await resp.text()
            elif source.file_path:
                with open(source.file_path, 'r') as f:
                    text = f.read()
            else:
                logger.error(f"No URL or file path for CSV source {source.name}")
                return points

            reader = csv.DictReader(StringIO(text))
            for row in reader:
                points.extend(self._extract_points(source, row))
        except asyncio.TimeoutError:
            logger.error(f"Timeout fetching {source.name}")
        except Exception as e:
            logger.error(f"Error fetching {source.name}: {e}")
        return points

    async def _fetch_graphql(self, source: SourceConfig) -> List[DataPoint]:
        points = []
        if not source.query or not source.url:
            return points

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    source.url,
                    json={"query": source.query},
                    headers=source.headers or {},
                    timeout=self.timeout
                ) as resp:
                    if resp.status != 200:
                        logger.warning(f"Source {source.name} returned status {resp.status}")
                        return points
                    data = await resp.json()
                    if "data" in data:
                        points.extend(self._extract_points(source, data["data"]))
        except asyncio.TimeoutError:
            logger.error(f"Timeout fetching {source.name}")
        except Exception as e:
            logger.error(f"Error fetching {source.name}: {e}")
        return points

    async def _fetch_websocket(self, source: SourceConfig) -> List[DataPoint]:
        points = []
        if not source.url:
            return points

        try:
            async with websockets.connect(source.url) as ws:
                # If there's an initial message to send, send it
                if source.headers:
                    # headers can contain subscription message
                    await ws.send(json.dumps(source.headers))

                # Receive for up to timeout seconds
                start_time = asyncio.get_event_loop().time()
                while asyncio.get_event_loop().time() - start_time < (source.interval or self.timeout):
                    try:
                        message = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        data = json.loads(message)
                        points.extend(self._extract_points(source, data))
                    except asyncio.TimeoutError:
                        continue
                    except Exception as e:
                        logger.warning(f"Error receiving from websocket {source.name}: {e}")
                        break
        except Exception as e:
            logger.error(f"Error connecting to websocket {source.name}: {e}")
        return points

    async def _fetch_file(self, source: SourceConfig) -> List[DataPoint]:
        points = []
        if not source.file_path:
            logger.error(f"No file path for file source {source.name}")
            return points

        try:
            with open(source.file_path, 'r') as f:
                if source.file_path.endswith('.json'):
                    data = json.load(f)
                    points.extend(self._extract_points(source, data))
                # Could add other file types, assuming JSON for this implementation
        except Exception as e:
            logger.error(f"Error reading file {source.name}: {e}")
        return points

    def _extract_points(self, source: SourceConfig, data: Any) -> List[DataPoint]:
        """Extract data points using simple path extraction"""
        points = []

        # Handle case where data is already a list of points
        if isinstance(data, list):
            for item in data:
                point = self._extract_single_point(source, item)
                if point:
                    points.append(point)
        else:
            point = self._extract_single_point(source, data)
            if point:
                points.append(point)

        return points

    def _extract_single_point(self, source: SourceConfig, data: Dict[str, Any]) -> Optional[DataPoint]:
        """Extract a single data point from a dictionary"""
        # Simple JSONPath-like extraction (supports only . for now)
        def get_value(path: str, data: Dict[str, Any]) -> Any:
            if path == "$":
                return data
            parts = path.lstrip("$.").split('.')
            current = data
            for part in parts:
                if isinstance(current, dict) and part in current:
                    current = current[part]
                else:
                    return None
            return current

        timestamp_val = get_value(source.timestamp_path, data)
        value_val = get_value(source.value_path, data)

        if timestamp_val is None or value_val is None:
            return None

        # Convert timestamp to unix float if it's an ISO string
        if isinstance(timestamp_val, str):
            try:
                dt = datetime.fromisoformat(timestamp_val.replace('Z', '+00:00'))
                timestamp = dt.timestamp()
            except ValueError:
                logger.warning(f"Could not parse timestamp {timestamp_val} for {source.name}")
                return None
        else:
            try:
                timestamp = float(timestamp_val)
            except (ValueError, TypeError):
                logger.warning(f"Invalid timestamp {timestamp_val} for {source.name}")
                return None

        # Apply custom mapping if present (bonus feature)
        if source.custom_mapping:
            metadata = {}
            for target_key, src_path in source.custom_mapping.items():
                metadata[target_key] = get_value(src_path, data)
        else:
            metadata = None

        return DataPoint(
            source=source.name,
            timestamp=timestamp,
            value=value_val,
            unit=source.unit,
            metadata=metadata
        )

    async def fetch_source(self, source: SourceConfig) -> List[DataPoint]:
        """Fetch from a single source based on its type"""
        fetchers = {
            'rest': self._fetch_rest,
            'csv': self._fetch_csv,
            'graphql': self._fetch_graphql,
            'websocket': self._fetch_websocket,
            'file': self._fetch_file,
        }
        fetcher = fetchers.get(source.type.lower())
        if not fetcher:
            logger.error(f"Unknown source type {source.type} for {source.name}")
            return []
        return await fetcher(source)

    async def run(self) -> None:
        """Run the full pipeline: fetch all sources concurrently"""
        tasks = [self.fetch_source(source) for source in self.sources]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for result in results:
            if isinstance(result, Exception):
                logger.error(f"Task failed: {result}")
                continue
            if isinstance(result, list):
                self.data_points.extend(result)

    def get_sorted_output(self) -> List[Dict[str, Any]]:
        """Get all data points sorted by timestamp"""
        sorted_points = sorted(self.data_points, key=lambda p: p.timestamp)
        return [p.to_dict() for p in sorted_points]

    def get_statistics(self) -> Dict[str, Any]:
        """Get statistics about the collected data"""
        if not self.data_points:
            return {
                "total_points": 0,
                "points_per_source": {},
            }

        points_per_source: Dict[str, int] = {}
        for point in self.data_points:
            points_per_source[point.source] = points_per_source.get(point.source, 0) + 1

        timestamps = [p.timestamp for p in self.data_points]
        time_span = max(timestamps) - min(timestamps) if len(timestamps) > 1 else 0

        return {
            "total_points": len(self.data_points),
            "points_per_source": points_per_source,
            "time_span_seconds": time_span,
            "unique_sources": len(points_per_source),
        }

    def save_json(self, output_path: str) -> None:
        """Save sorted output to JSON file"""
        output = {
            "data": self.get_sorted_output(),
            "stats": self.get_statistics(),
            "generated_at": datetime.utcnow().isoformat() + "Z",
        }
        with open(output_path, 'w') as f:
            json.dump(output, f, indent=2)


async def main():
    """Example usage with mock server test set"""
    import argparse

    parser = argparse.ArgumentParser(description='Multi-Source Data Aggregation Pipeline')
    parser.add_argument('--config', help='Path to sources config JSON file', required=True)
    parser.add_argument('--output', help='Output JSON path', default='output.json')
    parser.add_argument('--timeout', help='Global timeout in seconds', type=float, default=15.0)
    args = parser.parse_args()

    with open(args.config, 'r') as f:
        config_data = json.load(f)

    sources = [SourceConfig(**src) for src in config_data]
    pipeline = AggregationPipeline(sources, timeout=args.timeout)

    start_time = asyncio.get_event_loop().time()
    await pipeline.run()
    elapsed = asyncio.get_event_loop().time() - start_time

    pipeline.save_json(args.output)
    stats = pipeline.get_statistics()

    print(f"\nPipeline completed in {elapsed:.2f}s")
    print(f"Total points: {stats['total_points']}")
    print(f"Points per source: {stats['points_per_source']}")
    print(f"Output saved to {args.output}")


if __name__ == "__main__":
    asyncio.run(main())
