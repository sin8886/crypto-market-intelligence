"""Backfill archived analytics JSONL messages into ClickHouse."""

from __future__ import annotations

import argparse
import json
import os

from crypto_platform.processing.analytics_backfill import backfill_analytics_jsonl
from crypto_platform.storage.clickhouse_analytics import ClickHouseAnalyticsWriter


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", help="JSONL of {topic, partition, offset, value} envelopes")
    parser.add_argument("--batch-size", type=int, default=250)
    args = parser.parse_args()

    with ClickHouseAnalyticsWriter(
        os.getenv("CLICKHOUSE_HTTP_URL", "http://localhost:8123"),
        username=os.getenv("CLICKHOUSE_USER", "crypto"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "crypto-local"),
    ) as writer:
        result = backfill_analytics_jsonl(args.input, writer, batch_size=args.batch_size)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
