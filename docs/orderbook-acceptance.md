# Order Book Day 9–15 Acceptance Notes

## Invariants

- Price and quantity levels use `Decimal`; raw exchange values enter as strings.
- A synchronized book has a snapshot update ID and a current update ID.
- Stale or duplicate events (`u <= last_update_id`) do not mutate the book.
- An event that bridges the next update ID may apply absolute quantities; zero removes a level.
- An update gap invalidates the book. Updates are rejected until a fresh snapshot is loaded.
- Bid and ask best levels are selected by price ordering, independent of insertion order.
- BBO metrics are `None` when required sides are unavailable; imbalance is `None` at zero total depth.

## Fault Injection Coverage

| Scenario | Expected result | Test coverage |
|---|---|---|
| Duplicate and stale events | Ignored without mutation | `tests/test_orderbook.py` |
| Overlapping ordered events | Applied without a false gap | `tests/test_orderbook.py` |
| Missing update IDs | Book becomes invalid; updates rejected | `tests/test_orderbook.py`, `tests/test_snapshot_synchronizer_integration.py` |
| Malformed levels | Event rejected atomically | `tests/test_orderbook.py` |
| REST/WebSocket failure | Synchronizer closes and invalidates book | `tests/test_snapshot_synchronizer_integration.py` |
| Restart after gap | Fresh snapshot and bridge restore synchronization | `tests/test_snapshot_synchronizer_integration.py` |
| Buffer overflow / bridge timeout | Synchronization fails closed | `tests/test_snapshot_synchronizer_integration.py` |

Run the acceptance tests from the repository root:

```bash
PYTHONPATH=src pytest tests/test_orderbook.py tests/test_snapshot_synchronizer_integration.py tests/test_orderbook_publisher.py
```
