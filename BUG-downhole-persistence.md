# Bug: Saving a small DownholeCollection takes seconds as attribute count grows

## Bug Description

We save Evo Geoscience Objects (Downhole Collection) that waits for `DownholeCollection.create()`.
With several collections and many measured properties, that wait is very slow, 
even when there are very few rows.

In an offline reproduction on `main`, creating **one hole with 15 readings** took **4.204 s**
for just **37,219 bytes** of Parquet data when each storage request had a simulated 25 ms
delay. The same input took **0.550 s** with no added delay.

## Steps to Reproduce

1. Use the SDK repository at `main` (`fc37796`) with the attached
   `repro_downhole_persistence.py` in `packages\evo-objects\tests\typed` alongside `helpers.py`.
   The reproduction branch `sergiopeixoto/repro-downhole-persistence` already has this layout.
2. From the repository root, run:

   ```powershell
   uv run python -m pytest -q -s packages\evo-objects\tests\typed\repro_downhole_persistence.py
   ```

3. Compare the printed medians for 1 and 16 numeric attributes per collection, first
   with no added delay and then with 25 ms per storage PUT. Both cases use the same
   three distance collections with 4, 5 and 6 rows. No account or workspace is needed.
4. To repeat the comparison, run the same file in the same location on
   `sergiopeixoto/concurrent-typed-persistence` (`d6fc649` in `sergiopeixoto-seequent/evo-python-sdk`).
   The issue can be reproduced on `main` alone.

## Expected Behavior

Saving a small object should remain practical as more properties are
recorded. Adding a few dozen short columns should not add several seconds of waiting
at modest storage latency. Callers should be able to use the typed API without
restructuring their data or dropping intermediate saves.

## Actual Behavior

With the 25 ms delay, increasing the attribute count from 3 to 48 across the object
added **3.111 s** on `main` without adding any rows. The test observed at most one
storage PUT in flight at a time on `main`. Each of the 45 additional attributes
added a block PUT and a commit PUT, so the waits accumulated across the object.

## Environment

- Windows 11 (build 26200), Python 3.12.12, pandas 3.0.3, PyArrow 24.0.0
- `evo-objects` 0.12.1 and `evo-sdk-common` 0.7.1 on both revisions, using their default transport settings

## Screenshots/Logs

Wall time for one `DownholeCollection.create()` call, median of three runs after a
warm-up, with a fresh local cache per run. Both revisions produced the same payload
size and storage request count for each input.

| Attributes per collection | Delay per PUT | Parquet bytes | PUTs | `main` (`fc37796`) | Comparison (`d6fc649`) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 ms | 12,325 | 30 | 0.113 s | 0.068 s |
| 1 | 25 ms | 12,325 | 30 | 1.093 s | 0.120 s |
| 16 | 0 ms | 37,219 | 120 | 0.550 s | 0.359 s |
| 16 | 25 ms | 37,219 | 120 | 4.204 s | 0.538 s |

For the 16-attribute case at 25 ms, the ranges were 4.096-4.333 s and 0.500-0.566 s
respectively. The **7.8x** difference in medians illustrates the impact of request
latency in this test, not a predicted production speedup.

## Acceptance Criteria

- [ ] Repeating the comparison shows a substantial reduction in the extra time
      attributable to storage latency for the wider object (3.654 s on `main`),
      without a material slowdown for the narrow object.
- [ ] The saved object round-trips with the same collections, hole associations,
      attribute names, values and ordering.
- [ ] Related functionality is unaffected.
- [ ] A test case is added to prevent regression.

## Additional Context

The test runs the SDK's real DataFrame conversion, Parquet writing, hashing, cache
reads and upload logic. It supplies local upload URLs, simulates successful storage
responses with `asyncio.sleep`, and replaces the final object submission with the
repository's in-memory test client. It does not measure Evo service performance,
connection pooling or network throughput. Timer resolution and machine load can
affect the exact numbers. The test checks the returned collection and attribute
names and prints timings rather than failing on a machine-specific time limit.

The comparison is evidence of the scale of the problem, not a proposed implementation
or a required timing target. The SDK team can choose how to address it.
