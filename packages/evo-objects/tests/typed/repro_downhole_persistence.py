#  Copyright © 2026 Bentley Systems, Incorporated
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#      http://www.apache.org/licenses/LICENSE-2.0
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

"""Opt-in, offline timing case. Run this file explicitly with pytest -s."""

import asyncio
from pathlib import Path
from statistics import median
from time import perf_counter
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

import pandas as pd
import pytest

from evo.aio import AioTransport
from evo.common import StaticContext, test_tools
from evo.common.utils import Cache
from evo.objects.io import ObjectDataUpload
from evo.objects.typed.downhole_collection import DistanceCollection, DownholeCollection, DownholeCollectionData
from evo.objects.utils.downhole import hole_chunks_from_ids

from .helpers import MockClient


def make_data(width: int) -> DownholeCollectionData:
    collections = []
    for i in range(3):
        distance = pd.Series(range(4 + i), dtype=float)
        columns = {f"reading_{j}": distance + j + 0.5 for j in range(width)}
        collections.append(
            DistanceCollection(
                name=f"CPT_{i}",
                holes=hole_chunks_from_ids(pd.Series(["H1"] * len(distance))),
                table=pd.DataFrame({"distance": distance, **columns}),
                unit="m",
            )
        )
    return DownholeCollectionData(
        name="CPT",
        properties=pd.DataFrame(
            {"hole_id": ["H1"], "x": [1.0], "y": [2.0], "z": [3.0], "final": [5.0], "target": [5.0], "current": [5.0]}
        ),
        holes=hole_chunks_from_ids(pd.Series(["H1", "H1"])),
        path=pd.DataFrame({"distance": [0.0, 5.0], "azimuth": [0.0, 0.0], "dip": [90.0, 90.0]}),
        attributes=None,
        collections=collections,
        distance_unit="m",
        desurvey="minimum_curvature",
    )


async def upload_url(upload: ObjectDataUpload) -> str:
    return f"https://storage.invalid/{upload.name}"


async def measure(transport: AioTransport, cache_dir: Path, width: int, delay_ms: int) -> tuple[float, int, int, int]:
    data = make_data(width)
    context = StaticContext(
        transport=transport,
        authorizer=test_tools.TestAuthorizer(),
        hub_url=test_tools.BASE_URL,
        org_id=test_tools.ORG.id,
        workspace_id=test_tools.WORKSPACE_ID,
        cache=Cache(cache_dir, mkdir=True),
    )
    client = MockClient(context.get_environment())
    blocks = commits = payload = active = peak = 0

    async def storage_request(url: str, body: bytes, **kwargs) -> test_tools.MockResponse:
        nonlocal blocks, commits, payload, active, peak
        operation = parse_qs(urlsplit(url).query)["comp"]
        if operation == ["block"]:
            blocks += 1
            payload += len(body)
        else:
            assert operation == ["blocklist"]
            commits += 1
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(delay_ms / 1000)
        active -= 1
        return test_tools.MockResponse(status_code=201, reason="Created")

    with (
        patch.object(ObjectDataUpload, "get_upload_url", upload_url),
        patch.object(transport, "request", storage_request),
        patch("evo.objects.typed.base.create_geoscience_object", client.create_geoscience_object),
    ):
        start = perf_counter()
        result = await DownholeCollection.create(context=context, data=data)
        elapsed = perf_counter() - start

    assert blocks == commits > 0  # Each small Parquet file fits in one block.
    for actual, expected in zip(result.collections, data.collections, strict=True):
        assert actual.name == expected.name
        assert [a.name for a in actual.distance.attributes] == list(expected.table.columns[1:])
    return elapsed, blocks + commits, payload, peak


@pytest.mark.asyncio
@pytest.mark.parametrize("width", [1, 16])
async def test_downhole_persistence(tmp_path: Path, width: int) -> None:
    async with AioTransport("downhole-repro") as transport:
        await measure(transport, tmp_path / "warmup", width, 0)
        for delay in (0, 25):
            samples = [await measure(transport, tmp_path / f"{delay}-{i}", width, delay) for i in range(3)]
            times, requests, sizes, peaks = zip(*samples)
            assert len(set(requests)) == len(set(sizes)) == 1
            print(
                f"\n3 x {width} attributes, {delay} ms/PUT: {requests[0]} PUTs, {sizes[0]} bytes, "
                f"peak {max(peaks)} in flight, median {median(times):.3f} s, range {min(times):.3f}-{max(times):.3f} s"
            )
