from __future__ import annotations

import enum
import json
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import NamedTuple, TypedDict

import msgspec
import pydantic
import pytest
from lauren import injectable, module

from lauren_jobs import JobContext, JobQueue, JobsModule, JobsRuntime, job, on_job
from lauren_jobs._codec import encode_payload, payload_kind
from tests.support import started

WHEN = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


class Color(enum.Enum):
    RED = "red"


@job(name="codec.dc")
@dataclass(frozen=True)
class DC:
    user_id: int
    when: datetime
    ident: uuid.UUID
    color: Color
    tags: list[str]


class TD(TypedDict):
    user_id: int
    when: datetime


job(name="codec.td")(TD)


@job(name="codec.ms")
class MS(msgspec.Struct):
    user_id: int
    when: datetime


@job(name="codec.pd")
class PD(pydantic.BaseModel):
    user_id: int
    when: datetime


@job(name="codec.nt")
class NT(NamedTuple):
    user_id: int
    label: str


SAMPLES = {
    DC: DC(1, WHEN, uuid.UUID(int=7), Color.RED, ["a", "b"]),
    MS: MS(2, WHEN),
    PD: PD(user_id=3, when=WHEN),
    NT: NT(4, "x"),
}


def test_payload_kind() -> None:
    assert payload_kind(DC) == "dataclass"
    assert payload_kind(TD) == "typeddict"
    assert payload_kind(MS) == "msgspec"
    assert payload_kind(PD) == "pydantic"
    assert payload_kind(NT) == "namedtuple"
    assert payload_kind(int) is None and payload_kind("x") is None and payload_kind(None) is None


def test_encode_is_compact_json() -> None:
    raw = encode_payload(DC(1, WHEN, uuid.UUID(int=7), Color.RED, ["a"]))
    assert b" " not in raw.replace(b"2026-01-02T03:04:05", b"")
    assert json.loads(raw)["color"] == "red"


def test_unserializable_payload_raises() -> None:
    with pytest.raises(TypeError):
        encode_payload({"x": object()})


def test_sequential_payload_upgrades_and_legacy_default() -> None:
    from lauren_jobs._codec import compile_decoder

    @dataclass
    class Current:
        value: int
        label: str

    class Compiler:
        def compile(self, _tp: type):
            class Validator:
                @staticmethod
                def validate(data: object) -> Current:
                    if not isinstance(data, dict):
                        raise TypeError("expected an object payload")
                    value = data.get("value")
                    label = data.get("label")
                    if not isinstance(value, int) or not isinstance(label, str):
                        raise TypeError("invalid current payload")
                    return Current(value=value, label=label)

            return Validator()

    decode = compile_decoder(
        Compiler(),
        Current,
        3,
        (
            (1, lambda data: {**data, "label": "legacy"}),
            (2, lambda data: {**data, "value": data["value"] + 1}),
        ),
    )
    assert decode(b'{"value": 4}', 1) == Current(5, "legacy")
    assert decode(b'{"value": 4,"label":"now"}', 3) == Current(4, "now")
    with pytest.raises(ValueError, match="unsupported payload version"):
        decode(b'{"value":4}', 4)


async def test_job_queue_get_applies_stored_payload_version() -> None:
    @job(
        name="codec.versioned",
        version=2,
        upgrades={1: lambda data: {**data, "label": "upgraded"}},
    )
    @dataclass(frozen=True)
    class Versioned:
        value: int
        label: str

    @injectable()
    class H:
        @on_job(Versioned)
        async def handle(self, payload: Versioned) -> None:
            pass

    @module(imports=[JobsModule.for_testing(jobs=[Versioned])], providers=[H])
    class VersionedApp:
        pass

    async with started(VersionedApp) as app:
        queue = await app.container.resolve(JobQueue)
        ref = await queue.enqueue(Versioned(7, "current"))
        record = await queue.get(ref.id)
        assert record is not None
        assert record.payload_version == 2
        assert record.payload == Versioned(7, "current")


async def test_every_payload_kind_round_trips_through_a_real_worker_path() -> None:
    seen: list[object] = []

    @injectable()
    class H:
        @on_job(DC)
        async def dc(self, payload: DC, ctx: JobContext) -> None:
            seen.append(payload)

        @on_job(TD)
        async def td(self, payload: TD) -> None:
            seen.append(payload)

        @on_job(MS)
        async def ms(self, payload: MS) -> None:
            seen.append(payload)

        @on_job(PD)
        async def pd(self, payload: PD) -> None:
            seen.append(payload)

        @on_job(NT)
        async def nt(self, payload: NT) -> None:
            seen.append(payload)

    @module(imports=[JobsModule.for_testing(jobs=[DC, TD, MS, PD, NT])], providers=[H])
    class CodecApp:
        pass

    td_value: TD = {"user_id": 5, "when": WHEN}
    async with started(CodecApp) as app:
        queue = await app.container.resolve(JobQueue)
        rt = await app.container.resolve(JobsRuntime)
        for value in SAMPLES.values():
            await queue.enqueue(value)
        await queue.enqueue(td_value, job=TD)
        assert await rt.drain() == 5
    assert seen == [*SAMPLES.values(), td_value]
    assert [type(x) for x in seen[:4]] == [DC, MS, PD, NT]
