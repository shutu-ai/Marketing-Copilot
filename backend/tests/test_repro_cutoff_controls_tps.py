"""Reproducer stage 2: cutoff tick + simultaneous pause/generation controls
+ TPS throttling + multi-bind pool — replicating the production 17:30 window
end (expiry wave + runtime pause of the campaign in the same tick).
"""

from __future__ import annotations

import asyncio
import time

from vnext.progress import ProgressJournal, ProgressPersistence
from vnext.smpp_transport import (
    BIND_TRANSCEIVER,
    ENQUIRE_LINK,
    ESME_ROK,
    HEADER,
    RESPONSE_MASK,
    SUBMIT_SM,
    UNBIND,
    AsyncSmppTransport,
    count_parts,
)
from vnext.spool import SpoolRecord, TaskSpool
from vnext.worker import ShardWorker


def _record(
    event_id: str, ordinal: int, campaign_id: int, *, message: str = "hello",
    expires_at: float = 0.0, partition: int = 0,
) -> SpoolRecord:
    return SpoolRecord(
        schema_version=1,
        event_id=event_id,
        partition_id=partition,
        ordinal=ordinal,
        campaign_type="realtime",
        campaign_id=campaign_id,
        campaign_generation=1,
        route_id=1,
        normalized_msisdn=f"2519000{ordinal % 100000:05d}",
        payload_ref="synthetic",
        message=message,
        part_count_hint=count_parts(message),
        source_id="synthetic",
        created_at=1.0,
        business_day=time.strftime("%Y-%m-%d"),
        expires_at=expires_at,
    )


class _MiniSmsc:
    def __init__(self, *, resp_delay: float = 0.0):
        self.resp_delay = resp_delay
        self.received = 0
        self.server = None
        self.port = 0

    async def start(self):
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]

    async def stop(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            while True:
                header = await reader.readexactly(16)
                length, command_id, _status, sequence = HEADER.unpack(header)
                _body = await reader.readexactly(length - 16) if length > 16 else b""
                if command_id == SUBMIT_SM:
                    self.received += 1
                    if self.resp_delay:
                        await asyncio.sleep(self.resp_delay)
                    writer.write(
                        HEADER.pack(16 + 9, SUBMIT_SM | RESPONSE_MASK, ESME_ROK, sequence)
                        + b"mc000000\x00"
                    )
                elif command_id == BIND_TRANSCEIVER:
                    writer.write(HEADER.pack(17, command_id | RESPONSE_MASK, ESME_ROK, sequence) + b"\x00")
                elif command_id == ENQUIRE_LINK:
                    writer.write(HEADER.pack(16, ENQUIRE_LINK | RESPONSE_MASK, ESME_ROK, sequence))
                elif command_id == UNBIND:
                    writer.write(HEADER.pack(16, UNBIND | RESPONSE_MASK, ESME_ROK, sequence))
                    await writer.drain()
                    return
                else:
                    writer.write(HEADER.pack(16, command_id | RESPONSE_MASK, ESME_ROK, sequence))
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        finally:
            writer.close()


async def _scenario(tmp_path):
    now = time.time()
    smsc = _MiniSmsc(resp_delay=0.003)
    await smsc.start()
    journal_path = tmp_path / "progress" / "worker-0.jsonl"
    journal_path.parent.mkdir(parents=True)
    journal = ProgressJournal(journal_path, max_bytes=16 * 1024 * 1024)
    store = ProgressPersistence(
        journal,
        max_pending_items=4096,
        max_pending_bytes=16 * 1024 * 1024,
        batch_size=64,
        flush_interval_seconds=0.01,
        aggregate_path=tmp_path / "progress" / "worker-0.progress-aggregate.json",
    )
    store.start()
    spool = TaskSpool(tmp_path / "spool", virtual_partition_count=256,
                      max_bytes=8_000_000, fsync=False)

    now = time.time()
    cutoff = now + 1.2
    records = []
    for index in range(120):
        records.append(_record(
            f"burst-{index}", index, 6,
            message=f"burst-{index}",
            expires_at=cutoff, partition=index % 256,
        ))
    for index in range(80):
        records.append(_record(
            f"live-{index}", 1000 + index, 20,
            message="x" * 300,
            expires_at=now + 60, partition=index % 256,
        ))
    spool.append_many(records)

    controls = {"version": 1, "campaigns": [
        {"campaign_type": "realtime", "campaign_id": 6, "state": "running", "generation": 1},
        {"campaign_type": "realtime", "campaign_id": 20, "state": "running", "generation": 1},
    ]}

    def control_loader():
        return controls

    def factory(config, credits):
        return AsyncSmppTransport(
            {
                **config,
                "host": "127.0.0.1",
                "port": smsc.port,
                "pool_size": 2,
                "_worker_bind_target": 2,
                "window_size": 10,
                "tps": 150.0,
                "tps_scope": "per_bind",
                "timeout": 2.0,
            },
            credits=credits,
        )

    worker = ShardWorker(
        0, tuple(range(0, 256, 4)), spool,
        {1: {"route_id": 1}},
        transport_factory=factory,
        progress_store=store,
        control_loader=control_loader,
        max_inflight=8,
        prefetch_per_partition=8,
    )

    async def apply_controls_at_tick():
        # At the expiry tick: pause campaign 20 (window end) and bump the
        # generation of campaign 6 — what the runtime does at 17:30:00.
        await asyncio.sleep(1.2)
        controls["version"] = 2
        controls["campaigns"] = [
            {"campaign_type": "realtime", "campaign_id": 6, "state": "paused", "generation": 2},
            {"campaign_type": "realtime", "campaign_id": 20, "state": "paused", "generation": 1},
        ]
        await asyncio.sleep(1.0)
        controls["version"] = 3
        controls["campaigns"] = [
            {"campaign_type": "realtime", "campaign_id": 6, "state": "paused", "generation": 2},
            {"campaign_type": "realtime", "campaign_id": 20, "state": "running", "generation": 1},
        ]

    controller = asyncio.create_task(apply_controls_at_tick())
    result: dict = {}
    try:
        try:
            await worker.run_until_idle(close_transports=False)
            await worker.drain_transports()
            await asyncio.sleep(0.1)
            await worker.drain_progress(timeout=10)
        finally:
            controller.cancel()
            try:
                await controller
            except (asyncio.CancelledError, Exception):
                pass
            await worker.close_transports()
            await worker.drain_progress(timeout=10)
    finally:
        snapshot = store.snapshot()
        await worker.close_progress(timeout=5)
        await smsc.stop()
    result.update({
        "writer_errors": snapshot.get("writer_errors"),
        "accepting": snapshot.get("accepting"),
        "unresolved_events": snapshot.get("unresolved_events"),
        "last_error": str(snapshot.get("last_error") or ""),
        "smsc_received": smsc.received,
    })
    return result


def test_cutoff_with_pause_generation_tps_multibind(tmp_path):
    for attempt in range(3):
        result = asyncio.run(_scenario(tmp_path / f"run{attempt}"))
        assert result["writer_errors"] == 0, result
        assert result["accepting"] is True, result
