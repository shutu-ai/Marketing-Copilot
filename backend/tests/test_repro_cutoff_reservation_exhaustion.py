"""Reproducer: business-day cutoff tick + concurrent multipart sends.

Drives the real ShardWorker + real ProgressPersistence + real
AsyncSmppTransport (against an in-process mini SMSC) while a mass expiry
burst fires at the same tick.  Production failure signature at 2026-12-21
17:30 EAT: all workers entered the "progress reservation exhausted"
fail-safe (writer_errors=1, unresolved_events=0) within one tick.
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
    """Smallest viable SMSC: bind OK, submit_sm_resp ROK, enquire_link OK."""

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
                body = await reader.readexactly(length - 16) if length > 16 else b""
                if command_id == SUBMIT_SM:
                    self.received += 1
                    if self.resp_delay:
                        await asyncio.sleep(self.resp_delay)
                    writer.write(
                        HEADER.pack(16 + 9, SUBMIT_SM | RESPONSE_MASK, ESME_ROK, sequence)
                        + b"mc000000\x00"
                    )
                elif command_id in (BIND_TRANSCEIVER, 0x00000002, 0x00000001):
                    writer.write(
                        HEADER.pack(16 + 1, command_id | RESPONSE_MASK, ESME_ROK, sequence)
                        + b"\x00"
                    )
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


async def _scenario(tmp_path, *, transport_close_during_run: bool, resp_delay: float):
    now = time.time()
    smsc = _MiniSmsc(resp_delay=resp_delay)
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
    spool = TaskSpool(tmp_path / "spool", virtual_partition_count=4,
                      max_bytes=8_000_000, fsync=False)

    # Campaign 6-style burst: expires right in the middle of the run, while
    # campaign 20-style live multipart tasks are still in flight.
    cutoff = now + 0.35
    records = []
    for index in range(60):
        records.append(_record(
            f"burst-{index}", index, 6,
            message=f"burst-{index}",
            expires_at=cutoff, partition=index % 4,
        ))
    for index in range(40):
        records.append(_record(
            f"live-{index}", 1000 + index, 20,
            message="x" * 300,  # 3 parts like the production journal
            expires_at=now + 60, partition=index % 4,
        ))
    spool.append_many(records)

    transports: list[AsyncSmppTransport] = []

    def factory(config, credits):
        transport = AsyncSmppTransport(
            {
                **config,
                "host": "127.0.0.1",
                "port": smsc.port,
                "pool_size": 1,
                "window_size": 50,
                "timeout": 2.0,
            },
            credits=credits,
        )
        transports.append(transport)
        return transport

    worker = ShardWorker(
        0, (0, 1, 2, 3), spool,
        {1: {"route_id": 1}},
        transport_factory=factory,
        progress_store=store,
        max_inflight=8,
        prefetch_per_partition=8,
    )

    async def close_mid_run():
        await asyncio.sleep(0.4 if transport_close_during_run else 3600)
        for transport in transports:
            await transport.close()

    closer = asyncio.create_task(close_mid_run())
    result: dict = {}
    try:
        try:
            await worker.run_until_idle(close_transports=False)
            await worker.drain_transports()
            await asyncio.sleep(0.1)
            await worker.drain_progress(timeout=10)
        finally:
            closer.cancel()
            try:
                await closer
            except (asyncio.CancelledError, Exception):
                pass
            for transport in transports:
                if not transport._closing:
                    try:
                        await asyncio.wait_for(transport.close(), timeout=5)
                    except Exception:
                        pass
            await worker.close_transports()
            result["drain"] = await worker.drain_progress(timeout=10)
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
        "sent_count": sum(
            int(item.get("socket_written") or 0)
            for item in [{}]  # placeholder; journal checked via store below
        ),
    })
    return result


def test_real_transport_cutoff_burst(tmp_path):
    result = asyncio.run(_scenario(tmp_path, transport_close_during_run=False, resp_delay=0.0))
    assert result["writer_errors"] == 0, result
    assert result["accepting"] is True, result


def test_real_transport_cutoff_burst_slow_responses(tmp_path):
    result = asyncio.run(_scenario(tmp_path, transport_close_during_run=False, resp_delay=0.008))
    assert result["writer_errors"] == 0, result
    assert result["accepting"] is True, result


def test_real_transport_cutoff_burst_with_close_mid_run(tmp_path):
    result = asyncio.run(_scenario(tmp_path, transport_close_during_run=True, resp_delay=0.004))
    assert result["writer_errors"] == 0, result
    assert result["accepting"] is True, result
