#!/usr/bin/env python3
"""Local selection and readiness benchmark; no connections or network traffic."""
import asyncio
from pathlib import Path
import statistics
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from satmux import CarrierConn, CarrierPool


class Writer:
    def __init__(self):
        self.transport = self

    def is_closing(self):
        return False

    def get_write_buffer_size(self):
        return 0


def legacy_picker(pool):
    # Reference policy from 3340157, including its 97-step tie breaker.
    rr = 0

    def pick():
        nonlocal rr
        live = [c for c in pool.connections.values() if c.alive and not c.writer.is_closing()]
        if not live:
            return None

        def score(c):
            load = c.current_load()
            return (0 if load < 4096 else 1 if load < 65536 else 2,
                    c.inflight_opens, int(load // 4096), c.writer.transport.get_write_buffer_size(),
                    (c.cid + rr) % 97)

        live.sort(key=score)
        rr = (rr + 1) % 97
        return live[0]
    return pick


async def latency(poll):
    pool = CarrierPool()
    pick = legacy_picker(pool)
    cc = CarrierConn(1, None, Writer(), False, b'', b'')

    async def waiting():
        if poll:
            while pick() is None:
                await asyncio.sleep(.05)
        else:
            if await pool.acquire() is None:
                raise RuntimeError('missed carrier')

    task = asyncio.create_task(waiting())
    await asyncio.sleep(.005)
    start = time.perf_counter_ns()
    pool.add(cc)
    await task
    return (time.perf_counter_ns() - start) / 1e6


async def main():
    for n in (2, 12, 48):
        pool = CarrierPool()
        for i in range(1, n + 1):
            pool.add(CarrierConn(i, None, Writer(), False, b'', b''))
        for label, pick in [('sort', legacy_picker(pool)), ('scan', pool.pick)]:
            times = []
            for _ in range(7):
                start = time.process_time_ns()
                for _ in range(3000):
                    pick()
                times.append((time.process_time_ns() - start) / 3000 / 1000)
            print(f'{n:2} carriers {label}: {statistics.median(times):.2f} us/pick')
    for label, poll in [('poll', True), ('event', False)]:
        times = [await latency(poll) for _ in range(11)]
        print(f'{label}: {statistics.median(times):.3f} ms from ready to resumed (5 ms arrival)')


if __name__ == '__main__':
    asyncio.run(main())
