import asyncio
import unittest
from unittest.mock import Mock

import satmux as mux


def carrier(cid):
    writer = Mock()
    writer.is_closing.return_value = False
    writer.transport.get_write_buffer_size.return_value = 0
    return mux.CarrierConn(cid, None, writer, False, b'', b'')


class PoolTests(unittest.IsolatedAsyncioTestCase):
    async def test_ties_rotate_across_sparse_ids_and_reconnections(self):
        pool = mux.CarrierPool()
        for cid in (7, 100, 2):
            pool.add(carrier(cid))
        self.assertEqual([pool.pick().cid for _ in range(6)], [2, 7, 100] * 2)
        pool.connections.pop(7)
        self.assertEqual([pool.pick().cid for _ in range(4)], [2, 100] * 2)

    async def test_load_then_open_count_then_queue_win_over_rotation(self):
        pool = mux.CarrierPool()
        a, b = carrier(1), carrier(2)
        pool.add(a)
        pool.add(b)
        a.record_bytes(100000)
        b.inflight_opens = 5
        self.assertIs(pool.pick(), b)
        a._load_bytes = 0
        self.assertIs(pool.pick(), a)
        b.inflight_opens = 0
        b.writer.transport.get_write_buffer_size.return_value = 30
        self.assertIs(pool.pick(), a)
        a.alive = False
        self.assertIs(pool.pick(), b)
        b.writer.is_closing.return_value = True
        self.assertIsNone(pool.pick())

    async def test_all_waiters_wake_and_cancel_independently(self):
        pool = mux.CarrierPool()
        tasks = [asyncio.create_task(pool.acquire(1)) for _ in range(9)]
        await asyncio.sleep(0)
        tasks[0].cancel()
        with self.assertRaises(asyncio.CancelledError):
            await tasks[0]
        cc = carrier(1)
        pool.add(cc)
        self.assertEqual(await asyncio.gather(*tasks[1:]), [cc] * 8)

    async def test_stale_signal_and_timeout(self):
        pool = mux.CarrierPool()
        pool.add(carrier(1))
        pool.connections.clear()
        self.assertIsNone(await pool.acquire(.01))
        self.assertIsNone(await pool.acquire(0))

    async def test_local_abort_releases_load_once(self):
        pool = mux.CarrierPool()
        cc = carrier(1)
        cc.inflight_opens = 2
        cc.streams = {1: {'got_first_byte': False}, 2: {'got_first_byte': True}}
        for sid in (1, 1, 2):
            pool.discard_stream(cc, sid)
        self.assertEqual(cc.inflight_opens, 1)
        self.assertFalse(cc.streams)
