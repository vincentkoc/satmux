import random
import struct
import sys
import unittest
from unittest import mock
import zlib

import satmux as mux


def carrier(server=False, **kwargs):
    return mux.CarrierConn(1, None, None, server, b't' * 32, b't' * 32, **kwargs)


class FrameTests(unittest.TestCase):
    def setUp(self):
        self.cc = carrier()

    def check_frame(self, cc, data, level=6, encrypt=False):
        frame = cc.pack_data(37, data, encrypt=encrypt, level=level)
        kind, sid, size = struct.unpack('!BIH', frame[:7])
        self.assertEqual((sid, size), (37, len(frame) - 7))
        payload = frame[7:]
        if encrypt:
            self.assertEqual(kind, 11)
            seq, = struct.unpack('!Q', payload[:8])
            self.assertEqual(seq, cc.tx_seq)
            payload = mux.xor_keystream(cc.rx_key, seq, payload[8:])
        elif kind == 5:
            self.assertGreaterEqual(len(data), 128)
            self.assertLess(len(payload) + 8, len(data))
        else:
            self.assertEqual(kind, 4)
            self.assertEqual(payload, data)
            return kind
        self.assertEqual(zlib.decompress(payload), data)
        return kind

    def test_default_bytes_match_original(self):
        rng = random.Random(351)
        for n in (0, 1, 127, 128, 129, 512, 4096, 16383, 16384):
            for data in (b'a' * n, rng.randbytes(n)):
                for level in (0, 1, 6, 9):
                    comp = zlib.compress(data, level)
                    use = level > 0 and n >= 128 and len(comp) + 8 < n
                    payload = comp if use else data
                    expected = struct.pack('!BIH', 5 if use else 4, 37, len(payload)) + payload
                    self.assertEqual(self.cc.pack_data(37, data, level=level), expected)

    def test_tls_and_tiny_frames_never_call_codec(self):
        codec = mock.Mock(side_effect=AssertionError('unexpected compression'))
        cc = carrier(compress=codec)
        for data, level in [(b'x' * mux.MAX_CHUNK, 0), (b'y' * 127, 6)]:
            self.assertEqual(self.check_frame(cc, data, level), 4)
        codec.assert_not_called()

    def test_savings_threshold_is_strict(self):
        for length, kind in [(119, 5), (120, 4), (121, 4)]:
            cc = carrier(compress=lambda data, level: b'x' * length)
            self.assertEqual(cc.pack_data(1, b'a' * 128)[0], kind)

    def test_fetch_sequence(self):
        for i, data in enumerate((b'', b'a', b'ab' * 8192), 1):
            self.check_frame(self.cc, data, encrypt=True)
            self.assertEqual(self.cc.tx_seq, i)

    def test_missing_optional_dependency(self):
        with mock.patch.dict(sys.modules, {'isal': None}):
            self.assertIs(mux.get_compressor('zlib'), zlib.compress)
            with self.assertRaisesRegex(ValueError, 'isal'):
                mux.get_compressor('isal')

    def test_isal_streams_decode_with_stdlib(self):
        try:
            import isal  # noqa: F401
        except ImportError:
            self.skipTest('optional isal package not installed')
        rng = random.Random(7331)
        cc = carrier(compress=mux.get_compressor('isal'))
        kinds = set()
        for n in (0, 1, 127, 128, 129, 2048, 16384):
            for data in (b'a' * n, rng.randbytes(n), rng.randbytes(n // 2) + b'x' * (n - n // 2)):
                kinds.add(self.check_frame(cc, data))
                self.check_frame(cc, data, encrypt=True)
        self.assertEqual(kinds, {4, 5})


class SendTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_client_tracks_load_and_both_drain(self):
        for server in (False, True):
            cc = carrier(server)
            cc.writer = mock.Mock()
            cc.writer.is_closing.return_value = False
            cc.writer.transport.get_write_buffer_size.return_value = 262145
            cc.writer.drain = mock.AsyncMock()
            self.assertTrue(await cc.send_raw(b'packet'))
            cc.writer.write.assert_called_once_with(b'packet')
            cc.writer.drain.assert_awaited_once()
            self.assertEqual(cc._load_bytes, 0 if server else 6)
