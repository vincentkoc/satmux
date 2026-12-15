#!/usr/bin/env python3
"""Offline frame CPU and wire size. No connections, DNS or proxy changes."""
import argparse
import asyncio
import json
from pathlib import Path
import random
import statistics
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import satmux


class Sink:
    def __init__(self):
        self.transport = self
        self.total = 0

    def is_closing(self):
        return False

    def write(self, frame):
        self.total += len(frame)

    def get_write_buffer_size(self):
        return 0


def samples():
    rng = random.Random(37)
    log = b''.join(json.dumps({'user': i, 'time': rng.randrange(10000),
                               'path': '/assets/data.json', 'value': rng.randrange(10000),
                               'message': 'updated event'}).encode() + b'\n'
                   for i in range(200))[:16384]
    binary = rng.randbytes(16384)
    yield 'json', log, 6
    yield 'binary', binary, 6
    yield 'mixed', log[:8192] + binary[8192:], 6
    yield 'short', log[:512], 6
    yield 'raw-443', binary, 0


async def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--compressor', default='zlib', choices=('zlib', 'isal'))
    args = ap.parse_args()
    options = {}
    if args.compressor != 'zlib':
        options['compress'] = satmux.get_compressor(args.compressor)
    sink = Sink()
    cc = satmux.CarrierConn(1, None, sink, True, b'', b'', **options)
    print('case       input   wire   median CPU us/frame (server pack + buffered send)')
    for name, data, level in samples():
        count = 200 if level and len(data) >= 1024 else 10000
        times = []
        for _ in range(8):
            sink.total = 0
            start = time.process_time_ns()
            for _ in range(count):
                if not await cc.send_raw(cc.pack_data(1, data, level=level)):
                    raise RuntimeError('send failed')
            times.append((time.process_time_ns() - start) / count / 1000)
        print(f'{name:9} {len(data):6} {sink.total // count:6} {statistics.median(times[1:]):9.3f}')


if __name__ == '__main__':
    asyncio.run(main())
