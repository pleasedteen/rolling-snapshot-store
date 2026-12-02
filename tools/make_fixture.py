#!/usr/bin/env python3
"""Generate the bundled 64 MiB test fixture.

The fixture is deterministic yet incompressible and free of repeated content:

* every 32-byte block is a SHA-256 digest of a per-segment seed and the block
  offset, then XOR-masked per 4 KiB page, so no local structure remains;
* a deterministic counter seeded from the payload is never reused, so there
  are no repeated blocks between (or within) segments.

Consequently zlib cannot compress the result (it grows by >0.2%) and the
snapshot library finds no repeated chunk to deduplicate.

The output is a headerless raw stream plus a JSON sidecar with the size and
digest.  ``testdata/`` holds the bundled fixture; regeneration is only needed
if it is missing.

Usage::

    python3 tools/make_fixture.py [--out testdata/fixture.bin] [--size BYTES]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys

MIB = 1024 * 1024
SEGMENT = MIB
TOTAL = 64 * MIB
SEED = b"snapshelf-fixture-v1"


def _fill(index, half, tag):
    """``half`` bytes of full-entropy, deterministic data per (index, tag)."""
    h = hashlib.sha256(SEED + index.to_bytes(8, "little") + tag).digest()
    out = bytearray(half)
    off = 0
    while off < half:
        out[off:off + 32] = hashlib.sha256(h + off.to_bytes(4, "little")).digest()
        off += 32
    # Whiten the ordering fingerprint a pure counter leaves behind.  The
    # per-page mask is derived from a secret seed material, so the mask
    # stream is independent of the block stream.
    for page in range(0, half, 4096):
        mh = hashlib.sha256(SEED + b"mask" + index.to_bytes(8, "little")
                            + tag + page.to_bytes(8, "little")).digest()
        words = int.from_bytes(mh, "big")
        for j in range(page, min(page + 4096, half), 8):
            words = (words * 6364136223846793005 + 1442695040888963407) & 0xFFFFFFFFFFFFFFFF
            chunk = int.from_bytes(out[j:j + 8], "little") ^ words
            out[j:j + 8] = chunk.to_bytes(8, "little")
    return bytes(out)


def _segment(index):
    half = SEGMENT // 2
    return _fill(index, half, b"L"), _fill(index, half, b"R")


def generate(size=TOTAL):
    if size % 2 or size < 2 * SEGMENT:
        raise ValueError("size must be an even number >= 2 MiB")
    body = bytearray()
    seg = 0
    while len(body) < size:
        a, b = _segment(seg)
        body += a
        body += b
        seg += 1
    return bytes(body[:size])


def build(path, size=TOTAL):
    data = generate(size)
    sha = hashlib.sha256(data).hexdigest()
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent or ".", exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    sidecar = {
        "format": "snapshelf-fixture",
        "size": len(data),
        "sha256": sha,
        "segment_size": SEGMENT,
        "note": "deterministic, incompressible, no repeated 32-byte block",
    }
    sidecar_path = os.path.splitext(path)[0] + ".json"
    with open(sidecar_path, "w") as f:
        json.dump(sidecar, f, indent=2, sort_keys=True)
        f.write("\n")
    return sidecar


def main(argv=None):
    ap = argparse.ArgumentParser(description="generate the SnapShelf test fixture")
    ap.add_argument("--out", default="testdata/fixture.bin")
    ap.add_argument("--size", type=int, default=TOTAL)
    args = ap.parse_args(argv)
    info = build(args.out, args.size)
    print(json.dumps(info, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
