"""Content-defined chunking, hashing and streaming helpers.

Everything here is a pure function of the bytes it is given, which keeps the
library safe to use from several processes at once.

Chunking
--------
We cut at every occurrence of five consecutive bytes drawn from the low
nibble range (``\\x00``-``\\x0f``).  Such a pattern occurs roughly once per
megabyte of audio, and -- crucially -- whether it occurs at a position
depends only on the five bytes there, never on where the previous cut was.
Insertions and deletions therefore only disturb the single chunk that
contains them; every later chunk boundary snaps back to exactly the same
content and re-deduplicates.  The pattern is matched by CPython's regex
engine, so chunking runs at hundreds of MiB/s.
"""

from __future__ import annotations

import hashlib
import os
import re

BOUNDARY = re.compile(rb"[\x00-\x0f]{5}")
MIN_CHUNK = 256 * 1024       # do not cut before this many bytes
MAX_CHUNK = 4 * 1024 * 1024  # hard cap; also the I/O staging size
AVG_CHUNK = 1024 * 1024      # ≈ 64 chunks per 64 MiB of random audio


def iter_chunks(data, *, pattern=BOUNDARY, min_chunk=MIN_CHUNK,
                max_chunk=MAX_CHUNK):
    """Yield ``(start, end)`` content-defined boundaries over ``data``.

    Invariant: the cut points depend only on byte content, so re-running on
    data with a local edit yields identical boundaries outside the edit.
    """
    n = len(data)
    search = pattern.search
    start = 0
    while start < n:
        limit = min(start + max_chunk, n)
        boundary = limit
        if start + min_chunk <= limit:
            m = search(data, start + min_chunk)
            if m is not None and m.end() <= limit:
                boundary = m.end()
                if boundary < start + min_chunk:
                    raise AssertionError("chunker produced a short chunk")
        yield start, boundary
        start = boundary


def chunkify(data, **kw):
    """Return ``[(bytes_slice, sha256_hex), ...]`` for ``data``."""
    out = []
    for s, e in iter_chunks(data, **kw):
        part = data[s:e]
        out.append((part, hashlib.sha256(part).hexdigest()))
    return out


def stream_chunks(read, *, pattern=BOUNDARY, min_chunk=MIN_CHUNK,
                  max_chunk=MAX_CHUNK, read_size=MAX_CHUNK):
    """Content-defined chunking over a streaming reader, one pass, bounded RAM.

    ``read(n)`` must return between 0 and ``n`` bytes, b"" at EOF (the usual
    file-object contract).  For every chunk the generator yields
    ``(offset, length, payload: bytes)``; offsets start at zero, are
    contiguous and cover the whole stream exactly.

    The cut points are computed with the same rule and the same regex engine
    as :func:`iter_chunks`, so a streamed file gets byte-identical chunks to
    an in-memory save -- chunks written by either implementation dedupe
    against each other.  At most one chunk (``<= max_chunk``) plus one read
    block is held in memory at a time, independently of the stream length.
    """
    if read_size <= 0:
        raise ValueError("read_size must be positive")
    buf = bytearray()
    base = 0          # stream offset of buf[0]
    cut = 0           # stream offset of the current chunk start
    search = pattern.search
    while True:
        hard = cut + max_chunk
        # Fill up to the hard cut point unless the stream ends first.
        while base + len(buf) < hard:
            block = read(min(read_size, hard - (base + len(buf))))
            if not block:
                break
            buf.extend(block)
        end = base + len(buf)
        # One scan per chunk over the freshly buffered region; each byte is
        # scanned inside exactly one chunk, so total work stays linear.
        m = None
        if end >= cut + min_chunk:
            m = search(buf, cut + min_chunk - base, end - base)
        if m is not None and base + m.end() <= hard:
            boundary = base + m.end()
            yield cut, boundary - cut, bytes(buf[cut - base:boundary - base])
            cut = boundary
            del buf[:boundary - base]
            base = cut
            continue
        if end < hard:
            # EOF and no qualifying boundary: emit the tail, then stop.
            if end > cut:
                yield cut, end - cut, bytes(buf[cut - base:])
            return
        # No boundary within the cap: force the max-length chunk, keep tail.
        yield cut, max_chunk, bytes(buf[cut - base:cut - base + max_chunk])
        cut = hard
        del buf[:cut - base]
        base = cut


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def sha256_file(path, bufsize=1024 * 1024):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(bufsize)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def check_coverage(chunks, total_len):
    """Validate a chunk list: covers exactly ``[0, total_len)`` without gaps.

    Returns ``(ok, problems)`` where problems are human readable strings.
    """
    problems = []
    cur = 0
    for ch in sorted(chunks, key=lambda c: c["offset"]):
        s, n = ch["offset"], ch["length"]
        if n <= 0:
            problems.append(f"non-positive length at {s}")
        if s > cur:
            problems.append(f"gap {cur}..{s}")
        elif s < cur:
            problems.append(f"overlap {s}..{cur}")
        cur = max(cur, s + n)
    if cur < total_len:
        problems.append(f"gap {cur}..{total_len}")
    elif cur > total_len:
        problems.append(f"trailing data {total_len}..{cur}")
    return (not problems), problems


def file_usage(path):
    """Actual allocated bytes and apparent size for one file/dir tree."""
    if not os.path.exists(path):
        return {"size": 0, "disk": 0, "files": 0}
    if os.path.isfile(path):
        st = os.stat(path)
        return {"size": st.st_size, "disk": st.st_blocks * 512, "files": 1}
    size = disk = files = 0
    for root, _dirs, names in os.walk(path):
        for name in names:
            p = os.path.join(root, name)
            try:
                st = os.lstat(p)
            except FileNotFoundError:
                continue
            if not os.path.isfile(p):
                continue
            files += 1
            size += st.st_size
            disk += st.st_blocks * 512
    return {"size": size, "disk": disk, "files": files}
