"""On-disk storage engine for SnapShelf.

Layout of a library::

    <root>/format.json          library format marker
    <root>/lock                 fcntl(2) flock coordination file
    <root>/chunks/<ab>/<sha>    content-addressed chunk payloads (raw bytes)
    <root>/snapshots/<name>.json  recoverable version manifests
    <root>/staging/<id>.json    restore-and-retire records (unfinished work)
    <root>/pending/<id>.json    in-flight save registrations (GC pinning)
    <root>/tmp/                 staging area for atomic metadata / save parts

Every metadata file is replaced atomically (write + fsync + rename + fsync
dir).  Chunk payloads are immutable once named by their SHA-256, so they are
safe to share between versions and processes.

Concurrency
-----------
A single advisory ``flock`` on ``<root>/lock`` coordinates processes:

* savers register a *pending* entry with the hashes they are about to use
  (pinning existing chunks against GC), write payloads outside the lock,
  then commit manifests and rename payloads inside the lock;
* recovery steps and GC take the lock exclusively;
* plain restores take it shared so GC cannot pull chunks away mid-read.

GC therefore never removes a chunk that a live writer, an unfinished
recovery or any snapshot still references.
"""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import shutil
import stat
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

from . import chunking

FORMAT = 1
MAX_STEP_BYTES = 4 * 1024 * 1024
# Bounded read size for the single-pass streaming save; independent of the
# source length, resident buffers stay at one chunk plus one read block.
SAVE_READ_SIZE = 1024 * 1024
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
TMP_ORPHAN_AGE = 60.0


class SnapShelfError(Exception):
    """Base class for all library errors."""


class LibraryError(SnapShelfError):
    pass


class CorruptionError(SnapShelfError):
    """Raised when stored data does not match its recorded digest.

    ``issues`` is a list of dictionaries::

        {"version": "v2", "offset": 1048576, "length": 524288,
         "sha256": "<expected>", "reason": "content"|"missing"|"length"}

    ``progress`` (if any) describes a prefix that was durably written before
    the problem was hit during an incremental recovery.
    """

    def __init__(self, issues, context="", progress=None):
        self.issues = list(issues)
        self.context = context
        self.progress = progress
        super().__init__(self.render())

    def render(self):
        lines = []
        head = "数据损坏" if not self.context else f"数据损坏（{self.context}）"
        lines.append(head)
        for i in self.issues:
            lines.append(
                "  版本 {v}: 字节 {o}..{e} (长度 {n}), 区块 {s}, 原因 {r}".format(
                    v=i.get("version", "?"),
                    o=i["offset"],
                    e=i["offset"] + i["length"],
                    n=i["length"],
                    s=str(i.get("sha256", ""))[:16],
                    r=i.get("reason", "content"),
                )
            )
        return "\n".join(lines)


# --------------------------------------------------------------------------
# small filesystem helpers
# --------------------------------------------------------------------------

def _fsync_dir(path):
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_write_bytes(path, data):
    d = os.path.dirname(path)
    tmp = os.path.join(d, ".tmp-" + uuid.uuid4().hex)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    try:
        view = memoryview(data)
        while view:
            n = os.write(fd, view)
            view = view[n:]
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
    _fsync_dir(d)


def _atomic_write_json(path, obj):
    payload = json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()
    _atomic_write_bytes(path, payload)


def _read_json(path):
    with open(path, "rb") as f:
        return json.load(f)


def _unlink(path, fsync=True):
    try:
        os.unlink(path)
    except FileNotFoundError:
        return False
    if fsync:
        _fsync_dir(os.path.dirname(path))
    return True


def _pid_alive(pid):
    if not pid:
        return False
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (ValueError, OSError):
        return False
    return True


def _usage(path):
    return chunking.file_usage(path)


def measure(paths):
    """Measure several paths; returns ``{path: usage, "total": usage}``."""
    result = {}
    total = {"size": 0, "disk": 0, "files": 0}
    for p in dict.fromkeys(paths):
        u = _usage(p)
        result[p] = u
        for k in total:
            total[k] += u[k]
    result["total"] = total
    return result


def _now():
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


# --------------------------------------------------------------------------
# library
# --------------------------------------------------------------------------

class Library:
    def __init__(self, root, create=False, temp_dir=None):
        self.root = os.path.abspath(root)
        self.temp_dir_opt = os.path.abspath(temp_dir) if temp_dir else None
        self._temp_dir = None
        if create:
            self._create()
        self._check()

    # -- layout -----------------------------------------------------------
    @property
    def chunks_dir(self):
        return os.path.join(self.root, "chunks")

    @property
    def snapshots_dir(self):
        return os.path.join(self.root, "snapshots")

    @property
    def staging_dir(self):
        return os.path.join(self.root, "staging")

    @property
    def pending_dir(self):
        return os.path.join(self.root, "pending")

    @property
    def tmp_dir(self):
        """Scratch space for atomic metadata and in-flight save parts.

        Kept inside the library so that a library directory accounts for all
        of its own bytes.  An operator may still point newer libraries at a
        roomier volume via ``--temp-dir``; the path is recorded in
        ``format.json`` so every later process uses the same location.
        """
        if self._temp_dir:
            return self._temp_dir
        path = os.path.join(self.root, "tmp")
        fmt = os.path.join(self.root, "format.json")
        if os.path.isfile(fmt):
            try:
                chosen = _read_json(fmt).get("temp_dir")
            except (OSError, ValueError):
                chosen = None
            if chosen:
                path = chosen
        self._temp_dir = path
        return path

    @property
    def lock_path(self):
        return os.path.join(self.root, "lock")

    def _create(self):
        os.makedirs(self.root, exist_ok=True)
        if self.temp_dir_opt:
            os.makedirs(self.temp_dir_opt, exist_ok=True)
        for d in (self.chunks_dir, self.snapshots_dir, self.staging_dir,
                  self.pending_dir, self.tmp_dir):
            os.makedirs(d, exist_ok=True)
        fmt = os.path.join(self.root, "format.json")
        if not os.path.exists(fmt):
            if os.listdir(self.chunks_dir) or os.listdir(self.snapshots_dir):
                raise LibraryError(f"{self.root} 已有数据但缺少 format.json")
            _atomic_write_json(fmt, {"format": FORMAT, "created": _now(),
                                     "temp_dir": self.temp_dir_opt or ""})
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        os.close(fd)
        _fsync_dir(self.root)

    def _read_temp_setting(self):
        try:
            return _read_json(os.path.join(self.root, "format.json")).get("temp_dir") or ""
        except (OSError, ValueError):
            return ""

    def _check(self):
        if not os.path.isdir(self.root):
            raise LibraryError(f"库不存在: {self.root}")
        fmt = os.path.join(self.root, "format.json")
        if not os.path.isfile(fmt):
            raise LibraryError(f"不是 SnapShelf 库（缺少 format.json）: {self.root}")
        try:
            meta = _read_json(fmt)
        except (OSError, ValueError) as e:
            raise LibraryError(f"format.json 无法读取: {e}") from e
        if meta.get("format") != FORMAT:
            raise LibraryError(f"不支持的库格式: {meta.get('format')!r}")
        self._temp_dir = None
        for d in (self.chunks_dir, self.snapshots_dir, self.staging_dir,
                  self.pending_dir, self.tmp_dir):
            os.makedirs(d, exist_ok=True)

    @contextmanager
    def lock(self, shared=False, blocking=True):
        fd = os.open(self.lock_path, os.O_RDWR | os.O_CREAT, 0o644)
        op = fcntl.LOCK_SH if shared else fcntl.LOCK_EX
        if not blocking:
            op |= fcntl.LOCK_NB
        try:
            fcntl.flock(fd, op)
        except OSError as e:
            os.close(fd)
            if e.errno in (errno.EACCES, errno.EAGAIN):
                raise LibraryError("库正被其他进程锁定") from e
            raise
        try:
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    # -- chunks -----------------------------------------------------------
    def chunk_path(self, sha):
        return os.path.join(self.chunks_dir, sha[:2], sha + ".chunk")

    def _have_chunk(self, sha):
        return os.path.isfile(self.chunk_path(sha))

    def load_chunk(self, sha, expected_len=None):
        """Read and verify one chunk.

        Returns ``(data, issue)`` where exactly one is not None.
        """
        path = self.chunk_path(sha)
        try:
            with open(path, "rb") as f:
                data = f.read()
        except FileNotFoundError:
            return None, {"sha256": sha, "reason": "missing", "length": expected_len or 0}
        except OSError as e:
            return None, {"sha256": sha, "reason": f"io:{e.errno}", "length": expected_len or 0}
        if expected_len is not None and len(data) != expected_len:
            return None, {"sha256": sha, "reason": "length", "length": expected_len}
        if hashlib.sha256(data).hexdigest() != sha:
            return None, {"sha256": sha, "reason": "content", "length": len(data)}
        return data, None

    # -- manifests --------------------------------------------------------
    def snapshot_path(self, name):
        return os.path.join(self.snapshots_dir, name + ".json")

    def _retired_names(self):
        """Versions that have been moved to an unfinished recovery.

        ``start_retire`` writes the record before removing the manifest, so a
        crash in that window would leave a manifest behind.  Treat any
        manifest named by a staging record as retired; the record remains the
        single source of truth for the delivery.
        """
        retired = {}
        try:
            names = os.listdir(self.staging_dir)
        except FileNotFoundError:
            return retired
        for fn in names:
            if not fn.endswith(".json"):
                continue
            try:
                rec = _read_json(os.path.join(self.staging_dir, fn))
            except (OSError, ValueError):
                continue
            if rec.get("snapshot"):
                retired[rec["snapshot"]] = rec.get("id")
        return retired

    def list_versions(self):
        out = []
        retired = self._retired_names()
        try:
            names = os.listdir(self.snapshots_dir)
        except FileNotFoundError:
            return out
        for fn in sorted(names):
            if not fn.endswith(".json"):
                continue
            if fn[:-5] in retired:
                continue
            try:
                m = self.load_manifest(os.path.join(self.snapshots_dir, fn))
            except (LibraryError, OSError, ValueError) as e:
                out.append({"name": fn[:-5], "error": str(e)})
                continue
            out.append({
                "name": m["name"],
                "size": m["size"],
                "chunks": len(m["chunks"]),
                "sha256": m["file_sha256"],
                "tree_sha256": m["tree_sha256"],
                "created": m.get("created"),
            })
        return out

    def load_manifest(self, path):
        m = _read_json(path)
        if m.get("format") != FORMAT:
            raise LibraryError(f"manifest 格式不支持: {path}")
        for key in ("name", "size", "chunks", "file_sha256", "tree_sha256"):
            if key not in m:
                raise LibraryError(f"manifest 缺少字段 {key}: {path}")
        if not NAME_RE.match(m["name"]):
            raise LibraryError(f"manifest 名称非法: {m['name']!r}")
        cur = 0
        for ch in m["chunks"]:
            if ch.get("offset") != cur or ch.get("length", 0) <= 0:
                raise LibraryError(f"manifest 区块不连续: {path}")
            if len(ch.get("sha256", "")) != 64:
                raise LibraryError(f"manifest 区块哈希非法: {path}")
            cur += ch["length"]
        if cur != m["size"]:
            raise LibraryError(f"manifest 大小与区块不一致: {path}")
        return m

    def get_manifest(self, name):
        if not NAME_RE.match(name or ""):
            raise LibraryError(f"版本名非法: {name!r}")
        retired_as = self._retired_names().get(name)
        if retired_as:
            raise LibraryError(
                f"版本 {name} 已退役，正在未完成恢复 {retired_as} 中交付")
        path = self.snapshot_path(name)
        if not os.path.isfile(path):
            raise LibraryError(f"版本不存在: {name}")
        return self.load_manifest(path)

    def _next_name(self):
        used = set()
        for fn in os.listdir(self.snapshots_dir):
            if fn.endswith(".json"):
                used.add(fn[:-5])
        for rec in self.list_unfinished():
            used.add(rec["snapshot"])
        n = 1
        while f"v{n}" in used:
            n += 1
        return f"v{n}"

    # -- save -------------------------------------------------------------
    def _pin_hashes_locked(self, opid, hashes):
        """Add ``hashes`` to this save's pending registration.

        The pending entry is the GC pin: a hash appears there before any
        payload bytes are written, so concurrent GC can never remove a chunk
        this save is about to reference.  The entry is rewritten atomically
        inside the caller-held lock.
        """
        path = os.path.join(self.pending_dir, opid + ".json")
        try:
            entry = _read_json(path)
        except (OSError, ValueError):
            entry = {"opid": opid, "pid": os.getpid(),
                     "created": time.time(), "hashes": []}
        merged = sorted(set(entry.get("hashes", [])) | set(hashes))
        _atomic_write_json(path, {
            "opid": opid,
            "pid": os.getpid(),
            "created": entry.get("created", time.time()),
            "hashes": merged,
        })

    def save(self, source, name=None):
        """Snapshot a file (or a stream such as a FIFO) in a single pass.

        The source is read once through bounded buffers (never whole-file), so
        saving a long recording uses a few MiB of RAM no matter its length.
        Lock is taken only briefly per chunk to pin hashes and publish a
        finished payload; a source read that stalls therefore holds no lock
        and cannot block other processes' saves or GC.  Pinned chunks are
        never reclaimed even while their payload is still being written.
        """
        if not os.path.exists(source):
            raise LibraryError(f"源文件不存在: {source}")
        try:
            st = os.stat(source)
        except OSError as e:
            raise LibraryError(f"源文件无法访问: {source} ({e})") from e
        if stat.S_ISDIR(st.st_mode):
            raise LibraryError(f"源文件不能是目录: {source}")
        source = os.path.abspath(source)
        opid = uuid.uuid4().hex
        pending_path = os.path.join(self.pending_dir, opid + ".json")
        parts = {}
        chunks = []
        whole = hashlib.sha256()
        tree = hashlib.sha256()
        size = 0
        try:
            # Reserve the name and create the GC-pinning registration first.
            with self.lock():
                if name is None:
                    name = self._next_name()
                if not NAME_RE.match(name):
                    raise LibraryError(f"版本名非法: {name!r}")
                if os.path.exists(self.snapshot_path(name)):
                    raise LibraryError(f"版本已存在: {name}")
                self._pin_hashes_locked(opid, ())

            with open(source, "rb") as src:
                for offset, length, payload in chunking.stream_chunks(
                        src.read, read_size=SAVE_READ_SIZE):
                    digest = hashlib.sha256(payload).hexdigest()
                    whole.update(payload)
                    tree.update(bytes.fromhex(digest))
                    chunks.append({"offset": offset, "length": length,
                                   "sha256": digest})
                    size += length
                    # Pin before writing: the payload below is already
                    # protected from GC the moment this lock is released.
                    with self.lock():
                        self._pin_hashes_locked(opid, (digest,))
                        need_write = not self._have_chunk(digest)
                    if need_write:
                        tmp = os.path.join(self.tmp_dir, f"{opid}.{digest}.part")
                        self._write_part(tmp, payload)
                        parts[digest] = tmp
                        with self.lock():
                            dest = self.chunk_path(digest)
                            if self._have_chunk(digest):
                                # Another process published the same chunk first.
                                _unlink(tmp, fsync=False)
                                parts.pop(digest, None)
                            else:
                                os.makedirs(os.path.dirname(dest), exist_ok=True)
                                os.replace(tmp, dest)
                                _fsync_dir(os.path.dirname(dest))
                                parts.pop(digest, None)

            # Commit the manifest only once every referenced chunk is
            # durably in place; then release the pin.
            with self.lock():
                manifest = {
                    "format": FORMAT,
                    "name": name,
                    "created": _now(),
                    "size": size,
                    "file_sha256": whole.hexdigest(),
                    "tree_sha256": tree.hexdigest(),
                    "chunks": chunks,
                    "source": source,
                }
                _atomic_write_json(self.snapshot_path(name), manifest)
                _unlink(pending_path)
        except BaseException:
            # Never leave a stale pending entry for the *live* process;
            # orphaned part files are pruned by a later gc.
            for tmp in list(parts.values()):
                _unlink(tmp, fsync=False)
            _unlink(pending_path, fsync=False)
            raise
        return manifest

    @staticmethod
    def _write_part(path, payload):
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            view = memoryview(payload)
            while view:
                n = os.write(fd, view)
                view = view[n:]
            os.fsync(fd)
        finally:
            os.close(fd)

    # -- verification -----------------------------------------------------
    def verify_version(self, manifest):
        issues = []
        for ch in manifest["chunks"]:
            _data, issue = self.load_chunk(ch["sha256"], ch["length"])
            if issue:
                issues.append({
                    "version": manifest["name"],
                    "offset": ch["offset"],
                    "length": ch["length"],
                    "sha256": ch["sha256"],
                    "reason": issue["reason"],
                })
        return issues

    def verify_all(self):
        results = []
        for info in self.list_versions():
            if "error" in info:
                results.append({"name": info["name"], "issues": [
                    {"version": info["name"], "offset": 0, "length": 0,
                     "sha256": "", "reason": "manifest:" + info["error"]}]})
                continue
            m = self.get_manifest(info["name"])
            results.append({"name": m["name"], "issues": self.verify_version(m)})
        return results

    # -- ordinary restore -------------------------------------------------
    def restore(self, name, target):
        """Rebuild a version byte-for-byte, keeping the snapshot."""
        target = os.path.abspath(target)
        parent = os.path.dirname(target) or "."
        if not os.path.isdir(parent):
            raise LibraryError(f"目标目录不存在: {parent}")
        with self.lock(shared=True):
            manifest = self.get_manifest(name)
            tmp = os.path.join(parent, f".{os.path.basename(target)}.snapshelf-{uuid.uuid4().hex}.tmp")
            issues = []
            tree = hashlib.sha256()
            whole = hashlib.sha256()
            written = 0
            try:
                with open(tmp, "wb") as out:
                    for ch in manifest["chunks"]:
                        data, issue = self.load_chunk(ch["sha256"], ch["length"])
                        if issue:
                            issues.append({
                                "version": manifest["name"],
                                "offset": ch["offset"],
                                "length": ch["length"],
                                "sha256": ch["sha256"],
                                "reason": issue["reason"],
                            })
                            # keep scanning so every affected range is reported
                            data = bytes(ch["length"])
                        tree.update(bytes.fromhex(ch["sha256"]))
                        whole.update(data)
                        out.write(data)
                        written += len(data)
                    out.flush()
                    os.fsync(out.fileno())
                if issues:
                    raise CorruptionError(issues, context=f"恢复 {manifest['name']}")
                if written != manifest["size"]:
                    raise LibraryError(f"恢复长度不符: {written} != {manifest['size']}")
                if whole.hexdigest() != manifest["file_sha256"]:
                    raise CorruptionError([{
                        "version": manifest["name"], "offset": 0,
                        "length": manifest["size"], "sha256": manifest["file_sha256"],
                        "reason": "file-digest"}], context=f"恢复 {manifest['name']}")
                if tree.hexdigest() != manifest["tree_sha256"]:
                    raise CorruptionError([{
                        "version": manifest["name"], "offset": 0,
                        "length": manifest["size"], "sha256": manifest["tree_sha256"],
                        "reason": "tree-digest"}], context=f"恢复 {manifest['name']}")
                os.replace(tmp, target)
                _fsync_dir(parent)
            except BaseException:
                _unlink(tmp, fsync=False)
                raise
        return {
            "version": manifest["name"],
            "target": target,
            "size": written,
            "sha256": manifest["file_sha256"],
            "tree_sha256": manifest["tree_sha256"],
        }

    # -- restore and retire ----------------------------------------------
    def staging_path(self, rec_id):
        return os.path.join(self.staging_dir, rec_id + ".json")

    def list_unfinished(self):
        out = []
        try:
            names = sorted(os.listdir(self.staging_dir))
        except FileNotFoundError:
            return out
        for fn in names:
            if not fn.endswith(".json"):
                continue
            try:
                rec = _read_json(os.path.join(self.staging_dir, fn))
            except (OSError, ValueError):
                continue
            total = rec.get("size", 0)
            confirmed = rec.get("confirmed_len", 0)
            out.append({
                "id": rec.get("id", fn[:-5]),
                "snapshot": rec.get("snapshot"),
                "target": rec.get("target"),
                "confirmed_len": confirmed,
                "size": total,
                "percent": (100.0 * confirmed / total) if total else 100.0,
                "confirmed_chunks": rec.get("confirmed_chunks", 0),
                "chunks": len(rec.get("chunks", [])),
                "state": rec.get("state", "in-progress"),
                "created": rec.get("created"),
                "updated": rec.get("updated"),
            })
        return out

    def _load_record(self, rec_id=None):
        if rec_id is None:
            recs = self.list_unfinished()
            if not recs:
                raise LibraryError("没有未完成的恢复")
            if len(recs) > 1:
                raise LibraryError("存在多个未完成恢复，请用 --record 指定")
            rec_id = recs[0]["id"]
        if not NAME_RE.match(rec_id or ""):
            raise LibraryError(f"记录 id 非法: {rec_id!r}")
        path = self.staging_path(rec_id)
        if not os.path.isfile(path):
            raise LibraryError(f"未完成恢复不存在: {rec_id}")
        return path, _read_json(path)

    def start_retire(self, name, target):
        """Atomically move a version from the recoverable list to unfinished."""
        target = os.path.abspath(target)
        parent = os.path.dirname(target) or "."
        if not os.path.isdir(parent):
            raise LibraryError(f"目标目录不存在: {parent}")
        with self.lock():
            manifest = self.get_manifest(name)
            rec_id = "rec-" + uuid.uuid4().hex[:12]
            rec = {
                "format": FORMAT,
                "id": rec_id,
                "kind": "retire",
                "snapshot": manifest["name"],
                "target": target,
                "size": manifest["size"],
                "file_sha256": manifest["file_sha256"],
                "tree_sha256": manifest["tree_sha256"],
                "chunks": manifest["chunks"],
                "confirmed_chunks": 0,
                "confirmed_len": 0,
                "state": "in-progress",
                "created": _now(),
                "updated": _now(),
            }
            _atomic_write_json(self.staging_path(rec_id), rec)
            _unlink(self.snapshot_path(manifest["name"]))
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            os.fsync(fd)
            os.close(fd)
            _fsync_dir(parent)
        return rec

    def step_retire(self, rec_id=None, max_bytes=MAX_STEP_BYTES, gc=False):
        """Advance one recovery by at most ``max_bytes`` of target payload.

        Payload is written to the target, then the new prefix is fsynced,
        *then* the record is advanced.  A crash before the record update
        merely re-does that slice; a crash after it has already banked the
        prefix.  With ``gc=True`` the chunks that are now exclusively owned
        by the confirmed prefix are released (their bytes live in the target)
        unless another snapshot or unfinished recovery still needs them.
        """
        budget = max(1, min(int(max_bytes), MAX_STEP_BYTES))
        with self.lock():
            path, rec = self._load_record(rec_id)
            if rec.get("state") == "done":
                return {"done": True, "id": rec["id"], "written": 0,
                        "confirmed_len": rec["confirmed_len"],
                        "size": rec["size"], "remaining": 0,
                        "freed_bytes": 0, "deleted_chunks": 0}
            chunks = rec["chunks"]
            confirmed = rec["confirmed_chunks"]
            confirmed_len = rec["confirmed_len"]
            target = rec["target"]
            fd = os.open(target, os.O_RDWR | os.O_CREAT, 0o644)
            written = 0
            issues = []
            try:
                os.ftruncate(fd, confirmed_len)  # drop an unconfirmed tail
                while confirmed < len(chunks):
                    ch = chunks[confirmed]
                    if written and written + ch["length"] > budget:
                        break
                    data, issue = self.load_chunk(ch["sha256"], ch["length"])
                    if issue:
                        issues.append({
                            "version": rec["snapshot"],
                            "offset": ch["offset"],
                            "length": ch["length"],
                            "sha256": ch["sha256"],
                            "reason": issue["reason"],
                        })
                        break
                    start = ch["offset"]
                    view = memoryview(data)
                    pos = start
                    while view:
                        n = os.pwrite(fd, view, pos)
                        view = view[n:]
                        pos += n
                    written += ch["length"]
                    confirmed += 1
                    confirmed_len += ch["length"]
                    if written >= budget:
                        break
                os.fsync(fd)
                # Bank the prefix in the record *after* the target bytes are
                # durable; only then may the source chunks be reclaimed.
                rec["confirmed_chunks"] = confirmed
                rec["confirmed_len"] = confirmed_len
                rec["updated"] = _now()
                if not issues and confirmed == len(chunks):
                    rec["state"] = "verifying"
                _atomic_write_json(path, rec)
            finally:
                os.close(fd)

            if issues:
                raise CorruptionError(
                    issues, context=f"退役恢复 {rec['snapshot']}",
                    progress={"id": rec["id"], "confirmed_len": confirmed_len,
                              "size": rec["size"]})

            freed = {"freed_bytes": 0, "deleted_chunks": 0,
                     "kept_chunks": 0, "released_prefix_chunks": 0}
            if gc:
                # Everything before confirmed_chunks is safely on disk now.
                freed = self._gc_locked()
            return {
                "done": False,
                "id": rec["id"],
                "written": written,
                "confirmed_len": confirmed_len,
                "size": rec["size"],
                "remaining": rec["size"] - confirmed_len,
                "state": rec["state"],
                "freed_bytes": freed.get("freed_bytes", 0),
                "deleted_chunks": freed.get("deleted_chunks", 0),
            }

    def finish_retire(self, rec_id=None, gc=True):
        """Verify the whole target, deliver it, remove the unfinished record."""
        with self.lock():
            path, rec = self._load_record(rec_id)
            if rec.get("confirmed_chunks") != len(rec["chunks"]):
                raise LibraryError(
                    "恢复尚未完成，已确认 {}/{} 字节".format(
                        rec["confirmed_len"], rec["size"]))
            target = rec["target"]
            issues = []
            tree = hashlib.sha256()
            whole = hashlib.sha256()
            total = 0
            fd = os.open(target, os.O_RDONLY)
            try:
                os.fsync(fd)
                size = os.fstat(fd).st_size
                if size != rec["size"]:
                    issues.append({
                        "version": rec["snapshot"], "offset": min(size, rec["size"]),
                        "length": abs(size - rec["size"]), "sha256": rec["file_sha256"],
                        "reason": "target-size"})
                pos = 0
                for ch in rec["chunks"]:
                    data = os.pread(fd, ch["length"], ch["offset"]) if ch["offset"] < size else b""
                    if len(data) != ch["length"]:
                        issues.append({
                            "version": rec["snapshot"], "offset": ch["offset"],
                            "length": ch["length"], "sha256": ch["sha256"],
                            "reason": "target-truncated"})
                        data = data + bytes(ch["length"] - len(data))
                    elif hashlib.sha256(data).hexdigest() != ch["sha256"]:
                        issues.append({
                            "version": rec["snapshot"], "offset": ch["offset"],
                            "length": ch["length"], "sha256": ch["sha256"],
                            "reason": "target-content"})
                    tree.update(bytes.fromhex(ch["sha256"]))
                    whole.update(data)
                    pos += ch["length"]
                    total += len(data)
            finally:
                os.close(fd)
            if pos < rec["size"]:
                issues.append({
                    "version": rec["snapshot"], "offset": pos,
                    "length": rec["size"] - pos, "sha256": rec["file_sha256"],
                    "reason": "target-truncated"})
            if not issues:
                if whole.hexdigest() != rec["file_sha256"]:
                    issues.append({
                        "version": rec["snapshot"], "offset": 0,
                        "length": rec["size"], "sha256": rec["file_sha256"],
                        "reason": "file-digest"})
                if tree.hexdigest() != rec["tree_sha256"]:
                    issues.append({
                        "version": rec["snapshot"], "offset": 0,
                        "length": rec["size"], "sha256": rec["tree_sha256"],
                        "reason": "tree-digest"})
            if issues:
                raise CorruptionError(issues, context=f"交付校验 {rec['snapshot']}")
            _unlink(path)
            freed = self._gc_locked() if gc else {"freed_bytes": 0,
                                                  "deleted_chunks": 0,
                                                  "kept_chunks": 0}
        return {
            "id": rec["id"],
            "version": rec["snapshot"],
            "target": target,
            "size": rec["size"],
            "sha256": rec["file_sha256"],
            "tree_sha256": rec["tree_sha256"],
            "freed": freed,
        }

    # -- garbage collection ----------------------------------------------
    def gc(self):
        """Release chunks no snapshot or unfinished recovery still needs."""
        with self.lock():
            return self._gc_locked()

    def _gc_locked(self):
        now = time.time()
        # 1. prune dead save registrations and their staging parts
        live_ops = set()
        pruned_pending = 0
        for fn in os.listdir(self.pending_dir):
            if not fn.endswith(".json"):
                continue
            p = os.path.join(self.pending_dir, fn)
            try:
                entry = _read_json(p)
            except (OSError, ValueError):
                _unlink(p, fsync=False)
                pruned_pending += 1
                continue
            if _pid_alive(entry.get("pid")) or now - float(entry.get("created", now)) < 5.0:
                live_ops.add(entry.get("opid", fn[:-5]))
                continue
            opid = entry.get("opid", fn[:-5])
            prefix = opid + "."
            for tf in os.listdir(self.tmp_dir):
                if tf.startswith(prefix):
                    _unlink(os.path.join(self.tmp_dir, tf), fsync=False)
            _unlink(p, fsync=False)
            pruned_pending += 1

        # 2. prune orphan staging parts
        pruned_tmp = 0
        for tf in os.listdir(self.tmp_dir):
            full = os.path.join(self.tmp_dir, tf)
            if not os.path.isfile(full):
                continue
            opid = tf.split(".", 1)[0]
            if opid in live_ops:
                continue
            try:
                if now - os.stat(full).st_mtime < TMP_ORPHAN_AGE:
                    continue
            except FileNotFoundError:
                continue
            _unlink(full, fsync=False)
            pruned_tmp += 1
        if pruned_pending or pruned_tmp:
            _fsync_dir(self.pending_dir)

        # 3. reachability = snapshots + remaining needs of unfinished
        #    recoveries + live pending save registrations
        reachable = set()
        retired = self._retired_names()
        for fn in os.listdir(self.snapshots_dir):
            if not fn.endswith(".json"):
                continue
            if fn[:-5] in retired:
                # leftover manifest from a crash inside start_retire
                _unlink(os.path.join(self.snapshots_dir, fn))
                continue
            try:
                m = self.load_manifest(os.path.join(self.snapshots_dir, fn))
            except (LibraryError, OSError, ValueError):
                continue
            reachable.update(ch["sha256"] for ch in m["chunks"])
        for fn in os.listdir(self.staging_dir):
            if not fn.endswith(".json"):
                continue
            try:
                rec = _read_json(os.path.join(self.staging_dir, fn))
            except (OSError, ValueError):
                continue
            # Only the unconfirmed suffix is still needed from the library:
            # a confirmed prefix was fsynced into the target file before the
            # record was advanced, so its library copies are reclaimable.
            start = rec.get("confirmed_chunks", 0)
            reachable.update(ch["sha256"] for ch in rec.get("chunks", [])[start:])
        for fn in os.listdir(self.pending_dir):
            if not fn.endswith(".json"):
                continue
            try:
                entry = _read_json(os.path.join(self.pending_dir, fn))
            except (OSError, ValueError):
                continue
            reachable.update(entry.get("hashes", []))

        # 4. sweep chunk store
        freed = 0
        deleted = 0
        kept = 0
        for shard in sorted(os.listdir(self.chunks_dir)):
            shard_dir = os.path.join(self.chunks_dir, shard)
            if not os.path.isdir(shard_dir):
                continue
            for fn in os.listdir(shard_dir):
                full = os.path.join(shard_dir, fn)
                if not fn.endswith(".chunk"):
                    continue
                sha = fn[:-6]
                if sha in reachable:
                    kept += 1
                    continue
                try:
                    st = os.stat(full)
                except FileNotFoundError:
                    continue
                freed += st.st_blocks * 512
                try:
                    os.unlink(full)
                    deleted += 1
                except FileNotFoundError:
                    pass
            try:
                os.rmdir(shard_dir)
            except OSError:
                pass
        if deleted:
            _fsync_dir(self.chunks_dir)
        return {
            "freed_bytes": freed,
            "deleted_chunks": deleted,
            "kept_chunks": kept,
            "pruned_pending": pruned_pending,
            "pruned_tmp": pruned_tmp,
            "reachable_chunks": len(reachable),
        }

    # -- housekeeping -----------------------------------------------------
    def usage(self):
        return _usage(self.root)

    def __repr__(self):
        return f"<Library {self.root}>"
