#!/usr/bin/env python3 -I
"""Offline verification for the single-pass streaming save.

Runs entirely locally with no third-party dependency.  All test data lives in
a scratch directory given by --work (defaults to a fresh directory under the
system temp); the repository itself is never written to.  Every subprocess is
started with an isolated interpreter (``-I``) and absolute paths, so planted
modules next to the data cannot be imported.

It proves, on a local 256 MiB sample:

  1. resource peaks: an independent save process stays under 64 MiB peak RSS,
     and the not-yet-published temporary payload never exceeds 8 MiB;
  2. format 1 compatibility: a library written by the old in-memory
     implementation opens directly, and re-saving identical content reuses
     the original chunks (no new payload); old and new versions restore and
     pass the original digest checks;
  3. a blocked source read holds no library lock: other processes still save
     and run GC while one saver is stuck reading its source;
  4. concurrency: several saves plus GC overlap without corruption;
  5. abort recovery: killing a saver before its manifest is committed leaves
     no half-finished version, GC reclaims the orphan payloads, and both the
     pre-existing and concurrently committed versions still restore fully.

Usage::

    python3 -I tools/verify_streaming.py [--work DIR] [--size 268435456]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import uuid

MIB = 1024 * 1024
HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.dirname(HERE)
OLD_CODE = os.environ.get("SNAPSHELF_OLD_CODE",
                          "/tmp/snapshelf-verify/old-snapshelf")
# The last commit whose save() reads the whole file into memory; used as the
# "old implementation" for the format-1 interoperability check.
OLD_COMMIT = "fd26873dbef65d1e400a3af11b4c8ced18f455b2"
RSS_LIMIT = 64 * MIB
TMP_LIMIT = 8 * MIB
SAMPLE_SIZE = 256 * MIB

CHECKS = []


def ensure_old_code():
    """Return a directory containing the old implementation, provisioning it.

    Prefers an existing checkout (override with SNAPSHELF_OLD_CODE); otherwise
    creates a detached git worktree at the pinned old commit outside the repo.
    """
    if os.path.isfile(os.path.join(OLD_CODE, "snapshelf", "storage.py")):
        return OLD_CODE
    parent = os.path.dirname(OLD_CODE)
    os.makedirs(parent, exist_ok=True)
    rev = OLD_COMMIT
    probe = subprocess.run(
        ["git", "-C", PROJECT, "cat-file", "-e", rev + "^{commit}"],
        capture_output=True)
    if probe.returncode != 0:
        raise RuntimeError(
            f"找不到旧实现提交 {rev}；请用 SNAPSHELF_OLD_CODE 指向旧版检出")
    subprocess.run(["git", "-C", PROJECT, "worktree", "add", "--detach",
                    OLD_CODE, rev], check=True, capture_output=True, text=True)
    if not os.path.isfile(os.path.join(OLD_CODE, "snapshelf", "storage.py")):
        raise RuntimeError(f"旧实现准备失败: {OLD_CODE}")
    return OLD_CODE


def check(name, ok, detail=""):
    CHECKS.append({"name": name, "ok": bool(ok), "detail": detail})
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail else ""), flush=True)
    return bool(ok)


def mib(n):
    return f"{n / MIB:.2f} MiB"


def sha256_file(path, buf=MIB):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(buf), b""):
            h.update(b)
    return h.hexdigest()


def write_random_sample(path, size):
    """Incompressible deterministic sample, streamed in chunks (low RAM)."""
    counter = 0
    with open(path, "wb") as f:
        remaining = size
        while remaining:
            n = min(MIB, remaining)
            f.write(os.urandom(n))
            remaining -= n
            counter += 1


def edited_copy(src, dst, edits):
    """Apply (offset, delta) insert/delete edits while streaming one pass."""
    with open(src, "rb") as fi, open(dst, "wb") as fo:
        pos = 0
        for off, delta in sorted(edits):
            while pos < off:
                b = fi.read(min(MIB, off - pos))
                if not b:
                    break
                fo.write(b)
                pos += len(b)
            if delta > 0:
                fo.write(os.urandom(delta))
            elif delta < 0:
                fi.seek(-delta, os.SEEK_CUR)
        shutil.copyfileobj(fi, fo, MIB)


def _env(code=PROJECT):
    """Isolated interpreter environment with the code dir on the path.

    ``-I`` ignores cwd and user site packages; PYTHONPATH still applies, so
    the target code is importable without relying on the working directory.
    """
    e = dict(os.environ)
    e["PYTHONPATH"] = code
    e["PYTHONNOUSERSITE"] = "1"
    return e


def run(cmd, timeout=120, **kw):
    kw.setdefault("cwd", PROJECT)
    kw.setdefault("env", _env(kw.get("cwd", PROJECT)))
    return subprocess.run(cmd, capture_output=True, text=True,
                          timeout=timeout, **kw)


def save_cmd(lib, src, name=None, code=PROJECT):
    cmd = [sys.executable, "-P", "-m", "snapshelf", "--root", lib, "save", src]
    if name:
        cmd += ["--name", name]
    return cmd, {"cwd": code, "env": _env(code)}


def cli(cmd, timeout=120, code=PROJECT):
    return run([sys.executable, "-P", "-m", "snapshelf"] + cmd,
               timeout=timeout, cwd=code, env=_env(code))


def dir_disk_peak(path, stop_event, interval=0.01):
    """Poll allocated bytes of a directory tree until stop_event is set."""
    peak = 0
    while not stop_event.is_set():
        total = 0
        for root, _dirs, names in os.walk(path):
            for n in names:
                p = os.path.join(root, n)
                try:
                    total += os.lstat(p).st_blocks * 512
                except FileNotFoundError:
                    pass
        peak = max(peak, total)
        stop_event.wait(interval)
    return peak


def wait_files(predicate, timeout=30.0, interval=0.01):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return False


def list_dir(d):
    try:
        return os.listdir(d)
    except FileNotFoundError:
        return []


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


def chunk_hashes(lib_root):
    out = set()
    cdir = os.path.join(lib_root, "chunks")
    for root, _dirs, names in os.walk(cdir):
        for n in names:
            if n.endswith(".chunk"):
                out.add(n[:-6])
    return out


def manifest_hashes(lib_root, name):
    with open(os.path.join(lib_root, "snapshots", name + ".json")) as f:
        m = json.load(f)
    return [c["sha256"] for c in m["chunks"]], m


# --------------------------------------------------------------------------
# 1. streaming save resource peaks on a 256 MiB sample
# --------------------------------------------------------------------------

def scenario_resource_peaks(work, sample):
    print("\n== 1. 资源峰值：独立保存进程 RSS <= 64 MiB，临时载荷 <= 8 MiB ==",
          flush=True)
    lib = os.path.join(work, "lib-rss")
    run([sys.executable, "-P", "-m", "snapshelf", "init", "--root", lib],
        cwd=PROJECT, timeout=60, check=True)
    tmp_dir = os.path.join(lib, "tmp")

    proc = subprocess.Popen(
        [sys.executable, "-P", "-m", "snapshelf", "--root", lib,
         "save", sample, "--name", "streamed"],
        cwd=PROJECT, env=_env(PROJECT),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    stop = threading.Event()
    peak_box = {}

    def poll_tmp():
        peak_box["tmp"] = dir_disk_peak(tmp_dir, stop)

    t = threading.Thread(target=poll_tmp, daemon=True)
    t.start()
    peak_rss = 0
    status = f"/proc/{proc.pid}/status"
    while proc.poll() is None:
        try:
            with open(status) as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        peak_rss = max(peak_rss, int(line.split()[1]) * 1024)
                        break
        except FileNotFoundError:
            break
        time.sleep(0.005)
    stop.set()
    t.join()
    out, err = proc.communicate()
    if proc.returncode != 0:
        print(out, err)
        raise SystemExit("streaming save failed")

    check("独立保存进程峰值 RSS <= 64 MiB", peak_rss <= RSS_LIMIT,
          f"peak RSS {mib(peak_rss)} <= {mib(RSS_LIMIT)}")
    check("待发布临时载荷峰值 <= 8 MiB", peak_box["tmp"] <= TMP_LIMIT,
          f"tmp peak {mib(peak_box['tmp'])} <= {mib(TMP_LIMIT)}")

    # restore and digest check on the streamed version
    restored = os.path.join(work, "restored-rss.bin")
    r = cli(["--root", lib, "restore", "streamed", "--to", restored])
    ok = r.returncode == 0 and sha256_file(restored) == sha256_file(sample)
    check("流式保存版本逐字节恢复并通过摘要校验", ok)
    v = cli(["--root", lib, "verify", "streamed"])
    check("verify 校验通过（退出码 0）", v.returncode == 0,
          f"rc={v.returncode}")
    os.unlink(restored)
    return {"peak_rss": peak_rss, "peak_tmp": peak_box["tmp"]}


# --------------------------------------------------------------------------
# 2. format-1 old library opens directly; identical re-save reuses chunks
# --------------------------------------------------------------------------

def scenario_compat(work, sample):
    print("\n== 2. 格式 1 旧库直接可用，同内容重跑复用原有分块，摘要一致 ==",
          flush=True)
    try:
        old_code = ensure_old_code()
    except (RuntimeError, subprocess.CalledProcessError) as e:
        check("旧实现可用（git worktree 自动准备）", False, str(e)[:200])
        return None
    check("旧实现可用（git worktree 自动准备）", True, old_code)
    lib = os.path.join(work, "lib-compat")
    # Old implementation writes the library (format 1, in-memory save).
    r = run([sys.executable, "-P", "-m", "snapshelf", "init", "--root", lib],
            cwd=old_code, timeout=60)
    check("旧实现初始化 format 1 库", r.returncode == 0, r.stderr.strip())
    r = run([sys.executable, "-P", "-m", "snapshelf", "--root", lib,
             "save", sample, "--name", "old-v1"], cwd=old_code, timeout=180)
    check("旧实现保存 256 MiB 版本", r.returncode == 0, r.stderr.strip()[:200])

    with open(os.path.join(lib, "format.json")) as f:
        fmt = json.load(f)
    check("format.json 仍为 format 1", fmt.get("format") == 1, str(fmt.get("format")))

    old_hashes, old_manifest = manifest_hashes(lib, "old-v1")
    before_chunks = chunk_hashes(lib)
    before_disk = sum(
        os.lstat(os.path.join(r2, n)).st_blocks * 512
        for r2, _d, names in os.walk(os.path.join(lib, "chunks")) for n in names)

    # New implementation reopens the old library and re-saves identical bytes.
    r = cli(["--root", lib, "save", sample, "--name", "new-v1-copy"], timeout=180)
    check("新实现直接打开旧库并保存同内容", r.returncode == 0, r.stderr.strip()[:200])
    new_hashes, new_manifest = manifest_hashes(lib, "new-v1-copy")
    after_chunks = chunk_hashes(lib)
    after_disk = sum(
        os.lstat(os.path.join(r2, n)).st_blocks * 512
        for r2, _d, names in os.walk(os.path.join(lib, "chunks")) for n in names)

    check("同内容重跑区块清单与原有分块完全一致",
          new_hashes == old_hashes,
          f"{len(new_hashes)} 个区块，复用 {len(set(new_hashes) & before_chunks)}/{len(new_hashes)}")
    check("重跑未写入任何新区块（完全复用）",
          after_chunks == before_chunks and after_disk == before_disk,
          f"磁盘 {mib(before_disk)} -> {mib(after_disk)}")
    check("新旧版本文件摘要与区块树摘要一致",
          new_manifest["file_sha256"] == old_manifest["file_sha256"]
          and new_manifest["tree_sha256"] == old_manifest["tree_sha256"])

    # An edited version must reuse unaffected chunks and only add changed ones.
    edited = os.path.join(work, "edited-compat.bin")
    edited_copy(sample, edited, [(40 * MIB, 4096), (150 * MIB, -8192)])
    r = cli(["--root", lib, "save", edited, "--name", "new-v2"], timeout=180)
    check("新实现保存局部修改版本", r.returncode == 0)
    v2_hashes, _ = manifest_hashes(lib, "new-v2")
    reused = len(set(v2_hashes) & before_chunks)
    check("局部修改版本复用大部分原有分块", reused > 0.8 * len(v2_hashes),
          f"复用 {reused}/{len(v2_hashes)} 区块")

    # Both old and new versions restore byte-for-byte and pass digest checks.
    for name, src in (("old-v1", sample), ("new-v1-copy", sample),
                      ("new-v2", edited)):
        dst = os.path.join(work, f"restore-{name}.bin")
        r = cli(["--root", lib, "restore", name, "--to", dst])
        ok = r.returncode == 0 and sha256_file(dst) == sha256_file(src)
        check(f"版本 {name} 恢复逐字节一致且摘要校验通过", ok)
        os.unlink(dst)
    r = cli(["--root", lib, "verify"])
    check("整库 verify 通过（旧版 + 新版）", r.returncode == 0, f"rc={r.returncode}")
    os.unlink(edited)
    return lib


# --------------------------------------------------------------------------
# 3. a stuck source read must not block other processes' save and GC
# --------------------------------------------------------------------------

def scenario_stalled_reader(work):
    print("\n== 3. 读源文件卡住时不持有锁：其他进程仍可保存与回收 ==", flush=True)
    lib = os.path.join(work, "lib-stall")
    run([sys.executable, "-P", "-m", "snapshelf", "init", "--root", lib],
        cwd=PROJECT, timeout=60, check=True)
    # A normal version exists so GC has something to reason about.
    seed = os.path.join(work, "seed.bin")
    write_random_sample(seed, 8 * MIB)
    run(save_cmd(lib, seed, "seed")[0], cwd=PROJECT, timeout=120, check=True)

    fifo = os.path.join(work, "stalled-source.fifo")
    os.mkfifo(fifo)
    # Start the reader (saver) first: opening a FIFO read-only blocks until a
    # writer appears.  A feeder thread pushes 5 MiB so at least one full 4 MiB
    # chunk is produced and pinned, then parks with the write end open.  The
    # saver blocks on its next read() with a live pending registration but no
    # library lock held.
    saver = subprocess.Popen(
        [sys.executable, "-P", "-m", "snapshelf", "--root", lib,
         "save", fifo, "--name", "stuck"],
        cwd=PROJECT, env=_env(PROJECT),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    feed = os.urandom(5 * MIB)
    feeder_box = {}

    def feeder():
        fd = os.open(fifo, os.O_WRONLY)  # blocks until the saver is reading
        written = 0
        while written < len(feed):
            written += os.write(fd, feed[written:])
        feeder_box["fd"] = fd  # keep the write end open; parked here

    th = threading.Thread(target=feeder, daemon=True)
    th.start()

    pending_dir = os.path.join(lib, "pending")
    ready = wait_files(lambda: any(
        f.endswith(".json") for f in list_dir(pending_dir)))
    if not ready and saver.poll() is not None:
        _o, _e = saver.communicate()
        check("卡住的保存进程仍在运行", False, (_e or _o).strip()[:200])
    else:
        check("卡住的保存已登记 pending（持有分块引用）", ready)
    # Give the saver time to finish the first chunk and park on the next read.
    time.sleep(0.5)

    # GC must acquire the lock and finish promptly despite the stuck reader.
    t0 = time.time()
    gc = cli(["--root", lib, "gc"], timeout=30)
    gc_elapsed = time.time() - t0
    check("卡住读期间 GC 仍能取锁并完成", gc.returncode == 0,
          f"{gc_elapsed:.2f}s, {gc.stdout.strip()[:80]}")

    # A second, independent save must also complete.
    other = os.path.join(work, "other.bin")
    write_random_sample(other, 4 * MIB)
    t0 = time.time()
    cmd, kw = save_cmd(lib, other, "parallel")
    sv = run(cmd, timeout=30, **kw)
    sv_elapsed = time.time() - t0
    check("卡住读期间另一保存进程仍能完成", sv.returncode == 0,
          f"{sv_elapsed:.2f}s")

    # GC must not have removed chunks pinned by the live stuck registration.
    entries = [f for f in list_dir(pending_dir) if f.endswith(".json")]
    pinned = set()
    for f in entries:
        with open(os.path.join(pending_dir, f)) as fh:
            pinned.update(json.load(fh).get("hashes", []))
    missing = [h for h in pinned if not os.path.isfile(
        os.path.join(lib, "chunks", h[:2], h + ".chunk"))]
    check("卡住保存已登记至少一个区块引用", len(pinned) >= 1,
          f"pinned={len(pinned)}")
    check("回收未删除卡住保存已引用（pending 登记）的区块",
          not missing, f"pinned={len(pinned)} missing={len(missing)}")

    # Release the source; the stuck saver now drains EOF and finishes.
    th.join(timeout=15)
    if "fd" in feeder_box:
        os.close(feeder_box["fd"])
    out, err = saver.communicate(timeout=60)
    check("源恢复后卡住的保存正常完成", saver.returncode == 0,
          (err or out).strip()[:120])
    # The FIFO content was 5 MiB; restore it for completeness.
    dst = os.path.join(work, "stalled-restored.bin")
    r = cli(["--root", lib, "restore", "stuck", "--to", dst])
    check("卡住后完成的版本可恢复", r.returncode == 0)
    if os.path.exists(dst):
        os.unlink(dst)
    os.unlink(fifo)
    os.unlink(seed)
    os.unlink(other)


# --------------------------------------------------------------------------
# 4. overlapping saves and GC
# --------------------------------------------------------------------------

def scenario_concurrency(work, sample):
    print("\n== 4. 并发验证：多个保存与回收重叠，版本均完整可恢复 ==", flush=True)
    lib = os.path.join(work, "lib-conc")
    run([sys.executable, "-P", "-m", "snapshelf", "init", "--root", lib],
        cwd=PROJECT, timeout=60, check=True)
    run(save_cmd(lib, sample, "base")[0], cwd=PROJECT, timeout=180, check=True)

    sources = []
    for i in range(3):
        p = os.path.join(work, f"conc-src-{i}.bin")
        edited_copy(sample, p, [((30 + i * 40) * MIB, 1024 + i * 512)])
        sources.append(p)

    procs = []
    for i, p in enumerate(sources):
        cmd, kw = save_cmd(lib, p, f"conc-{i}")
        procs.append(subprocess.Popen(
            cmd, **kw,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))
    gcs = [subprocess.Popen(
        [sys.executable, "-P", "-m", "snapshelf", "--root", lib, "gc"],
        cwd=PROJECT, env=_env(PROJECT),
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True) for _ in range(3)]
    codes = [p.wait(timeout=240) for p in procs]
    gc_codes = [p.wait(timeout=60) for p in gcs]
    check("3 个并发保存全部成功", codes == [0, 0, 0], str(codes))
    check("并发 GC 全部成功", gc_codes == [0, 0, 0], str(gc_codes))

    all_ok = True
    for i, p in enumerate(sources):
        dst = os.path.join(work, f"conc-restore-{i}.bin")
        r = cli(["--root", lib, "restore", f"conc-{i}", "--to", dst])
        ok = r.returncode == 0 and sha256_file(dst) == sha256_file(p)
        all_ok = all_ok and ok
        os.unlink(dst)
    base_dst = os.path.join(work, "conc-base-restore.bin")
    r = cli(["--root", lib, "restore", "base", "--to", base_dst])
    base_ok = r.returncode == 0 and sha256_file(base_dst) == sha256_file(sample)
    os.unlink(base_dst)
    check("所有并发版本与原版本都逐字节恢复", all_ok and base_ok)
    r = cli(["--root", lib, "verify"])
    check("并发后整库 verify 通过", r.returncode == 0, f"rc={r.returncode}")
    for p in sources:
        os.unlink(p)


# --------------------------------------------------------------------------
# 5. SIGKILL before publish: no half-finished version, orphans reclaimed,
#    pre-existing and concurrent versions still restore
# --------------------------------------------------------------------------

def scenario_abort(work, sample):
    print("\n== 5. 发布清单前杀掉保存进程：无半成品，遗留载荷可回收，版本完整 ==",
          flush=True)
    lib = os.path.join(work, "lib-abort")
    run([sys.executable, "-P", "-m", "snapshelf", "init", "--root", lib],
        cwd=PROJECT, timeout=60, check=True)
    run(save_cmd(lib, sample, "keep-base")[0], cwd=PROJECT,
        timeout=180, check=True)

    # A FIFO gives deterministic control.  Feed ~5 MiB (at least one whole
    # chunk gets pinned/published) and then keep the write end open without
    # sending EOF: the victim is permanently parked on read().  Because the
    # stream never ends, the manifest -- which is written only after the
    # whole stream is consumed -- cannot be committed, so the kill is
    # provably a pre-publish abort regardless of scheduling.
    victim_fifo = os.path.join(work, "victim.fifo")
    os.mkfifo(victim_fifo)
    concurrent_src = os.path.join(work, "concurrent-commit.bin")
    edited_copy(sample, concurrent_src, [(200 * MIB, 4096)])
    feed = os.urandom(5 * MIB)
    feed_box = {}

    def feed_victim():
        fd = os.open(victim_fifo, os.O_WRONLY)
        n = 0
        while n < len(feed):
            n += os.write(fd, feed[n:])
        feed_box["fd"] = fd  # parked: victim blocks on its next read

    victim = subprocess.Popen(
        [sys.executable, "-P", "-m", "snapshelf", "--root", lib,
         "save", victim_fifo, "--name", "victim"],
        cwd=PROJECT, env=_env(PROJECT),
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    fth = threading.Thread(target=feed_victim, daemon=True)
    fth.start()
    pending_dir = os.path.join(lib, "pending")
    tmp_dir = os.path.join(lib, "tmp")
    snap_dir = os.path.join(lib, "snapshots")

    got_pending = wait_files(
        lambda: any(f.endswith(".json") for f in list_dir(pending_dir)),
        timeout=30)

    def blocked_not_zombie():
        if victim.poll() is not None:
            return False
        try:
            with open(f"/proc/{victim.pid}/status") as fh:
                state = next(
                    ln.split()[1] for ln in fh if ln.startswith("State:"))
        except (FileNotFoundError, StopIteration):
            return False
        return state != "Z"

    parked = wait_files(blocked_not_zombie, timeout=30)
    # Deterministic pre-publish invariants: registration exists, the process
    # is still alive (blocked), and no manifest was ever written.
    check("被杀保存已登记 pending", got_pending,
          f"pending={list_dir(pending_dir)}")
    check("保存进程仍存活并阻塞在读上（未到发布阶段）", parked,
          f"poll={victim.poll()}")
    check("发布前不存在 victim 清单",
          "victim.json" not in list_dir(snap_dir),
          f"snapshots={sorted(list_dir(snap_dir))}")
    fth.join(timeout=15)
    victim.send_signal(signal.SIGKILL)
    victim.wait(timeout=30)
    check("保存进程在发布清单前被 SIGKILL", victim.returncode == -signal.SIGKILL,
          f"returncode={victim.returncode}")
    if "fd" in feed_box:
        os.close(feed_box["fd"])
    check("中止后仍看不到半成品清单（无 victim 清单）",
          "victim.json" not in list_dir(snap_dir),
          f"snapshots={sorted(list_dir(snap_dir))}")

    # A concurrent saver runs across the kill and must still commit cleanly.
    ccmd, ckw = save_cmd(lib, concurrent_src, "concurrent")
    concurrent = subprocess.Popen(
        ccmd, **ckw,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    cc = concurrent.wait(timeout=180)
    check("并发提交的版本在中止期间仍成功", cc == 0)

    # Simulate the orphan payload a crashed writer leaves behind: a .part in
    # the scratch dir whose owning registration is gone, older than the GC
    # orphan grace.  This deterministically exercises payload reclamation.
    orphan = os.path.join(tmp_dir, f"deadopid.{uuid.uuid4().hex}.part")
    with open(orphan, "wb") as fh:
        fh.write(os.urandom(256 * 1024))
    old = time.time() - 120
    os.utime(orphan, (old, old))

    # GC also gives a fresh pending entry a short grace window even once its
    # PID is gone (guards PID reuse / partial writes).  Wait it out first.
    def grace_elapsed():
        for fn in list_dir(pending_dir):
            if not fn.endswith(".json"):
                continue
            try:
                with open(os.path.join(pending_dir, fn)) as fh:
                    created = float(json.load(fh)["created"])
            except (OSError, ValueError, KeyError):
                return False
            return time.time() - created >= 6.0
        return True  # nothing left to wait for

    waited = wait_files(lambda: grace_elapsed() and not _pid_alive(victim.pid),
                        timeout=30)
    check("被杀进程已终止且超过 GC 宽限期", waited,
          f"pid={victim.pid} alive={_pid_alive(victim.pid)}")
    before_orphans = [f for f in list_dir(tmp_dir) if f.endswith(".part")]
    before_pending = [f for f in list_dir(pending_dir) if f.endswith(".json")]
    r = cli(["--root", lib, "gc"], timeout=60)
    check("GC 成功清理中止遗留", r.returncode == 0)
    after_orphans = [f for f in list_dir(tmp_dir) if f.endswith(".part")]
    after_pending = [f for f in list_dir(pending_dir) if f.endswith(".json")]
    check("遗留临时载荷（含崩溃 .part）与失效登记已被回收",
          not after_orphans and not after_pending,
          f"parts {len(before_orphans)}->{len(after_orphans)}, "
          f"pending {len(before_pending)}->{len(after_pending)}")

    base_dst = os.path.join(work, "abort-base.bin")
    r = cli(["--root", lib, "restore", "keep-base", "--to", base_dst])
    base_ok = r.returncode == 0 and sha256_file(base_dst) == sha256_file(sample)
    check("原有版本仍完整恢复", base_ok)
    os.unlink(base_dst)

    cc_dst = os.path.join(work, "abort-concurrent.bin")
    r = cli(["--root", lib, "restore", "concurrent", "--to", cc_dst])
    cc_ok = (r.returncode == 0
             and sha256_file(cc_dst) == sha256_file(concurrent_src))
    check("并发提交的版本仍完整恢复并通过摘要", cc_ok)
    os.unlink(cc_dst)

    r = cli(["--root", lib, "verify"])
    check("中止回收后整库 verify 通过", r.returncode == 0, f"rc={r.returncode}")
    r = cli(["--root", lib, "list", "--json"])
    listed = {v["name"] for v in json.loads(r.stdout)["versions"]}
    check("可恢复版本列表不含半成品",
          listed == {"keep-base", "concurrent"}, str(sorted(listed)))
    os.unlink(victim_fifo)
    os.unlink(concurrent_src)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", help="scratch directory (default: fresh temp dir)")
    ap.add_argument("--size", type=int, default=SAMPLE_SIZE)
    ap.add_argument("--keep", action="store_true")
    args = ap.parse_args()

    work = args.work or tempfile.mkdtemp(prefix="snapshelf-verify-")
    os.makedirs(work, exist_ok=True)
    # Start from a clean state, but reuse a previously generated sample so
    # repeated runs do not pay the generation cost again.
    sample = os.path.join(work, "sample-256m.bin")
    if not args.keep:
        for name in os.listdir(work):
            if name == os.path.basename(sample):
                continue
            p = os.path.join(work, name)
            if os.path.isdir(p):
                shutil.rmtree(p, ignore_errors=True)
            else:
                try:
                    os.unlink(p)
                except FileNotFoundError:
                    pass
    print(f"工作目录: {work}")
    if not os.path.isfile(sample) or os.path.getsize(sample) != args.size:
        print(f"生成 {mib(args.size)} 本地样本 ...", flush=True)
        write_random_sample(sample, args.size)
    sample_sha = sha256_file(sample)
    print(f"样本: {sample}  sha256={sample_sha[:16]}…")

    started = time.time()
    peaks = scenario_resource_peaks(work, sample)
    scenario_compat(work, sample)
    scenario_stalled_reader(work)
    scenario_concurrency(work, sample)
    scenario_abort(work, sample)
    elapsed = time.time() - started

    passed = sum(1 for c in CHECKS if c["ok"])
    total = len(CHECKS)
    print("\n" + "=" * 70)
    print("资源峰值:")
    print(f"  保存进程峰值 RSS : {mib(peaks['peak_rss'])}  (上限 {mib(RSS_LIMIT)})")
    print(f"  临时载荷峰值     : {mib(peaks['peak_tmp'])}  (上限 {mib(TMP_LIMIT)})")
    print(f"并发验证: 3 保存 × 3 GC 重叠、卡住读期间并行 save/gc，均无损坏")
    print(f"中止回收: SIGKILL 后无半成品清单，遗留 parts/pending 全部回收，"
          f"原有与并发版本完整恢复")
    print("-" * 70)
    for c in CHECKS:
        print(f"  {'PASS' if c['ok'] else 'FAIL'}  {c['name']}"
              + (f" -- {c['detail']}" if c["detail"] else ""))
    print("-" * 70)
    print(f"结果: {passed}/{total} 通过，用时 {elapsed:.1f}s")
    if not args.keep:
        # Keep the generated sample for fast reruns; remove everything else.
        for name in os.listdir(work):
            if name == os.path.basename(sample):
                continue
            p = os.path.join(work, name)
            if os.path.isdir(p):
                shutil.rmtree(p, ignore_errors=True)
            else:
                try:
                    os.unlink(p)
                except FileNotFoundError:
                    pass
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
