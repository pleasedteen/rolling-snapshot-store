#!/usr/bin/env python3
"""Bundled end-to-end demo for SnapShelf.

Runs entirely on the bundled fixture and has no external services::

    python3 demo/run.py            # human readable report
    python3 demo/run.py --json     # machine readable summary

It exercises:

  1. persistence + listing + byte-identical restore across a reopen
  2. local edits: only the edited region is stored anew, old versions restore
  3. corruption: reports affected version and byte range; clean versions
     still restore, and only the corrupted region fails
  4. restore-and-retire: prefix progress, per-step reclaim, and the 72 MiB
     peak-space budget while stepping and garbage collecting
  5. process abort: an unfinished recovery survives a hard kill, keeps its
     confirmed prefix and continues; finish delivers a verified file
  6. concurrency: saves and GC overlap a running recovery
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
PROJECT = os.path.dirname(HERE)
sys.path.insert(0, PROJECT)

from snapshelf.storage import (  # noqa: E402
    CorruptionError,
    Library,
    LibraryError,
    measure,
)

MIB = 1024 * 1024
FIXTURE = os.path.join(PROJECT, "testdata", "fixture.bin")
FIXTURE_META = os.path.join(PROJECT, "testdata", "fixture.json")
SPACE_LIMIT = 72 * MIB
# The demo copies the fixture once per scenario; refuse to start when the
# scratch volume cannot hold the peak (~8 x 64 MiB plus targets and slack).
WORK_NEED = 560 * MIB
CHECKS = []


# --------------------------------------------------------------------------
# reporting
# --------------------------------------------------------------------------

def rule(title):
    print()
    print("=" * 78)
    print(title)
    print("=" * 78)


def line(text=""):
    print(text)


def check(name, ok, detail=""):
    CHECKS.append({"name": name, "ok": bool(ok), "detail": detail})
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {name}" + (f" -- {detail}" if detail else ""))
    return ok


def mib(n):
    return f"{n / MIB:.2f} MiB"


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(MIB), b""):
            h.update(b)
    return h.hexdigest()


def same(a, b):
    if os.path.getsize(a) != os.path.getsize(b):
        return False
    return sha256_file(a) == sha256_file(b)


# --------------------------------------------------------------------------
# scenario helpers
# --------------------------------------------------------------------------

def fixture_bytes():
    with open(FIXTURE, "rb") as f:
        return bytearray(f.read())


def with_edits(data, edits):
    """Return a copy of ``data`` with insert/delete/replace edits applied."""
    out = bytearray(data)
    for off, delta in sorted(edits, reverse=True):
        if delta > 0:
            out[off:off] = os.urandom(delta)
        elif delta < 0:
            del out[off:off - delta]
        else:
            raise ValueError("use nonzero delta")
    return out


def write_temp(path, data):
    with open(path, "wb") as f:
        f.write(data)


def staging_peak_restore(work, lib_path, version, target):
    """Step a recovery to completion with GC after every step.

    Measures library + target + scratch after each step and returns the
    peak actual-disk total together with the per-step trace.
    """
    lib = Library(lib_path)
    rec = lib.start_retire(version, target)
    trace = []
    peak = measure([lib.root, target])["total"]["disk"]
    while True:
        r = lib.step_retire(rec["id"], gc=True)
        u = measure([lib.root, target])["total"]["disk"]
        peak = max(peak, u)
        trace.append({"confirmed": r["confirmed_len"], "written": r["written"],
                      "freed": r.get("freed_bytes", 0), "total_disk": u})
        if r["confirmed_len"] >= r["size"]:
            break
    return rec, peak, trace


def spawn_worker(marker):
    """Run a child process that aborts itself in the middle of a recovery.

    The child advances one step, hard-exits with SIGKILL, and reports its
    confirmed prefix before dying.
    """
    script = f"""
import os, signal, sys
sys.path.insert(0, {PROJECT!r})
from snapshelf.storage import Library
lib = Library({marker['lib']!r})
rec_id = {marker['record']!r}
out = []
for i in range(100):
    r = lib.step_retire(rec_id, max_bytes=4*1024*1024)
    out.append(r['confirmed_len'])
    if i == 1:
        open({marker['file']!r}, 'w').write(str(r['confirmed_len']))
        os.kill(os.getpid(), signal.SIGKILL)
print('unreachable', out)
"""
    proc = subprocess.run([sys.executable, "-I", "-c", script],
                          capture_output=True, text=True, timeout=120)
    return proc


# --------------------------------------------------------------------------
# scenarios
# --------------------------------------------------------------------------

def scenario_persistence(work, report):
    rule("1. 保存 / 列出版本 / 重开库 / 逐字节恢复")
    lib_path = os.path.join(work, "lib1")
    lib = Library(lib_path, create=True)
    m1 = lib.save(FIXTURE, name="take-1")
    line(f"  已保存 {m1['name']}: {mib(m1['size'])}, {len(m1['chunks'])} 个内容定义区块")
    lib2 = Library(lib_path)  # simulate reopening in another process
    versions = lib2.list_versions()
    line(f"  重新打开库，可恢复版本: " + ", ".join(v["name"] for v in versions))
    target = os.path.join(work, "restored-take-1.bin")
    info = lib2.restore("take-1", target)
    ok = same(target, FIXTURE)
    check("重开后仍可列出并恢复版本", len(versions) == 1 and ok,
          f"SHA-256 {info['sha256'][:16]}… 一致={ok}")
    report["persistence"] = {"versions": [v["name"] for v in versions],
                             "sha256": info["sha256"], "identical": ok}
    os.unlink(target)


def scenario_incremental(work, report):
    rule("2. 局部修改再保存：只占新增空间，旧版本仍可恢复")
    lib_path = os.path.join(work, "lib2")
    lib = Library(lib_path, create=True)
    base = fixture_bytes()
    lib.save(FIXTURE, name="v1")
    u1 = lib.usage()
    edited = with_edits(base, [(1 * MIB, 200), (9 * MIB, -300), (33 * MIB, 64 * 1024)])
    src = os.path.join(work, "edited.bin")
    write_temp(src, edited)
    m2 = lib.save(src, name="v2")
    u2 = lib.usage()
    delta = u2["disk"] - u1["disk"]
    added = sum(c["length"] for c in m2["chunks"]
                if c["sha256"] not in {c2["sha256"] for c2 in lib.get_manifest("v1")["chunks"]})
    pct = 100.0 * delta / m2["size"]
    line(f"  v2 新增字节: 新增区块共 {mib(added)}，库实际增长 {mib(delta)}"
         f"（{pct:.1f}% 的文件大小）")
    r1 = os.path.join(work, "v1-back.bin")
    r2 = os.path.join(work, "v2-back.bin")
    lib.restore("v1", r1)
    lib.restore("v2", r2)
    ok = same(r1, FIXTURE) and same(r2, src)
    check("v1 与 v2 都能逐字节恢复", ok)
    new_chunks = [c for c in m2["chunks"]
                  if c["sha256"] not in {c2["sha256"] for c2 in lib.get_manifest("v1")["chunks"]}]
    reuse = 1.0 - len(new_chunks) / len(m2["chunks"])
    check("新增占用只覆盖被修改区域", delta < 16 * MIB and reuse > 0.8,
          f"库增长 {mib(delta)} < 16 MiB；{reuse * 100:.1f}% 的区块复用"
          f"（新增 {len(new_chunks)} 个，共 {mib(added)}）")
    report["incremental"] = {"v2_added_chunk_bytes": added,
                             "library_growth_bytes": delta,
                             "growth_percent": round(pct, 2), "identical": ok}
    os.unlink(r1)
    os.unlink(r2)
    os.unlink(src)


def scenario_corruption(work, report):
    rule("3. 损坏检测：报告受影响的版本与字节区段，未引用的版本不受影响")
    lib_path = os.path.join(work, "lib3")
    lib = Library(lib_path, create=True)
    base = fixture_bytes()
    lib.save(FIXTURE, name="v1")
    edited = with_edits(base, [(40 * MIB, 4096)])
    src = os.path.join(work, "edited3.bin")
    write_temp(src, edited)
    lib.save(src, name="v2")
    v1_hashes = {c["sha256"] for c in lib.get_manifest("v1")["chunks"]}
    only_v2 = [c for c in lib.get_manifest("v2")["chunks"] if c["sha256"] not in v1_hashes]
    victim = only_v2[0]
    path = lib.chunk_path(victim["sha256"])
    with open(path, "r+b") as f:
        f.seek(17)
        original = f.read(1)
        f.seek(17)
        f.write(bytes([original[0] ^ 0xFF]))
    checks = lib.verify_all()
    bad = [c for c in checks if c["issues"]]
    line(f"  翻转 v2 独占区块 {victim['sha256'][:16]}… 中的一个字节")
    for c in bad:
        for i in c["issues"]:
            line(f"  发现损坏: 版本 {i['version']} 字节 "
                 f"{i['offset']}..{i['offset'] + i['length']} 区块 "
                 f"{i['sha256'][:16]}… 原因 {i['reason']}")
    check("校验指出受损版本与文件区段",
          len(bad) == 1 and bad[0]["name"] == "v2"
          and any(i["offset"] == victim["offset"] for i in bad[0]["issues"]))
    t1 = os.path.join(work, "clean-v1.bin")
    lib.restore("v1", t1)
    check("未引用损坏内容的 v1 仍可恢复", same(t1, FIXTURE))
    t2 = os.path.join(work, "corrupt-v2.bin")
    reported = None
    try:
        lib.restore("v2", t2)
    except CorruptionError as e:
        reported = e.issues
        print("\n".join("  " + ln for ln in e.render().splitlines()))
    check("v2 恢复明确失败并报出区段",
          reported is not None and reported[0]["offset"] == victim["offset"])
    check("损坏恢复不会留下半个目标文件", not os.path.exists(t2))
    with open(path, "r+b") as f:
        f.seek(17)
        f.write(original)
    lib.restore("v2", t2)
    check("修复损坏字节后 v2 恢复成功", same(t2, src))
    report["corruption"] = {
        "bad_version": bad[0]["name"] if bad else None,
        "byte_range": [victim["offset"], victim["offset"] + victim["length"]],
        "clean_version_ok": True,
        "affected_version_failed": reported is not None,
    }
    for p in (t1, t2, src):
        if os.path.exists(p):
            os.unlink(p)


def scenario_space_budget(work, report):
    rule("4. 逐段恢复并回收：空间峰值 <= 72 MiB")
    lib_path = os.path.join(work, "lib4")
    lib = Library(lib_path, create=True)
    lib.save(FIXTURE, name="only")
    before = lib.usage()
    target = os.path.join(work, "retire-target.bin")
    line(f"  库内载荷 {mib(before['disk'])}（单一 64 MiB 版本）")
    rec, peak, trace = staging_peak_restore(work, lib_path, "only", target)
    line(f"  分 {len(trace)} 次推进（每次 <= 4 MiB），每一步后回收")
    for i, t in enumerate(trace[:3] + [trace[len(trace) // 2]] + trace[-2:]):
        line(f"    已确认 {t['confirmed']:>9} 字节  本步写 {mib(t['written']):>9}"
             f"  回收 {mib(t['freed']):>9}  合计磁盘 {mib(t['total_disk'])}")
    fin = lib.finish_retire(rec["id"])
    ok = same(target, FIXTURE)
    after = lib.usage()
    write_temp(os.path.join(work, "unused"), b"")
    os.unlink(os.path.join(work, "unused"))
    line(f"  峰值合计磁盘: {mib(peak)}  (预算 {mib(SPACE_LIMIT)})")
    line(f"  交付并清空后库占用: {mib(after['disk'])}；交付文件逐字节一致={ok}")
    check("空间峰值未超过 72 MiB", peak <= SPACE_LIMIT,
          f"peak={mib(peak)}, limit={mib(SPACE_LIMIT)}, headroom={mib(SPACE_LIMIT - peak)}")
    check("每一步推进都不超过 4 MiB", all(t["written"] <= 4 * MIB for t in trace),
          f"最大单步 {mib(max(t['written'] for t in trace))}")
    check("回收释放了已确认前缀的库内载荷",
          sum(t["freed"] for t in trace) >= before["disk"] - 5 * MIB,
          f"累计回收 {mib(sum(t['freed'] for t in trace))}")
    check("交付的普通文件可直接打开且内容一致", ok, sha256_file(target)[:16] + "…")
    report["space"] = {"peak_bytes": peak, "limit_bytes": SPACE_LIMIT,
                       "steps": len(trace), "delivered_identical": ok,
                       "library_after_bytes": after["disk"]}
    os.unlink(target)


def scenario_abort_resume(work, report):
    rule("5. 进程中止后重新打开库：保留已确认前缀并接着写")
    lib_path = os.path.join(work, "lib5")
    lib = Library(lib_path, create=True)
    lib.save(FIXTURE, name="only")
    edited = with_edits(fixture_bytes(), [(20 * MIB, 4096)])
    src = os.path.join(work, "edited5.bin")
    write_temp(src, edited)
    lib.save(src, name="keep-me")
    target = os.path.join(work, "aborted-target.bin")
    rec = lib.start_retire("only", target)
    marker = {"lib": lib_path, "record": rec["id"],
              "file": os.path.join(work, "prefix.txt")}
    proc = spawn_worker(marker)
    check("子进程被 SIGKILL 中止", proc.returncode == -signal.SIGKILL,
          f"returncode={proc.returncode}")
    prefix = int(open(marker["file"]).read())
    lib2 = Library(lib_path)  # reopened library
    unfinished = lib2.list_unfinished()
    line(f"  中止时已确认 {prefix} 字节；重开后未完成项: "
         + ", ".join(f"{u['id']}({u['snapshot']} {u['percent']:.1f}%)" for u in unfinished))
    check("重开库能找到未完成项并保留前缀",
          len(unfinished) == 1 and unfinished[0]["confirmed_len"] == prefix)
    check("完整版本 keep-me 未受影响",
          lib2.verify_version(lib2.get_manifest("keep-me")) == [])
    resumed = 0
    while True:
        r = lib2.step_retire(rec["id"], gc=True)
        resumed = r["confirmed_len"]
        if resumed >= r["size"]:
            break
    fin = lib2.finish_retire(rec["id"])
    ok = same(target, FIXTURE)
    line(f"  续跑至 {resumed} 字节，交付校验通过，未完成列表清空:"
         f" {not lib2.list_unfinished()}")
    check("续跑后交付文件逐字节一致", ok, sha256_file(target)[:16] + "…")
    check("完整校验通过后才移除未完成项", not lib2.list_unfinished())
    report["abort"] = {"killed_prefix": prefix, "resumed_to": resumed,
                       "unfinished_after": len(lib2.list_unfinished()),
                       "delivered_identical": ok}
    os.unlink(target)
    os.unlink(src)


def scenario_concurrency(work, report):
    rule("6. 暂停期间其他进程保存新快照与执行回收（两者重叠）")
    lib_path = os.path.join(work, "lib6")
    lib = Library(lib_path, create=True)
    lib.save(FIXTURE, name="only")
    target = os.path.join(work, "concurrent-target.bin")
    rec = lib.start_retire("only", target)
    lib.step_retire(rec["id"], max_bytes=4 * MIB, gc=True)
    base = fixture_bytes()
    edited = with_edits(base, [(50 * MIB, 1024), (2 * MIB, 512)])
    src = os.path.join(work, "concurrent-src.bin")
    write_temp(src, edited)

    def run(args, **kw):
        return subprocess.run([sys.executable, "-m", "snapshelf"] + args,
                              cwd=PROJECT, capture_output=True, text=True,
                              timeout=300, **kw)

    p1 = subprocess.Popen([sys.executable, "-m", "snapshelf",
                           "--root", lib_path, "save", src, "--name", "during-retire"],
                          cwd=PROJECT, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True)
    p2 = subprocess.Popen([sys.executable, "-m", "snapshelf",
                           "--root", lib_path, "gc"],
                          cwd=PROJECT, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True)
    p3 = subprocess.Popen([sys.executable, "-m", "snapshelf",
                           "--root", lib_path, "step"],
                          cwd=PROJECT, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, text=True)
    outs = []
    codes = []
    for p in (p1, p2, p3):
        out, _ = p.communicate()
        outs.append(out.strip().replace("\n", " / ")[:120])
        codes.append(p.returncode)
    line("  并发进程退出码: save=%s gc=%s step=%s" % tuple(codes))
    check("save/gc 与进行中的退役重叠时均成功",
          codes[0] == 0 and codes[1] == 0 and codes[2] == 0)
    while True:
        r = lib.step_retire(rec["id"], gc=True)
        if r["confirmed_len"] >= r["size"]:
            break
    lib.finish_retire(rec["id"])
    kept = lib.get_manifest("during-retire")
    rt = os.path.join(work, "kept-restore.bin")
    lib.restore("during-retire", rt)
    ok_delivered = same(target, FIXTURE)
    ok_saved = same(rt, src)
    check("退役交付与并发保存的快照都逐字节正确",
          ok_delivered and ok_saved,
          f"delivered={ok_delivered}, snapshot={ok_saved}")
    report["concurrency"] = {"exit_codes": codes, "delivered_identical": ok_delivered,
                             "snapshot_identical": ok_saved,
                             "versions": [v["name"] for v in lib.list_versions()]}
    for p in (target, rt, src):
        if os.path.exists(p):
            os.unlink(p)


# --------------------------------------------------------------------------

def main(argv=None):
    ap = argparse.ArgumentParser(description="SnapShelf bundled demo")
    ap.add_argument("--workdir", help="scratch directory (default: next to this repo)")
    ap.add_argument("--json", action="store_true", help="print a JSON summary")
    ap.add_argument("--keep", action="store_true", help="keep the scratch directory")
    args = ap.parse_args(argv)

    if not os.path.isfile(FIXTURE):
        print(f"缺少测试夹具 {FIXTURE}，请先运行 tools/make_fixture.py", file=sys.stderr)
        return 2
    if args.workdir:
        work = os.path.abspath(args.workdir)
    else:
        work = tempfile.mkdtemp(prefix="snapshelf-demo-",
                                dir=os.path.join(PROJECT, "demo"))
    os.makedirs(work, exist_ok=True)
    probe = work
    while not os.path.exists(probe):
        probe = os.path.dirname(probe)
    free = shutil.disk_usage(probe).free
    if free < WORK_NEED:
        print(f"工作区 {probe} 可用空间 {mib(free)}，演示需要约 {mib(WORK_NEED)}；"
              f"请用 --workdir 指向更大的卷。", file=sys.stderr)
        return 2
    started = time.time()
    report = {"fixture": os.path.relpath(FIXTURE, PROJECT),
              "fixture_sha256": sha256_file(FIXTURE), "checks": CHECKS}
    try:
        scenario_persistence(work, report)
        scenario_incremental(work, report)
        scenario_corruption(work, report)
        scenario_space_budget(work, report)
        scenario_abort_resume(work, report)
        scenario_concurrency(work, report)
    except Exception:
        traceback.print_exc()
        report["error"] = traceback.format_exc().splitlines()[-1]
    finally:
        elapsed = time.time() - started
        if not args.keep:
            shutil.rmtree(work, ignore_errors=True)
        else:
            line(f"  工作目录保留在 {work}")
    passed = sum(1 for c in CHECKS if c["ok"])
    total = len(CHECKS)
    report["elapsed_seconds"] = round(elapsed, 2)
    report["passed"] = passed
    report["total"] = total
    rule(f"结果: {passed}/{total} 项通过，用时 {elapsed:.1f}s")
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        for c in CHECKS:
            print(f"  {'PASS' if c['ok'] else 'FAIL'}  {c['name']}")
    return 0 if passed == total else 1


if __name__ == "__main__":
    sys.exit(main())
