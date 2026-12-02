"""Command line interface for SnapShelf."""

from __future__ import annotations

import argparse
import json
import os
import sys

from . import __version__
from .storage import (
    CorruptionError,
    Library,
    LibraryError,
    MAX_STEP_BYTES,
    SnapShelfError,
    measure,
)

MIB = 1024 * 1024


# --------------------------------------------------------------------------
# output helpers
# --------------------------------------------------------------------------

def fmt_bytes(n):
    n = int(n)
    if n >= MIB:
        return f"{n / MIB:.2f} MiB"
    if n >= 1024:
        return f"{n / 1024:.1f} KiB"
    return f"{n} B"


def table(rows, headers):
    cols = len(headers)
    widths = [len(h) for h in headers]
    for row in rows:
        for i in range(cols):
            widths[i] = max(widths[i], len(str(row[i])))
    line = "  ".join(h.ljust(widths[i]) for i, h in enumerate(headers))
    out = [line, "  ".join("-" * w for w in widths)]
    for row in rows:
        out.append("  ".join(str(row[i]).ljust(widths[i]) for i in range(cols)))
    return "\n".join(out)


def emit(args, obj, text):
    if getattr(args, "json", False):
        print(json.dumps(obj, ensure_ascii=False, indent=2, sort_keys=True))
    else:
        print(text)


# --------------------------------------------------------------------------
# commands
# --------------------------------------------------------------------------

def cmd_init(args):
    lib = Library(args.root, create=True, temp_dir=args.temp_dir)
    emit(args, {"library": lib.root, "created": True,
                "temp_dir": lib.tmp_dir},
         f"库已初始化: {lib.root}\n  临时目录: {lib.tmp_dir}")


def cmd_save(args):
    lib = Library(args.root)
    m = lib.save(args.file, name=args.name)
    emit(args, {k: m[k] for k in ("name", "size", "file_sha256", "tree_sha256")},
         "\n".join([
             f"已保存版本 {m['name']}: {fmt_bytes(m['size'])} / {len(m['chunks'])} 个区块",
             f"  文件 SHA-256: {m['file_sha256']}",
             f"  区块树 SHA-256: {m['tree_sha256']}",
         ]))


def cmd_list(args):
    lib = Library(args.root)
    versions = lib.list_versions()
    if not versions:
        emit(args, {"versions": []}, "（没有可恢复版本）")
        return
    rows = []
    for v in versions:
        if "error" in v:
            rows.append((v["name"], "损坏的清单", "-", "-", "-", v["error"]))
            continue
        rows.append((v["name"], fmt_bytes(v["size"]), v["chunks"],
                     v["sha256"][:16], v["created"], "可恢复"))
    emit(args, {"versions": versions},
         table(rows, ("版本", "大小", "区块", "SHA-256(前16)", "创建时间", "状态")))


def cmd_show(args):
    lib = Library(args.root)
    m = lib.get_manifest(args.name)
    if args.json:
        print(json.dumps(m, ensure_ascii=False, indent=2))
        return
    print(f"版本 {m['name']}  {fmt_bytes(m['size'])}  {len(m['chunks'])} 个区块")
    print(f"  文件 SHA-256: {m['file_sha256']}")
    print(f"  区块树 SHA-256: {m['tree_sha256']}")
    print(f"  创建时间: {m.get('created')}")
    shown = m["chunks"] if args.chunks else m["chunks"][:5]
    rows = [(c["offset"], c["length"], c["sha256"][:16]) for c in shown]
    print(table(rows, ("偏移", "长度", "SHA-256(前16)")))
    if not args.chunks and len(m["chunks"]) > 5:
        print(f"  ...（共 {len(m['chunks'])} 个区块，用 --chunks 查看全部）")


def cmd_verify(args):
    lib = Library(args.root)
    if args.name:
        names = [args.name]
    else:
        names = [v["name"] for v in lib.list_versions()]
    results = []
    bad = 0
    for name in names:
        m = lib.get_manifest(name)
        issues = lib.verify_version(m)
        results.append({"version": name, "issues": issues,
                        "chunks": len(m["chunks"])})
        if issues:
            bad += 1
        if not args.json:
            if issues:
                print(f"版本 {name}: 发现 {len(issues)} 处损坏")
                for i in issues:
                    print("  字节 {}-{}  区块 {}  原因 {}".format(
                        i["offset"], i["offset"] + i["length"],
                        i["sha256"][:16], i["reason"]))
            else:
                print(f"版本 {name}: 完整（{len(m['chunks'])} 个区块）")
    emit(args, {"results": results, "bad_versions": bad,
                "ok": bad == 0}, "")
    return 3 if bad else 0


def cmd_scan(args):
    """Verify every stored chunk, whether referenced or not."""
    lib = Library(args.root)
    bad = []
    total = 0
    for shard in sorted(os.listdir(lib.chunks_dir)):
        d = os.path.join(lib.chunks_dir, shard)
        if not os.path.isdir(d):
            continue
        for fn in sorted(os.listdir(d)):
            if not fn.endswith(".chunk"):
                continue
            total += 1
            sha = fn[:-6]
            _data, issue = lib.load_chunk(sha)
            if issue:
                bad.append(sha)
                print(f"区块 {sha}: {issue['reason']}")
    print(f"已扫描 {total} 个区块，损坏 {len(bad)} 个")
    emit(args, {"scanned": total, "bad": bad}, "")
    return 3 if bad else 0


def cmd_restore(args):
    lib = Library(args.root)
    info = lib.restore(args.name, args.to)
    emit(args, info, "\n".join([
        f"已恢复版本 {info['version']} -> {info['target']}",
        f"  大小 {fmt_bytes(info['size'])}  校验通过",
        f"  SHA-256: {info['sha256']}",
        f"  快照保留，仍可恢复。",
    ]))


def cmd_start_retire(args):
    lib = Library(args.root)
    rec = lib.start_retire(args.name, args.to)
    emit(args, {k: rec[k] for k in ("id", "snapshot", "target", "size")},
         "\n".join([
             f"版本 {rec['snapshot']} 已移入未完成恢复列表，记录 {rec['id']}",
             f"  目标文件: {rec['target']}",
             f"  待写字节: {rec['size']}（每次推进最多 {fmt_bytes(MAX_STEP_BYTES)}）",
             f"  下一步: snapshelf step --record {rec['id']}",
         ]))


def cmd_step(args):
    lib = Library(args.root)
    r = lib.step_retire(args.record, max_bytes=args.max_bytes,
                        gc=not args.no_gc)
    if r["confirmed_len"] >= r["size"]:
        text = (f"记录 {r['id']} 已全部写出，等待交付校验"
                f"（已确认 {r['confirmed_len']}/{r['size']} 字节）\n"
                f"  下一步: snapshelf finish --record {r['id']}")
    else:
        text = "\n".join([
            f"推进记录 {r['id']}: 本次写入 {fmt_bytes(r['written'])}",
            f"  已确认连续前缀: {r['confirmed_len']} 字节 "
            f"({100.0 * r['confirmed_len'] / r['size']:.1f}%)，剩余 {fmt_bytes(r['remaining'])}",
        ])
    emit(args, r, text)


def cmd_finish(args):
    lib = Library(args.root)
    r = lib.finish_retire(args.record, gc=not args.no_gc)
    emit(args, r, "\n".join([
        f"交付完成: {r['target']}（{fmt_bytes(r['size'])}，完整校验通过）",
        f"  SHA-256: {r['sha256']}",
        f"  未完成项已移除；本次回收释放 {fmt_bytes(r['freed']['freed_bytes'])}，"
        f"删除 {r['freed']['deleted_chunks']} 个区块",
    ]))


def cmd_gc(args):
    lib = Library(args.root)
    r = lib.gc()
    emit(args, r, "\n".join([
        f"回收完成: 释放 {fmt_bytes(r['freed_bytes'])}（{r['deleted_chunks']} 个区块）",
        f"  保留区块 {r['kept_chunks']} 个，已清理失效登记 {r['pruned_pending']} 条",
    ]))


def cmd_unfinished(args):
    lib = Library(args.root)
    recs = lib.list_unfinished()
    if not recs:
        emit(args, {"unfinished": []}, "（没有未完成恢复）")
        return
    rows = [(r["id"], r["snapshot"], r["state"], r["confirmed_len"], r["size"],
             f"{r['percent']:.1f}%", r["target"]) for r in recs]
    emit(args, {"unfinished": recs},
         table(rows, ("记录", "版本", "状态", "已确认字节", "总字节", "进度", "目标")))


def cmd_status(args):
    lib = Library(args.root)
    versions = lib.list_versions()
    recs = lib.list_unfinished()
    u = lib.usage()
    print(f"库: {lib.root}")
    print(f"占用: 表观 {fmt_bytes(u['size'])} / 实际磁盘 {fmt_bytes(u['disk'])} "
          f"/ {u['files']} 个文件")
    print()
    print("可恢复版本:")
    if versions:
        rows = [(v["name"], fmt_bytes(v["size"]), v["chunks"],
                 v.get("sha256", "")[:16]) for v in versions if "error" not in v]
        for v in versions:
            if "error" in v:
                rows.append((v["name"], "清单损坏", "-", v["error"]))
        print(table(rows, ("版本", "大小", "区块", "SHA-256(前16)")))
    else:
        print("  （无）")
    print()
    print("未完成恢复:")
    if recs:
        rows = [(r["id"], r["snapshot"], r["state"], f"{r['confirmed_len']}/{r['size']}",
                 f"{r['percent']:.1f}%") for r in recs]
        print(table(rows, ("记录", "版本", "状态", "已确认", "进度")))
    else:
        print("  （无）")
    emit(args, {"versions": versions, "unfinished": recs, "usage": u}, "")


def cmd_usage(args):
    lib = Library(args.root)
    paths = [lib.root] + list(args.path or [])
    res = measure(paths)
    rows = []
    for p in paths:
        u = res[p]
        rows.append((p, fmt_bytes(u["size"]), fmt_bytes(u["disk"]), u["files"]))
    u = res["total"]
    rows.append(("合计", fmt_bytes(u["size"]), fmt_bytes(u["disk"]), u["files"]))
    emit(args, res, table(rows, ("路径", "表观大小", "实际磁盘", "文件数")))


# --------------------------------------------------------------------------

def build_parser():
    # Shared options are accepted both before and after the subcommand.
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--root", default=None,
                        help="库目录（默认 ./lib 或 $SNAPSHELF_LIB）")
    common.add_argument("--json", action="store_true", default=None,
                        help="输出 JSON")

    p = argparse.ArgumentParser(
        prog="snapshelf", parents=[common],
        description="本地持久化单轨录音快照库：保存 / 列出版本 / 恢复 / 恢复并退役 / 回收")
    p.add_argument("--version", action="version", version=f"snapshelf {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("init", parents=[common], help="初始化一个新库")
    s.add_argument("--temp-dir", help="库的临时目录（默认 <root>/tmp）")
    s.set_defaults(func=cmd_init)

    s = sub.add_parser("save", parents=[common], help="把一个文件的当前内容保存为新版本")
    s.add_argument("file")
    s.add_argument("--name", help="版本名（默认 vN）")
    s.set_defaults(func=cmd_save)

    s = sub.add_parser("list", parents=[common], help="列出可恢复版本")
    s.set_defaults(func=cmd_list)

    s = sub.add_parser("show", parents=[common], help="显示版本的区块清单")
    s.add_argument("name")
    s.add_argument("--chunks", action="store_true", help="显示全部区块")
    s.set_defaults(func=cmd_show)

    s = sub.add_parser("verify", parents=[common], help="校验版本内容（默认全部版本）")
    s.add_argument("name", nargs="?")
    s.set_defaults(func=cmd_verify)

    s = sub.add_parser("scan", parents=[common], help="校验库中所有区块（含未引用区块）")
    s.set_defaults(func=cmd_scan)

    s = sub.add_parser("restore", parents=[common], help="按版本恢复字节一致的普通文件，保留快照")
    s.add_argument("name")
    s.add_argument("--to", required=True, help="输出文件路径")
    s.set_defaults(func=cmd_restore)

    s = sub.add_parser("start-retire", parents=[common], help="开始恢复并退役：版本移入未完成列表")
    s.add_argument("name")
    s.add_argument("--to", required=True, help="交付文件路径")
    s.set_defaults(func=cmd_start_retire)

    s = sub.add_parser("step", parents=[common],
                       help="推进未完成恢复（每次最多 4 MiB），写盘后回收已确认前缀")
    s.add_argument("--record")
    s.add_argument("--max-bytes", type=int, default=MAX_STEP_BYTES,
                   help="本次最多写出的字节数（上限 4 MiB）")
    s.add_argument("--no-gc", action="store_true", help="本步不回收已确认前缀")
    s.set_defaults(func=cmd_step)

    s = sub.add_parser("finish", parents=[common], help="完整校验交付文件并移除未完成项")
    s.add_argument("--record")
    s.add_argument("--no-gc", action="store_true")
    s.set_defaults(func=cmd_finish)

    s = sub.add_parser("gc", parents=[common], help="回收不再被引用的区块")
    s.set_defaults(func=cmd_gc)

    s = sub.add_parser("unfinished", parents=[common], help="列出未完成恢复")
    s.set_defaults(func=cmd_unfinished)

    s = sub.add_parser("status", parents=[common], help="库概况：版本、未完成恢复、占用")
    s.set_defaults(func=cmd_status)

    s = sub.add_parser("usage", parents=[common], help="统计库（及额外路径）的实际磁盘占用")
    s.add_argument("path", nargs="*", help="附加路径，例如目标文件或临时目录")
    s.set_defaults(func=cmd_usage)

    default_root = os.environ.get("SNAPSHELF_LIB", "./lib")
    for action in sub.choices.values():
        action.set_defaults(root=None, json=None)

    _base_parse = p.parse_args

    def _fill_defaults(argv=None):
        argv = list(sys.argv[1:] if argv is None else argv)
        # Options may appear before or after the subcommand.  Re-apply the
        # last explicit value of each shared option so that the subparser's
        # default never clobbers what came before the subcommand.
        args = _base_parse(argv)
        roots = [argv[i + 1] for i, tok in enumerate(argv[:-1]) if tok == "--root"]
        if roots:
            args.root = roots[-1]
        else:
            args.root = getattr(args, "root", None) or default_root
        if "--json" in argv:
            args.json = True
        elif not hasattr(args, "json") or args.json is None:
            args.json = False
        return args

    p.parse_args = _fill_defaults
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        return args.func(args) or 0
    except CorruptionError as e:
        print(e.render(), file=sys.stderr)
        rc = 3
        if e.progress:
            print("  已可靠落盘的前缀: {confirmed_len}/{size} 字节".format(**e.progress),
                  file=sys.stderr)
        return rc
    except (SnapShelfError, OSError) as e:
        print(f"错误: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
