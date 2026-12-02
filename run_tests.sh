#!/usr/bin/env bash
# One-command local test run for SnapShelf.  Uses only the bundled fixture;
# no external services are needed.
#
#   ./run_tests.sh                 # run the demo
#   ./run_tests.sh --verbose       # also print the generated fixture digest
#   WORKDIR=/big/volume ./run_tests.sh
#
# The demo needs ~600 MiB of scratch space under the project directory
# (override with WORKDIR or --workdir) and finishes in well under 80 s.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

PYTHON="${PYTHON:-python3}"
FIXTURE="testdata/fixture.bin"

if [[ ! -f "$FIXTURE" ]]; then
  echo "== 生成 64 MiB 测试夹具 =="
  "$PYTHON" tools/make_fixture.py --out "$FIXTURE"
fi

if [[ "${1:-}" == "--verbose" ]]; then
  echo "== 夹具 =="
  "$PYTHON" - "$FIXTURE" <<'PY'
import hashlib, os, sys, zlib
p = sys.argv[1]
h = hashlib.sha256()
blocks = set()
dup = 0
with open(p, "rb") as f:
    for b in iter(lambda: f.read(1 << 20), b""):
        h.update(b)
        for i in range(0, len(b), 32):
            key = b[i:i + 32]
            if key in blocks:
                dup += 1
            blocks.add(key)
st = os.stat(p)
data = open(p, "rb").read()
ratio = 100.0 * len(zlib.compress(data, 6)) / max(1, len(data))
print(f"  {p}: {st.st_size} 字节, 实际磁盘 {st.st_blocks * 512} 字节")
print(f"  sha256 {h.hexdigest()}")
print(f"  32 字节块重复 {dup} 个；zlib 压缩后为原大小 {ratio:.2f}%")
PY
  shift
fi

ARGS=("$@")
if [[ -n "${WORKDIR:-}" && ${#ARGS[@]} -eq 0 ]]; then
  ARGS=(--workdir "$WORKDIR")
fi

echo "== SnapShelf 演示（自带数据，无需外部服务）=="
exec "$PYTHON" demo/run.py "${ARGS[@]}"
