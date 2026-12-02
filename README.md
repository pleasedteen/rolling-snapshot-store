# SnapShelf — 本地持久化单轨录音快照库

SnapShelf 把一条（音频）轨道的多个版本存进一个本地目录。版本之间自动
去重：局部修改后再保存，只额外占用被改动的字节；旧版本始终可以逐字节
恢复。库是普通目录，进程退出后重新打开即可继续使用。

除普通恢复外，还提供**恢复并退役**模式：把所选版本从可恢复列表移入
「未完成恢复」列表，分成每次最多 4 MiB 的小步写出目标文件，报告已可靠
落盘的连续前缀，并随着进度回收库内已确认前缀独占的载荷。进程随时可以
被中止，重开库后从未完成项继续即可。完整校验通过后交付一个可直接打开
的普通文件，未完成项随之移除。

## 目录

```
snapshelf/            库实现
  chunking.py         内容定义分块 + 摘要
  storage.py          库本体：版本清单、区块存储、恢复、退役、回收、加锁
  cli.py              命令行
demo/run.py           自带数据的演示与自检（生成可读报告，支持 --json）
tools/make_fixture.py 测试夹具生成器（夹具已随仓库附带）
testdata/fixture.bin  64 MiB 夹具：不可压缩、无重复内容
run_tests.sh          一条命令跑完整本地测试
```

## 启动与使用

只需要 Python 3.9+，无第三方依赖，无需任何外部服务。

```bash
# 1. 初始化库（默认放在 ./lib，也可用 --root 或 $SNAPSHELF_LIB）
python3 -m snapshelf init --root ./lib

# 2. 保存一个版本（默认命名为 vN，也可 --name）
python3 -m snapshelf save --root ./lib take-raw.wav

# 3. 列出版本
python3 -m snapshelf list --root ./lib
python3 -m snapshelf show --root ./lib v1          # 区块清单
python3 -m snapshelf show --root ./lib v1 --chunks # 全部区块

# 4. 普通恢复：输出逐字节一致的普通文件，快照保留
python3 -m snapshelf restore --root ./lib v1 --to ./out/take-raw.wav

# 5. 校验：所有版本，或单个版本；scan 会连未被引用的区块一起验
python3 -m snapshelf verify --root ./lib
python3 -m snapshelf scan  --root ./lib

# 6. 回收：删除不再被任何版本或未完成恢复引用的区块
python3 -m snapshelf gc --root ./lib

# 7. 库概况与磁盘占用（可附带目标文件、临时目录一起统计）
python3 -m snapshelf status --root ./lib
python3 -m snapshelf usage  --root ./lib ./out/take-raw.wav

# 8. 推进直到完成：finish 会校验尚未确认的尾部，所以不要提前调用
until python3 -m snapshelf step --root ./lib
do :; done
python3 -m snapshelf finish --root ./lib
```

`finish` 只有在最后一段也写出后才成功；提前调用会明确报告已确认的字节
数而不会删除未完成项。`step` 对已是 100% 但尚未交付的记录会直接返回
「已全部写出」，因此上面的循环不会空转。

`--root` 与 `--json` 放在子命令前后都可以。所有命令都支持 `--json`，
便于脚本消费。

## 恢复并退役

```bash
# 版本进入未完成恢复列表，目标文件以空文件建立
python3 -m snapshelf start-retire --root ./lib v1 --to ./out/take-raw.wav

# 查看未完成项（id、版本、已确认字节、进度）
python3 -m snapshelf unfinished --root ./lib

# 每次推进最多 4 MiB；默认在写盘确认后回收已确认前缀
python3 -m snapshelf step --root ./lib
python3 -m snapshelf step --root ./lib --record rec-xxxxxxxx

# 全程完整校验后交付，并移除未完成项
python3 -m snapshelf finish --root ./lib
```

`step` 的报告包含本次写入字节数和**已可靠落盘的连续前缀长度**。写出
顺序是：写目标文件 → `fsync` → 更新记录 → 回收。因此任何时刻被中止
都只会退回一个未确认的切片，不会出现「记录说已确认但目标没落盘」：

* 中止在 fsync 之前 → 重启后从上次确认处重写该切片；
* 中止在记录更新之后 → 前缀已持久，直接接着写；
* 目标文件尾部若有残留垃圾（例如被别的写入者追加），下次推进时会先
  截断到已确认长度。

暂停期间其他进程可以自由 `save` 和 `gc`。保存会先登记「即将引用的区
块」再写载荷，回收在独占锁内按「版本清单 ∪ 未完成恢复的未确认后缀 ∪
存活保存登记」计算可达集，因此重叠执行也正确。

## 损坏处理

每个区块以 SHA-256 命名、按 SHA-256 校验；每个版本另有「区块树摘要」
和整文件摘要。恢复时逐块校验：

```
数据损坏（恢复 v2）
  版本 v2: 字节 41097922..42058026 (长度 960104), 区块 95053c954a6f7c6a…, 原因 content
```

报出受影响**版本**与**字节区段**，退出码 3；失败时不会留下半个目标
文件。未被损坏内容引用的版本照常恢复。退役模式中发现损坏时，会先报告
**已可靠落盘的前缀长度**，坏区段之后的版本内容保持未完成状态。

## 存储模型

* **内容定义分块**：在「连续 5 字节都落在 `0x00`–`0x0f`」处切分（对随
  机音频约每 1 MiB 一次），最短 256 KiB、最长 4 MiB。切点只取决于内容，
  所以插入/删除几百字节只会改变包含它的那一个区块，其余区块边界完全
  复原并复用。旧实现用「按固定步长采样滚动哈希」在插入后会整体失步，
  已废弃。
* **区块存储**：`chunks/<前2位>/<sha256>.chunk`，内容原样保存，不压缩
  （录音本来就是不可压缩的；压缩只会增加 CPU 和临时空间）。
* **版本清单**：`snapshots/<name>.json`，含偏移/长度/区块摘要、区块树
  摘要和整文件摘要，写入是「临时文件 + fsync + rename + fsync 目录」。
* **未完成恢复**：`staging/<id>.json`；保存中的登记：`pending/<id>.json`。
* 所有元数据都原子替换；区块一经写入即不可变，多进程共享安全。

磁盘占用按 `st_blocks`（实际分配块）统计，而不是表观大小。

## 空间预算（72 MiB）

单版本 64 MiB、夹具不可压缩时，退役流程的峰值出现在任意时刻：

```
库内剩余载荷 + 目标文件已写长度 + 临时文件
```

`step` 每步最多写 4 MiB，写盘成功后立即回收该前缀独占的区块，因此两者
之和始终约等于 64 MiB；临时文件只用于元数据的原子替换（几百字节）。
演示中实测峰值 **64.11 MiB**，预算 72 MiB。

库自己产生的临时数据都放在库内（`<root>/tmp`），便于一起计量；建库时
可用 `init --temp-dir /大容量卷/xxx` 另行指定，路径记录在 `format.json`
中，后续过程自动沿用。

## 测试

```bash
./run_tests.sh
```

约 12 秒完成（限 80 秒），用自带夹具，不需要外部服务。依次验证：

1. 保存、列出版本、**重新打开库**、逐字节恢复；
2. 局部修改再保存只占新增空间，两版都能恢复；
3. 损坏检测：报出版本与字节区段，干净版本仍可恢复；
4. 逐段恢复并回收：每步 ≤ 4 MiB，打印空间占用并断言峰值 ≤ 72 MiB；
5. `SIGKILL` 中止后重开库、保留已确认前缀、续跑并交付；
6. 其他进程并发 `save` 与 `gc` 与进行中的退役重叠。

演示需要一个约 600 MiB 的临时工作区（默认在 `demo/` 下，结束即删；
`--workdir` 或环境变量 `WORKDIR` 可指定别的卷）。空间不足时会直接
说明所需大小而不是跑到一半失败；`--json` 输出机器可读结果。

## 库格式兼容性

`format.json` 记录 `format: 1`。区块以内容摘要命名，清单自描述，工具在
打开库时校验清单完整性；格式变化时提升版本号并拒绝打开旧库，而不是
静默误读。
