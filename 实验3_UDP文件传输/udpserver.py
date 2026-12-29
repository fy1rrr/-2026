# =============================================================================
# 实验 3：UDP socket 文件传输 —— 文件接收端（udpserver.py）
# 姓名：付怡然        学号：251006127
# GitHub 仓库：https://github.com/fy1rrr/-2026
# =============================================================================
#
# 一、程序职责
#
#   本程序是 UDP 文件传输的服务端：
#       - 监听 127.0.0.1:9001；
#       - 接收 META，创建输出文件，回复 META ACK；
#       - 接收 DATA 块，重组为完整文件；
#       - 收齐后计算 MD5，与客户端声明值比较；
#       - 在 L2 下对每个 DATA 回复 ACK，处理重复块和最后一块 ACK 丢失。
#
#   数据流：
#       client -> channel(9000) -> udpserver(9001)
#       server 的回包 -> channel -> client
#
#   注意本程序不能直接面向公网：命令默认只绑定 127.0.0.1。
#   实验的 channel 也只监听 127.0.0.1，避免外部主机的数据包抢占客户端身份。
#
# 二、运行方式
#
#   python udpserver.py --out received_l2
#
#   说明：
#       --out 指定接收文件的保存目录；目录不存在时自动创建。
#       建议先启动本程序，再启动 channel，最后启动 udpclient。
#
# 三、L1 与 L2 的行为差异
#
#   L1（先跑通，不管丢包）：
#       - 只对 META 回 ACK；
#       - 收到 DATA 就按“到达顺序”写入；
#       - 不看块号，不重传，不处理重复；
#       - 只适合 loss=0 的验收场景。
#
#   L2（可靠一点）：
#       - 每个 DATA 都回 ACK(seq)；
#       - server 维护 next_expected，表示下一个应该收到的块号；
#       - seq == next_expected：写入文件、next_expected++、回 ACK；
#       - seq < next_expected：重复块，不写文件，只重发 ACK；
#       - seq > next_expected：严格停等下不应该出现，记录后不写入。
#
# 四、为什么服务器要保留“已完成”的会话
#
#   考虑最后一块的 ACK 丢失：
#       1. server 收到最后一块并写入，回 ACK(65)；
#       2. ACK(65) 在 channel 中丢失；
#       3. client 等满 2 秒，重传 DATA(65)；
#       4. 如果 server 此时立刻清空 session，就会把重传当成“无会话”丢弃，
#          client 会无限等待；即使重新 ACK，也可能因没有文件对象而出错。
#   因此 server 在收满后：
#       - 关闭文件、完成 MD5 检查；
#       - 保留 session（session["completed"]=True）；
#       - 后续收到 seq < total_chunks 的重复 DATA 时，只回 ACK，不写文件；
#       - 直到收到新的 META 才开启下一轮传输。
#
# 五、文件校验
#
#   META 中有 filesize、total_chunks、md5。server 还会检查：
#       - total_chunks 必须等于 ceil(filesize / chunk_size)；
#       - chunk_size 必须等于 1024；
#       - md5 必须是 32 位十六进制；
#       - filename 去掉目录部分，防止路径穿越。
#   收完后用实际文件重新计算 MD5 并与 META 比较，只有两者同时相等才通过。
#
# 六、Windows 上的两个实际细节
#
#   1) UDP 没有连接，但给对方已关闭的端口发包后，下一次 recvfrom 可能收到
#      ICMP 端口不可达，Windows 会抛 ConnectionResetError（WinError 10054）。
#      本程序捕获它并继续等待，避免一次探测包让服务端退出。
#   2) 日志使用 flush=True，保证在 VS Code 终端里及时看到进度，
#      也方便把输出重定向到文件做报告截图。
#
# 七、函数说明
#
#   safe_filename()  清洗文件名，防止 ../../ 路径穿越
#   parse_meta()     解析并校验 META JSON
#   finish_session() 关闭文件、统计、比较 MD5
#   main()           绑定端口，进入收包主循环
#
# =============================================================================
# udpserver.py —— 实验3 UDP 文件接收端（L1 / L2）
#
# L1：DATA 不确认，按到达顺序写文件。
# L2：每个 DATA 都回 ACK；
#     只接受当前 expected_seq；
#     seq 小于 expected_seq 说明是重复块，跳过写入，只重发 ACK；
#     收完最后一块后保留会话，处理“最后一块 ACK 丢失”的情况。
#
# 运行：
#   python udpserver.py --out received_l2

# 八、源码阅读地图（按一次成功传输的时间顺序）
#
#   (1) 启动阶段
#       main()
#         ├─ argparse 读取 --host / --port / --out
#         ├─ Path(out).mkdir(parents=True, exist_ok=True)
#         ├─ socket(AF_INET, SOCK_DGRAM)
#         ├─ socket.bind((host, port))
#         └─ 打印“UDP 接收端已启动 ... 等待 META ...”
#
#   (2) 第一次收包：META
#       main() 的 while True
#         ├─ recvfrom(2048) 得到一个完整 UDP 数据报
#         ├─ unpack_packet() 拆出 type/flags/seq/payload
#         └─ packet_type == TYPE_META
#              ├─ parse_meta(payload) 检查字段和数值
#              ├─ 如果上一轮 session 还没完成，先 finish_session(false)
#              ├─ out_dir / filename 打开 "wb" 文件
#              ├─ 建立 session 字典，保存文件名、大小、块数、MD5、文件对象
#              ├─ 打印 [META] 行
#              └─ sendto(ACK(META_SEQ)) 告诉客户端“可以开始发数据”
#
#   (3) 数据阶段：DATA
#       main() 的 while True
#         ├─ recvfrom(2048) 得到 DATA
#         ├─ 检查 session 是否存在
#         ├─ 检查 payload 长度不超过 1024
#         ├─ session["mode"] == "l1" 走 L1 分支
#         │    ├─ 不检查 seq
#         │    ├─ 直接 file.write(payload)
#         │    ├─ received_count++
#         │    └─ 到达 total_chunks 时 finish_session(true)，然后 session=None
#         └─ session["mode"] == "l2" 走 L2 分支
#              ├─ expected = session["next_expected"]
#              ├─ seq < expected：重复块
#              │    ├─ duplicate_count++
#              │    ├─ 不写文件
#              │    ├─ 重发 ACK(seq)
#              │    └─ continue
#              ├─ seq > expected：异常乱序
#              │    ├─ 打印 [L2 乱序]
#              │    ├─ 不写文件、不 ACK
#              │    └─ continue
#              └─ seq == expected：正常块
#                   ├─ file.write(payload)
#                   ├─ received_count++ / next_expected++
#                   ├─ sendto(ACK(seq))
#                   └─ 收满时 finish_session(true)，但保留 session 对象
#
#   (4) 结束阶段
#       finish_session(session, completed)
#         ├─ 关闭文件
#         ├─ 计算实际文件的大小和 MD5
#         ├─ 打印块数、字节数、重复块数、ACK 发送次数
#         ├─ 比较 filesize 和 MD5
#         ├─ 打印 [L2 验收] 通过/不通过
#         └─ session["completed"] = True
#
# 九、关键变量和不变式
#
#   session["next_expected"]
#       含义：下一个应该写入的块号。
#       不变式：0 <= next_expected <= total_chunks。
#       每成功写入一个 seq==next_expected 的块后 +1。
#
#   session["received_count"]
#       含义：已经写入文件的块数。
#       在 L2 的正常情况下，它始终等于 next_expected；
#       在 L1 中它只按到达顺序计数，因此表示“收到了多少块”，不保证不缺号。
#
#   session["duplicate_count"]
#       含义：收到的、seq 小于 next_expected 的重复块数量。
#       它们只触发重发 ACK，不写文件。
#       在真实测试中，这个数字可以证明服务端确实“跳过”了重复块。
#
#   session["ack_sent"]
#       含义：服务端实际发送的 ACK 数量（包含重复块的 ACK）。
#       正常 loss=0 时应等于 total_chunks；
#       若客户端因 ACK 丢失重传某些块，它会大于 total_chunks。
#       例如 L2 丢包测试中收到 66 个唯一块、重传 4 次，
#       服务端最终打印 DATA ACK 已发 68，差额 2 正好对应两个重复块。
#
#   session["file"]
#       打开模式为 "wb"，是二进制写，不是文本写。
#       因此既能收 txt，也能收 png、zip、mp3 等任意二进制文件。
#
# 十、L1 与 L2 的测试命令
#
#   测试 L1：
#       python udpserver.py --out received_l1
#       python channel.py
#       python udpclient.py --mode l1 --file test_50kb.txt
#
#   测试 L2（loss=0，验收）：
#       python udpserver.py --out received_l2
#       python channel.py
#       python udpclient.py --mode l2 --file test_50kb.txt
#
#   测试 L2（loss=0.05，观察丢包）：
#       先修改 channel.py：loss = 0.05, reorder = 0.0, dup = 0.0
#       重启 channel，再运行客户端。
#
#   测试 L2（reorder=0.2，观察乱序）：
#       修改 channel.py：loss = 0.0 或 0.05, reorder = 0.2, dup = 0.0
#       重启 channel；每次换客户端后都必须重启 channel。
#
# 十一、常见故障排查
#
#   1) 客户端一直打印 [META] 等待 ACK 超时
#        - 服务端没启动：9001 没人监听；
#        - channel 没启动：9000 没人转发；
#        - channel 还是旧进程：它记着旧客户端端口；
#        - channel 被其他主机的包抢了 client 身份：
#          检查 channel 启动日志中的 client 地址是不是 127.0.0.1。
#        - 本程序已把 channel 绑定为 127.0.0.1，避免外部主机抢占。
#
#   2) 服务端打印 [坏包] payload 长度不一致
#        - 说明收到的 UDP 数据报头部与 payload 对不上；
#        - 可能是旧进程/外部程序发来的非本协议包；
#        - 本程序会丢弃它并继续，不会退出；
#        - 如果本机客户端持续产生此错误，应检查 protocol.py 是否一致。
#
#   3) 服务端报“绑定失败”
#        - 9001 被旧 udpserver.py 或 echo.py 占用；
#        - 用 Get-NetUDPEndpoint 或 netstat 查出 PID，终止旧进程；
#        - 不要同时开两个服务端。
#
#   4) 收完后 MD5 不一致
#        - 检查 L2 是否把重复块又写了一遍；
#        - 检查客户端是否按 1024 字节切块；
#        - 检查是否用文本模式读写（本程序一律用 "rb"/"wb"）；
#        - 检查文件是否被其他程序同时修改；
#        - 检查最后一块长度是否为剩余字节数。
#
#   5) 最后一块 ACK 丢失时客户端卡住
#        - 服务端必须在收满后保留 session；
#        - 收到重复的最后一块时，必须重新发 ACK，但不能再写文件；
#        - 本程序中 next_expected 已经等于 total_chunks，
#          因此 seq=total_chunks-1 会走 seq < expected 的重复分支。
#
# 十二、设计取舍说明
#
#   本实验选择了最朴素的停止-等待（stop-and-wait）：
#       - 优点：最少的变量、最清晰的时序、容易观察丢包/重传/重复；
#       - 缺点：每一块都要等一个 RTT，吞吐率低；2 秒固定超时在真实网络中
#         可能过短或过长；窗口为 1，不能容忍乱序到达；
#       - 升级方向：流水线/滑动窗口、累计 ACK、乱序缓存、
#         自适应超时（RTO）、NACK、快速重传等。
#
#   对于本实验的验收（50KB 文本、loss=0、停等、MD5 一致）来说，
#   停止-等待已经完全满足要求，并且能把“ACK 丢失导致重复块”这一核心现象
#   暴露得很清楚。更复杂的窗口协议留作后续课程设计或选做 L5 的扩展。
#
# =============================================================================

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from socket import AF_INET, SOCK_DGRAM, socket

from protocol import (
    CHUNK_SIZE,
    META_SEQ,
    TYPE_ACK,
    TYPE_DATA,
    TYPE_META,
    file_md5,
    pack_packet,
    packet_type_name,
    unpack_packet,
)


def safe_filename(raw_name: object) -> str | None:
    """
    只保留文件名本身，防止客户端传 ../../xxx 这样的路径。
    """
    if not isinstance(raw_name, str):
        return None
    name = os.path.basename(raw_name.replace("\\", "/"))
    if name in ("", ".", ".."):
        return None
    return name


def parse_meta(payload: bytes) -> dict:
    """
    解析并校验 META 的 JSON 内容。
    """
    try:
        meta = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"META payload 不是合法 UTF-8 JSON：{exc}") from exc

    if not isinstance(meta, dict):
        raise ValueError("META payload 必须是 JSON 对象")

    required = ("filename", "filesize", "chunk_size", "total_chunks", "md5")
    missing = [key for key in required if key not in meta]
    if missing:
        raise ValueError(f"META 缺少字段：{missing}")

    filename = safe_filename(meta["filename"])
    if filename is None:
        raise ValueError("META.filename 不合法")

    try:
        filesize = int(meta["filesize"])
        chunk_size = int(meta["chunk_size"])
        total_chunks = int(meta["total_chunks"])
    except (TypeError, ValueError) as exc:
        raise ValueError("META 的文件大小/块数字段不是整数") from exc

    md5 = str(meta["md5"]).lower()
    mode = str(meta.get("mode", "l1")).lower()

    if filesize <= 0:
        raise ValueError("测试文件必须非空")
    if chunk_size != CHUNK_SIZE:
        raise ValueError(f"本实验固定块大小为 {CHUNK_SIZE}，收到 {chunk_size}")

    expected_chunks = (filesize + chunk_size - 1) // chunk_size
    if total_chunks != expected_chunks:
        raise ValueError(
            f"total_chunks 不匹配：{filesize} 字节按 {chunk_size} 字节切块"
            f"应为 {expected_chunks} 块，收到 {total_chunks}"
        )

    if len(md5) != 32 or any(ch not in "0123456789abcdef" for ch in md5):
        raise ValueError("META.md5 不是 32 位十六进制字符串")
    if mode not in ("l1", "l2"):
        raise ValueError(f"不支持的 mode={mode}")

    return {
        "filename": filename,
        "filesize": filesize,
        "chunk_size": chunk_size,
        "total_chunks": total_chunks,
        "md5": md5,
        "mode": mode,
    }


def finish_session(session: dict, completed: bool) -> None:
    """
    关闭文件并打印最终结果。

    completed=True：
        已经收满 total_chunks。
    completed=False：
        会话被新 META 打断，或服务端被停止。
    """
    file_obj = session["file"]
    if not file_obj.closed:
        file_obj.close()

    session["completed"] = True

    path: Path = session["path"]
    actual_size = path.stat().st_size if path.exists() else 0
    actual_md5 = file_md5(path) if path.exists() else ""
    elapsed = time.perf_counter() - session["started_at"]
    label = session["mode"].upper()

    if not completed:
        print(
            f"[{label} 中止] {path.name}: 收到 "
            f"{session['received_count']}/{session['total_chunks']} 块，文件未完成",
            flush=True,
        )
        return

    print("-" * 64, flush=True)
    print(f"[{label} 完成] 文件：{path.resolve()}", flush=True)
    print(
        f"[{label} 完成] 块数：{session['received_count']}/"
        f"{session['total_chunks']}，字节：{actual_size}，"
        f"重复块：{session['duplicate_count']}，DATA ACK 已发：{session['ack_sent']}",
        flush=True,
    )
    print(f"[{label} 校验] 客户端声明 MD5：{session['md5']}", flush=True)
    print(f"[{label} 校验] 服务端计算 MD5：{actual_md5}", flush=True)

    if actual_size == session["filesize"] and actual_md5 == session["md5"]:
        print(f"[{label} 验收] MD5 和文件大小一致，通过，用时 {elapsed:.3f} 秒", flush=True)
    else:
        print(f"[{label} 验收] MD5 或文件大小不一致，不通过", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="实验3 UDP 文件接收端")
    parser.add_argument("--host", default="127.0.0.1", help="监听地址")
    parser.add_argument("--port", type=int, default=9001, help="监听端口")
    parser.add_argument("--out", default="received", help="接收文件保存目录")
    args = parser.parse_args()

    out_dir = Path(args.out)
    try:
        out_dir.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        print(f"创建输出目录失败：{exc}", flush=True)
        sys.exit(1)

    sock = socket(AF_INET, SOCK_DGRAM)
    try:
        sock.bind((args.host, args.port))
    except OSError as exc:
        print(f"绑定 {args.host}:{args.port} 失败：{exc}", flush=True)
        print("请检查 9001 是否被旧服务端占用。", flush=True)
        sock.close()
        sys.exit(1)

    print(f"UDP 接收端已启动，监听 {args.host}:{args.port}", flush=True)
    print(f"输出目录：{out_dir.resolve()}", flush=True)
    print("等待 META ...", flush=True)

    session: dict | None = None

    try:
        while True:
            try:
                datagram, peer = sock.recvfrom(2048)
            except ConnectionResetError:
                print("[提示] 收到 ICMP 端口不可达，继续等待", flush=True)
                continue

            try:
                packet_type, flags, seq, payload = unpack_packet(datagram)
            except ValueError as exc:
                print(f"[坏包] {exc}", flush=True)
                continue

            # ---------------- META ----------------
            if packet_type == TYPE_META:
                try:
                    meta = parse_meta(payload)
                except ValueError as exc:
                    print(f"[META 错误] {exc}", flush=True)
                    continue

                # 旧会话如果还没完成，先结束。
                # 已完成的旧会话已经关闭文件，不再打印“中止”。
                if session is not None and not session["completed"]:
                    finish_session(session, False)

                path = out_dir / meta["filename"]
                file_obj = path.open("wb")
                session = {
                    **meta,
                    "path": path,
                    "file": file_obj,
                    "received_count": 0,
                    "received_bytes": 0,
                    "next_expected": 0,
                    "duplicate_count": 0,
                    "ack_sent": 0,
                    "completed": False,
                    "started_at": time.perf_counter(),
                }

                print(
                    f"[META] 模式={meta['mode'].upper()}，文件={meta['filename']}，"
                    f"大小={meta['filesize']}，块数={meta['total_chunks']}，"
                    f"块大小={meta['chunk_size']}",
                    flush=True,
                )
                print(f"[META] 输出文件：{path.resolve()}", flush=True)

                # 服务端准备好文件后，回复 META 的 ACK。
                sock.sendto(pack_packet(TYPE_ACK, META_SEQ), peer)

            # ---------------- DATA ----------------
            elif packet_type == TYPE_DATA:
                if session is None:
                    print("[DATA] 还没有 META，忽略这个数据块", flush=True)
                    continue

                if len(payload) > CHUNK_SIZE:
                    print(f"[DATA] 块太长：{len(payload)} 字节，忽略", flush=True)
                    continue

                # ---------- L1：按到达顺序直接写 ----------
                if session["mode"] == "l1":
                    session["file"].write(payload)
                    session["received_count"] += 1
                    session["received_bytes"] += len(payload)
                    print(
                        f"[L1 DATA] seq={seq:5d} len={len(payload):4d} "
                        f"到达 {session['received_count']}/{session['total_chunks']}",
                        flush=True,
                    )
                    if session["received_count"] >= session["total_chunks"]:
                        finish_session(session, True)
                        session = None
                    continue

                # ---------- L2：停止-等待 ----------
                expected = session["next_expected"]

                # 1）旧块重复到达：
                #    说明客户端没收到 ACK，重传了。
                #    不能再次写文件，否则文件会变长、MD5 错误。
                #    只需重新发一次 ACK，让客户端继续。
                if seq < expected:
                    session["duplicate_count"] += 1
                    print(
                        f"[L2 重复] seq={seq} 已写过，跳过写入，"
                        f"重发 ACK({seq})；重复累计={session['duplicate_count']}",
                        flush=True,
                    )
                    sock.sendto(pack_packet(TYPE_ACK, seq), peer)
                    session["ack_sent"] += 1
                    continue

                # 2）块号比期望值大：
                #    严格停等下不应该出现。出现就说明发送方违反协议，
                #    或者前面的块没有到达。不写入、不 ACK，避免产生空洞。
                if seq > expected:
                    print(
                        f"[L2 乱序] 收到 seq={seq}，但期望 {expected}；"
                        "不写入、不 ACK",
                        flush=True,
                    )
                    continue

                # 3）正好是下一个块：写入，更新状态，回 ACK。
                session["file"].write(payload)
                session["received_count"] += 1
                session["received_bytes"] += len(payload)
                session["next_expected"] += 1

                sock.sendto(pack_packet(TYPE_ACK, seq), peer)
                session["ack_sent"] += 1

                print(
                    f"[L2 DATA] seq={seq:5d} len={len(payload):4d} "
                    f"写入 {session['received_count']}/{session['total_chunks']}，"
                    f"已回 ACK({seq})",
                    flush=True,
                )

                if session["next_expected"] >= session["total_chunks"]:
                    # 注意：这里不把 session 设为 None。
                    # 最后一块的 ACK 可能丢失，client 会重传最后一块；
                    # 服务端要保留已完成状态，继续回 ACK，但不能再写文件。
                    finish_session(session, True)

            elif packet_type == TYPE_ACK:
                print(f"[ACK] 服务端收到 ACK，seq={seq}", flush=True)

            else:
                print(
                    f"[未知包] {packet_type_name(packet_type)} seq={seq}",
                    flush=True,
                )

    except KeyboardInterrupt:
        print("\n接收端被手动停止", flush=True)
    finally:
        if session is not None and not session["completed"]:
            finish_session(session, False)
        sock.close()


if __name__ == "__main__":
    main()