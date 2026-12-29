# =============================================================================
# 实验 3：UDP socket 文件传输 —— 文件发送端（udpclient.py）
# 姓名：付怡然        学号：251006127
# GitHub 仓库：https://github.com/fy1rrr/-2026
# =============================================================================
#
# 一、程序职责
#
#   本程序是 UDP 文件传输的客户端：
#       - 读取待发送文件，按 1024 字节切块；
#       - 计算文件大小、块数、MD5；
#       - 先发 META 并等待 ACK；
#       - L1：连续发送 DATA，不等待 ACK；
#       - L2：发一块、等 ACK、超时 2 秒重传，直到收到 ACK 才发下一块；
#       - 最后打印发送次数、ACK 数、重传次数和总用时。
#
#   注意：默认目标端口为 9000，是 channel 的端口，不是服务端的 9001。
#   如果要绕过 channel 直接测服务端，可以显式加 --port 9001；
#   但正式实验必须经过 channel，以观察丢包、重复、乱序和时延。
#
# 二、运行方式
#
#   python udpclient.py --mode l2 --file test_50kb.txt
#   python udpclient.py --mode l1 --file test_50kb.txt
#
#   参数：
#       --file    必填，待发送文件；
#       --host    目标 IP，默认 127.0.0.1；
#       --port    目标端口，默认 9000（channel）；
#       --timeout 等待 ACK 的秒数，默认 2.0；
#       --mode    l1 或 l2，默认 l2。
#
# 三、什么是“停等”（stop-and-wait）
#
#   以 L2 为例，假设文件有 3 块：
#
#       client                           server
#         |------- DATA(0) ------------->|
#         |<------ ACK(0) --------------|
#         |------- DATA(1) ------------->|  (ACK(1) 丢失)
#         |       等待 2 秒...           |
#         |------- DATA(1) 重传 -------->|
#         |<------ ACK(1) --------------|
#         |------- DATA(2) ------------->|
#         |<------ ACK(2) --------------|
#
#   同一时刻只允许一个 DATA 在途。这样虽然吞吐率不高，但逻辑最简单，
#   也正好可以观察：丢包时发生超时重传；ACK 丢失时发生重复块；
#   服务端必须“跳过重复块并重发 ACK”，否则文件会变长。
#
# 四、客户端状态与统计口径
#
#   meta_retransmissions : META 等待 ACK 超时的重传次数
#   data_sent_attempts   : DATA 实际发送次数（含重传）
#   data_ack_count       : 收到的 DATA ACK 数，正常应等于 total_chunks
#   retransmissions      : DATA 超时重传次数
#   bytes_sent           : 通过 DATA 发送的字节数（含重传）
#
#   注意：因为使用 UDP，发送成功不代表对方收到；
#   客户端只有收到 ACK 才能确认该块已经被服务端接收。
#   在 L2 中，若最后一块的 ACK 丢失，客户端会重传最后一块；
#   服务端必须仍然能识别它是重复块并再次回 ACK。
#
# 五、日志与排错
#
#   - 每个等待 ACK 的动作都有明确的 timeout；
#   - 收到旧 ACK、非 ACK 包、坏包时只打印并继续等当前 ACK；
#   - 收到 META ACK 后才开始发送数据，避免服务端尚未创建文件；
#   - 每 10 块打印一次进度，便于在报告中摘录块号序列；
#   - 最后用 perf_counter() 统计总耗时。
#
# 六、与协议模块的关系
#
#   protocol.py 负责“怎么打包/拆包”，本文件负责“什么时候发、怎么等、怎么重传”。
#   两者分离后，协议格式只在 protocol.py 中维护，客户端和服务端不会写歪。
#
# =============================================================================
# udpclient.py —— 实验3 UDP 文件发送端（L1 / L2）
#
# L1：DATA 发出去就结束，不等 ACK。
# L2：停等，发一块等 ACK，固定 2 秒超时后重传。
#
# 运行：
#   python udpclient.py --mode l2 --file test_50kb.txt
#
# 注意：
#   默认目标端口 9000 是 channel，不是服务端的 9001。

# 七、源码阅读地图（按一次成功传输的时间顺序）
#
#   (1) 启动阶段
#       main()
#         ├─ argparse 读取 --file / --host / --port / --timeout / --mode
#         ├─ Path(file).resolve() 检查文件存在
#         ├─ filesize = stat().st_size
#         ├─ total_chunks = ceil(filesize / 1024)
#         ├─ md5 = file_md5(source)
#         └─ 打印文件信息、模式、目标地址
#
#   (2) META 握手
#       meta = {filename, filesize, chunk_size, total_chunks, md5, mode}
#       pack_packet(TYPE_META, META_SEQ, json(meta))
#       wait_for_meta_ack()
#         ├─ sendto(meta_packet)
#         ├─ recvfrom(2048)
#         ├─ 收到 ACK(META_SEQ)：握手完成
#         ├─ 收到 ACK 其他序号：打印忽略，继续等
#         └─ 超时：重传 META，retransmissions++
#
#   (3) 数据发送
#       with source.open("rb") as f:
#         for seq in range(total_chunks):
#             chunk = f.read(1024)
#             packet = pack_packet(TYPE_DATA, seq, chunk)
#
#         L1 分支：
#             sendto(packet)
#             data_sent_attempts++
#             不等待 ACK，继续下一块
#
#         L2 分支：
#             while True:
#                 sendto(packet)
#                 data_sent_attempts++
#                 if wait_for_data_ack(seq):
#                     data_ack_count++
#                     break
#                 retransmissions++
#                 打印 [L2 超时]，然后重新发送
#
#   (4) 收尾
#       time.sleep(0.4)  # 等服务端打印完最后一块的日志
#       elapsed = perf_counter() - started_at
#       打印统计和说明
#       finally: sock.close()
#
# 八、为什么要用“发一块等一块”的停等
#
#   如果一次性把 66 块全部灌进 UDP，可能出现：
#       - 发送太快，接收缓冲区溢出，UDP 直接丢包；
#       - 丢了哪一块无法判断，因为没有 ACK；
#       - 收到的块可能重复、乱序，接收端没有序号重组能力；
#       - 最后只能靠 MD5 发现文件坏了，但不知道从哪补。
#
#   停等虽然是“最慢”的可靠方法，但它把问题切成了一个个可观察的回合：
#       - 每一个 DATA 都必须得到 ACK；
#       - 收不到 ACK 就重传同一块；
#       - 接收端可以明确判断重复块；
#       - 在 loss=0 的验收中，正好 66 次 DATA、66 个 ACK、0 重传。
#
#   在 loss=0.05 的实验中，停等还会暴露两个现象：
#       - DATA 丢失：客户端超时后重传，server 最终收到唯一的一份；
#       - ACK 丢失：server 已经写好，客户端仍会重传，server 收到重复块；
#         此时 server 不能再次写文件，只能重发 ACK。
#
# 九、统计数字应该怎么解释
#
#   以 test_50kb.txt（67000 字节）为例：
#       - total_chunks = 66，因为 ceil(67000/1024) = 66；
#       - 最后一块长度 = 67000 - 65*1024 = 440 字节；
#       - loss=0 时：DATA 发送总次数=66，DATA ACK=66，重传=0；
#       - loss=0.05 时：如出现 4 次超时，则 DATA 发送总次数=70，
#         DATA ACK 仍为 66，重传次数=4。
#       - 如果服务端重复块计数为 2，说明有 2 次 ACK 丢失：
#         客户端发了 4 次重传，其中 2 次是数据真丢了，2 次是 ACK 丢了。
#       - DATA ACK 的数量是“客户端收到的 ACK 数”，正常应等于唯一块数；
#         它不是“客户端发出的包数”，也不是“服务端发送的 ACK 数”。
#
# 十、等待 ACK 的实现细节
#
#   wait_for_data_ack(seq) 只接收两类包：
#       1. ACK(seq)  -> 返回 True，当前块完成；
#       2. 其他包     -> 打印后继续等，不改变当前状态。
#
#   为什么不是收到任何 ACK 就前进？
#       因为 channel 可能延迟/乱序，旧 ACK 可能迟到。
#       如果收到 ACK(5) 却把它当成 ACK(6)，客户端会误以为 6 已送达，
#       从而跳过 6，最终导致文件缺块。所以必须严格匹配序号。
#
#   为什么超时后直接重传，而不是发 NACK？
#       本实验只需要最简可靠传输。超时本身就是“没有收到 ACK”的信号；
#       重传同一块后，接收端可以通过 seq<expected 识别重复，
#       不需要引入额外的 NACK 包类型。
#
# 十一、常见运行问题
#
#   1) META 一直超时
#        - 服务端/channel 未启动；
#        - channel 还绑定着旧客户端端口；
#        - channel 绑定 0.0.0.0 时被其他主机的包抢占 client 身份；
#        - 先检查服务端和 channel 的终端输出，再考虑重启。
#
#   2) 传输很慢
#        - 丢包/ACK 丢失会带来 2 秒的固定超时；
#        - 这是停等 + 固定超时的代价，不是程序卡死；
#        - 观察是否持续打印 [L2 超时]，若没有，则通常是正常等待。
#
#   3) 传到一半卡住
#        - 检查服务端是否已经收到该 seq；
#        - 看 channel 是否还在转发；
#        - 看服务端是否被旧会话占住（新的 META 应会重置）；
#        - 最后直接看服务端终端是否有 [L2 DATA] 或 [L2 重复]。
#
#   4) 发送端退出但服务端还没打印
#        - 客户端在发送完后 sleep 0.4 秒，给服务端留出打印时间；
#        - 如果文件很大或机器很慢，可以适当增大；本实验 50KB~100KB 足够。
#
# 十二、与 L1/L2 验收的对应关系
#
#   L1 验收：
#       loss=0，传 test_50kb.txt，server 的 MD5 与源文件一致；
#       客户端输出“DATA ACK=0”，因为 L1 的设计就是不等 ACK。
#
#   L2 验收：
#       loss=0，传 test_50kb.txt，客户端输出：
#           唯一数据块=66，DATA 发送总次数=66，DATA ACK=66，重传=0
#       服务端输出：
#           块数 66/66，字节 67000，重复块 0，MD5 一致。
#
#   L2 丢包观察：
#       把 channel.loss 改成 0.05，观察超时、重传、重复块。
#       如果最后一块 ACK 丢失，服务端会保留已完成 session，
#       收到重复的 seq=65 时只回 ACK，不写文件。
#
# =============================================================================

from __future__ import annotations

import argparse
import json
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


def wait_for_meta_ack(sock: socket, meta_packet: bytes, target: tuple[str, int]) -> int:
    """
    发送 META 并等待 ACK(META_SEQ)。
    返回 META 的重传次数。
    """
    retransmissions = 0

    while True:
        sock.sendto(meta_packet, target)

        try:
            while True:
                reply, _peer = sock.recvfrom(2048)

                try:
                    packet_type, flags, seq, payload = unpack_packet(reply)
                except ValueError as exc:
                    print(f"[忽略] 收到坏包：{exc}", flush=True)
                    continue

                if packet_type == TYPE_ACK and seq == META_SEQ:
                    print("[META] 收到服务端 ACK，可以开始发送", flush=True)
                    return retransmissions

                print(
                    f"[忽略] 等待 META ACK 时收到 "
                    f"{packet_type_name(packet_type)} seq={seq}",
                    flush=True,
                )
        except (TimeoutError, ConnectionResetError):
            retransmissions += 1
            print(f"[META] 等待 ACK 超时，第 {retransmissions} 次重传", flush=True)


def wait_for_data_ack(sock: socket, wanted_seq: int) -> bool:
    """
    等待 ACK(wanted_seq)。

    返回 True：收到了目标 ACK。
    返回 False：超时，或连接被重置。
    收到旧 ACK 或非 ACK 包时，打印后继续等当前 ACK。
    """
    while True:
        try:
            reply, _peer = sock.recvfrom(2048)
        except (TimeoutError, ConnectionResetError):
            return False

        try:
            packet_type, flags, seq, payload = unpack_packet(reply)
        except ValueError as exc:
            print(f"[忽略] 收到坏包：{exc}", flush=True)
            continue

        if packet_type == TYPE_ACK:
            if seq == wanted_seq:
                return True
            print(f"[忽略] 收到旧/其他 ACK({seq})，当前等待 ACK({wanted_seq})", flush=True)
        else:
            print(
                f"[忽略] 等待 ACK({wanted_seq}) 时收到 "
                f"{packet_type_name(packet_type)} seq={seq}",
                flush=True,
            )


def main() -> None:
    parser = argparse.ArgumentParser(description="实验3 UDP 文件发送端")
    parser.add_argument("--file", required=True, help="要发送的文件")
    parser.add_argument("--host", default="127.0.0.1", help="目标地址")
    parser.add_argument("--port", type=int, default=9000, help="目标端口（默认 channel 9000）")
    parser.add_argument("--timeout", type=float, default=2.0, help="等待 ACK 的超时秒数")
    parser.add_argument("--mode", choices=("l1", "l2"), default="l2", help="发送模式")
    args = parser.parse_args()

    source = Path(args.file).expanduser().resolve()
    if not source.is_file():
        print(f"文件不存在：{source}", flush=True)
        sys.exit(1)

    filesize = source.stat().st_size
    if filesize == 0:
        print("测试文件不能为空", flush=True)
        sys.exit(1)

    total_chunks = (filesize + CHUNK_SIZE - 1) // CHUNK_SIZE
    md5 = file_md5(source)

    print("=" * 64, flush=True)
    print(f"[{args.mode.upper()}] 发送文件：{source}", flush=True)
    print(
        f"[{args.mode.upper()}] 大小={filesize} 字节，块大小={CHUNK_SIZE}，"
        f"总块数={total_chunks}，MD5={md5}",
        flush=True,
    )
    print(f"[{args.mode.upper()}] 目标：{args.host}:{args.port}（应经过 channel 的 9000）", flush=True)
    print("=" * 64, flush=True)

    meta = {
        "filename": source.name,
        "filesize": filesize,
        "chunk_size": CHUNK_SIZE,
        "total_chunks": total_chunks,
        "md5": md5,
        "mode": args.mode,
    }
    meta_payload = json.dumps(meta, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    meta_packet = pack_packet(TYPE_META, META_SEQ, meta_payload)

    sock = socket(AF_INET, SOCK_DGRAM)
    sock.settimeout(args.timeout)
    target = (args.host, args.port)

    started_at = time.perf_counter()
    meta_retransmissions = 0
    data_sent_attempts = 0
    data_ack_count = 0
    retransmissions = 0
    bytes_sent = 0

    try:
        meta_retransmissions = wait_for_meta_ack(sock, meta_packet, target)

        with source.open("rb") as f:
            for seq in range(total_chunks):
                chunk = f.read(CHUNK_SIZE)
                if not chunk:
                    raise RuntimeError("文件在发送过程中意外变短了")

                if args.mode == "l1":
                    # L1：发出去就走，不等 ACK。
                    sock.sendto(pack_packet(TYPE_DATA, seq, chunk), target)
                    data_sent_attempts += 1
                    bytes_sent += len(chunk)

                    if seq % 10 == 0 or seq == total_chunks - 1:
                        print(
                            f"[L1 DATA] seq={seq:5d} len={len(chunk):4d} "
                            f"已发送 {seq + 1}/{total_chunks}",
                            flush=True,
                        )

                else:
                    # L2：停止-等待，必须等到 ACK(seq) 才发下一块。
                    packet = pack_packet(TYPE_DATA, seq, chunk)

                    while True:
                        sock.sendto(packet, target)
                        data_sent_attempts += 1
                        bytes_sent += len(chunk)

                        if wait_for_data_ack(sock, seq):
                            data_ack_count += 1
                            break

                        retransmissions += 1
                        print(
                            f"[L2 超时] seq={seq} 等待 ACK 超过 "
                            f"{args.timeout:.1f} 秒，第 {retransmissions} 次重传",
                            flush=True,
                        )

                    if seq % 10 == 0 or seq == total_chunks - 1:
                        print(
                            f"[L2 DATA] seq={seq:5d} 已确认，"
                            f"ACK 数={data_ack_count}/{total_chunks}",
                            flush=True,
                        )

        # 给服务端最后打印 MD5 留一点时间。
        time.sleep(0.4)
        elapsed = time.perf_counter() - started_at

        print("-" * 64, flush=True)
        if args.mode == "l1":
            print(
                f"[L1 统计] 数据块发送={data_sent_attempts}，"
                f"META 重传={meta_retransmissions}，"
                f"DATA ACK=0，用时={elapsed:.3f} 秒",
                flush=True,
            )
            print("[L1 说明] 本模式 DATA 没有 ACK，丢包时服务端可能收不齐。", flush=True)
        else:
            print(
                f"[L2 统计] 唯一数据块={total_chunks}，"
                f"DATA 发送总次数={data_sent_attempts}，"
                f"DATA ACK={data_ack_count}，重传次数={retransmissions}，"
                f"META 重传={meta_retransmissions}，用时={elapsed:.3f} 秒",
                flush=True,
            )
            print("[L2 说明] 固定 2 秒超时；ACK 丢失时同一块会被重传。", flush=True)

    except KeyboardInterrupt:
        print("\n发送端被手动停止", flush=True)
    finally:
        sock.close()


if __name__ == "__main__":
    main()