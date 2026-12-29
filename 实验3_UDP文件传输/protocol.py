# =============================================================================
# 实验 3：UDP socket 文件传输 —— 公共协议模块
# 姓名：付怡然        学号：251006127
# GitHub 仓库：https://github.com/fy1rrr/-2026
# =============================================================================
#
# 一、这个文件在整个实验中的位置
#
#   +----------+    META / DATA / ACK    +---------+    META / DATA / ACK    +----------+
#   |  client  | <---------------------> | channel | <---------------------> |  server  |
#   |  udpclient.py                    | 9000    |                         | 9001     |
#   +----------+                        +---------+                         +----------+
#
#   client 和 server 必须使用完全相同的包头、字段顺序、字段长度和字节序。
#   如果两边各自手写 pack/unpack，很容易出现：
#       client 按 8 字节头打包，server 按 6 字节头拆包；
#       client 用本机字节序，server 用网络字节序；
#       META 的 ACK 与数据块 0 的 ACK 被混为一谈。
#   把协议集中在本文件，双方 import 同一套函数，从源头上避免这些问题。
#
# 二、统一数据报格式（大端 / 网络字节序）
#
#   偏移      0        1        2              6        8
#            +--------+--------+--------------+--------+----------------------+
#            | type   | flags  | seq          | length | payload              |
#            | 1 字节 | 1 字节 | 4 字节       | 2 字节 | 0 ~ 1024 字节        |
#            +--------+--------+--------------+--------+----------------------+
#
#   type   = 1(META) / 2(DATA) / 3(ACK)
#   flags  = 保留字段，本实验恒为 0
#   seq    = 网络字节序、4 字节无符号整数
#   length = payload 的字节数（2 字节无符号，最大 65535）
#   payload= 对于 DATA 是文件块；对于 META 是 UTF-8 JSON；对于 ACK 为空
#
# 三、为什么这样设计
#
#   1) 为什么序号用 4 字节：4 字节无符号数能表示 0 ~ 4294967295，
#      远大于本实验的几十块，满足“能表示百万块”的要求。
#   2) 为什么数据块从 0 开始：Python 列表、range、下标都从 0 开始，
#      块号 0..total_chunks-1 与代码逻辑一一对应。
#   3) 为什么 META 使用特殊的 META_SEQ：META 是控制信息，不是文件块。
#      如果 META 也用 0，它和 0 号文件的 ACK 容易混淆。
#   4) 为什么块大小取 1024 字节：一个数据报总长最大为 8+1024=1032 字节，
#      通常小于以太网 MTU，不会由 IP 层分片；任何一片丢失也不会拖垮整块。
#   5) 为什么使用 struct 的 "!" 前缀：强制网络字节序（big-endian），
#      使代码在不同机器/语言实现之间具有可移植性。
#
# 四、协议工作流程（与 udpserver.py、udpclient.py 对应）
#
#   1. client 读取文件，计算字节数、总块数、MD5；
#   2. client 发送 META，server 校验后回复 ACK(META_SEQ)；
#   3. L1：client 连续发送 DATA，server 按到达顺序写文件；
#      L2：client 停等发送 DATA，server 每块回 ACK，丢失则 2 秒后重传；
#   4. server 收满 total_chunks 后关闭文件，计算并比较 MD5；
#   5. 重复块只重发 ACK，不再次写入文件，避免文件被拉长。
#
# 五、文件内函数的调用关系
#
#   pack_packet()   <-- client/server 发送任何包前调用
#   unpack_packet() <-- client/server 接收每个数据报后调用
#   file_md5()      <-- client 发送前、server 收完后调用
#   packet_type_name() <-- 日志打印时使用
#
# 注意：本文件只放“协议相关”的内容，不包含 socket 绑定、文件读写和
#       重传逻辑。这样 client/server 两端只共享协议，不共享业务逻辑，
#       便于独立调试，也符合分层设计的思想。
#
# =============================================================================
# protocol.py —— UDP 文件传输实验的公共协议
#
# 这个文件只放“client 和 server 必须一致”的内容：
#   1. 包头格式；
#   2. 包类型编号；
#   3. 打包、解包函数；
#   4. MD5 计算函数。
#
# 为什么要单独放一个文件？
# client 和 server 是两段程序。如果两边包头格式写得不一样，
# 程序能跑，但数据全都解析错。把协议集中在一个文件，双方都 import 它，
# 就不会出现“一边加 8 字节头，另一边按 7 字节拆”的问题。

from __future__ import annotations

import hashlib
import struct
from pathlib import Path

# ---------------- 包类型 ----------------
# 一个字节足够表示；以后如果要加 DONE、NACK，也可以继续扩展。
TYPE_META = 1   # 元信息块：文件名、文件大小、总块数、MD5
TYPE_DATA = 2   # 数据块：携带最多 1024 字节文件内容
TYPE_ACK = 3    # 确认块：告诉发送方某个序号已收到

TYPE_NAMES = {
    TYPE_META: "META",
    TYPE_DATA: "DATA",
    TYPE_ACK: "ACK",
}

# ---------------- 固定参数 ----------------
# 实验要求把文件切成 1024 字节一块。
CHUNK_SIZE = 1024

# META 不是文件数据块，用 4 字节全 1 作为它的特殊序号。
# 这样它和数据块 0 的 ACK 不会混淆。
META_SEQ = 0xFFFFFFFF

# 包头格式：
#   !  ：网络字节序（big-endian），保证不同机器解析一致
#   B  ：1 字节无符号整数，type
#   B  ：1 字节无符号整数，flags
#   L  ：4 字节无符号整数，seq（块号）
#   H  ：2 字节无符号整数，length（payload 长度）
#
# 所以整个头是 1 + 1 + 4 + 2 = 8 字节。
HEADER_FORMAT = "!BBLH"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)

# payload 长度字段是 2 字节，所以最大只能表示 65535 字节。
MAX_PAYLOAD = 0xFFFF


def pack_packet(packet_type: int, seq: int = 0, payload: bytes = b"", flags: int = 0) -> bytes:
    """
    把“类型 + 序号 + 数据”打包成一个 UDP 数据报。

    参数：
        packet_type: TYPE_META / TYPE_DATA / TYPE_ACK
        seq:         数据块号，或者 META_SEQ
        payload:     字节串；ACK 的 payload 为空
        flags:       保留字段，本实验一直用 0

    返回：
        可直接传给 socket.sendto() 的 bytes。
    """
    if not isinstance(payload, (bytes, bytearray)):
        raise TypeError("payload 必须是 bytes 或 bytearray")

    if not 0 <= packet_type <= 0xFF:
        raise ValueError("packet_type 超出 1 字节范围")
    if not 0 <= flags <= 0xFF:
        raise ValueError("flags 超出 1 字节范围")
    if not 0 <= seq <= 0xFFFFFFFF:
        raise ValueError("seq 超出 4 字节无符号整数范围")
    if len(payload) > MAX_PAYLOAD:
        raise ValueError(f"payload 最长 {MAX_PAYLOAD} 字节")

    payload = bytes(payload)
    header = struct.pack(HEADER_FORMAT, packet_type, flags, seq, len(payload))
    return header + payload


def unpack_packet(datagram: bytes) -> tuple[int, int, int, bytes]:
    """
    把收到的 UDP 数据报拆成：
        (packet_type, flags, seq, payload)

    注意：
        UDP 收到的 datagram 本身就是一个完整包。
        这里先检查长度，再按固定 8 字节拆头，剩下的全部是 payload。
    """
    if not isinstance(datagram, (bytes, bytearray)):
        raise TypeError("datagram 必须是 bytes 或 bytearray")
    if len(datagram) < HEADER_SIZE:
        raise ValueError(f"数据报太短：至少需要 {HEADER_SIZE} 字节，收到 {len(datagram)} 字节")

    packet_type, flags, seq, length = struct.unpack(HEADER_FORMAT, datagram[:HEADER_SIZE])
    payload = bytes(datagram[HEADER_SIZE:])

    # 防止截断：如果收到的 payload 数量和头里声明的长度不一致，
    # 说明这个包不完整或者对方格式不对，直接报错，不能继续当正常包处理。
    if len(payload) != length:
        raise ValueError(f"payload 长度不一致：头里写 {length}，实际 {len(payload)}")

    return packet_type, flags, seq, payload


def packet_type_name(packet_type: int) -> str:
    """把数字类型转成方便打印的名字。"""
    return TYPE_NAMES.get(packet_type, f"UNKNOWN({packet_type})")


def file_md5(path: Path | str) -> str:
    """
    计算整个文件的 MD5。

    为什么分块读？
        实验文件可能比缓存大。一次 read() 会占内存；
        每次读 64KB 更稳妥。
    """
    digest = hashlib.md5()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(64 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()