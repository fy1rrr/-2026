# =============================================================================
# 实验 3：UDP socket 文件传输 —— 不可靠信道模拟器（channel.py）
# 姓名：付怡然        学号：251006127
# GitHub 仓库：https://github.com/fy1rrr/-2026
# =============================================================================
#
# 一、作用与拓扑
#
#       client ──────> channel:9000 ──────> server:9001
#       client <────── channel:9000 <────── server:9001
#
#   所有 client 发出的包先到 channel，channel 再转发给 server；
#   server 发出的 ACK 也先回到 channel，再由 channel 转回 client。
#
# 二、故障模拟
#
#   包进入 channel 后按顺序接受四类“破坏”：
#       1. loss    ：按概率直接丢弃，模拟网络丢包；
#       2. dup     ：按概率额外复制一份，模拟重复包；
#       3. delay   ：基础时延，单位毫秒；
#       4. reorder ：额外延迟 0.03~0.12 秒，模拟到达顺序变化。
#   每组 RNG 调用都由 seed 决定，因此同一个 seed 的丢包/乱序序列可复现。
#   实验要求 seed 填本人学号，不同同学的丢包结果不能互相照抄。
#
# 三、为什么改为只绑定本机回环地址
#
#   原始模板使用 bind(("", 9000))，即监听所有网卡。
#   在共享校园网环境里，外部主机会先发来一个包，channel 会把它记成 client；
#   之后本机客户端发出的 META 会被误判为服务端回包，转发到外部地址，
#   导致本机客户端一直“META 等待 ACK 超时”。
#   本实验的 client/server 都在本机，因此绑定 127.0.0.1 更安全、更符合拓扑，
#   也能避免外部主机抢占 client 身份。
#
# 四、使用方法
#
#   1. 先启动 udpserver.py（监听 9001）；
#   2. 再运行 python channel.py（监听 9000）；
#   3. 最后运行 udpclient.py（默认发往 127.0.0.1:9000）。
#   每次重新运行客户端后，客户端端口会变化；如果沿用同一个 channel 进程，
#   它可能还记着旧客户端地址。最简单的处理是重启 channel。
#
# =============================================================================
# channel.py —— 夹在 client 和 server 之间的不可靠信道模拟器
#
# 拓扑：
#   client ---> channel(9000) ---> server(9001)
#   反向：server 的回包先回到 channel，再由 channel 转回 client
#
# 用法（顺序不要乱）：
#   1. 先启动 server，监听 9001
#   2. 再运行 python channel.py，监听 9000
#   3. 最后运行 client，把目标地址写成 127.0.0.1:9000
#
# 每个包进入 channel 后，依次经过：
#   丢包判断 -> 重复判断 -> 时延/乱序 -> 转发
#
# seed 固定，丢包序列就固定；换 seed，丢包结果会变。
# 所以实验要求 seed 填自己的学号，不能照抄别人的丢包结果。

from socket import *
import random
import threading

# ================ 实验开关（实验时改这里） ================
loss = 0.0          # 丢包率，0~1；0.05 表示丢 5%
delay = 0           # 基础时延，单位毫秒
reorder = 0.0       # 乱序率，0~1
dup = 0.0           # 重复率，0~1
seed = 251006127    # 随机种子：改成你的学号
listen_port = 9000  # channel 监听端口
server_port = 9001  # 真 server 的端口
# ========================================================

rng = random.Random(seed)

# channel 自己的 UDP 套接字，既收 client，也收 server
channelSocket = socket(AF_INET, SOCK_DGRAM)
channelSocket.bind(("127.0.0.1", listen_port))
print("channel 已启动，监听端口", listen_port, "，转发到端口", server_port, flush=True)

serverAddr = ("127.0.0.1", server_port)
clientAddr = None
dropped = 0

while True:
    # 每个数据报单独处理，不会像 TCP 那样出现“粘包”
    data, addr = channelSocket.recvfrom(65535)

    # 第一个给 channel 发包的人记作 client；
    # 之后 server 发来的包也要能找到 client 的位置
    if clientAddr is None:
        clientAddr = addr
        print("client 已接入:", addr, flush=True)

    # 判断方向：client 来的转给 server，server 来的转回 client
    if addr == clientAddr:
        destAddr = serverAddr
    else:
        destAddr = clientAddr

    # ---------- 使坏 1：丢包 ----------
    if rng.random() < loss:
        dropped += 1
        print("丢掉一个包（已丢", dropped, "个）", flush=True)
        continue

    # ---------- 使坏 2：重复 ----------
    if rng.random() < dup:
        channelSocket.sendto(data, destAddr)

    # ---------- 使坏 3：时延 + 乱序 ----------
    wait = delay / 1000

    if rng.random() < reorder:
        # 让这个包额外多等 0.03~0.12 秒。
        # 后面的包可能先到，于是接收顺序被打乱。
        wait += rng.uniform(0.03, 0.12)

    if wait > 0:
        # 用定时器延迟转发。这个包在“等闹钟”，不阻挡后面的包。
        timer = threading.Timer(wait, channelSocket.sendto, args=(data, destAddr))
        timer.start()
    else:
        channelSocket.sendto(data, destAddr)