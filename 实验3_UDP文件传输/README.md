# 实验 3：UDP socket 文件传输

- 姓名：付怡然
- 学号：251006127
- GitHub 仓库：<https://github.com/fy1rrr/-2026>

## 1. 文件说明

| 文件 | 作用 |
|---|---|
| `protocol.py` | 公共协议：8 字节包头、打包/拆包、MD5 计算 |
| `udpserver.py` | UDP 文件接收端，监听 127.0.0.1:9001 |
| `udpclient.py` | UDP 文件发送端，默认发往 127.0.0.1:9000 |
| `channel.py` | 夹在 client 和 server 之间的不可靠信道模拟器 |

本实验只依赖 Python 3 标准库，不需要安装第三方包。

## 2. 拓扑

```text
client ──> channel(9000) ──> server(9001)
client <── channel(9000) <── server(9001)
```

必须按以下顺序启动：

1. `python udpserver.py --out received_l2`
2. `python channel.py`
3. `python udpclient.py --mode l2 --file test_50kb.txt`

每次重新运行客户端后，客户端端口会改变。若沿用旧的 channel 进程，它可能还记着旧客户端地址；因此**每轮客户端测试前都要重启 channel**。服务端可以保留。

## 3. 协议格式

固定 8 字节包头：

```text
偏移   长度    字段
0      1 字节  type    1=META, 2=DATA, 3=ACK
1      1 字节  flags   保留，填 0
2      4 字节  seq     网络字节序；DATA 块号从 0 开始；META 用 0xFFFFFFFF
6      2 字节  length  payload 长度
8      变长    payload 文件块 / JSON 元信息 / 空
```

- 文件按 1024 字节切块；
- 每个 DATA 包最大 `8 + 1024 = 1032` 字节；
- `META` 的 payload 为 UTF-8 JSON，包含文件名、文件大小、块大小、总块数、MD5 和模式；
- `ACK` 的 `seq` 表示被确认的序号；
- L1 仅确认 META，DATA 不确认；
- L2 每个 DATA 都确认，固定 2 秒超时重传，采用停止-等待。

## 4. 测试命令

### L1：loss=0

```powershell
python udpserver.py --out received_l1
python channel.py
python udpclient.py --mode l1 --file test_50kb.txt
```

### L2：loss=0

```powershell
python udpserver.py --out received_l2
python channel.py
python udpclient.py --mode l2 --file test_50kb.txt
```

### L2：观察丢包

修改 `channel.py`：

```python
loss = 0.05
reorder = 0.0
dup = 0.0
```

重启 channel 后运行：

```powershell
python udpclient.py --mode l2 --file test_50kb.txt
```

### L2：观察乱序

修改 `channel.py`：

```python
loss = 0.0
reorder = 0.2
dup = 0.0
```

重启 channel 后运行客户端。

## 5. 已测试结果

| 测试 | 文件 | 字节数 | 块数 | MD5 |
|---|---|---:|---:|---|
| L1 文本 | `test_50kb.txt` | 67000 | 66 | `b12cd0f8988b68aa31f3c741a3d6cf10` |
| L2 文本（loss=0） | `test_50kb.txt` | 67000 | 66 | `b12cd0f8988b68aa31f3c741a3d6cf10` |
| L3 图片 | `test_image.png` | 92230 | 91 | `65dd8ffcc7be4c4f7b5d59d787345538` |
| L4 压缩包 | `test_bundle.zip` | 11006 | 11 | `fd24051be812f3f8103204685b6dd6aa` |

`loss=0.05` 实测中，客户端出现 4 次 2 秒超时，重传 4 次；服务端识别出 2 个重复块并跳过写入，最终文件 MD5 仍一致。重复块说明 ACK 丢失时客户端会重传已经到达服务端的块，服务端必须只重发 ACK，不能再次写入。

## 6. 实现说明

- 服务端、客户端均使用二进制模式 `rb` / `wb`，因此可以传文本、图片、压缩包等任意文件。
- 服务端在 L2 完成后保留 session，用于处理“最后一块 ACK 丢失”：客户端会重传最后一块，服务端只重发 ACK。
- `channel.py` 绑定 `127.0.0.1:9000`，只接受本机回环数据，避免外部主机抢占 `client` 身份；这个问题是在实验过程中实际遇到并修复的。
- 日志全部使用 `flush=True`，在 VS Code 终端里能及时输出。
- 代码中已保留设计说明、状态机说明和排错注释。
