# 桃花机器人视频分镜

`main_taohua.py` 收到私聊视频或视频文件后，在后台准备分镜图，先写入本地缓存，不立即发送。
未命中缓存时，复用现有 userbot 接收的媒体，将其转发给 `@DKThumbBot`，发送成功后最多等待 10 秒。
只接受该机器人明确回复本次媒体消息的图片（照片或图片文件）；图片经解码验证后，使用当前视频的缓存键保存，直接进入原有上传、投稿流程。
无匹配回复、超时、发送或图片下载/校验失败时，继续本地生成 2×2 分镜图；取消任务会移除回复监听。
`first_frame_only=True` 依次尝试第 15、18、25 秒的单帧预览，不调用外部分镜机器人。
候选没有画面、解码失败或至少 90% 像素接近同一种颜色（RGB 各通道与中位数相差不超过 24）时，尝试下一个时间点；三次均不可用就返回失败，不尝试其他时间点。
三个候选共用原有超时预算，并为后续候选保留时间；缓存与旧的单帧策略分开。
本地生成的图片只保留视频画面，不叠加文件信息、时间戳或水印，分镜直接生成并在磁盘缓存 JPG，发送时直接上传，避免 PNG 编码和重复转换。
抽帧按拼图所需尺寸执行；静态画面保留在对应位置，避免因画面相同而重复抽取。
填写介绍时生成任务继续执行。介绍校验通过后，按视频唯一 ID 查找对应分镜，最多等待 60 秒。
可用时上传分镜，按图片面积、文件大小选取最大尺寸的 file_id 和 file_unique_id，更新投稿缩略图。
生成等待超时、生成失败或分镜上传失败时，回退到原缩略图上传流程；超时不会取消后台生成。
即使原视频没有附带缩略图，也会尝试使用分镜。重复投稿保持原有拒收逻辑。
黑名单用户不会触发生成，普通非视频文件由分镜服务自动跳过。
分镜缓存键包含视频唯一 ID，避免将其他视频的分镜用于当前投稿。
60 秒限制的是生成等待，分镜上传及备用缩略图上传另计；原缩略图也不可用时保留现有投稿数据。

运行环境需要 requirements.txt 中的依赖，以及 PATH 中的 `ffmpeg`、`ffprobe`。
环境配置示例（凭据使用自己的值）：

```dotenv
USERBOT_ENABLED=true
STORYBOARD_ENABLED=true
API_ID=your_api_id
API_HASH=your_api_hash
USERBOT_SESSION="替换为完整的StringSession字串"
STORYBOARD_RANGE_PORT=8091
# JPG 品质：默认 75，范围 40～95
STORYBOARD_JPEG_QUALITY=75
```

`USERBOT_SESSION` 填写已登录用户账号导出的完整 StringSession 字串，保持单行，
不是文件路径。现有代码会将该字串转换为 Telethon 的 `StringSession`，无需 session 文件。
Userbot 必须使用用户账号，并与本机器人建立私聊。
与机场机器人同时运行时，分别生成独立的 StringSession，并使用不同的 Range 端口；
桃花默认端口为 8091，机场默认端口为 8090。

`STORYBOARD_ENABLED` 默认为 true，`USERBOT_ENABLED` 默认为 false。
启动日志出现「分镜服务已就绪」后可处理视频。缓存保存在
`USER_EXPIRE_DB_PATH` 所在目录的 `cache/taohua_storyboard` 下。
设置 `STORYBOARD_ENABLED=false` 可关闭分镜功能。

## 耗时日志

分镜日志默认只输出重点阶段：任务入队、生成开始、视频探测、批量抽帧、
索引/下载汇总、发送开始、HTTP 阶段及最终总耗时。日志用 `file_unique_id` 关联视频。
逐分块、单帧、缓存/锁检查、拼图和编码明细保留为 DEBUG；失败和回退仍默认可见。
零耗时的限流及并发等待不打印，等待达到 0.1 秒时打印耗时；重试始终打印。

HTTP 复用现有 Bot 客户端、代理和连接池进行追踪，不创建额外请求。
每次 HTTP 请求输出一条汇总，包含：

| 字段 | 含义 |
| --- | --- |
| `pool_wait_s` | 等待连接池名额 |
| `dns_s` | 本地 DNS 解析；缓存、连接复用或代理远程解析时可能为 0 |
| `connect_s` | 新连接建立，包含 DNS、TLS 或代理握手，不能与 DNS 耗时相加 |
| `reused_connection` | 是否复用连接 |
| `body_emit_s` | 从请求头事件到最后一个请求体分块事件的客户端观测时间 |
| `after_body_to_headers_s` | 最后一个请求体分块事件到收到响应头的时间 |
| `body_write_s` | 实际请求体写入过程耗时，包含生成和背压等待 |
| `drain_s` | 写入过程中的流量背压等待累计时间，是 body_write_s 的一部分 |
| `response_wait_s` | 本地请求体写入结束后到收到响应头的时间 |
| `write_trace_available` | 当前客户端是否支持实际写入追踪 |
| `response_read_s` | 收到响应头后读取响应体的时间 |
| `elapsed_s` | 该次 HTTP 请求整体耗时 |

aiohttp 的分块事件发生在写入前，所以 `body_emit_s` 不是远端确认收完的时间；
`after_body_to_headers_s` 也可能包含最后一段网络发送，不能完全归为 Telegram 处理时间。
不支持追踪的自定义 HTTP 客户端会记录 `trace_available=False`，不会伪造细分数据。
超时或取消会保留已观测到的阶段和耗时。日志不输出 URL、Token、请求头或图片内容。

并行读取时间与 FFmpeg 执行存在重叠，不能直接相加。
以最终「耗时汇总」中的 `total_s` 判断用户实际等待时间。

缓存查询和图片发送均在生成队列之外执行：命中缓存直接发送，上传图片时可生成下一个视频。
未命中缓存的任务排队后会再次检查缓存，避免为不同接收者重复生成同一分镜。
每帧先以 256 KiB 探测量、0.5 秒分析参数尝试抽取，失败或无有效图片时回退到原探测参数；
快速尝试与回退共用单帧超时预算。

## 首次上传优化与链路对比

默认 JPG 品质为 75（此前转换时为 85），使用色度子采样减少上传量。
`STORYBOARD_JPEG_QUALITY` 可设为 40～95，配置变化会使用不同的缓存键。
保留已有 PNG 缓存读取能力，普通首帧提取也兼容 PNG；不保存 Telegram file_id。

实际写入追踪只作用于现有 aiohttp ClientSession 的请求类和当前请求的 writer，
不会全局修改 aiohttp，也不改变代理和连接池设置。drain 很短只能说明本地发送缓冲未明显阻塞，
不能证明远端已经收完；response_wait_s 仍可能包含内核缓冲中的网络传输和服务端处理。

在机器人实际部署机器上运行以下只读链路测试：

```bash
.venv/bin/python scripts/benchmark_telegram_network.py --env-file .env --rounds 3 --output /tmp/telegram_network_report.json
```

脚本只读取 TELEGRAM_PROXY_URL，交替测试直连及该代理（如果已配置），不会打印代理地址或凭据。
使用不带 Token 的 Telegram HTTPS 首页读取请求，不发送聊天消息、不上传业务图片，
因此结果只作为 HTTPS 延迟基准，不能代替 sendPhoto 上传耗时。没有代理配置时只测试直连。
不要用开发机器的结果推断其他部署服务器的表现。
