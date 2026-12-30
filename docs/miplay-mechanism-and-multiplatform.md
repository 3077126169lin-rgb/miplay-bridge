# 2026-12-30 小米妙播（MiPlay）机制 + 多平台适配设计（文档）

## 任务
机主要求写「多平台适配版本」设计。**“机制”= 小米妙播（MiPlay）的实现机制**（不是多平台结构）。先讲清机制，再说多平台怎么落。

## 一、小米妙播（MiPlay）实现机制

### 1. 发现与连接
- mDNS `_mi-connect._udp.local` 广播（control_port 8899）
- TCP 8899 二进制控制通道（Open / SetPlaySource / 鉴权 / 心跳 GET_PARAMETER 每 10s）
- 反向 WFD / RTSP（手机是 source，接收端是 sink；CSeq 从 2 开始）
  - capability：`wfd_video_formats: none`、`wfd_audio_codecs: AAC 00000001 00`、`wfd_client_rtp_ports: RTP/AVP/MPT;unicast 47000 0 mode=play`
  - SETUP：`RTP/AVP/MPT;unicast;client_port=47000;userid=1`
  - `wfd_timer_server_port:<u32ip>:<port>`（如 192.168.100.237:50346）

### 2. 时钟同步（SyncEx）
- 向 timer 端口发 **40 字节 UDP 包**（little-endian）：
  `[0..8]` t1（客户端发）、`[8..16]` t4（客户端收）、`[16..24]` 源**发** t3、`[24..32]` 源**收** t2、`[32..36]` seq、`[36..40]` 保留
  （tablet 布局：+16=源发、+24=源收，和 Windows legacy 相反）
- `RTT = (T4−T1) − (T3−T2)`；`Offset = ((T2−T1)+(T3−T4))/2`
- 官方做 burst 5 个取最小 RTT + 32 点线性回归（估漂移，`Freq` ~0.67ppm）
- `TIME_OFFSET = source_now − first_audio_PTS + playback_delay`
  ⇒ `due_local_us = PTS_90k*1e6/90000 + TIME_OFFSET − clockOffset`

### 3. 媒体通道
- **MPT = KCP（UDP 47000）→ RTP（PT=33，SSRC 0xDEADBEEF）→ MPEG-TS → ADTS AAC**
- 必须回 **KCP ACK**（否则发送端 128 帧停流）
- RTP 头两种：`80 21`（M=0）和 `80 a1`（M=1）
- PES 里 PTS 在 `pl[9:14]`：`((p0>>1)&7)<<30 | p1<<22 | ((p2>>1)&0x7f)<<15 | p3<<7 | (p4>>1)&0x7f`

### 4. 播放与同步（官方电脑端的做法）
- 解码：**fdk-aac**（进程内），不是 ffmpeg
- 位置：AudioSink 自管队列，`SyncPlayer::checkSyncStatus`：
  `offset = t − (sys − timeOffset)`（t=播放位置，sys=同步后的手机时钟）
- 校正：`outPCM drop size[4]`（丢 4 字节 PCM = 1 个采样）+ `playWait`（微调）
- **余量（playback_delay）**：手机给每台设备一个余量（TIME_OFFSET 里体现；PC 229116981993 vs 桥 229117050993 差 69ms）
- **起播对齐**：官方设备按余量缓冲、起播丢余量——PC 实测 `write first pcm data` 后连续 **9×drop size[9600] = 86400 字节 = 450ms PCM**
- 切歌/进度条：同样需要重新对齐

### 5. 协议要点（桥侧踩过的）
- CSeq 从 2 开始（基线取首次观测）
- TIME_OFFSET 可能在 SETUP/PLAY 的响应里（要容错）
- 必须实现 KCP ACK
- 非音频包/无效 PTS 要过滤

## 二、多平台适配设计

### 结论：协议层已跨平台（纯 Go），难在「音频输出 + 位置反馈」两层
| 耦合点 | 现状（Linux/iStoreOS） | 位置 |
|---|---|---|
| 音频输出 | `exec.Command(aplay, "-D", hw:0,0,...)` | `internal/miplay/media.go` |
| 位置反馈 | 读 `/host-asound/.../status` 的 hw_ptr/appl_ptr | `internal/miplay/sync_servo.go` |
| 混音器 | `amixer`（`internal/alsa/mixer.go` 的 exec） | `internal/alsa/` |
| 设备探测 | `/dev/snd` + `/proc/asound` | `internal/alsa/probe.go` |
| 构建 | Docker CGO + `apk add fdk-aac` | `Dockerfile` |

### 目标结构
```
internal/audio/
  sink.go         // interface AudioSink { Open; Write(pcm); Close; Position() (frames, ok); BufferFrames() }
  sink_linux.go   // ALSA (aplay 或 libasound cgo)
  sink_windows.go // WASAPI (IAudioClient + IAudioClock::GetPosition)
  sink_darwin.go  // CoreAudio (AudioTimeStamp / device time)
  sink_stub.go    // 无位置反馈：退化只按 PTS 调度
```
要点：
1. `sync_servo` 不再直接读 /proc/asound → 用 `sink.Position()`
2. 起播丢 450ms、4 字节/500ms 微调都是 PCM 级，留平台无关层
3. 配置 `AUDIO_SINK`（alsa/wasapi/coreaudio）+ 原有 MIPLAY_ALSA_BUFFER_US
4. 只有 Linux 真机验证过；WASAPI/CoreAudio 位置语义需真机标定

## 给下一位
- 先做 `internal/audio` 接口 + Linux 实现（保持行为不变、可回归）
- 再加 Windows（WASAPI）/ macOS（CoreAudio）；每个平台真机标定

—— 作者：deepseek-flash ｜ 对话：a97cd24a-aca6-41d5-8f62-41cfb57153b8
