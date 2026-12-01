# Bug 报告：SOCKS5 代理 1083 无法转发含非 UTF-8 字节的请求体

**报告日期**：2026-12-01
**报告人**：Gemini 网关侧（Gemi2Api-Server）
**受影响组件**：`socks5h://ub.host:1083` 出口代理
**严重级别**：高——所有二进制上传（图片/文件）经此代理全部失败

---

## 1. 一句话结论

代理在转发 **请求体含非法 UTF-8 字节序列** 的 POST 请求时，会中断到上游的连接并返回 `502 unexpected EOF`。合法 UTF-8（含中文）和纯 ASCII 都能正常通过，唯独二进制字节过不去。这直接导致所有走该代理的图片上传功能不可用。

---

## 2. 最小复现

```bash
# 造一个非法 UTF-8 序列（0xC3 后面本应跟 0x80–0xBF，这里跟了 0x28）
printf '\xc3\x28' > /tmp/bad.bin

# 走代理
curl -x socks5h://ub.host:1083 \
     -X POST https://httpbin.org/post \
     -H 'Content-Type: application/octet-stream' \
     --data-binary @/tmp/bad.bin \
     -w '\nhttp=%{http_code}\n'

# 实际输出：
# Post "https://httpbin.org/post": unexpected EOF
# http=502

# 同样请求不走代理，一切正常
curl -X POST https://httpbin.org/post \
     -H 'Content-Type: application/octet-stream' \
     --data-binary @/tmp/bad.bin \
     -w '\nhttp=%{http_code}\n'
# http=200
```

---

## 3. 判定矩阵（全部实测）

### 3.1 按请求体内容

| 请求体内容 | 字节 | 走代理 | 直连 |
|---|---|---|---|
| 纯 ASCII `hello-ascii-world` | 17 B | **200** | 200 |
| 合法 UTF-8 中文 `中文测试内容` | 18 B | **200** | 200 |
| NUL 及控制字节 `00 01 02 03` | 4 B | **200** | 200 |
| 非法 UTF-8 `C3 28` | 2 B | **502** | 200 |
| 随机二进制（10 B） | 10 B | **502** | 200 |
| 随机二进制（1 KB / 50 KB / 100 KB） | — | **502** | 200 |
| multipart/form-data（含 PNG） | 2.9 KB | **502** | 200 |

**结论：与体积无关，只与字节是否构成合法 UTF-8 有关。**

### 3.2 单字节边界扫描

| 单字节 | 走代理 |
|---|---|
| `0x7F`（ASCII 上限） | **200** |
| `0x80`（UTF-8 续字节，孤立非法） | **502** |
| `0xC3`（UTF-8 首字节，缺续字节） | **502** |
| `0xFF`（UTF-8 永不合法） | **502** |

**分界点精确落在 `0x7F / 0x80` 之间。**

### 3.3 已排除的因素

| 变量 | 测试 | 结果 |
|---|---|---|
| 目标域名 | httpbin.org / postman-echo.com / content-push.googleapis.com | 三个全部 502，**与目标无关** |
| HTTP 版本 | 强制 `--http1.1` | 仍 502 |
| 传输编码 | `Transfer-Encoding: chunked` | 仍 502 |
| Content-Type | `application/octet-stream` / `text/plain` / `application/json` / `multipart` | 只要含非法 UTF-8 字节就 502，**与声明的类型无关** |
| 请求方法 | GET / POST | GET 正常（200），**只有带 body 的 POST 受影响** |
| 代理是否整体可用 | GET https://gemini.google.com/ 、https://www.google.com/ | 均 200，**代理本身在线** |

---

## 4. 根因分析（推测，供排查方向）

代理链路中某处把**请求体当成 UTF-8 文本处理**了——可能是日志打印、字符串转换、内容检查或缓冲层。遇到非法序列时该层抛错或提前关闭上游连接，客户端侧表现为 `unexpected EOF` + 502。

支持这个判断的证据：

1. 合法 UTF-8 中文（18 B，6 个字符）能通过，说明**不是"非 ASCII 就拦"**
2. `0x00–0x03` 控制字节能通过，说明**不是"二进制就拦"**
3. 分界点精确在 `0x7F / 0x80`，这是 UTF-8 编码的边界
4. 与大小、域名、Content-Type、HTTP 版本、chunked 全部无关

**建议排查点**：请求体在代理内部的流转路径上，是否有 `body.decode('utf-8')`、`str(body)`、JSON 序列化、或对 body 做正则/字符串匹配的地方。

---

## 5. 影响范围

任何经 `1083` 代理发出的**二进制上传**都会失败：

- **Gemini 图片识别**：图片先要上传到 `content-push.googleapis.com`，该请求体是 multipart 二进制 → 必失败。网关侧表现为 `HTTP 500 / Error generating completion: HTTP Error 502`。
- **任何文件/图片上传类 API**：同一根因。
- **不受影响**：纯文本对话、JSON 请求（只要内容是合法 UTF-8）。这也是为什么"文字能聊、图片传不上去"。

---

## 6. 期望行为

代理应把请求体当**不透明字节流**转发，不做字符编码层面的解释或校验。合法的、非法的、二进制的 body 都应原样送达上游。

---

## 7. 验证方式

修复后跑这条命令，返回 `200` 即通过：

```bash
printf '\xc3\x28' > /tmp/bad.bin
curl -x socks5h://ub.host:1083 -X POST https://httpbin.org/post \
     -H 'Content-Type: application/octet-stream' \
     --data-binary @/tmp/bad.bin \
     -w '\nhttp=%{http_code}\n'
```

再跑真实场景（图片上传）：

```bash
curl -x socks5h://ub.host:1083 -X POST https://content-push.googleapis.com/upload \
     -H 'X-Tenant-Id: bard-storage' \
     -F 'file=@/path/to/any.png' \
     -w '\nhttp=%{http_code}\n'
```

> 注：这条会返回 `404 Invalid identifier`（缺真实 Push-ID），关键是**不能出现 502 / unexpected EOF**——404 说明请求体已经完整到达 Google。
