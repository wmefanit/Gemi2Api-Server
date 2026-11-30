# Task 模式与问答模式：两条互相独立的链路

写于 2026-12-01。全部结论来自对 gemini.google.com 的真实抓包，样本在 `docs/samples/task-pa/`。
抓包账号：wdonmt@gmail.com（Google AI Pro 学生版，2400 额度，出口新加坡）。

## 1. 界面上的分界

- 输入框上方有 **「任务」按钮**（`aria-label` 为空，按钮文本就是「任务」）。点它进入 Task 态，再发消息就是任务。
- 任务会话页右上角有 **「完成」** 按钮和「…」菜单；普通会话没有。
- 任务回复带「已完成」徽标和编号步骤；左侧栏单独有 **「任务」** 分组，和「最近」分开。
- 没有任务入口的账号（例如 600 额度那个号）侧栏只有 新对话/库/已安排/学生/更多，**发出去的 Task 格式请求会被当普通问答处理**，接口层没有任何报错。

## 2. 问答链路（StreamGenerate）

```
POST https://gemini.google.com/_/BardChatUi/data/StreamGenerate?...
Content-Type: application/x-www-form-urlencoded;charset=UTF-8
body: f.req=<urlencode(json)>     # [null, "<inner json string>"]
响应: chunked 文本流，每行 `)]}'` 前缀 + 长度行 + JSON
```

`inner` 是 100+ 槽位的数组，我们代码里叫 `gemini_wire`：`inner[49]` 是 featureMode（40=Task 外壳）、`inner[6]` 是输出档位、`inner[79]/[80]` 等是实验槽。

## 3. Task 链路（processSession）

Task 不写 StreamGenerate。任务进度走一个独立的 PA（personal agent）通道：

```
POST https://geminiweb-pa.clients6.google.com/v1/processSession?VER=8&gsessionid=<id>&RID=<n>&SID=<id>&zx=<x>&t=1
Content-Type: application/x-www-form-urlencoded
body: count=2&ofs=0&req0___data__=<base64 protobuf>
```

随后：

```
GET  /v1/processSession?gsessionid=<id>&VER=8&RID=<n>      # 长轮询，读事件流
POST /v1/processSession?...                                  # 心跳（40~120 字节）
响应: 200，几十到几百字节的探测帧；任务完成后流结束
```

URL 里可以带 `$httpHeaders=Authorization:SAPISIDHASH <ts>_<hash>`（把鉴权放行到 query 上，供长轮询复用）。

`req0___data__` 是 protobuf（本次抓包 1882 字节），字段结构尚未解完；已知外层是 `count` / `ofs` 分片参数，内层含 gsessionid 会话绑定、语言（`zh-CN`）和任务上下文。

## 4. 已验证 / 未验证

已验证：

- 任务确实跑在 `geminiweb-pa.clients6.google.com`，与 StreamGenerate 完全独立（同一次任务里 StreamGenerate 一次都没被调用）。
- 任务会话在网页上可正常展示「已完成」和步骤列表，说明链路是完整的。
- 账号有没有 Task 是**账号级**的，接口层看不出来；只有网页 UI 有没有「任务」按钮能判定。

未验证（下一步要做的事）：

- `req0___data__` 的字段号与提示词所在位置（prompt 在 protobuf 里，明文搜索抓不到）。
- 首帧 `gsessionid` 从哪来（推测是页面初始化时的某个 batchexecute RPC 返回）。
- 任务执行中的事件帧格式（本次只抓到 54/10/11/240 字节的短帧）。

## 5. 对实现的含义

- **不能用 StreamGenerate 发 Task**：我们现在的 `inner[49]=40` 只是给问答请求贴了个标签，没有 Task 入口的账号直接忽略它，有入口的账号也不会因此进入 Task 态。这就是「-task 模型退化成问答」的根因。
- Task 要有独立传输层：单向长轮询 + 事件流解析，与 `task_catchup`（问答会话续接）无关。
- 会话不能跨模式复用：Task 会话的任务上下文在 PA 会话里，普通问答的上下文在 StreamGenerate 的 cid/rid/rcid 里，串用只会拿到错的东西。
