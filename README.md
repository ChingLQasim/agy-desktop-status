# AGY Desktop Status

面向 **Antigravity 2.0 桌面端** 的只读性能与上下文遥测插件，包含右侧辅助栏常驻面板（`AGY Status`）与 macOS 刘海状态栏（`agy-notch`）。基于原生单 Zig 后台（HTTP Sidecar + 遥测采集 + 生命周期 Hook）与 SwiftUI 刘海客户端，零外部网络请求、低内存常驻。

> [!NOTE]
> **分叉声明（Fork Notice）**：本仓库分叉自原项目 [2fa0/agy-vitals](https://github.com/2fa0/agy-vitals) 的 `desktop-panel/`（基于上游 `v0.6.1`，遵循 [Apache License 2.0](./LICENSE)），现由 [ChingLQasim/agy-desktop-status](https://github.com/ChingLQasim/agy-desktop-status) 独立维护。
>
> 相对上游的主要改动（详见 [NOTICE](./NOTICE)）：
> - **人工审批阻塞检测**：识别本地 SQLite `steps.status == 9`（状态码 `waiting_approval`，显示「等待确认」），并兼容并行工具调用场景。
> - **多任务待确认协调与跨会话提醒**：macOS 刘海对「等待确认」任务置顶排序、同轮多任务汇总 Peek（`N 个任务等待确认`）、折叠态黄色高亮（`等待确认` / `N 待确认`）及展开列表徽章；右侧面板顶部新增全局 `⚠ N 待确认` 提醒胶囊并支持一键切换。
> - **命令预览修复**：`transcript.jsonl` 解析兼容真实 `"args"` 字段（内层 JSON 字符串编码）与旧版 `"arguments"`，并支持 `toolSummary` 兜底。
> - **官方会话标题与子代理过滤**：只读关联 `conversation_summaries.db`，优先显示官方标题，默认过滤已结束子代理，活跃子代理标注 `[子代理:<agent>]`。
> - **速度展示与点击热区优化**：区分实时流式速度与历史均速（空闲态顶栏固定展示上下文占比、卡片弱化显示 `均 xx.x t/s`）；Peek 横幅、展开主卡片及折叠态非按钮区域均支持点击切回 Antigravity，悬停 Peek 时暂停自动收起。
> - **独立仓库适配**：调整 `build.sh`、`ui/build.mjs`、`plugin.json` 与仓库结构以支持独立构建和维护。

---

## 核心功能

### 1. 人工审批阻塞提醒（本分叉增强）

- **精准识别**：读取单会话 SQLite `steps` 表中 `status == 9` 的待批操作（回溯窗口为最近 64 步，有效时效 24 小时；并行工具调用中有其他步骤已完成或遇到普通 `Stop` 事件时仍不会被遮挡，但仍受覆盖当前 DB 的 `USER_CANCELED` 取消事件与 24 小时时效保护）。
- **macOS 刘海多任务防冲突**：
  - 活跃任务按「等待确认 > 其他等待 > 运行中」置顶排序后再截取前 4 位，避免运行中任务挤掉待批会话。
  - 多个会话同时进入审批时汇总弹出 `N 个任务等待确认`；折叠态右翼优先黄色显示 `等待确认` / `N 待确认`，展开列表对应行右侧显示 `待确认` 胶囊。
  - 后台 `waiting_approval` / `running` 会话直接纳入探测，防止审批挂起超过 180 秒后漏探。
- **右侧面板跨会话提醒**：工具栏在有其他后台待确认会话时显示 `⚠ N 待确认` 胶囊（点击直接跳转），下拉列表带 `⚠ 待确认` / `● 运行中` 前缀，并保持基础轮询频率不退避。

### 2. macOS 刘海状态栏（`agy-notch`）

![macOS 刘海状态栏预览](./assets/notch-preview.png)

- **实时与历史速度区分**：仅在 `running` 流式输出阶段于顶栏显示实时 `t/s`；空闲态顶栏保持显示上下文百分比（收起与展开不跳变），主卡片内弱化展示 `均 xx.x t/s`。
- **真实命令/文件预览**：兼容 `transcript.jsonl` 中的 `tool_calls.args`（内层 JSON 字符串编码）与 `arguments`，审批时无需切窗口即可预览待执行的 `$ <CommandLine>`、读写文件名、搜索词或子代理角色。
- **正式标题与子代理标识**：只读缓存 `conversation_summaries.db`，优先使用宿主生成的正式会话标题，默认过滤已结束子代理；活跃子代理显式标注 `[子代理:<agent>]`。
- **直达交互**：点击 Peek 横幅、展开态主任务卡片或折叠态非按钮区域均可直接切回 Antigravity；鼠标移入 Peek 横幅时暂停自动消失计时器，并适当放宽展开大抽屉的延迟（`0.65s`）避免误触跳位。
- **多屏与避让**：支持优先刘海屏 / 跟随活跃屏幕 / 所有屏幕显示，以及自动避让下移 / 强制贴合刘海 / 右上角悬浮模式。

### 3. 右侧辅助栏遥测面板（`AGY Status`）

![AGY Desktop Status 面板预览](./assets/desktop-preview.png)

- **实时与平均速度**：生成中实时估算 `tok/s` 与已输出字数；结束后展示精确输出速度、低速黄标提醒及最近 12 次交互式柱状趋势图。
- **上下文趋势与压缩事件**：绘制最近最多 120 次已完成请求的上下文曲线，虚线标注 `status=DONE` 的 `CHECKPOINT` 压缩记录。
- **上下文容量与来源口径**：`contextUsed` 优先取同轮实测用量（`contextSource` 顺序：`steps` → `gen_metadata` → `transcript`），仅当无实测总值且模型对齐时回退宿主 `estimatedTokensUsed`（`host_estimated`）；`contextTotal` 优先取同模型宿主 `maxContextTokens`（`contextCapacitySource=host_metadata`），缺失或跨模型切换不对齐时回退名称启发式（`model_heuristic`：`gemini`/`hydrogen`/`argon`/`neon`/`carbon`/`helium`/`flash` 默认 `1048576`，`claude`/`sonnet`/`opus`/`haiku` 默认 `200000` / 含 `1m` 为 `1000000`）。
- **用量与模型统计**：统计已完成 `PLANNER_RESPONSE` / `CHECKPOINT` 的缓存读取、新增输入、模型输出与加权缓存命中率，并按模型合并思考档位维度展示。
- **额度重置时间**：只读解析本地 `~/.gemini/agy-statusline/quota.json`（可用 `AGY_STATUSLINE_QUOTA_FILE` 覆盖），直接换算为本地时间点；文件缺失时明确提示。
- **四态会话指示与数据源可见性**：区分 `就绪 / 执行中 / 等待 / 异常`（含 `等待确认`、`首字等待`、`切换模型`、`输出停滞`、`已取消`），`sources` 块明确报告 `db` / `transcript` / `hooks` / `quota` 读取状态，避免“无数据”冒充“零值”；快照另输出 `dbUpdatedAt`（DB/WAL 版本时间戳），供 `agy-notch` 在写入空闲摘要缓存前校验是否发生并发更新。

---

## 从源码构建与安装

本仓库为**纯源码仓库**，预编译二进制不入库。本地构建依赖：

- **前端打包**：Node.js >= 20
- **原生后台**：Zig `0.14.1`、系统 C 编译器（`cc`）与 SQLite 开发库
- **macOS 刘海（可选，macOS 13+）**：Xcode Command Line Tools（`swiftc`）

### 构建与安装步骤

> 构建顺序必须为 **先前端、后后台**（`backend.zig` 会通过 `@embedFile` 将 `dist/index.html` 嵌入二进制）。

```sh
# 1. 克隆仓库
git clone https://github.com/ChingLQasim/agy-desktop-status.git
cd agy-desktop-status

# 2. 构建前端单文件包（生成 dist/index.html 与 manifest.json）
cd ui
npm ci
npm run build
cd ..

# 3. 构建原生后台（macOS 上会同时构建并签名 agy-notch）
./build.sh
```

> [!TIP]
> 在较新的 macOS Xcode SDK 上，如果 `./build.sh` 中的 `zig build-obj` 出现系统库链接报错（如 `undefined symbol: _malloc_size`），可显式指定部署目标编译：
> ```sh
> zig build-obj backend.zig -O ReleaseSafe -target aarch64-macos.13.0 -lc -fcompiler-rt -fstrip -femit-bin=/tmp/backend.o
> cc /tmp/backend.o -lsqlite3 -o sidecars/status/agy-desktop-backend
> codesign --force --sign - --identifier io.github.2fa0.agy-desktop-status sidecars/status/agy-desktop-backend
> ./macos-notch/build.sh
> ```

```sh
# 4. 安装插件到 ~/.gemini/config/plugins/agy-desktop-status/
./install.sh          # git 仓库内默认软链接（--link），也可显式传入 --copy
```

Windows 用户可使用 PowerShell 脚本：

```powershell
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

安装完成后，**完全退出并重启 Antigravity Desktop**，在任意对话窗口右上角辅助栏点击 **`+` 菜单** → 选择 **`AGY Status`** 即可打开常驻面板。

### 卸载与故障排查

```sh
./install.sh --uninstall     # 卸载插件（保留 ~/.gemini/agy-statusline/ 下的 config.json 与 quota.json）
./install.sh --doctor        # 检查插件目录、quarantine、代码签名与二进制自检
./install.sh --doctor --json # 机器可读 JSON 诊断输出
```

macOS 上常见的面板白屏原因：

| 现象 | 原因 | 修复 |
| :--- | :--- | :--- |
| 面板白屏，后台无输出 | 二进制带 `com.apple.quarantine` 被 Gatekeeper 拦截 | `xattr -dr com.apple.quarantine ~/.gemini/config/plugins/agy-desktop-status` |
| 签名完整性异常 | 二进制被修改导致 ad-hoc 签名失效 | 重新运行构建并覆盖安装 |
| 自检正常但无变化 | 宿主未重启，仍持有旧进程 | 完全退出并重启 Antigravity Desktop |

---

## 热更新配置

配置文件默认位于 `~/.gemini/agy-statusline/config.json`（可用环境变量 `AGY_STATUSLINE_SETTINGS` 覆盖）。面板「设置」页与刘海菜单可直接修改并自动保存，按文件签名缓存并在下一轮询周期热生效，无需重启宿主。

| 键 | 作用 |
| :--- | :--- |
| `enabled` | `false` 时关闭面板采集，不读取数据库与额度文件 |
| `layout` | `compact`（紧凑胶囊）/ `detailed`（内联原因说明与等待时长） |
| `pollSec` | 默认轮询间隔（`0` 为自适应策略，顶部下拉框手动选择优先） |
| `lowSpeedWarnTokS` | 低速告警阈值，默认 `50` |
| `thresholds` | 状态机阈值（秒）：`waitSec` / `stallSec` / `toolGraceSec` |
| `modules` | 逐项开关：`session` / `quota` / `history` / `context` / `models` |
| `notch` | macOS 刘海配置：`enabled` / `hideWhenIdle` / `screenMode` / `avoidanceMode` |
| `debug` | `true` 时在 `/api/status` 的 `session.evidence` 返回判定依据 |

---

## 本地测试与诊断

```sh
# 前端 TypeScript 类型检查
cd ui && npx tsc --noEmit && cd ..

# Zig 单元测试（后台 HTTP/锁/鉴权、状态机、分块滚动窗口与增量缓存）
zig test backend.zig -target aarch64-macos.13.0 -lc -L/opt/homebrew/opt/sqlite/lib -lsqlite3
zig test native/session.zig -target aarch64-macos.13.0 -lc
zig test native/telemetry.zig -target aarch64-macos.13.0 -lc -L/opt/homebrew/opt/sqlite/lib -lsqlite3

# macOS 刘海回归测试（含审批排序、汇总 Peek、args 解析与实时/历史速度区分）
./macos-notch/test.sh

# 后台命令行自检与状态查看
./sidecars/status/agy-desktop-backend --version
./sidecars/status/agy-desktop-backend status --conversation-id auto
./sidecars/status/agy-desktop-backend --serve   # stdin/stdout NDJSON 长连接模式
```

---

## 隐私、架构与开源协议

- **官方扩展入口**：基于 Antigravity 插件机制（`plugin.json`、`sidecars/status/sidecar.json`、`hooks.json`），仅监听 `127.0.0.1` 随机宿主端口。
- **只读与零网络（Local Read-Only · Zero Network）**：SQLite 连接强制 `mode=ro` 与 `PRAGMA query_only = ON`（仅在归档 WAL 库无 `-wal` 文件时回退 `immutable=1`）；无外部网络请求、不读取 OAuth Token 或凭据、不调用私有内部 RPC。
- **兼容说明**：本地 SQLite、protobuf 与 `transcript.jsonl` 并非公开稳定 API，宿主升级后部分字段可能变化；额度展示仅读取本地已有的 `quota.json`。
- **开源协议**：遵循 [Apache License 2.0](./LICENSE)。原始版权归属、来源说明及本分叉变更摘要请见 [NOTICE](./NOTICE)。
