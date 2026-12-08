# 自选基金估值下跌提醒（OpenClaw）

后台任务读取指定账户的自选基金，按自选基金页面相同的“披露前十大股票持仓权重 × 实时涨跌幅”计算盘中估值。默认估值涨跌幅**小于 -3%** 时，通过 OpenClaw 转发消息；恰好 -3% 不触发。阈值比较沿用页面四位小数估算值，不代表基金公司公布的净值或实际持仓收益。

检查独立于网页运行，不需要打开浏览器。仅在北京时间工作日 09:30–11:30、13:00–15:00 检查，包含 11:30 和 15:00 整分钟。逐条持仓行情必须属于当天、有有效时间且未超过配置时限；缺失时间、未来、过期、非有限数值的行情不参与计算。节假日通常返回旧行情，因此不会触发；本任务不额外调用交易日历。

## 本地配置项

在项目根目录自行创建 **`config.openclaw.yaml`**。仓库只提供本说明，不包含实际配置文件。配置和默认通知状态目录已加入 `.gitignore`。

```yaml
openclaw:
  base_url: "http://127.0.0.1:18789"
  token: "替换为你自己的 Gateway Token"
  timeout_seconds: 15

fund_alerts:
  enabled: true
  drop_threshold_pct: 3
  max_quote_age_seconds: 300
  routes:
    - username: "替换为网站登录用户名"
      channel: "telegram"
      target: "替换为接收消息的聊天 ID"
      account_id: ""
```

| 配置项 | 含义 / 默认值 |
| --- | --- |
| `openclaw.base_url` | Gateway HTTP 基础地址，不含 `/tools/invoke`；允许 HTTP/HTTPS，不能带用户名、密码、查询参数或片段。远程连接应使用 HTTPS 或私有网络。 |
| `openclaw.token` | Gateway 的 Token，或 `password` 认证模式的密码。启用时必填；按 Bearer 凭据发送，不输出到日志。 |
| `openclaw.timeout_seconds` | 单次发送超时秒数，默认 `15`，范围 `1–120`。 |
| `fund_alerts.enabled` | 总开关，默认 `false`。配置文件不存在也视为关闭。 |
| `fund_alerts.drop_threshold_pct` | 正数跌幅百分比，默认 `3`，范围 `(0,100]`，不是 `0.03` 或 `-3`。 |
| `fund_alerts.max_quote_age_seconds` | 每条持仓行情最大年龄，默认 `300` 秒，范围 `1–3600`。 |
| `fund_alerts.routes[].username` | 网站登录账户名，仅检查该账户的基金自选；不要求已填写持有份额。 |
| `fund_alerts.routes[].channel` | 已在 OpenClaw 配好的渠道名称，例如 `telegram`、`feishu`。 |
| `fund_alerts.routes[].target` | 对应渠道的收件人或群聊标识，格式遵循该 OpenClaw 渠道；请用引号包住。 |
| `fund_alerts.routes[].account_id` | 可选，多机器人/多账号时指定 OpenClaw 账号 ID；空字符串表示用渠道默认账号。 |

每个 `routes` 项绑定一个账户和一个发送目标，可为同一用户配置多个目标，也可添加其他用户。系统只把每个用户自选中的基金发送到该用户的路由。基金和重仓股行情会合并查询。

使用自定义配置路径时传入 `--config /绝对路径/config.openclaw.yaml`；如果放在仓库内，应使用已被忽略的根目录 `config.openclaw*.yaml` / `.yml` 文件名，或自行补充忽略规则。不要把凭据写进此文档或 `config.yaml.template`。

## OpenClaw 端要求

使用官方 [Gateway Tools Invoke HTTP API](https://docs.openclaw.ai/gateway/tools-invoke-http-api)，直接调用 `message` 工具的 `send` 操作，不经过模型。Gateway 必须可访问、认证正确，并且相应渠道已连接。`message` 需要在 Gateway 当前主会话的工具策略中获准；若已有工具白名单，需要把 `message` 合并进去。策略拒绝会返回 403/404，认证错误会返回 401。

目标和可选账号通过 `message` 的 `channel`、`target`、`accountId` 参数指定，参见官方 [工具参数](https://github.com/openclaw/openclaw/blob/main/src/agents/tools/message-tool-schema.ts)。本功能支持 Gateway Token/Password 认证；不支持只有浏览器登录态的代理认证。

只有 HTTP 与工具结果都成功，并有发送回执，才会记录成功。仅排队、部分发送或未知结果不记作成功。消息包含基金名称/代码、估算跌幅、北京时间、持仓披露日期及行情覆盖情况。

### 复用已登录的微信渠道

腾讯微信插件的渠道 ID 为 `openclaw-weixin`，`target` 使用已绑定用户的 `xxx@im.wechat` 标识，`account_id` 填入该微信机器人账号 ID。复用 OpenClaw 本机已有登录信息即可，无需为基金提醒另建机器人；凭据、真实目标和账号 ID 仅写入本地配置。

微信服务端可能以 `ret=-2: prepare failed` 拒绝主动发送。本机实测遇到过此错误，不能视为发送成功。可先在微信向该机器人发一条消息，刷新会话后再测试；腾讯插件仓库有[相同现象的报告](https://github.com/Tencent/openclaw-weixin/issues/309)。错误码本身不能确定唯一原因或固定有效时长，也不能保证长期无交互时的微信主动通知可靠性。发送回执只能确认接口成功，不能证明用户已读。

## 检查和运行

复用项目现有 PostgreSQL 配置和基金持仓数据。配置后在交易时段执行：

```bash
# 检查真实行情，列出达到阈值的基金；不发送、不记录发送状态
python scripts/monitor_fund_estimate_alerts.py --dry-run

# 单次正式检查，符合条件时发送
python scripts/monitor_fund_estimate_alerts.py
```

输出 `triggered_funds` 为触发基金，`sent_count` 为本次成功发送数，`duplicate_count` 为当日已发送而跳过的数量。无配置时输出 `disabled`；非检查时段输出 `outside_market_hours`。配置、数据查询或发送失败会输出脱敏错误并以退出码 `2` 结束。下一次定时检查会重试失败通知。

每个“网关 / 用户 / 渠道 / 目标 / 账号 / 基金 / 上海日期”每天成功通知一次。默认去重文件为 `data/fund_alerts/deliveries.sqlite3`，重启后仍保留；同一机器的并发任务通过文件数据库互斥。更换 Token 或阈值不清除当日记录。可通过 `--state-path` 更换位置；同一部署的所有检查须共用同一个文件，并保留该文件以避免重复发送。多个独立部署不会共享去重状态。

如果消息已送出但 HTTP 回执丢失，或进程在本地记录成功前异常退出，下一次重试可能重复。这类外部发送和本地保存之间的异常无法保证恰好一次。

### VPS 每分钟检查

仓库提供 `systemd/etf-fund-estimate-alerts.service` 和 `.timer`，默认部署目录为 `/opt/etf-app`。创建服务器本地配置后执行：

```bash
cd /opt/etf-app
chmod 600 config.openclaw.yaml
install -m 644 systemd/etf-fund-estimate-alerts.service /etc/systemd/system/etf-fund-estimate-alerts.service
install -m 644 systemd/etf-fund-estimate-alerts.timer /etc/systemd/system/etf-fund-estimate-alerts.timer
systemctl daemon-reload
systemctl enable --now etf-fund-estimate-alerts.timer
systemctl list-timers etf-fund-estimate-alerts.timer --no-pager
journalctl -u etf-fund-estimate-alerts.service -n 50 --no-pager
```

定时器在工作日北京时间 09:00–15:59 每分钟启动一次，脚本再过滤实际检查时段。修改 YAML 后下一次检查自动读取，无需重启网页。停用可设置 `enabled: false`，或执行 `systemctl disable --now etf-fund-estimate-alerts.timer`。

Windows 可用任务计划程序每分钟运行同一脚本，指定 Python 和脚本的绝对路径；默认配置及状态位置仍以项目目录为准。
