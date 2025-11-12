# Backpack 网格交易脚本

本项目是面向 Backpack 交易所的现货网格策略实现，支持自动区间、内外双网、动态重心调整、市价补单等特性，可在免手续费或低手续费场景下高频吃掉震荡噪声。

## 功能特色
- **等比网格**：既支持固定区间，也可按实时价格自动生成 ±N% 区间。
- **双层网格**：外网覆盖大区间、内网围绕中心价 ±3% 高密度捕捉。
- **动态再平衡**：价格偏离区间中心超过阈值时自动整体平移，维持网格有效性。
- **成交闭环**：买单成交即刻挂出目标卖单，卖单成交自动补仓下一档买单，并写入 `fills/*.json` 完整对账。
- **风控与配额**：预算分桶、最小下单额/步进校验、REST+WS 双通道落地，进程终止前自动撤单并持久化状态。

## 目录结构
```
config.yaml              # 主配置
state.json               # 运行期状态
runner.py                # 主循环
grid.py                  # 网格生成与下单计划
exchange_backpack.py     # Backpack REST/WS 封装
state.py                 # 状态持久化
utils.py                 # 通用工具（配置加载、日志等）
fills/                   # 实盘成交日志
codex.md / newtrade.md   # 研发与策略笔记
openapi.json             # 官方 API 规格（调整接口时务必遵循）
```

## 环境准备
1. Python 3.11+（建议创建隔离虚拟环境）。
2. 安装依赖：
   ```bash
   pip install -r requirements.txt
   ```
3. 在 `config.yaml` 中填写 Backpack API Key和 Secret，调整预算与下单中budget_total可用资金额度。

## 配置速览（详见 `config.yaml`）
- **基础**：`symbol`, `market_type`。
- **区间**：`auto_range_enabled/auto_range_pct` 或 `price_low/high`。
- **网格**：`grid_count`, `spacing_pct`，以及内网参数（`dual_grid_enabled` 等）。
- **资金**：`budget_total`, `budget_used_ratio`, `order_amount_usd`, `min_order_usd`。
- **交易所限制**：`price_precision`, `size_precision`, `size_step`。
- **动态逻辑**：`recenter_*`, `use_market_when_missed`, `market_order_trigger_pct`, `market_slippage_pct`。
- **网络**：REST/WS URL、`signature_window_ms`。
- **运行**：`dry_run`, `polling_interval_sec`, `fill_history_lookback_ms` 等。

> 小贴士：若交易所返回的精度/最小下单额与本地配置不同，`runner.py` 会在初始化时自动覆盖配置。

## 状态与日志
- `state.json`：保存可用现金、持仓、已挂单、已成交网格等信息，重启后自动恢复。
- `fills/fills_*.json`：会话级成交日记。每次买入写入 `pending`，对应卖出后移至 `completed`，方便核对真实盈亏。
- 运行日志默认输出至控制台（`utils.init_logger`）。其中包含账户同步、计划下单、PnL 估算等信息。

## 运行方式
```bash
python runner.py --config config.yaml --state state.json
```
参数说明：
- `--config`：自定义配置路径。
- `--state`：自定义状态文件路径。

运行流程（简版）：
1. 同步时间与交易规则 → 创建/更新网格；
2. 获取行情、账户余额、远端挂单；
3. 同步 REST 成交，更新 `state`/`fills`；
4. 生成需补的买/卖计划，必要时触发市价补单；
5. 执行下单、撤单，刷新状态并落盘；
6. 私有 WS 持续监听 orderUpdate，实时补挂对应格子。


## 常见问题
1. **所有订单的 `grid_type` 变为 outer？**  
   需确保 `clientId` 前缀与 `grid_type` 对应，并在同步挂单时保留该字段；代码已在 `_normalize_orders` 中处理。

2. **`fills` 里出现 `buy: null`？**  
   BUY 与 SELL 会通过原始 `level_price` 匹配，若出现孤立 SELL，通常是 `level_price` 被错误覆盖，可检查 `_place_immediate_sell` 的入参及状态文件。

3. **API 调整**  
   新增或修改接口调用前务必对照 `openapi.json`，遵循签名指令、参数顺序与接入限制。

## 参考
- Backpack 官方 API 文档：见仓库 `openapi.json`。
- `codex.md`、`newtrade.md`：记录策略演化、调参建议和风险阈值，可帮助快速理解网格背后的设计思路。

如需在生产环境部署，建议先以 `dry_run=true` 验证，再切换实盘并保持 `state.json` 与日志的备份。祝交易顺利！
