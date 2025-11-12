"""主循环入口。"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import math
import signal
import time
from datetime import datetime
from pathlib import Path
from collections import deque
from typing import Any, Deque, Dict, List, Optional, Sequence, Set, Tuple

from exchange_backpack import BackpackExchange, OrderResult
from grid import GridStrategy, OrderPlan
from state import DEFAULT_STATE, StateStore
from utils import Config, init_logger, load_config, quantize_down


class GridBot:
    def __init__(self, config_path: Path, state_path: Path):
        self.logger = init_logger()
        self.config: Config = load_config(config_path)
        self.state_store = StateStore(state_path)
        self.state = self.state_store.load()
        self.exchange = BackpackExchange(self.config, self.logger)
        self.outer_grid: Optional[GridStrategy] = None
        self.inner_grid: Optional[GridStrategy] = None
        self.base_asset, self.quote_asset = self._split_symbol(self.config.symbol)
        self.stop_event = asyncio.Event()
        self.latest_price: float = 0.0
        self.session_fills: Dict[str, List[Dict[str, Any]]] = {
            "completed": [],
            "pending": [],
        }
        self.fill_log_path = self._init_fill_log(state_path)
        self.start_time_ms = int(time.time() * 1000)
        self.fill_cutoff_ms = max(self.start_time_ms - 5000, 0)
        self.min_base_quantity: float = 0.0
        self.private_ws_task: Optional[asyncio.Task] = None
        self._recent_fill_ids: Deque[str] = deque()
        self._recent_fill_limit = 512
        self._recent_fill_set: Set[str] = set()
        self._pnl_state = self._init_pnl_state()

    async def start(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            loop.add_signal_handler(signal.SIGINT, self.stop_event.set)
            loop.add_signal_handler(signal.SIGTERM, self.stop_event.set)
        except NotImplementedError:
            self.logger.warning("当前平台不支持信号句柄")

        await self._initialize_runtime()
        self.private_ws_task = asyncio.create_task(self._run_private_ws())

        self.logger.info(
            "启动网格：%s，区间 %.4f - %.4f，格数 %d",
            self.config.symbol,
            self.config.price_low,
            self.config.price_high,
            self.config.grid_count,
        )

        try:
            while not self.stop_event.is_set():
                await self._iteration()
                try:
                    await asyncio.wait_for(
                        self.stop_event.wait(), timeout=self.config.polling_interval_sec
                    )
                except asyncio.TimeoutError:
                    continue
        finally:
            if self.private_ws_task:
                self.private_ws_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await self.private_ws_task
            await self._cancel_all_orders()
            self._reset_state_on_exit()
            await self.exchange.close()

    async def _initialize_runtime(self) -> None:
        try:
            await self.exchange.sync_time()
        except Exception as exc:
            self.logger.warning("对时失败，将继续使用本地时钟: %s", exc)

        try:
            rules = await self.exchange.fetch_market_rules(self.config.symbol)
            self._apply_market_rules(rules)
        except Exception as exc:
            self.logger.warning("拉取交易规则失败，继续使用配置文件: %s", exc)

    def _apply_market_rules(self, rules: Dict[str, Any]) -> None:
        price_precision = rules.get("price_precision")
        size_precision = rules.get("size_precision")
        size_step = rules.get("size_step")
        min_notional = rules.get("min_notional")
        min_quantity = rules.get("min_quantity")

        if isinstance(price_precision, int) and price_precision > 0:
            self.config.price_precision = price_precision
        if isinstance(size_precision, int) and size_precision > 0:
            self.config.size_precision = size_precision
        if size_step:
            self.config.size_step = size_step
        if min_notional and min_notional > 0:
            self.config.min_order_usd = max(self.config.min_order_usd, min_notional)
        if min_quantity and min_quantity > 0:
            self.min_base_quantity = min_quantity

    def _ensure_grids(self, current_price: float) -> None:
        meta = self.state.setdefault("grid_meta", {}).copy()
        recentered = False
        if self.config.auto_range_enabled:
            pct = max(self.config.auto_range_pct, 0.0001)
            price_low = max(current_price * (1 - pct), 1e-8)
            price_high = current_price * (1 + pct)
        else:
            price_low = meta.get("price_low") or self.config.price_low
            price_high = meta.get("price_high") or self.config.price_high
            if price_low is None or price_low <= 0 or price_high <= price_low:
                price_low = current_price * 0.8
                price_high = current_price * 1.2

            if self.config.recenter_enabled:
                center = (price_low + price_high) / 2
                half_range = (price_high - price_low) / 2
                if half_range > 0:
                    offset_ratio = abs(current_price - center) / half_range
                    if offset_ratio >= self.config.recenter_trigger_offset_pct:
                        delta = current_price - center
                        price_low += delta
                        price_high += delta
                        recentered = True
                        self.logger.info(
                            "[重心调整] 偏移 %.2f%%，新区间 %.4f - %.4f",
                            offset_ratio * 100,
                            price_low,
                            price_high,
                        )

        meta.update({
            "price_low": price_low,
            "price_high": price_high,
            "last_center": (price_low + price_high) / 2,
        })
        self.state["grid_meta"] = meta
        self.config.price_low = price_low
        self.config.price_high = price_high

        self.outer_grid = GridStrategy(
            price_low,
            price_high,
            self.config.grid_count,
            spacing_pct=self.config.spacing_pct,
            name="outer",
        )

        if self.config.dual_grid_enabled:
            band = self.config.dual_inner_band_pct
            inner_low = max(current_price * (1 - band), 1e-8)
            inner_high = current_price * (1 + band)
            self.inner_grid = GridStrategy(
                inner_low,
                inner_high,
                max(self.config.grid_count, 4),
                spacing_pct=self.config.dual_inner_spacing_pct,
                name="inner",
            )
        else:
            self.inner_grid = None

    async def _iteration(self) -> None:
        try:
            price = await self.exchange.get_reference_price(self.config.symbol)
        except Exception as exc:
            self.logger.error("获取盘口失败: %s", exc)
            return

        pnl_quote = self._compute_pnl(price)
        self.logger.info(
            "[PnL] 当前价 %.4f | 已实现 %.2f | 未实现 %.2f | 总计 %.2f",
            price,
            pnl_quote["realized"],
            pnl_quote["unrealized"],
            pnl_quote["total"],
        )

        self.latest_price = price
        self._ensure_grids(price)

        spread_pct = self.exchange.latest_spread_pct() * 100
        spacing_pct = (self.config.spacing_pct or 0.0) * 100
        est_slippage = self.config.market_slippage_pct * 100
        self.logger.info(
            "[市场] 中价 %.4f | spread %.4f%% | spacing目标 %.4f%% | 预计滑点 %.4f%%",
            price,
            spread_pct,
            spacing_pct,
            est_slippage,
        )

        balances = await self._safe_fetch_balances()
        quote_info = balances.get(self.quote_asset, {}) or {}
        base_info = balances.get(self.base_asset, {}) or {}
        quote_available = float(quote_info.get("available", quote_info.get("total", 0.0) or 0.0))
        quote_locked = float(quote_info.get("locked", 0.0))
        quote_total = float(quote_info.get("total", quote_available + quote_locked))
        base_available = float(base_info.get("available", base_info.get("total", 0.0) or 0.0))
        base_locked = float(base_info.get("locked", 0.0))
        base_total = float(base_info.get("total", base_available + base_locked))
        max_budget = self.config.budget_total * self.config.budget_used_ratio
        allocated_cash = min(quote_total, max_budget)
        self.logger.info(
            "[账户同步] 现金 %.4f 可用 %.4f 冻结 %.4f | 币 %.8f 可用 %.8f 冻结 %.8f (总资金 %.2f, 使用上限 %.2f)",
            quote_total,
            quote_available,
            quote_locked,
            base_total,
            base_available,
            base_locked,
            self.config.budget_total,
            self.config.budget_total * self.config.budget_used_ratio,
        )
        self.state["cash_usdc"] = allocated_cash
        self.state["coin_amount"] = base_total

        remote_orders = await self._safe_fetch_orders()
        normalized_orders = self._normalize_orders(remote_orders)
        self.logger.info("[挂单同步] 拉取 %d 条", len(normalized_orders))
        self.state = self.state_store.sync_open_orders(self.state, normalized_orders)

        fills = await self._safe_fetch_fills()
        if fills:
            self.logger.info("[REST成交] 收到 %d 条", len(fills))
        else:
            self.logger.debug("[REST成交] 本轮无新成交")
        for fill in fills:
            level_price = float(fill.get("price", price))
            side = self._map_remote_side(fill.get("side"))
            qty = float(
                fill.get("quantity")
                or fill.get("qty")
                or fill.get("size")
                or fill.get("filledSize")
                or fill.get("executedQuantity")
                or 0.0
            )
            quote_qty = float(
                fill.get("quoteQuantity")
                or fill.get("quoteQty")
                or fill.get("filledValue")
                or fill.get("executedQuoteQuantity")
                or fill.get("cost")
                or (level_price * qty)
            )
            fill_id = str(fill.get("tradeId") or fill.get("orderId") or "")
            order_id = str(fill.get("orderId") or fill.get("id") or "")
            timestamp_ms = self._parse_timestamp_ms(fill.get("timestamp"))
            if qty <= 0:
                continue
            if timestamp_ms and timestamp_ms < self.fill_cutoff_ms:
                continue
            entry_price = None
            grid_type = "outer"
            if order_id:
                order_meta = self._find_local_order(order_id)
                if order_meta:
                    entry_price = float(
                        order_meta.get("level_price") or order_meta.get("price") or level_price
                    )
                    grid_type = order_meta.get("grid_type", "outer")
            if self._is_duplicate_fill(fill_id):
                continue
            self._apply_fill(
                level_price,
                side,
                qty,
                quote_qty,
                fill_id,
                timestamp_ms,
                entry_price=entry_price,
                grid_type=grid_type,
            )
            self._mark_fill_processed(fill_id)

        locked_buy, locked_sell = self._locked_exposure(self.state["open_orders"])
        free_cash = max(allocated_cash - locked_buy, 0.0)
        free_coin = max(self.state["coin_amount"] - locked_sell, 0.0)

        plans_buy: List[OrderPlan] = []
        plans_sell: List[OrderPlan] = []

        for tag, grid, share in self._strategy_budget_shares():
            if grid is None:
                continue
            cash_quota = free_cash * share
            coin_quota = free_coin * share
            buys, sells = grid.plan_orders(
                current_price=price,
                open_orders=self.state["open_orders"],
                filled_levels=self.state["filled_levels"],
                order_amount_usd=self.config.order_amount_usd,
                available_cash=cash_quota,
                coin_balance=coin_quota,
                price_precision=self.config.price_precision,
                size_precision=self.config.size_precision,
                min_notional=self.config.min_order_usd,
                size_step=self.config.size_step,
                min_quantity=self.min_base_quantity,
            )
            plans_buy.extend(buys)
            plans_sell.extend(sells)

        self._apply_market_logic(plans_buy + plans_sell, price)

        desired_keys = {
            (plan.side.upper(), round((plan.order_price or plan.level_price), 6))
            for plan in [*plans_buy, *plans_sell]
            if plan.order_type == "LIMIT"
        }
        ranges, fallback = self._grid_price_bounds()
        desired_keys |= self._existing_order_keys(self.state["open_orders"], ranges, fallback)

        cancel_ids = set(self._find_cancellations(self.state["open_orders"], desired_keys))
        cancel_ids.update(self._find_out_of_range_orders(self.state["open_orders"], ranges, fallback))
        if cancel_ids:
            await self.exchange.cancel_orders(list(cancel_ids))
            self.state["open_orders"] = [
                order
                for order in self.state["open_orders"]
                if order.get("id") not in cancel_ids
            ]
            self.logger.info("[撤单] 撤销 %d 单", len(cancel_ids))

        if plans_buy:
            self.logger.info(
                "[计划买单] %s",
                ", ".join(
                    [
                        f"{plan.grid_type}:{plan.quantity:.6f}@{(plan.order_price or plan.level_price):.4f}({plan.order_type})"
                        for plan in plans_buy
                    ]
                ),
            )
        if plans_sell:
            self.logger.info(
                "[计划卖单] %s",
                ", ".join(
                    [
                        f"{plan.grid_type}:{plan.quantity:.6f}@{(plan.order_price or plan.level_price):.4f}({plan.order_type})"
                        for plan in plans_sell
                    ]
                ),
            )

        await self._execute_plans(plans_buy + plans_sell)

        if plans_buy:
            self._log_planned_sells_from_buys(plans_buy)
        self._log_current_holdings(price)

        self.state_store.save(self.state)
        self.logger.info(
            "[状态] 价格 %.4f | 可用现金 %.2f | 币量 %.6f | 掛单 %d",
            price,
            self.state["cash_usdc"],
            self.state["coin_amount"],
            len(self.state["open_orders"]),
        )

    async def _execute_plans(self, plans: Sequence[OrderPlan]) -> None:
        for plan in plans:
            try:
                price = plan.order_price or plan.level_price
                result = await self.exchange.place_order(
                    self.config.symbol,
                    plan.side,
                    price,
                    plan.quantity,
                    plan.level_price,
                    order_type=plan.order_type,
                    grid_type=plan.grid_type,
                )
                self.logger.info(
                    "[下单] %s %.6f @ %.4f | type=%s | grid=%s | orderId=%s",
                    plan.side,
                    plan.quantity,
                    price,
                    plan.order_type,
                    plan.grid_type,
                    result.order_id,
                )
                self._append_order(result)
            except Exception as exc:
                self.logger.error(
                    "下单失败 %s@%.4f x %.6f: %s",
                    plan.side,
                    plan.level_price,
                    plan.quantity,
                    exc,
                )

    def _append_order(self, result: OrderResult) -> None:
        order = {
            "id": result.order_id,
            "side": result.side.upper(),
            "price": result.price,
            "size": result.quantity,
            "status": result.status,
            "level_price": result.level_price,
            "order_type": result.order_type,
            "grid_type": result.grid_type,
            "client_id": result.client_id,
        }
        self.state["open_orders"].append(order)

    @staticmethod
    def _locked_exposure(open_orders: Sequence[Dict[str, Any]]) -> Tuple[float, float]:
        buy_locked = 0.0
        sell_locked = 0.0
        for order in open_orders:
            side = order.get("side", "").upper()
            size = float(order.get("size", 0.0))
            price = float(order.get("price", 0.0))
            if side == "BUY":
                buy_locked += price * size
            elif side == "SELL":
                sell_locked += size
        return buy_locked, sell_locked

    async def _safe_fetch_balances(self) -> Dict[str, Dict[str, float]]:
        try:
            return await self.exchange.fetch_balances()
        except Exception as exc:
            self.logger.error("获取资产失败: %s", exc)
            fallback_cash = self.state.get("cash_usdc", 0.0) or 0.0
            fallback_coin = self.state.get("coin_amount", 0.0) or 0.0
            return {
                self.quote_asset: {
                    "available": fallback_cash,
                    "locked": 0.0,
                    "staked": 0.0,
                    "total": fallback_cash,
                },
                self.base_asset: {
                    "available": fallback_coin,
                    "locked": 0.0,
                    "staked": 0.0,
                    "total": fallback_coin,
                },
            }

    async def _safe_fetch_orders(self) -> List[Dict[str, Any]]:
        try:
            return await self.exchange.fetch_open_orders(self.config.symbol)
        except Exception as exc:
            self.logger.error("同步挂单失败: %s", exc)
            return self.state.get("open_orders", [])

    async def _safe_fetch_fills(self) -> List[Dict[str, Any]]:
        try:
            last_time = self.state.get("last_fill_time_ms")
            if last_time is not None:
                try:
                    last_time = int(last_time)
                except (TypeError, ValueError):
                    last_time = None
            if last_time is None:
                last_time = self.fill_cutoff_ms
                self.state["last_fill_time_ms"] = last_time
            self.logger.debug(
                "[REST成交] 拉取区间 from=%s to=now",
                last_time,
            )
            return await self.exchange.fetch_fills(
                self.config.symbol, last_time
            )
        except Exception as exc:
            self.logger.error("获取成交失败: %s", exc)
            return []

    async def _run_private_ws(self) -> None:
        if self.config.dry_run:
            return
        channels = [f"account.orderUpdate.{self.config.symbol}"]
        while not self.stop_event.is_set():
            try:
                self.logger.info("[WS] 开始监听 %s", channels)
                async for message in self.exchange.websocket_private(
                    channels, stop_event=self.stop_event
                ):
                    await self._handle_private_message(message)
                    if self.stop_event.is_set():
                        break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.logger.error("私有WS异常: %s", exc)
                await asyncio.sleep(self.config.reconnect_interval_sec)

    async def _handle_private_message(self, message: Dict[str, Any]) -> None:
        payload = message.get("data") if isinstance(message, dict) else message
        if not isinstance(payload, dict):
            return
        event = payload.get("e") or payload.get("event")
        fill_state = str(payload.get("X") or payload.get("status") or "").upper()
        qty = float(payload.get("l") or payload.get("quantity") or 0.0)
        if qty <= 0 and fill_state not in {"FILLED", "PARTIALFILLED"}:
            return
        self.logger.info("[WS成交] event=%s payload=%s", event, payload)
        side = self._map_remote_side(payload.get("S") or payload.get("side"))
        if qty <= 0:
            return
        price = float(payload.get("L") or payload.get("p") or payload.get("price") or 0.0)
        quote_qty = float(payload.get("Z") or payload.get("quoteQuantity") or (price * qty))
        order_id = str(payload.get("i") or payload.get("orderId") or payload.get("c") or "")
        client_raw = payload.get("c")
        try:
            client_id = int(client_raw)
        except (TypeError, ValueError):
            client_id = None
        fill_id = str(payload.get("t") or payload.get("tradeId") or payload.get("fillId") or "")
        timestamp_ms = self._parse_timestamp_ms(payload.get("T") or payload.get("E"))
        if timestamp_ms and timestamp_ms < self.fill_cutoff_ms:
            return
        if self._is_duplicate_fill(fill_id):
            return
        order_meta = self._find_local_order(order_id, client_id)
        if order_meta:
            grid_type = order_meta.get("grid_type", "outer")
        else:
            grid_type = self._grid_type_from_client_id(client_id)
        entry_price = (
            float(order_meta.get("level_price") or order_meta.get("price") or price)
            if order_meta
            else price
        )
        self._apply_fill(
            price,
            side,
            qty,
            quote_qty,
            fill_id,
            timestamp_ms,
            entry_price=entry_price,
            grid_type=grid_type,
        )
        self._mark_fill_processed(fill_id)
        if side == "BUY":
            await self._place_immediate_sell(entry_price, qty, grid_type)
            await self._place_replenish_buy(entry_price, grid_type)

    def _find_cancellations(
        self, open_orders: Sequence[Dict[str, Any]], desired_keys: set
    ) -> List[str]:
        cancel_ids: List[str] = []
        for order in open_orders:
            side = order.get("side", "").upper()
            price = round(float(order.get("price", 0.0)), 6)
            if (side, price) not in desired_keys:
                order_id = str(order.get("id") or order.get("orderId"))
                if order_id:
                    cancel_ids.append(order_id)
        return cancel_ids

    def _grid_price_bounds(self) -> Tuple[Dict[str, Tuple[float, float]], Tuple[float, float]]:
        ranges: Dict[str, Tuple[float, float]] = {}
        if self.outer_grid and self.outer_grid.levels:
            ranges["outer"] = (
                min(self.outer_grid.levels),
                max(self.outer_grid.levels),
            )
        if self.inner_grid and self.inner_grid.levels:
            ranges["inner"] = (
                min(self.inner_grid.levels),
                max(self.inner_grid.levels),
            )
        price_low = self.config.price_low or 0.0
        price_high = self.config.price_high or price_low
        if price_high < price_low:
            price_low, price_high = price_high, price_low
        fallback = (
            max(price_low, 0.0),
            max(price_high, max(price_low, 1.0)),
        )
        return ranges, fallback

    def _find_out_of_range_orders(
        self,
        open_orders: Sequence[Dict[str, Any]],
        ranges: Dict[str, Tuple[float, float]],
        fallback: Tuple[float, float],
    ) -> List[str]:
        cancel_ids: List[str] = []
        for order in open_orders:
            order_id = str(order.get("id") or order.get("orderId") or "")
            if not order_id:
                continue
            price = float(order.get("price", 0.0))
            grid_type = (order.get("grid_type") or "outer").lower()
            bounds = ranges.get(grid_type)
            if not bounds:
                bounds = fallback
            low, high = bounds
            if low is None or high is None:
                continue
            if price < low or price > high:
                cancel_ids.append(order_id)
        return cancel_ids

    def _existing_order_keys(
        self,
        open_orders: Sequence[Dict[str, Any]],
        ranges: Dict[str, Tuple[float, float]],
        fallback: Tuple[float, float],
    ) -> set:
        keys: set = set()
        active_status = {"open", "new", "partially_filled", "partiallyfilled", "partialfilled"}
        for order in open_orders:
            status = str(order.get("status", "open")).lower()
            if status not in active_status:
                continue
            price = round(float(order.get("price", 0.0)), 6)
            if price <= 0:
                continue
            side = order.get("side", "").upper()
            grid_type = (order.get("grid_type") or "outer").lower()
            bounds = ranges.get(grid_type) or fallback
            low, high = bounds
            if low <= price <= high:
                keys.add((side, price))
        return keys

    def _find_local_order(self, order_id: str, client_id: Optional[int] = None) -> Optional[Dict[str, Any]]:
        for order in self.state.get("open_orders", []):
            current_id = str(order.get("id") or order.get("orderId") or "")
            if order_id and current_id == order_id:
                return order
            if client_id is not None:
                local_client = order.get("client_id") or order.get("clientId")
                try:
                    local_client = int(local_client)
                except (TypeError, ValueError):
                    local_client = None
                if local_client is not None and local_client == client_id:
                    return order
        return None

    async def _place_immediate_sell(
        self, level_price: float, quantity: float, grid_type: str
    ) -> None:
        target = self._sell_target_from_entry(level_price, grid_type)
        price = quantize_down(target, self.config.price_precision)
        qty = self._align_quantity(quantity)
        if price <= 0 or qty <= 0:
            return
        if self._has_open_order(price, "SELL"):
            return
        _, locked_sell = self._locked_exposure(self.state.get("open_orders", []))
        free_coin = max(self.state.get("coin_amount", 0.0) - locked_sell, 0.0)
        if free_coin < qty:
            return
        try:
            result = await self.exchange.place_order(
                self.config.symbol,
                "SELL",
                price,
                qty,
                level_price,
                grid_type=grid_type,
            )
            self.logger.info(
                "[WS补单] SELL %.6f @ %.4f | grid=%s | orderId=%s",
                qty,
                price,
                grid_type,
                result.order_id,
            )
            self._append_order(result)
        except Exception as exc:
            self.logger.error(
                "[WS补单失败] SELL %.6f @ %.4f | grid=%s: %s",
                qty,
                price,
                grid_type,
                exc,
            )

    async def _place_replenish_buy(self, level_price: float, grid_type: str) -> None:
        grid = self.inner_grid if grid_type == "inner" else self.outer_grid
        if not grid:
            return
        target_price = self._next_lower_level_price(grid, level_price)
        if target_price is None:
            return
        price = quantize_down(target_price, self.config.price_precision)
        qty, notional = self._derive_buy_order(price)
        if qty <= 0 or notional <= 0:
            return
        if self._has_open_order(price, "BUY") or self._level_filled(price):
            return
        locked_buy, _ = self._locked_exposure(self.state.get("open_orders", []))
        free_cash = max(self.state.get("cash_usdc", 0.0) - locked_buy, 0.0)
        if free_cash < notional:
            return
        try:
            result = await self.exchange.place_order(
                self.config.symbol,
                "BUY",
                price,
                qty,
                price,
                grid_type=grid_type,
            )
            self.logger.info(
                "[WS补买] BUY %.6f @ %.4f | grid=%s | orderId=%s",
                qty,
                price,
                grid_type,
                result.order_id,
            )
            self._append_order(result)
        except Exception as exc:
            self.logger.error(
                "[WS补买失败] BUY %.6f @ %.4f | grid=%s: %s",
                qty,
                price,
                grid_type,
                exc,
            )

    def _align_quantity(self, quantity: float) -> float:
        qty = quantize_down(quantity, self.config.size_precision)
        size_step = self.config.size_step
        if size_step:
            qty = math.floor(qty / size_step) * size_step
        return max(qty, 0.0)

    def _has_open_order(self, price: float, side: str) -> bool:
        rounded = round(price, 6)
        active_status = {"open", "new", "partially_filled", "partiallyfilled", "partialfilled"}
        for order in self.state.get("open_orders", []):
            status = str(order.get("status", "open")).lower()
            if (
                round(float(order.get("price", 0.0)), 6) == rounded
                and order.get("side", "").upper() == side.upper()
                and status in active_status
            ):
                return True
        return False

    async def _cancel_all_orders(self) -> None:
        orders = self.state.get("open_orders", [])
        if not orders:
            return
        ids = [str(order.get("id") or order.get("orderId")) for order in orders]
        ids = [i for i in ids if i]
        if not ids:
            return
        try:
            await self.exchange.cancel_orders(ids)
            self.logger.info("[退出] 已取消 %d 笔挂单", len(ids))
        except Exception as exc:
            self.logger.error("[退出] 取消挂单失败: %s", exc)

    def _reset_state_on_exit(self) -> None:
        try:
            default_state = json.loads(json.dumps(DEFAULT_STATE))
            self.state_store.save(default_state)
            self.state = self.state_store.load()
            self.logger.info("[退出] 已清空本地 state.json")
        except Exception as exc:
            self.logger.error("[退出] 清理 state 失败: %s", exc)

    def _next_lower_level_price(
        self, grid: GridStrategy, current_level: float
    ) -> Optional[float]:
        levels = getattr(grid, "levels", [])
        if not levels:
            return None
        rounded_current = round(current_level, 6)
        target_idx: Optional[int] = None
        for idx, level in enumerate(levels):
            if round(level, 6) == rounded_current:
                target_idx = idx
                break
        if target_idx is None:
            # 若未找到精准索引，寻找小于当前价的最近一档
            for idx, level in enumerate(levels):
                if level < current_level:
                    target_idx = idx
            if target_idx is None:
                return None
        if target_idx <= 0:
            return None
        return levels[target_idx - 1]

    def _derive_buy_order(self, price: float) -> Tuple[float, float]:
        if price <= 0:
            return 0.0, 0.0
        base_qty = self.config.order_amount_usd / price
        qty = self._align_quantity(base_qty)
        min_qty = self._align_quantity(self.min_base_quantity)
        if min_qty and qty < min_qty:
            qty = self._align_quantity(min_qty)
        notional = qty * price
        if notional < self.config.min_order_usd:
            qty = self._align_quantity((self.config.min_order_usd / price) + 1e-8)
            notional = qty * price
        if qty <= 0 or notional < self.config.min_order_usd:
            return 0.0, 0.0
        return qty, notional

    def _level_filled(self, price: float) -> bool:
        rounded = round(price, 6)
        for lvl in self.state.get("filled_levels", []):
            if round(lvl, 6) == rounded:
                return True
        return False

    def _sell_target_from_entry(self, entry_price: float, grid_type: str) -> float:
        grid = self.inner_grid if grid_type == "inner" else self.outer_grid
        if grid:
            return grid.sell_target_for_price(entry_price)
        spacing = self.config.spacing_pct or 0.005
        return entry_price * (1 + spacing)

    def _normalize_orders(self, orders: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
        normalized = []
        for order in orders:
            order_id = str(order.get("id") or order.get("orderId") or "")
            if not order_id:
                continue
            price = float(
                order.get("price")
                or order.get("orderPrice")
                or order.get("limit_price")
                or 0.0
            )
            size = float(order.get("size") or order.get("origQty") or order.get("quantity") or 0.0)
            status = order.get("status") or order.get("state") or "open"
            client_raw = order.get("clientId") or order.get("c") or order.get("client_id")
            try:
                client_id = int(client_raw)
            except (TypeError, ValueError):
                client_id = None
            grid_type_raw = order.get("grid_type")
            if isinstance(grid_type_raw, str) and grid_type_raw:
                grid_type = grid_type_raw.lower()
            else:
                grid_type = None
            if grid_type not in {"inner", "outer"}:
                grid_type = self._grid_type_from_client_id(client_id)
            normalized.append(
                {
                    "id": order_id,
                    "side": self._map_remote_side(order.get("side")),
                    "price": price,
                    "size": size,
                    "status": status.lower(),
                    "level_price": price,
                    "order_type": order.get("orderType", "LIMIT"),
                    "grid_type": grid_type,
                    "client_id": client_id,
                }
            )
        return normalized

    def _log_planned_sells_from_buys(self, buys: Sequence[OrderPlan]) -> None:
        sell_targets = []
        for plan in buys:
            target_price = self._sell_target_from_entry(plan.level_price, plan.grid_type)
            sell_targets.append(f"{plan.grid_type}:{target_price:.4f}")
        if sell_targets:
            self.logger.info("[推导卖价] %s", ", ".join(sell_targets))

    def _log_current_holdings(self, current_price: float) -> None:
        if not self.state.get("filled_levels"):
            return
        targets = []
        multiplier = 1 + (self.config.spacing_pct or 0.0)
        for lvl in self.state["filled_levels"]:
            targets.append(f"{lvl * multiplier:.4f}")
        if targets:
            self.logger.info(
                "[持仓卖价] 当前价 %.4f | 目标 %s",
                current_price,
                ", ".join(targets),
            )

    def _strategy_budget_shares(self) -> List[Tuple[str, GridStrategy, float]]:
        strategies: List[Tuple[str, GridStrategy, float]] = []
        inner_share = (
            self.config.dual_inner_share_of_budget if self.inner_grid else 0.0
        )
        inner_share = min(max(inner_share, 0.0), 0.9)
        outer_share = 1.0 - inner_share if self.outer_grid else 0.0
        if self.outer_grid:
            strategies.append(("outer", self.outer_grid, outer_share))
        if self.inner_grid:
            strategies.append(("inner", self.inner_grid, inner_share))
        if not strategies:
            return []
        share_sum = sum(share for _, _, share in strategies)
        if share_sum <= 0:
            equal = 1 / len(strategies)
            return [(name, grid, equal) for name, grid, _ in strategies]
        return [(name, grid, share / share_sum) for name, grid, share in strategies]

    def _apply_market_logic(
        self, plans: Sequence[OrderPlan], current_price: float
    ) -> None:
        if not self.config.use_market_when_missed:
            return
        threshold = self.config.market_order_trigger_pct or (
            self.config.spacing_pct or 0.002
        )
        for plan in plans:
            if plan.order_type != "LIMIT":
                continue
            side = plan.side.upper()
            target_price = plan.order_price or plan.level_price
            if target_price <= 0:
                continue
            if side == "BUY" and current_price <= target_price * (1 - threshold):
                plan.order_type = "MARKET"
                plan.order_price = current_price
            elif side == "SELL" and current_price >= target_price * (1 + threshold):
                plan.order_type = "MARKET"
                plan.order_price = current_price

    @staticmethod
    def _map_remote_side(side: Any) -> str:
        if not side:
            return ""
        side_str = str(side).lower()
        if side_str in {"bid", "buy"}:
            return "BUY"
        if side_str in {"ask", "sell"}:
            return "SELL"
        return str(side).upper()

    @staticmethod
    def _grid_type_from_client_id(client_id: Any) -> str:
        try:
            value = int(client_id)
        except (TypeError, ValueError):
            return "outer"
        prefix = value // 1_000_000_000
        if prefix == 2:
            return "inner"
        return "outer"

    @staticmethod
    def _parse_timestamp_ms(value: Any) -> int | None:
        if not value:
            return None
        try:
            if isinstance(value, (int, float)):
                magnitude = abs(int(value))
                return int(value if magnitude <= 10**12 else magnitude / 1000)
            value_str = str(value)
            if value_str.isdigit():
                magnitude = abs(int(value_str))
                return int(magnitude if magnitude <= 10**12 else magnitude / 1000)
            from datetime import datetime

            ts = datetime.fromisoformat(value_str.replace("Z", "+00:00"))
            return int(ts.timestamp() * 1000)
        except Exception:
            return None

    def _init_fill_log(self, state_path: Path) -> Path:
        fills_dir = state_path.parent / "fills"
        fills_dir.mkdir(parents=True, exist_ok=True)
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        path = fills_dir / f"fills_{ts}.json"
        path.write_text(json.dumps({"completed": [], "pending": []}, ensure_ascii=False, indent=2), encoding="utf-8")
        return path

    def _init_pnl_state(self) -> Dict[str, Any]:
        return {
            "realized_quote": 0.0,
            "position_levels": [],
        }

    def _update_pnl(
        self,
        level_price: float,
        side: str,
        qty: float,
        quote_qty: float,
        entry_price: float | None,
        grid_type: str,
    ) -> None:
        positions = self._pnl_state["position_levels"]
        side = side.upper()
        if side == "BUY":
            entry = entry_price or level_price
            positions.append({"price": entry, "qty": qty})
            return

        if side != "SELL" or not positions:
            return

        remaining = qty
        sell_price = level_price
        realized = 0.0
        i = 0
        while remaining > 1e-12 and i < len(positions):
            pos = positions[i]
            available = pos.get("qty", 0.0)
            if available <= 0:
                positions.pop(i)
                continue
            use_qty = min(available, remaining)
            entry = pos.get("price", sell_price)
            realized += (sell_price - entry) * use_qty
            pos["qty"] = available - use_qty
            remaining -= use_qty
            if pos["qty"] <= 1e-12:
                positions.pop(i)
            else:
                i += 1

        self._pnl_state["realized_quote"] += realized

    def _compute_pnl(self, current_price: float) -> Dict[str, float]:
        realized = self._pnl_state.get("realized_quote", 0.0)
        positions = self._pnl_state.get("position_levels", [])
        unrealized = 0.0
        for pos in positions:
            qty = pos.get("qty", 0.0)
            entry = pos.get("price", current_price)
            if qty <= 0:
                continue
            unrealized += (current_price - entry) * qty
        total = realized + unrealized
        return {"realized": realized, "unrealized": unrealized, "total": total}

    def _record_fill_log(
        self,
        entry: Dict[str, Any],
        side: str,
        entry_price: float | None,
        grid_type: str,
    ) -> None:
        log = self.session_fills
        if not isinstance(log, dict):
            log = {"completed": list(log), "pending": []}
            self.session_fills = log
        if side.upper() == "BUY":
            target_price = self._sell_target_from_entry(entry_price or entry["price"], grid_type)
            pending_entry = {
                "buy": entry,
                "target_sell_price": target_price,
                "entry_price": entry_price or entry["price"],
                "grid_type": grid_type,
                "sell_fill_id": None,
                "buy_fill_id": entry.get("fill_id"),
            }
            log["pending"].append(pending_entry)
        else:
            self._close_pending_entry(entry, entry_price, log)
        try:
            with self.fill_log_path.open("w", encoding="utf-8") as f:
                json.dump(log, f, ensure_ascii=False, indent=2)
        except Exception as exc:
            self.logger.error("写入成交日志失败: %s", exc)

    def _close_pending_entry(
        self,
        sell_entry: Dict[str, Any],
        entry_price: float | None,
        log: Dict[str, List[Dict[str, Any]]],
    ) -> None:
        pending = log.get("pending", [])
        match_idx = None
        rounded_price = round(entry_price or sell_entry.get("price", 0.0), 6)
        qty = sell_entry.get("quantity")
        sell_ts = sell_entry.get("timestamp_ms") or 0
        for idx, item in enumerate(pending):
            buy = item.get("buy", {})
            buy_price = round(buy.get("price", 0.0), 6)
            buy_qty = buy.get("quantity")
            buy_ts = buy.get("timestamp_ms") or 0
            if (
                buy_price == rounded_price
                and buy_qty == qty
                and item.get("grid_type") == sell_entry.get("grid_type")
                and sell_ts >= buy_ts
            ):
                match_idx = idx
                break
        if match_idx is None:
            log.setdefault("completed", []).append({"buy": None, "sell": sell_entry, "sell_fill_id": sell_entry.get("fill_id")})
            return
        match = pending.pop(match_idx)
        match["sell"] = sell_entry
        match["sell_fill_id"] = sell_entry.get("fill_id")
        log.setdefault("completed", []).append(match)

    def _apply_fill(
        self,
        level_price: float,
        side: str,
        qty: float,
        quote_qty: float,
        fill_id: str | None,
        timestamp_ms: int | None,
        entry_price: float | None = None,
        grid_type: str | None = None,
    ) -> None:
        grid_type = grid_type or "outer"
        self.state = self.state_store.record_fill(
            self.state,
            level_price,
            side,
            qty,
            quote_qty,
            fill_id=fill_id,
            timestamp_ms=timestamp_ms,
            entry_price=entry_price,
        )
        self.logger.info(
            "[成交] %s %.6f @ %.4f | quote %.2f | fillId %s",
            side,
            qty,
            level_price,
            quote_qty,
            fill_id,
        )
        log_entry = {
            "timestamp_ms": timestamp_ms,
            "timestamp": datetime.utcfromtimestamp(timestamp_ms / 1000).isoformat()
            if timestamp_ms
            else None,
            "side": side,
            "price": level_price,
            "quantity": qty,
            "quote_quantity": quote_qty,
            "fill_id": fill_id,
            "grid_type": grid_type,
        }
        self._record_fill_log(log_entry, side, entry_price, grid_type)
        self._update_pnl(level_price, side, qty, quote_qty, entry_price, grid_type)

    def _is_duplicate_fill(self, fill_id: Optional[str]) -> bool:
        if not fill_id:
            return False
        return fill_id in self._recent_fill_set

    def _mark_fill_processed(self, fill_id: Optional[str]) -> None:
        if not fill_id or fill_id in self._recent_fill_set:
            return
        self._recent_fill_set.add(fill_id)
        self._recent_fill_ids.append(fill_id)
        while len(self._recent_fill_ids) > self._recent_fill_limit:
            old = self._recent_fill_ids.popleft()
            self._recent_fill_set.discard(old)

    @staticmethod
    def _split_symbol(symbol: str) -> Tuple[str, str]:
        if "_" in symbol:
            base, quote = symbol.split("_", 1)
            return base.upper(), quote.upper()
        raise ValueError("symbol 需使用 BASE_QUOTE 格式，如 BTC_USDC")


async def async_main(args) -> None:
    bot = GridBot(Path(args.config), Path(args.state))
    await bot.start()


def main() -> None:
    parser = argparse.ArgumentParser(description="Backpack 网格交易脚本")
    parser.add_argument("--config", default="config.yaml", help="配置文件路径")
    parser.add_argument("--state", default="state.json", help="状态文件路径")
    args = parser.parse_args()
    try:
        asyncio.run(async_main(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
