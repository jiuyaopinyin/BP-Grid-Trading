"""网格生成及下单计划模块。"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Dict, List, Sequence, Tuple

from utils import quantize_down


@dataclass
class OrderPlan:
    level_index: int
    level_price: float  # 网格参考价格（买入价）
    side: str
    quantity: float
    notional: float
    grid_type: str = "outer"
    order_type: str = "LIMIT"
    order_price: float | None = None  # 实际挂单价格
    entry_price: float | None = None  # 对于卖单，记录原始买入价


class GridStrategy:
    def __init__(
        self,
        price_low: float,
        price_high: float,
        grid_count: int,
        spacing_pct: float | None = None,
        name: str = "outer",
    ):
        if price_low <= 0 or price_high <= price_low:
            raise ValueError("无效价格区间")
        if grid_count < 2 and (spacing_pct is None or spacing_pct <= 0):
            raise ValueError("grid_count 至少为 2")

        self.price_low = price_low
        self.price_high = price_high
        self.grid_count = grid_count
        self.spacing_pct = spacing_pct
        self.name = name
        self.levels = self._build_levels()

    def _build_levels(self) -> List[float]:
        if self.spacing_pct and self.spacing_pct > 0:
            ratio = 1 + self.spacing_pct
            levels = []
            price = self.price_low
            max_levels = max(self.grid_count, 2) if self.grid_count else None
            while price <= self.price_high * (1 + 1e-9):
                levels.append(price)
                if max_levels and len(levels) >= max_levels:
                    break
                price *= ratio
            if len(levels) < 2:
                levels.append(self.price_high)
            return levels
        if self.grid_count == 1:
            return [self.price_low]
        ratio = (self.price_high / self.price_low) ** (1 / (self.grid_count - 1))
        return [self.price_low * (ratio**i) for i in range(self.grid_count)]

    def plan_orders(
        self,
        current_price: float,
        open_orders: Sequence[Dict],
        filled_levels: Sequence[float],
        order_amount_usd: float,
        available_cash: float,
        coin_balance: float,
        price_precision: int,
        size_precision: int,
        min_notional: float,
        size_step: float | None = None,
        min_quantity: float = 0.0,
    ) -> Tuple[List[OrderPlan], List[OrderPlan]]:
        """基于当前价格和仓位给出买卖挂单计划。"""

        buy_plans: List[OrderPlan] = []
        sell_plans: List[OrderPlan] = []
        holdings = set(round(level, price_precision + 2) for level in filled_levels)
        step = self._effective_step(size_step, size_precision)
        min_quantity_aligned = self._round_up_to_step(min_quantity, step)
        buy_candidates: List[Tuple[float, OrderPlan]] = []
        sell_candidates: List[Tuple[float, OrderPlan]] = []
        buy_window_pct = 0.02
        buy_limit = 6
        sell_limit = 2

        for idx, level_price in enumerate(self.levels):
            price = quantize_down(level_price, price_precision)
            if price <= 0:
                continue

            has_position = self._match_level(holdings, price)
            buy_exists = self._has_open(open_orders, price, "BUY")
            sell_exists = self._has_open(open_orders, price, "SELL")

            base_qty = order_amount_usd / price if price > 0 else 0.0
            base_qty = quantize_down(self._round_down_to_step(base_qty, step), size_precision)

            if min_quantity_aligned and base_qty < min_quantity_aligned:
                base_qty = self._round_up_to_step(min_quantity_aligned, step)

            min_notional_required = max(min_notional, (min_quantity_aligned or 0.0) * price)
            if min_notional_required > 0 and base_qty * price < min_notional_required:
                base_qty = self._round_up_to_step(min_notional_required / price, step)

            base_qty = quantize_down(base_qty, size_precision)
            notional = base_qty * price
            if notional < min_notional_required or base_qty <= 0:
                continue

            if current_price > price and (not has_position) and not buy_exists:
                if current_price - price <= current_price * buy_window_pct:
                    plan = OrderPlan(
                        idx,
                        price,
                        "BUY",
                        base_qty,
                        notional,
                        grid_type=self.name,
                        order_price=price,
                        entry_price=price,
                    )
                    buy_candidates.append((current_price - price, plan))

            if has_position and not sell_exists:
                target_price = self._sell_price(idx)
                order_price = quantize_down(target_price, price_precision)
                sell_notional = order_price * base_qty
                if order_price > current_price:
                    plan = OrderPlan(
                        idx,
                        price,
                        "SELL",
                        base_qty,
                        sell_notional,
                        grid_type=self.name,
                        order_price=order_price,
                        entry_price=price,
                    )
                    sell_candidates.append((order_price - current_price, plan))

        buy_candidates.sort(key=lambda item: item[0])
        for _, plan in buy_candidates:
            if len(buy_plans) >= buy_limit:
                break
            if available_cash >= plan.notional:
                plan.order_price = plan.order_price or plan.level_price
                plan.entry_price = plan.entry_price or plan.level_price
                buy_plans.append(plan)
                available_cash -= plan.notional

        sell_candidates.sort(key=lambda item: item[0])
        for _, plan in sell_candidates:
            if len(sell_plans) >= sell_limit:
                break
            if coin_balance >= plan.quantity:
                plan.order_price = plan.order_price or plan.level_price
                plan.entry_price = plan.entry_price or plan.level_price
                sell_plans.append(plan)
                coin_balance -= plan.quantity

        return buy_plans, sell_plans

    def _sell_price(self, idx: int) -> float:
        if idx + 1 < len(self.levels):
            return self.levels[idx + 1]
        if self.spacing_pct and self.spacing_pct > 0:
            return self.levels[idx] * (1 + self.spacing_pct)
        if self.grid_count > 1:
            ratio = (self.levels[-1] / self.levels[0]) ** (1 / (self.grid_count - 1))
        else:
            ratio = 1.01
        return self.levels[idx] * ratio

    def sell_target_for_price(self, level_price: float) -> float:
        rounded = round(level_price, 6)
        for idx, level in enumerate(self.levels):
            if round(level, 6) == rounded:
                return self._sell_price(idx)
        # fallback：若非精确落在网格上，按 spacing_pct 推导
        if self.spacing_pct and self.spacing_pct > 0:
            return level_price * (1 + self.spacing_pct)
        if len(self.levels) > 1:
            ratio = (self.levels[-1] / self.levels[0]) ** (1 / (len(self.levels) - 1))
        else:
            ratio = 1.01
        return level_price * ratio

    @staticmethod
    def _effective_step(size_step: float | None, size_precision: int) -> float | None:
        if size_step and size_step > 0:
            return size_step
        if size_precision is None or size_precision < 0:
            return None
        return 10 ** (-size_precision)

    @staticmethod
    def _round_down_to_step(value: float, step: float | None) -> float:
        if not step or step <= 0:
            return value
        return math.floor((value + 1e-12) / step) * step

    @staticmethod
    def _round_up_to_step(value: float, step: float | None) -> float:
        if not step or step <= 0:
            return value
        return math.ceil((value - 1e-12) / step) * step

    def _has_open(self, open_orders: Sequence[Dict], price: float, side: str) -> bool:
        target_price = round(price, 8)
        target_side = side.upper()
        active_status = {"open", "new", "partially_filled", "partiallyfilled", "partialfilled"}
        for order in open_orders:
            status = str(order.get("status", "open")).lower()
            if status not in active_status:
                continue
            if (
                round(float(order.get("price", 0.0)), 8) == target_price
                and order.get("side", "").upper() == target_side
            ):
                return True
        return False

    def _match_level(self, holdings: set, price: float) -> bool:
        return round(price, 6) in holdings


class BacktestEngine:
    """极简历史回测骨架。"""

    def __init__(self, strategy: GridStrategy):
        self.strategy = strategy

    def run(
        self,
        prices: Sequence[float],
        initial_cash: float,
        order_amount_usd: float,
        price_precision: int,
        size_precision: int,
        min_notional: float,
        size_step: float | None = None,
        min_quantity: float = 0.0,
    ) -> Dict[str, float]:
        cash = initial_cash
        coin = 0.0
        state = {"open_orders": [], "filled_levels": []}
        for price in prices:
            buys, sells = self.strategy.plan_orders(
                current_price=price,
                open_orders=state["open_orders"],
                filled_levels=state["filled_levels"],
                order_amount_usd=order_amount_usd,
                available_cash=cash,
                coin_balance=coin,
                price_precision=price_precision,
                size_precision=size_precision,
                min_notional=min_notional,
                size_step=size_step,
                min_quantity=min_quantity,
            )
            for order in buys:
                if cash >= order.notional:
                    cash -= order.notional
                    coin += order.quantity
                    state["filled_levels"].append(order.level_price)
            for order in sells:
                if coin >= order.quantity:
                    coin -= order.quantity
                    cash += order.notional
                    state["filled_levels"] = [
                        lvl for lvl in state["filled_levels"] if lvl != order.level_price
                    ]
        return {"cash": cash, "coin": coin}
