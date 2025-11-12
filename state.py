"""状态持久化模块。"""

from __future__ import annotations

import json
from pathlib import Path
from threading import Lock
from typing import Any, Dict, List


DEFAULT_STATE = {
    "cash_usdc": 0.0,
    "coin_amount": 0.0,
    "open_orders": [],
    "filled_levels": [],
    "last_fill_id": None,
    "last_fill_time_ms": None,
    "grid_meta": {
        "price_low": None,
        "price_high": None,
        "last_center": None,
    },
}


class StateStore:
    """负责在每轮循环后快速落盘。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = Lock()

    def load(self) -> Dict[str, Any]:
        with self._lock:
            if not self.path.exists():
                self._write(DEFAULT_STATE.copy())
                return DEFAULT_STATE.copy()

            with self.path.open("r", encoding="utf-8") as f:
                data = json.load(f)

        return self._ensure_fields(data)

    def save(self, state: Dict[str, Any]) -> None:
        with self._lock:
            self._write(self._ensure_fields(state))

    def reset(self) -> None:
        with self._lock:
            self._write(DEFAULT_STATE.copy())

    def record_fill(
        self,
        state: Dict[str, Any],
        level_price: float,
        side: str,
        base_amount: float,
        quote_amount: float,
        fill_id: str | None = None,
        timestamp_ms: int | None = None,
        entry_price: float | None = None,
    ) -> Dict[str, Any]:
        """根据成交方向更新余额与 filled_levels。"""

        level_rounded = round(level_price, 8)
        entry_rounded = round(entry_price, 8) if entry_price else level_rounded

        if side.upper() == "BUY":
            state["cash_usdc"] -= quote_amount
            state["coin_amount"] += base_amount
            if not any(round(lvl, 8) == level_rounded for lvl in state["filled_levels"]):
                state["filled_levels"].append(level_price)
        else:
            state["cash_usdc"] += quote_amount
            state["coin_amount"] -= base_amount
            state["filled_levels"] = [
                lvl for lvl in state["filled_levels"] if round(lvl, 8) != level_rounded
            ]
            if entry_price:
                state["filled_levels"] = [
                    lvl for lvl in state["filled_levels"] if round(lvl, 8) != entry_rounded
                ]

        state["open_orders"] = [
            order
            for order in state["open_orders"]
            if not (
                round(float(order.get("level_price", 0.0)), 8)
                == round(level_price, 8)
                and order.get("side", "").upper() == side.upper()
            )
        ]
        if fill_id:
            state["last_fill_id"] = fill_id
        if timestamp_ms:
            normalized = int(timestamp_ms)
            if abs(normalized) > 10**12:
                normalized = int(normalized / 1000)
            state["last_fill_time_ms"] = normalized
        return state

    def sync_open_orders(
        self, state: Dict[str, Any], remote_orders: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        local_orders: List[Dict[str, Any]] = state.get("open_orders", []) or []

        merged: Dict[str, Dict[str, Any]] = {}
        for order in local_orders:
            order_id = str(order.get("id") or order.get("orderId") or "")
            if not order_id:
                continue
            merged[order_id] = order.copy()

        ordered_ids: List[str] = []
        for order in remote_orders:
            order_id = str(order.get("id") or order.get("orderId") or "")
            if not order_id:
                continue
            base = merged.get(order_id, {})
            combined = base.copy()
            combined.update(order)
            merged[order_id] = combined
            ordered_ids.append(order_id)

        result: List[Dict[str, Any]] = []
        seen = set()
        for order_id in ordered_ids:
            if order_id in seen:
                continue
            seen.add(order_id)
            result.append(merged[order_id])

        for order_id, order in merged.items():
            if order_id in seen:
                continue
            result.append(order)

        state["open_orders"] = result
        return self._ensure_fields(state)

    def _write(self, data: Dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self.path.with_suffix(".tmp")
        with tmp_path.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2, sort_keys=True)
        tmp_path.replace(self.path)

    def _ensure_fields(self, data: Dict[str, Any]) -> Dict[str, Any]:
        for key, value in DEFAULT_STATE.items():
            data.setdefault(key, value if not isinstance(value, list) else value.copy())
        if not isinstance(data.get("open_orders"), list):
            data["open_orders"] = []
        if not isinstance(data.get("filled_levels"), list):
            data["filled_levels"] = []
        if not isinstance(data.get("grid_meta"), dict):
            data["grid_meta"] = DEFAULT_STATE["grid_meta"].copy()
        if "last_fill_time_ms" not in data:
            data["last_fill_time_ms"] = None
        return data
