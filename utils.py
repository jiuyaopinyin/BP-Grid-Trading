"""通用工具模块：负责配置加载、日志初始化以及精度处理。"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN
from pathlib import Path
from typing import Any, Dict

import yaml


DEFAULT_CONFIG_PATH = Path("config.yaml")


@dataclass
class Config:
    """运行所需的核心配置。"""

    symbol: str
    price_low: float
    price_high: float
    grid_count: int
    budget_total: float
    budget_used_ratio: float
    order_amount_usd: float
    polling_interval_sec: float
    api_key: str
    api_secret: str
    rest_base_url: str = "https://api.backpack.exchange"
    ws_public_url: str = "wss://ws.backpack.exchange"
    ws_private_url: str = "wss://ws.backpack.exchange"
    dry_run: bool = False
    price_precision: int = 4
    size_precision: int = 6
    size_step: float | None = None
    min_order_usd: float = 5.0
    reconnect_interval_sec: float = 5.0
    auto_range_enabled: bool = False
    auto_range_pct: float = 0.1
    signature_window_ms: int = 5000
    market_type: str = "SPOT"
    fill_history_lookback_ms: int = 300000
    spacing_pct: float | None = None
    use_market_when_missed: bool = False
    market_order_trigger_pct: float = 0.002
    market_slippage_pct: float = 0.001
    dual_grid_enabled: bool = False
    dual_inner_band_pct: float = 0.03
    dual_inner_spacing_pct: float = 0.004
    dual_inner_share_of_budget: float = 0.3
    recenter_enabled: bool = False
    recenter_trigger_offset_pct: float = 0.33


def load_config(path: Path | str = DEFAULT_CONFIG_PATH) -> Config:
    """从 YAML 读取配置并做基本校验。"""

    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"配置文件不存在: {config_path}")

    with config_path.open("r", encoding="utf-8") as f:
        raw: Dict[str, Any] = yaml.safe_load(f) or {}

    required = [
        "symbol",
        "price_low",
        "price_high",
        "grid_count",
        "budget_total",
        "budget_used_ratio",
        "order_amount_usd",
        "polling_interval_sec",
        "api_key",
        "api_secret",
    ]
    missing = [key for key in required if key not in raw]
    if missing:
        raise ValueError(f"配置缺少字段: {', '.join(missing)}")

    if raw["price_low"] <= 0 or raw["price_high"] <= raw["price_low"]:
        raise ValueError("price_high 必须大于 price_low 且二者都大于 0")
    if raw["grid_count"] < 2:
        raise ValueError("grid_count 至少为 2")
    if not (0 < raw["budget_used_ratio"] <= 1.0):
        raise ValueError("budget_used_ratio 需在 (0, 1] 范围内")
    if raw.get("auto_range_pct") is not None and raw["auto_range_pct"] <= 0:
        raise ValueError("auto_range_pct 必须大于 0")
    if raw.get("signature_window_ms") is not None:
        window = raw["signature_window_ms"]
        if not (0 < window <= 60000):
            raise ValueError("signature_window_ms 需在 (0, 60000] 毫秒内")
    if raw.get("market_type") is not None:
        raw["market_type"] = str(raw["market_type"]).upper()
    if raw.get("market_type") not in {None, "SPOT", "PERP", "IPERP", "DATED", "PREDICTION", "RFQ"}:
        raise ValueError("market_type 需为文档支持的 MarketType，如 SPOT/ PERP 等")
    if raw.get("spacing_pct") is not None and raw["spacing_pct"] <= 0:
        raise ValueError("spacing_pct 必须大于 0")
    if raw.get("market_order_trigger_pct") is not None and raw["market_order_trigger_pct"] <= 0:
        raise ValueError("market_order_trigger_pct 必须大于 0")
    if raw.get("market_slippage_pct") is not None and raw["market_slippage_pct"] < 0:
        raise ValueError("market_slippage_pct 不能为负")
    if raw.get("dual_inner_share_of_budget") is not None:
        share = raw["dual_inner_share_of_budget"]
        if not (0 <= share < 1):
            raise ValueError("dual_inner_share_of_budget 需在 [0,1) 范围")
    if raw.get("dual_inner_band_pct") is not None and raw["dual_inner_band_pct"] <= 0:
        raise ValueError("dual_inner_band_pct 必须大于 0")
    if raw.get("dual_inner_spacing_pct") is not None and raw["dual_inner_spacing_pct"] <= 0:
        raise ValueError("dual_inner_spacing_pct 必须大于 0")
    if raw.get("recenter_trigger_offset_pct") is not None and raw["recenter_trigger_offset_pct"] <= 0:
        raise ValueError("recenter_trigger_offset_pct 必须大于 0")
    if raw.get("fill_history_lookback_ms") is not None and raw["fill_history_lookback_ms"] <= 0:
        raise ValueError("fill_history_lookback_ms 必须大于 0")

    return Config(**raw)


def init_logger(name: str = "grid") -> logging.Logger:
    """初始化统一的日志格式。"""

    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    handler = logging.StreamHandler()
    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    return logger


def quantize_down(value: float, precision: int) -> float:
    """按照交易所精度（向下取整）截断。"""

    exp = Decimal("1" if precision == 0 else f"1e-{precision}")
    return float(Decimal(str(value)).quantize(exp, rounding=ROUND_DOWN))


def clamp_order_amount(value: float, min_notional: float) -> float:
    """确保单笔订单金额不低于最小名义金额。"""

    return value if value >= min_notional else 0.0


def pretty_dumps(data: Dict[str, Any]) -> str:
    return json.dumps(data, ensure_ascii=False, indent=2, sort_keys=True)
    if raw.get("size_step") is not None and raw["size_step"] <= 0:
        raise ValueError("size_step 必须大于 0")
