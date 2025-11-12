"""Backpack 交易所 HTTP/WebSocket 封装。"""

from __future__ import annotations

import asyncio
import base64
import json
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal
import random
from typing import Any, AsyncGenerator, Awaitable, Callable, Dict, List, Optional, Sequence
from urllib.parse import urlencode

import httpx
import websockets
from nacl.signing import SigningKey


class ExchangeError(Exception):
    pass


class WebSocketClient:
    def __init__(self, url: str, name: str, logger):
        self.url = url
        self.name = name
        self.logger = logger
        self._connection: Optional[websockets.WebSocketClientProtocol] = None
        self._lock = asyncio.Lock()
        self._on_reconnect: Optional[Callable[[], Awaitable[None]]] = None

    def set_reconnect_handler(
        self, handler: Optional[Callable[[], Awaitable[None]]]
    ) -> None:
        self._on_reconnect = handler

    async def connect(self) -> websockets.WebSocketClientProtocol:
        handler: Optional[Callable[[], Awaitable[None]]] = None
        async with self._lock:
            conn = self._connection
            if conn is not None:
                closed = getattr(conn, "closed", True)
                if not closed:
                    return conn
                code = getattr(conn, "close_code", None)
                reason = getattr(conn, "close_reason", "")
                self.logger.warning(
                    "[WS-%s] 发现关闭的旧连接 code=%s reason=%s",
                    self.name,
                    code,
                    reason or "",
                )
                self._connection = None
            self.logger.info("[WS-%s] 准备新连接", self.name)
            self._connection = await websockets.connect(
                self.url, ping_interval=20, ping_timeout=20
            )
            handler = self._on_reconnect
            self.logger.info("[WS-%s] 已连接", self.name)
            conn = self._connection
        if handler:
            try:
                await handler()
            except Exception as exc:
                self.logger.error("[WS-%s] 重连订阅失败: %s", self.name, exc)
                await self.close()
                raise
        return conn

    async def send(self, payload: Dict[str, Any]) -> None:
        conn = await self.connect()
        await conn.send(json.dumps(payload))

    async def listen(self) -> AsyncGenerator[Dict[str, Any], None]:
        while True:
            try:
                conn = await self.connect()
                message = await conn.recv()
                self.logger.info("[WS-%s] recv=%s", self.name, message)
                yield json.loads(message)
            except websockets.ConnectionClosed as exc:
                code = getattr(exc, "code", None)
                reason = getattr(exc, "reason", "")
                self.logger.warning(
                    "[WS-%s] 断开: code=%s reason=%s raw=%s",
                    self.name,
                    code,
                    reason or "",
                    exc,
                )
                await asyncio.sleep(2)
                self._connection = None

    async def close(self) -> None:
        async with self._lock:
            if self._connection and getattr(self._connection, "closed", True) is False:
                await self._connection.close()
            self._connection = None


@dataclass
class OrderResult:
    order_id: str
    side: str
    price: float
    quantity: float
    status: str
    level_price: float
    order_type: str
    grid_type: str
    client_id: Optional[int] = None


class BackpackExchange:
    def __init__(self, config, logger):
        self.config = config
        self.logger = logger
        self._client = httpx.AsyncClient(
            base_url=config.rest_base_url, timeout=httpx.Timeout(15.0, connect=10.0)
        )
        self._public_ws = WebSocketClient(config.ws_public_url, "public", logger)
        self._dry_orders: Dict[str, Dict[str, Any]] = {}
        self._last_price: Optional[float] = None
        self._last_bid: Optional[float] = None
        self._last_ask: Optional[float] = None
        self._signing_key: Optional[SigningKey] = None
        self._time_offset_ms: float = 0.0
        self._market_rules: Dict[str, Dict[str, Any]] = {}
        try:
            self._signing_key = self._build_signing_key(config.api_secret)
        except ValueError as exc:
            if not self.config.dry_run:
                raise
            self.logger.warning("dry_run 模式下跳过签名密钥解析: %s", exc)

    async def close(self) -> None:
        await self._client.aclose()
        await self._public_ws.close()

    async def get_reference_price(self, symbol: str) -> float:
        if self.config.dry_run and self._last_price is not None:
            self.logger.info(
                "[行情缓存] dry_run 使用上次价格 %.4f", self._last_price
            )
            return self._last_price

        params = {"symbol": symbol}
        data = await self._public_get("/api/v1/depth", params=params)
        bids = data.get("bids") or data.get("data", {}).get("bids", [])
        asks = data.get("asks") or data.get("data", {}).get("asks", [])
        if not bids or not asks:
            raise ExchangeError("深度数据为空")
        raw_bid = bids[-1]
        raw_ask = asks[0]
        best_bid = self._extract_price(raw_bid)
        best_ask = self._extract_price(raw_ask)
        if best_bid is None or best_ask is None:
            raise ExchangeError(
                f"无法解析盘口价格 bid={raw_bid} ask={raw_ask}"
            )
        self._last_price = (best_bid + best_ask) / 2
        self._last_bid = best_bid
        self._last_ask = best_ask
        return self._last_price

    async def sync_time(self) -> None:
        """获取服务器时间并计算本地偏移，确保签名窗口可靠。"""

        try:
            response = await self._client.get("/api/v1/time")
            response.raise_for_status()
            body = response.text.strip()
            server_ms: Optional[int] = None
            if body:
                try:
                    server_ms = int(body)
                except ValueError:
                    pass
            if server_ms is None:
                try:
                    payload = response.json()
                except ValueError:
                    payload = None
                if isinstance(payload, dict):
                    for key in ("serverTime", "time", "ts"):
                        if key in payload:
                            server_ms = int(payload[key])
                            break
                elif isinstance(payload, (list, str, int, float)):
                    try:
                        server_ms = int(payload)
                    except (TypeError, ValueError):
                        server_ms = None
            if server_ms is None:
                raise ExchangeError("无法解析 /api/v1/time 返回值")
            local_ms = int(time.time() * 1000)
            self._time_offset_ms = server_ms - local_ms
            self.logger.info(
                "[对时] server=%d | local=%d | offset=%.2fms",
                server_ms,
                local_ms,
                self._time_offset_ms,
            )
        except Exception as exc:
            self.logger.error("对时失败: %s", exc)
            raise

    async def fetch_market_rules(self, symbol: str) -> Dict[str, Any]:
        """拉取交易规则（精度、步进、最小下单）。"""

        cached = self._market_rules.get(symbol)
        if cached:
            return cached

        data = await self._public_get("/api/v1/market", params={"symbol": symbol})
        if isinstance(data, dict) and "data" in data:
            data = data["data"]
        if not isinstance(data, dict):
            raise ExchangeError("market 返回格式异常")

        filters = data.get("filters") or {}
        price_filter = filters.get("price") or {}
        quantity_filter = filters.get("quantity") or {}

        tick_size = self._to_float(price_filter.get("tickSize"))
        min_price = self._to_float(price_filter.get("minPrice"))
        step_size = self._to_float(quantity_filter.get("stepSize"))
        min_quantity = self._to_float(quantity_filter.get("minQuantity"))

        price_precision = self._infer_precision(price_filter.get("tickSize"))
        size_precision = self._infer_precision(quantity_filter.get("stepSize"))

        rules = {
            "price_precision": price_precision or self.config.price_precision,
            "size_precision": size_precision or self.config.size_precision,
            "size_step": step_size or self.config.size_step,
            "min_quantity": min_quantity,
            "tick_size": tick_size,
            "min_price": min_price,
            "min_notional": (min_price or tick_size or 0.0) * min_quantity,
        }
        self._market_rules[symbol] = rules
        self.logger.info(
            "[规则] symbol=%s | price_precision=%d | size_precision=%d | size_step=%s | min_qty=%s",
            symbol,
            rules["price_precision"],
            rules["size_precision"],
            rules["size_step"],
            rules["min_quantity"],
        )
        return rules

    async def fetch_balances(self) -> Dict[str, Dict[str, float]]:
        if self.config.dry_run:
            return {
                "USDC": {
                    "available": 0.0,
                    "locked": 0.0,
                    "staked": 0.0,
                    "total": 0.0,
                }
            }
        data = await self._private_get("/api/v1/capital", instruction="balanceQuery")
        balances: Dict[str, Dict[str, float]] = {}
        if isinstance(data, list):
            iterable = data
        elif isinstance(data, dict):
            payload = data.get("data") or data
            if isinstance(payload, dict):
                iterable = [
                    {"asset": asset, **info} for asset, info in payload.items()
                ]
            elif isinstance(payload, list):
                iterable = payload
            else:
                self.logger.error("资产接口返回异常: %s", data)
                raise ExchangeError("资产返回格式错误")
        else:
            self.logger.error("资产接口返回未知类型: %s", data)
            raise ExchangeError("资产返回格式错误")

        for item in iterable:
            asset = (item.get("asset") or item.get("currency") or "").upper()
            if not asset:
                continue
            available = self._to_float(item.get("available"))
            locked = self._to_float(item.get("locked"))
            staked = self._to_float(item.get("staked"))
            balances[asset] = {
                "available": available,
                "locked": locked,
                "staked": staked,
                "total": available + locked + staked,
            }
        return balances

    async def fetch_open_orders(self, symbol: str) -> List[Dict[str, Any]]:
        if self.config.dry_run:
            return list(self._dry_orders.values())
        try:
            data = await self._private_get(
                "/api/v1/orders",
                instruction="orderQueryAll",
                params={
                    "symbol": symbol,
                    "marketType": self.config.market_type,
                },
            )
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                self.logger.warning("未查询到挂单: %s", exc.response.text)
                return []
            raise
        if isinstance(data, dict) and "data" in data:
            return data["data"]
        return data

    async def fetch_fills(
        self, symbol: str, last_fill_time_ms: Optional[int]
    ) -> List[Dict[str, Any]]:
        if self.config.dry_run:
            return []
        now_ms = int(time.time() * 1000)
        from_ms = (
            int(last_fill_time_ms) + 1
            if last_fill_time_ms
            else max(0, now_ms - self.config.fill_history_lookback_ms)
        )
        if from_ms >= now_ms:
            from_ms = max(0, now_ms - 1)
        query_params = {
            "symbol": symbol,
            "marketType": self.config.market_type,
            "limit": 100,
            "sortDirection": "Asc",
            "from": from_ms,
            "to": now_ms,
        }
        data = await self._private_get(
            "/wapi/v1/history/fills",
            instruction="fillHistoryQueryAll",
            params=query_params,
        )
        if isinstance(data, dict) and "data" in data:
            return data["data"]
        return data

    async def place_order(
        self,
        symbol: str,
        side: str,
        price: float,
        size: float,
        level_price: float,
        order_type: str = "LIMIT",
        grid_type: str = "outer",
    ) -> OrderResult:
        side_on_exchange = "Bid" if side.upper() == "BUY" else "Ask"
        order_kind = order_type.capitalize()
        prefix_map = {"outer": 1, "inner": 2}
        prefix = prefix_map.get(grid_type.lower(), 3)
        client_id = (prefix * 1_000_000_000) + random.randint(0, 999_999_999)
        payload = {
            "symbol": symbol,
            "side": side_on_exchange,
            "orderType": order_kind,
            "quantity": str(size),
            "timeInForce": "GTC",
            "clientId": client_id,
        }
        if order_kind == "Limit":
            payload["price"] = str(price)

        if self.config.dry_run:
            order_id = str(uuid.uuid4())
            order = {
                "id": order_id,
                "side": side.upper(),
                "price": price,
                "size": size,
                "level_price": level_price,
                "status": "open",
                "order_type": order_kind,
                "grid_type": grid_type,
                "client_id": client_id,
            }
            self._dry_orders[order_id] = order
            self.logger.info("[DRY] 创建订单 %s", order)
            return OrderResult(order_id, side, price, size, "open", level_price, order_kind, grid_type, client_id)

        batch_payload = [payload]
        data = await self._private_post(
            "/api/v1/orders", instruction="orderExecute", json=batch_payload
        )
        if not isinstance(data, list) or not data:
            raise ExchangeError(f"下单失败: {data}")
        result = data[0]
        order_id = result.get("id") or result.get("orderId")
        if not order_id:
            raise ExchangeError(f"下单返回缺少订单号: {result}")
        status = result.get("status") or result.get("state") or "open"
        return OrderResult(order_id, side, price, size, status, level_price, order_kind, grid_type, client_id)

    async def cancel_order(self, order_id: str) -> None:
        if self.config.dry_run:
            self._dry_orders.pop(order_id, None)
            return
        payload = {"orderId": order_id, "symbol": self.config.symbol}
        await self._private_delete(
            "/api/v1/order", instruction="orderCancel", json=payload
        )

    async def cancel_orders(self, order_ids: List[str]) -> None:
        for order_id in order_ids:
            try:
                await self.cancel_order(order_id)
            except Exception as exc:
                self.logger.error("撤单失败 %s: %s", order_id, exc)

    async def websocket_trades(self, symbol: str) -> AsyncGenerator[Dict[str, Any], None]:
        stream = f"trade.{symbol}"

        async def _subscribe() -> None:
            await self._public_ws.send({"method": "SUBSCRIBE", "params": [stream]})

        await _subscribe()
        self._public_ws.set_reconnect_handler(_subscribe)
        async for message in self._public_ws.listen():
            yield message

    async def websocket_private(
        self,
        channels: Optional[Sequence[str]] = None,
        stop_event: Optional[asyncio.Event] = None,
    ) -> AsyncGenerator[Dict[str, Any], None]:
        subscribe_channels = [ch for ch in (channels or []) if ch]
        if not subscribe_channels:
            raise ValueError("私有 WS 订阅至少需要一个频道")

        delay = max(float(self.config.reconnect_interval_sec or 5.0), 1.0)
        url = self.config.ws_private_url

        while True:
            if stop_event and stop_event.is_set():
                break
            try:
                self.logger.info("[WS-private] 准备新连接 channels=%s", subscribe_channels)
                async with websockets.connect(
                    url, ping_interval=20, ping_timeout=20
                ) as ws:
                    self.logger.info("[WS-private] 已连接")
                    await self._send_private_subscriptions(ws, subscribe_channels)
                    while True:
                        if stop_event and stop_event.is_set():
                            self.logger.info("[WS-private] 收到停止信号，关闭连接")
                            await ws.close()
                            return
                        try:
                            raw = await ws.recv()
                        except websockets.ConnectionClosed as exc:
                            self.logger.warning(
                                "[WS-private] 断开: code=%s reason=%s",
                                exc.code,
                                exc.reason or "",
                            )
                            break
                        except Exception as exc:
                            self.logger.error("[WS-private] 接收异常: %s", exc)
                            break
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", errors="ignore")
                        try:
                            message = json.loads(raw)
                        except json.JSONDecodeError:
                            self.logger.warning("[WS-private] 无法解析消息: %s", raw)
                            continue
                        yield message
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.logger.error("[WS-private] 连接异常: %s", exc)

            if stop_event and stop_event.is_set():
                break
            await asyncio.sleep(delay)

    async def _send_private_subscriptions(
        self, ws: websockets.WebSocketClientProtocol, channels: Sequence[str]
    ) -> None:
        for channel in channels:
            timestamp = str(self._current_timestamp_ms())
            window = str(self.config.signature_window_ms)
            payload = f"instruction=subscribe&timestamp={timestamp}&window={window}"
            signature = self._sign(payload)
            frame = {
                "method": "SUBSCRIBE",
                "params": [channel],
                "signature": [self.config.api_key, signature, timestamp, window],
            }
            self.logger.info("[WS-private] 订阅 %s", frame)
            await ws.send(json.dumps(frame))

    async def _public_get(self, path: str, params: Optional[Dict[str, Any]] = None):
        response = await self._client.get(path, params=params)
        response.raise_for_status()
        return response.json()

    async def _private_get(
        self,
        path: str,
        instruction: str,
        params: Optional[Dict[str, Any]] = None,
    ):
        return await self._request("GET", path, instruction, params=params)

    async def _private_post(
        self,
        path: str,
        instruction: str,
        json: Optional[Dict[str, Any]] = None,
    ):
        return await self._request("POST", path, instruction, json_body=json)

    async def _private_delete(
        self,
        path: str,
        instruction: str,
        params: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
    ):
        return await self._request(
            "DELETE", path, instruction, params=params, json_body=json
        )

    async def _request(
        self,
        method: str,
        path: str,
        instruction: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ):
        url_path = path if path.startswith("/") else f"/{path}"
        timestamp = str(self._current_timestamp_ms())
        query = urlencode(params, doseq=True) if params else ""
        body = json_dumps(json_body) if json_body else None
        window = str(self.config.signature_window_ms)
        payload = self._build_sign_payload(
            instruction=instruction,
            timestamp=timestamp,
            window=window,
            params=params,
            json_body=json_body,
        )
        headers = {
            "X-API-KEY": self.config.api_key,
            "X-SIGNATURE": self._sign(payload),
            "X-TIMESTAMP": timestamp,
            "X-WINDOW": window,
            "Content-Type": "application/json",
        }
        response = await self._client.request(
            method,
            url_path,
            params=params,
            content=body.encode() if body else None,
            headers=headers,
        )
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            self.logger.error(
                "HTTP %s %s 失败: %s | body=%s",
                method,
                path,
                exc,
                response.text,
            )
            raise
        return response.json()

    def _sign(self, payload: str) -> str:
        if not self._signing_key:
            raise RuntimeError("当前未配置签名密钥，无法调用私有接口")
        signature = self._signing_key.sign(payload.encode()).signature
        return base64.b64encode(signature).decode()

    @staticmethod
    def _build_signing_key(secret_b64: str) -> SigningKey:
        try:
            key_bytes = base64.b64decode(secret_b64)
        except Exception as exc:
            raise ValueError("无法解析 api_secret，需为 Base64 字符串") from exc
        if len(key_bytes) == 32:
            seed = key_bytes
        elif len(key_bytes) >= 64:
            seed = key_bytes[:32]
        else:
            raise ValueError("api_secret 长度不足，需提供 32 或 64 字节的 Ed25519 秘钥")
        return SigningKey(seed)

    def _build_sign_payload(
        self,
        instruction: str,
        timestamp: str,
        window: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Any] = None,
    ) -> str:
        if not instruction:
            raise ValueError("instruction 不能为空")

        def dict_to_qs(data: Dict[str, Any]) -> str:
            def normalize(val: Any) -> str:
                if isinstance(val, bool):
                    return str(val).lower()
                return str(val)

            parts: List[str] = []
            for key in sorted(data.keys()):
                value = data[key]
                if value is None:
                    continue
                if isinstance(value, (list, tuple)):
                    for item in value:
                        if item is None:
                            continue
                        parts.append(f"{key}={normalize(item)}")
                else:
                    parts.append(f"{key}={normalize(value)}")
            return "&".join(parts)

        payload_parts: List[str] = []
        if isinstance(json_body, list):
            for entry in json_body:
                segment = f"instruction={instruction}"
                if isinstance(entry, dict) and entry:
                    qs = dict_to_qs(entry)
                    if qs:
                        segment += f"&{qs}"
                payload_parts.append(segment)
            if not payload_parts:
                payload_parts.append(f"instruction={instruction}")
        else:
            base = f"instruction={instruction}"
            data_segments: List[str] = []
            if isinstance(json_body, dict) and json_body:
                qs = dict_to_qs(json_body)
                if qs:
                    data_segments.append(qs)
            if params:
                qs = dict_to_qs(params)
                if qs:
                    data_segments.append(qs)
            if data_segments:
                base += "&" + "&".join(data_segments)
            payload_parts.append(base)

        payload_str = "&".join(payload_parts)
        payload_str += f"&timestamp={timestamp}&window={window}"
        return payload_str

    def latest_spread_pct(self) -> float:
        if not self._last_bid or not self._last_ask:
            return 0.0
        mid = (self._last_bid + self._last_ask) / 2
        if mid <= 0:
            return 0.0
        return (self._last_ask - self._last_bid) / mid

    @staticmethod
    def _extract_price(level: Any) -> Optional[float]:
        candidate: Optional[Any] = None
        if isinstance(level, (list, tuple)) and level:
            candidate = level[0]
        elif isinstance(level, dict):
            for key in ("price", "px", "p", "value"):
                if key in level:
                    candidate = level[key]
                    break
        else:
            candidate = level
        if candidate is None:
            return None
        try:
            return float(candidate)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _infer_precision(value: Any) -> int:
        if value in (None, "", 0):
            return 0
        try:
            decimal_value = Decimal(str(value)).normalize()
        except Exception:
            return 0
        exponent = -decimal_value.as_tuple().exponent
        return max(exponent, 0)

    @staticmethod
    def _to_float(value: Any) -> float:
        try:
            return float(value)
        except (TypeError, ValueError):
            return 0.0

    def _current_timestamp_ms(self) -> int:
        return int(time.time() * 1000 + self._time_offset_ms)


def json_dumps(data: Dict[str, Any]) -> str:
    return json.dumps(data, separators=(",", ":"))
