"""简易 WS 诊断脚本：独立验证 Backpack 公/私有频道的连接与订阅。"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from typing import List, Sequence

import websockets

from exchange_backpack import BackpackExchange
from utils import init_logger, load_config


async def _read_messages(ws: websockets.WebSocketClientProtocol, limit: int) -> None:
    count = 0
    while limit <= 0 or count < limit:
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=30)
        except asyncio.TimeoutError:
            print(">>> 等待消息超时 (30s)，仍保持连接 ...")
            continue
        except websockets.ConnectionClosed as exc:
            print(f">>> 连接被关闭: code={exc.code} reason={exc.reason}")
            return
        count += 1
        print(f"<<< 收到({count}): {raw}")


async def _probe_private(exchange: BackpackExchange, channels: Sequence[str], limit: int) -> None:
    if not channels:
        raise ValueError("私有频道至少需要一个 channel")

    await exchange.sync_time()
    async with websockets.connect(
        exchange.config.ws_private_url, ping_interval=20, ping_timeout=20
    ) as ws:
        for channel in channels:
            timestamp = str(exchange._current_timestamp_ms())  # noqa: SLF001
            window = str(exchange.config.signature_window_ms)
            payload = f"instruction=subscribe&timestamp={timestamp}&window={window}"
            signature = exchange._sign(payload)  # noqa: SLF001
            frame = {
                "method": "SUBSCRIBE",
                "params": [channel],
                "signature": [exchange.config.api_key, signature, timestamp, window],
            }
            print(f">>> 发送订阅: {frame}")
            await ws.send(json.dumps(frame))
        await _read_messages(ws, limit)


async def _probe_public(exchange: BackpackExchange, channels: Sequence[str], limit: int) -> None:
    async with websockets.connect(
        exchange.config.ws_public_url, ping_interval=20, ping_timeout=20
    ) as ws:
        for channel in channels:
            frame = {"method": "SUBSCRIBE", "params": [channel]}
            print(f">>> 发送订阅: {frame}")
            await ws.send(json.dumps(frame))
        await _read_messages(ws, limit)


async def main(argv: List[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Backpack WS 诊断工具")
    parser.add_argument("--config", default="config.yaml", help="配置文件路径")
    parser.add_argument(
        "--channel",
        action="append",
        help="要订阅的频道，可重复。默认私有频道 `account.orderUpdate`。",
    )
    parser.add_argument(
        "--public",
        action="store_true",
        help="测试公有 WS（默认测试私有 WS）。",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=5,
        help="最多读取多少条消息（<=0 表示持续读取）。默认 5 条。",
    )
    args = parser.parse_args(argv)

    logger = init_logger("ws-probe")
    config = load_config(args.config)
    exchange = BackpackExchange(config, logger)
    try:
        channels = args.channel or (
            ["depth.SOL_USDC"] if args.public else ["account.orderUpdate"]
        )
        if args.public:
            await _probe_public(exchange, channels, args.limit)
        else:
            await _probe_private(exchange, channels, args.limit)
    finally:
        await exchange.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
