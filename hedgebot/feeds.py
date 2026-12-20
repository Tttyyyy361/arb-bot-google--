"""两家的行情 WebSocket（都只用 WS，不走 REST 轮询；支持自定义付费高速节点如 Supanode / QuickNode / Dwellir）。

Lighter RH  wss://api.rh.lighter.xyz/stream（支持自定义专线 URL）
  - 订阅 `order_book/{market_id}`：先给整本快照（subscribed/order_book），之后约 50ms 一批增量
    （update/order_book，size=0 删档）。连续性：本条 begin_nonce 必须等于上一条 nonce，对不上就重订这个市场。
  - 消息自带 `timestamp`（毫秒）。2 分钟内必须发一帧：定时发 {"type":"ping"}。

Hyperliquid / Entropy  wss://api.hyperliquid.xyz/ws（支持自定义付费高速 WS + Bearer/Subprotocol 鉴权）
  - 订阅 `bbo`（买一 / 卖一变化就推，只有顶档；`l2Book` 整本太大太慢）。币名带 dex 前缀 `io:NVDA`。
  - bbo 订阅后不会立刻推当前值：订阅之后用一次 WS `post`（info l2Book）取当前顶档做初值，
    之后安静超过 30 秒的市场定期重取一次核对。
  - 新鲜度看连接心跳：定时 ping，超过 idle 秒没有任何消息就判死、重连、清空这家的全部盘口。

断线期间盘口清空（不会拿旧盘口出信号），指数退避重连（1 秒起、封顶 30 秒）。
"""
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import time
from typing import Any, Callable, Dict, List, Optional

import websockets

from .book import LocalBook
from .markets import HL_WS_URL, LIGHTER_WS_URL

log = logging.getLogger("hedgebot.feeds")

OnUpdate = Callable[[str, str], None]   # (venue, key)  venue: "hl" | "lt"；key: HL 币名 / Lighter market_id 字符串


def _backoff(failures: int) -> float:
    return float(min(30, 1 << min(failures, 5)))


def ws_connect_kwargs(auth_token: str = "", auth_mode: str = "header") -> Dict[str, Any]:
    """兼容 websockets 12~17 的额外请求头与 subprotocol 鉴权构造。"""
    kwargs: Dict[str, Any] = {"ping_interval": None, "max_size": None, "open_timeout": 15}
    token = (auth_token or "").strip()
    if not token:
        return kwargs
    if auth_mode == "subprotocol":
        sub = token if token.startswith("bearer.") else f"bearer.{token}"
        kwargs["subprotocols"] = [sub]
    else:
        header_val = token if token.lower().startswith("bearer ") else f"Bearer {token}"
        headers = {"Authorization": header_val}
        try:
            params = inspect.signature(websockets.connect).parameters
        except (TypeError, ValueError):
            params = {}
        if "additional_headers" in params:
            kwargs["additional_headers"] = headers
        else:
            kwargs["extra_headers"] = headers
    return kwargs


class FeedStats:
    __slots__ = ("connected", "connects", "messages", "last_msg_ns", "errors", "last_error", "resubscribes", "custom")

    def __init__(self, custom: bool = False) -> None:
        self.connected = False
        self.connects = 0
        self.messages = 0
        self.last_msg_ns = 0
        self.errors = 0
        self.last_error = ""
        self.resubscribes = 0
        self.custom = custom

    def view(self) -> Dict[str, object]:
        age = (time.monotonic_ns() - self.last_msg_ns) / 1e9 if self.last_msg_ns else None
        return {
            "connected": self.connected,
            "connects": self.connects,
            "messages": self.messages,
            "last_msg_age_sec": round(age, 2) if age is not None else None,
            "errors": self.errors,
            "last_error": self.last_error,
            "resubscribes": self.resubscribes,
            "custom": self.custom,
        }


class LighterFeed:
    PING_EVERY = 25.0
    IDLE = 60.0

    def __init__(self, market_ids: List[int], on_update: OnUpdate, url: str = LIGHTER_WS_URL):
        self.url = (url or "").strip() or LIGHTER_WS_URL
        self.market_ids = [str(m) for m in market_ids]
        self.books: Dict[str, LocalBook] = {m: LocalBook() for m in self.market_ids}
        self.ready: Dict[str, bool] = {m: False for m in self.market_ids}
        self.on_update = on_update
        self.stats = FeedStats(custom=self.url != LIGHTER_WS_URL)
        self._stop = False
        self._ws: Any = None

    def configure(self, url: str = "") -> bool:
        """热更新 WS 地址；若发生变化会主动断开当前会话触发重连。"""
        target = (url or "").strip() or LIGHTER_WS_URL
        if target == self.url:
            return False
        self.url = target
        self.stats.custom = target != LIGHTER_WS_URL
        ws = self._ws
        if ws is not None:
            asyncio.ensure_future(ws.close())
        return True

    def stop(self) -> None:
        self._stop = True
        ws = self._ws
        if ws is not None:
            asyncio.ensure_future(ws.close())

    def book(self, market_id: int) -> Optional[LocalBook]:
        key = str(market_id)
        return self.books[key] if self.ready.get(key) else None

    def _reset(self) -> None:
        for key, book in self.books.items():
            book.clear()
            self.ready[key] = False

    async def run(self) -> None:
        failures = 0
        while not self._stop:
            try:
                await self._session()
                failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001 —— 行情任务不能因为任何一条异常死掉
                self.stats.errors += 1
                self.stats.last_error = f"{type(error).__name__}: {error}"[:200]
                if self.stats.connected:
                    failures = 0
                log.warning("Lighter 行情断开：%s，%s 秒后重连", self.stats.last_error, _backoff(failures))
            finally:
                self._ws = None
                self.stats.connected = False
                self._reset()
            if self._stop:
                break
            await asyncio.sleep(_backoff(failures))
            failures += 1

    async def _session(self) -> None:
        async with websockets.connect(self.url, ping_interval=None, max_size=None, open_timeout=15) as ws:
            self._ws = ws
            self.stats.connects += 1
            for i, key in enumerate(self.market_ids):
                await ws.send(json.dumps({"type": "subscribe", "channel": f"order_book/{key}"}))
                if i % 10 == 9:
                    await asyncio.sleep(0.1)
            last_ping = time.monotonic()
            while not self._stop:
                wait = max(0.5, self.PING_EVERY - (time.monotonic() - last_ping))
                try:
                    text = await asyncio.wait_for(ws.recv(), timeout=min(wait, self.IDLE))
                except asyncio.TimeoutError:
                    text = None
                now = time.monotonic()
                if now - last_ping >= self.PING_EVERY:
                    await ws.send('{"type":"ping"}')
                    last_ping = now
                if text is None:
                    if self.stats.last_msg_ns and (time.monotonic_ns() - self.stats.last_msg_ns) / 1e9 > self.IDLE:
                        raise RuntimeError(f"{self.IDLE:.0f} 秒没收到任何消息")
                    continue
                recv_ns = time.monotonic_ns()
                self.stats.messages += 1
                self.stats.last_msg_ns = recv_ns
                resub = self._handle(text, recv_ns)
                if resub is not None:
                    self.stats.resubscribes += 1
                    await ws.send(json.dumps({"type": "unsubscribe", "channel": f"order_book/{resub}"}))
                    await ws.send(json.dumps({"type": "subscribe", "channel": f"order_book/{resub}"}))
                await asyncio.sleep(0)      # 让出事件循环：刚才要是触发了下单，请求现在就写出去

    def _handle(self, text: str, recv_ns: int) -> Optional[str]:
        """处理一条消息。返回需要重订的 market_id（丢了增量），否则 None。"""
        msg = json.loads(text)
        kind = msg.get("type", "")
        if kind == "connected":
            self.stats.connected = True
            return None
        if kind not in ("subscribed/order_book", "update/order_book"):
            if "error" in msg:
                log.warning("Lighter 行情服务端报错：%s", str(msg.get("error"))[:200])
            return None
        self.stats.connected = True
        channel = msg.get("channel", "")
        if not channel.startswith("order_book:"):
            return None
        key = channel[len("order_book:"):]
        book = self.books.get(key)
        if book is None:
            return None
        ob = msg.get("order_book") or {}
        bids = [(float(l["price"]), float(l["size"])) for l in ob.get("bids") or ()]
        asks = [(float(l["price"]), float(l["size"])) for l in ob.get("asks") or ()]
        nonce = ob.get("nonce")
        if kind == "subscribed/order_book":
            book.replace(bids, asks)
            self.ready[key] = True
        else:
            if not self.ready[key]:
                return None  # 快照还没到
            begin = ob.get("begin_nonce")
            if book.nonce is not None and begin is not None and begin != book.nonce:
                book.clear()
                self.ready[key] = False
                return key
            book.apply(bids, asks)
        book.nonce = nonce
        book.recv_ns = recv_ns
        ts = msg.get("timestamp")
        book.source_ms = int(ts) if isinstance(ts, (int, float)) and ts > 0 else None
        book.lag_ms = (time.time() * 1000 - book.source_ms) if book.source_ms else None
        self.on_update("lt", key)
        return None


class HyperliquidFeed:
    PING_EVERY = 3.0
    IDLE = 9.0
    QUIET_RECHECK = 30.0
    RECHECK_EVERY = 10.0
    RECHECK_BATCH = 20
    SEED_ID_BASE = 1_000_000

    def __init__(self, coins: List[str], on_update: OnUpdate, url: str = HL_WS_URL,
                 auth_token: str = "", auth_mode: str = "header"):
        self.url = (url or "").strip() or HL_WS_URL
        self.auth_token = (auth_token or "").strip()
        self.auth_mode = auth_mode or "header"
        self.coins = list(coins)
        self.books: Dict[str, LocalBook] = {c: LocalBook() for c in self.coins}
        self.ready: Dict[str, bool] = {c: False for c in self.coins}
        self.last_seen: Dict[str, float] = {c: 0.0 for c in self.coins}
        self.on_update = on_update
        self.stats = FeedStats(custom=self.url != HL_WS_URL)
        self.seed_mismatch = 0
        self._stop = False
        self._ws: Any = None

    def configure(self, url: str = "", auth_token: str = "", auth_mode: str = "header") -> bool:
        """热更新 Entropy/HL 行情源地址与鉴权（如切换 Supanode / QuickNode / Dwellir）。"""
        target = (url or "").strip() or HL_WS_URL
        token = (auth_token or "").strip()
        mode = auth_mode or "header"
        if target == self.url and token == self.auth_token and mode == self.auth_mode:
            return False
        self.url = target
        self.auth_token = token
        self.auth_mode = mode
        self.stats.custom = target != HL_WS_URL
        ws = self._ws
        if ws is not None:
            asyncio.ensure_future(ws.close())
        return True

    def stop(self) -> None:
        self._stop = True
        ws = self._ws
        if ws is not None:
            asyncio.ensure_future(ws.close())

    def book(self, coin: str) -> Optional[LocalBook]:
        return self.books[coin] if self.ready.get(coin) else None

    def _reset(self) -> None:
        for coin, book in self.books.items():
            book.clear()
            book.source_ms = None
            self.ready[coin] = False

    async def run(self) -> None:
        failures = 0
        while not self._stop:
            try:
                await self._session()
                failures = 0
            except asyncio.CancelledError:
                raise
            except Exception as error:  # noqa: BLE001
                self.stats.errors += 1
                self.stats.last_error = f"{type(error).__name__}: {error}"[:200]
                if self.stats.connected:
                    failures = 0
                log.warning("Entropy/Hyperliquid 行情断开：%s，%s 秒后重连", self.stats.last_error, _backoff(failures))
            finally:
                self._ws = None
                self.stats.connected = False
                self._reset()
            if self._stop:
                break
            await asyncio.sleep(_backoff(failures))
            failures += 1

    def _seed_request(self, coin: str, index: int) -> str:
        return json.dumps({"method": "post", "id": self.SEED_ID_BASE + index,
                           "request": {"type": "info", "payload": {"type": "l2Book", "coin": coin}}})

    async def _session(self) -> None:
        kwargs = ws_connect_kwargs(self.auth_token, self.auth_mode)
        async with websockets.connect(self.url, **kwargs) as ws:
            self._ws = ws
            self.stats.connects += 1
            for i, coin in enumerate(self.coins):
                await ws.send(json.dumps({"method": "subscribe", "subscription": {"type": "bbo", "coin": coin}}))
                if i % 20 == 19:
                    await asyncio.sleep(0.05)
            for i, coin in enumerate(self.coins):
                await ws.send(self._seed_request(coin, i))
                if i % 20 == 19:
                    await asyncio.sleep(0.05)
            self.stats.connected = True
            last_ping = time.monotonic()
            last_any = time.monotonic()
            last_recheck = time.monotonic()
            seed_seq = len(self.coins)
            while not self._stop:
                try:
                    text = await asyncio.wait_for(ws.recv(), timeout=1.0)
                except asyncio.TimeoutError:
                    text = None
                now = time.monotonic()
                if text is not None:
                    last_any = now
                    recv_ns = time.monotonic_ns()
                    self.stats.messages += 1
                    self.stats.last_msg_ns = recv_ns
                    self._handle(text, recv_ns, now)
                    await asyncio.sleep(0)  # 让出事件循环：刚才要是触发了下单，请求现在就写出去
                elif now - last_any > self.IDLE:
                    raise RuntimeError(f"{self.IDLE:.0f} 秒没收到任何消息（含 pong）")
                if now - last_ping >= self.PING_EVERY:
                    await ws.send('{"method":"ping"}')
                    last_ping = now
                if now - last_recheck >= self.RECHECK_EVERY:
                    last_recheck = now
                    quiet = sorted((c for c in self.coins if now - self.last_seen[c] > self.QUIET_RECHECK),
                                   key=lambda c: self.last_seen[c])[: self.RECHECK_BATCH]
                    for coin in quiet:
                        seed_seq += 1
                        await ws.send(self._seed_request(coin, seed_seq))

    @staticmethod
    def _level(level: Optional[dict]) -> Optional[tuple]:
        if not level:
            return None
        return float(level["px"]), float(level["sz"])

    def _handle(self, text: str, recv_ns: int, now: float) -> None:
        if isinstance(text, (bytes, bytearray)):
            text = text.decode("utf-8", "replace")
        msg = json.loads(text)
        channel = msg.get("channel")
        if channel == "bbo":
            data = msg["data"]
            coin = data.get("coin")
            sides = data.get("bbo") or [None, None]
            source = data.get("time")
            self._apply(coin, self._level(sides[0]), self._level(sides[1]), source, recv_ns, now, seed=False)
        elif channel == "l2Book":
            # 兼容部分第三方高速节点仅推 l2Book 频道的格式
            data = msg.get("data") or {}
            coin = data.get("coin")
            levels = data.get("levels") or [[], []]
            if coin and len(levels) == 2:
                bid = self._level(levels[0][0]) if levels[0] else None
                ask = self._level(levels[1][0]) if levels[1] else None
                self._apply(coin, bid, ask, data.get("time"), recv_ns, now, seed=False)
        elif channel == "post":
            response = (msg.get("data") or {}).get("response") or {}
            if response.get("type") != "info":
                return
            book = (response.get("payload") or {}).get("data") or {}
            coin = book.get("coin")
            levels = book.get("levels") or [[], []]
            if not coin or len(levels) != 2:
                return
            bid = self._level(levels[0][0]) if levels[0] else None
            ask = self._level(levels[1][0]) if levels[1] else None
            self._apply(coin, bid, ask, book.get("time"), recv_ns, now, seed=True)
        elif channel == "error":
            log.warning("Hyperliquid 行情服务端报错：%s", str(msg.get("data"))[:200])

    def _apply(self, coin: Optional[str], bid, ask, source_ms, recv_ns: int, now: float, seed: bool) -> None:
        book = self.books.get(coin) if coin else None
        if book is None:
            return
        source = int(source_ms) if isinstance(source_ms, (int, float)) and source_ms > 0 else None
        if source is not None and book.source_ms is not None and source < book.source_ms:
            return  # 比手里的还旧（初值走 info 查询，可能比先到的 bbo 旧）
        self.last_seen[coin] = now
        if seed and self.ready[coin]:
            old = (book.best_bid(), book.best_ask())
            new = (bid[0] if bid else None, ask[0] if ask else None)
            if old == new:
                book.source_ms = source or book.source_ms
                return  # 核对一致：盘口没变，不算一次新行情
            self.seed_mismatch += 1
            log.info("Hyperliquid %s 重取的顶档和手里的不一样（中间漏了推送）：%s -> %s", coin, old, new)
        book.set_top(bid, ask)
        book.source_ms = source
        book.recv_ns = recv_ns
        book.lag_ms = (time.time() * 1000 - source) if (source and not seed) else None
        self.ready[coin] = True
        self.on_update("hl", coin)
