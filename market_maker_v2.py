#!/usr/bin/env python3
"""
Pacifica Market Maker Bot v2 (Enhanced & Optimized)
===================================================
- Asynchronous API client (aiohttp) for lower latency
- Parallel order placement and data fetching
- Robust error handling and session management
- Tread.fi style terminal dashboard
- Places maker-only (ALO) grid orders

Usage:
    python market_maker_v2.py --symbol NEAR --margin 10 --leverage 10 --duration 120
"""

import asyncio
import json
import time
import uuid
import base58
import aiohttp
from dataclasses import dataclass, field
from typing import Optional, Dict, Any, List, Tuple
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from nacl.signing import SigningKey
import argparse
import os
from enum import Enum


# =============================================================================
# TERMINAL UI
# =============================================================================

class Colors:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"

    RED = "\033[91m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    CYAN = "\033[96m"
    WHITE = "\033[97m"

    BG_RED = "\033[41m"
    BG_GREEN = "\033[42m"


def clear_screen():
    print("\033[2J\033[H", end="")


def progress_bar(current: float, total: float, width: int = 40,
                 fill_char: str = "█", empty_char: str = "░") -> str:
    if total <= 0:
        return empty_char * width
    pct = min(1.0, current / total)
    filled = int(width * pct)
    empty = width - filled
    return fill_char * filled + empty_char * empty


def format_pnl(pnl: Decimal) -> str:
    if pnl > 0:
        return f"{Colors.GREEN}+${pnl:.4f}{Colors.RESET}"
    if pnl < 0:
        return f"{Colors.RED}-${abs(pnl):.4f}{Colors.RESET}"
    return f"${pnl:.4f}"


def format_duration(seconds: float) -> str:
    mins = int(seconds // 60)
    secs = int(seconds % 60)
    return f"{mins:02d}:{secs:02d}"


# =============================================================================
# CONFIG
# =============================================================================

@dataclass
class Config:
    account_address: str = ""
    agent_private_key: str = ""
    agent_public_key: str = ""
    rest_base_url: str = "https://api.pacifica.fi"

    @classmethod
    def from_env(cls) -> "Config":
        return cls(
            account_address=os.getenv("PACIFICA_ACCOUNT", ""),
            agent_private_key=os.getenv("PACIFICA_AGENT_PRIVATE_KEY", ""),
            agent_public_key=os.getenv("PACIFICA_AGENT_PUBLIC_KEY", ""),
        )

    @classmethod
    def from_file(cls, path: str = "config.json") -> "Config":
        if not os.path.exists(path):
            return cls()

        with open(path, "r") as f:
            data = json.load(f)

        # Filter unknown keys so config.json can include extra fields without crashing
        allowed = {"account_address", "agent_private_key", "agent_public_key", "rest_base_url"}
        filtered = {k: v for k, v in data.items() if k in allowed}
        return cls(**filtered)


# =============================================================================
# CONSTANTS
# =============================================================================

class OrderSide(Enum):
    BID = "bid"
    ASK = "ask"


CONTRACT_SPECS = {
    "BTC": {"tick_size": "0.1", "lot_size": "0.0001", "max_leverage": 50},
    "ETH": {"tick_size": "0.01", "lot_size": "0.001", "max_leverage": 50},
    "SOL": {"tick_size": "0.001", "lot_size": "0.01", "max_leverage": 50},
    "NEAR": {"tick_size": "0.0001", "lot_size": "0.1", "max_leverage": 20},
    "LDO": {"tick_size": "0.0001", "lot_size": "0.1", "max_leverage": 20},
    "CRV": {"tick_size": "0.0001", "lot_size": "1", "max_leverage": 20},
    "ZK": {"tick_size": "0.00001", "lot_size": "1", "max_leverage": 20},
    "XRP": {"tick_size": "0.0001", "lot_size": "1", "max_leverage": 20},
    "AAVE": {"tick_size": "0.01", "lot_size": "0.01", "max_leverage": 20},
}
DEFAULT_SPEC = {"tick_size": "0.0001", "lot_size": "0.01", "max_leverage": 20}


def base_symbol(sym: str) -> str:
    # Supports "NEAR" or "NEAR-PERP-USDC" formats for tick/lot specs lookup
    return sym.split("-")[0].upper().strip()


# =============================================================================
# SIGNING
# =============================================================================

def sort_dict_recursively(d: Any) -> Any:
    if isinstance(d, dict):
        return {k: sort_dict_recursively(v) for k, v in sorted(d.items())}
    if isinstance(d, list):
        return [sort_dict_recursively(x) for x in d]
    return d


class PacificaSigner:
    def __init__(self, private_key: str):
        self.signing_key = self._load_private_key(private_key)

    def _load_private_key(self, key_str: str) -> SigningKey:
        try:
            key_bytes = base58.b58decode(key_str)
        except Exception:
            try:
                key_bytes = bytes.fromhex(key_str)
            except Exception:
                raise ValueError("Invalid private key format (expected base58 or hex).")

        if len(key_bytes) == 64:
            key_bytes = key_bytes[:32]
        elif len(key_bytes) != 32:
            raise ValueError(f"Invalid key length: {len(key_bytes)} (expected 32 or 64).")

        return SigningKey(key_bytes)

    def sign(self, message: str) -> str:
        signed = self.signing_key.sign(message.encode("utf-8"))
        return base58.b58encode(signed.signature).decode("utf-8")


def create_signature_message(params: Dict[str, Any], operation_type: str) -> str:
    timestamp = params.get("timestamp", int(time.time() * 1000))
    expiry_window = params.get("expiry_window", 30000)

    meta_fields = {"account", "timestamp", "expiry_window", "signature", "agent_wallet"}
    data_fields = {k: v for k, v in params.items() if k not in meta_fields}

    sign_message = {
        "data": sort_dict_recursively(data_fields),
        "expiry_window": expiry_window,
        "timestamp": timestamp,
        "type": operation_type,
    }
    return json.dumps(sort_dict_recursively(sign_message), separators=(",", ":"))


# =============================================================================
# API CLIENT
# =============================================================================

class PacificaClient:
    def __init__(self, config: Config):
        self.config = config
        self.signer = PacificaSigner(config.agent_private_key) if config.agent_private_key else None
        self.session: Optional[aiohttp.ClientSession] = None

    async def init_session(self):
        if not self.session:
            timeout = aiohttp.ClientTimeout(total=12)
            self.session = aiohttp.ClientSession(
                headers={"Content-Type": "application/json", "Accept": "application/json"},
                timeout=timeout
            )

    async def close(self):
        if self.session:
            await self.session.close()
            self.session = None

    def _sign_request(self, payload: Dict[str, Any], operation_type: str) -> Dict[str, Any]:
        ts = int(time.time() * 1000)
        full_payload = {"account": self.config.account_address, "timestamp": ts, "expiry_window": 30000, **payload}
        msg = create_signature_message(full_payload, operation_type)
        sig = self.signer.sign(msg)
        return {**full_payload, "signature": sig, "agent_wallet": self.config.agent_public_key}

    async def _request(self, method: str, endpoint: str, data: Optional[Dict] = None) -> Dict[str, Any]:
        if not self.session:
            await self.init_session()
        
        url = f"{self.config.rest_base_url}{endpoint}"
        try:
            params = data if method.upper() == "GET" else None
            json_body = data if method.upper() != "GET" else None
            
            async with self.session.request(method, url, json=json_body, params=params) as r:
                try:
                    payload = await r.json()
                except Exception:
                    text = await r.text()
                    payload = {"success": False, "error": f"Non-JSON response: {text[:200]}"}

                if r.status >= 400:
                    payload.setdefault("success", False)
                    # Try to get text if not already read, but r.json() reads stream
                    # If payload was json, it's fine. If not, we have error.
                    if "error" not in payload:
                         payload["error"] = f"HTTP {r.status}"
                return payload
        except aiohttp.ClientError as e:
            return {"success": False, "error": str(e)}
        except asyncio.TimeoutError:
            return {"success": False, "error": "Request timed out"}

    # Public
    async def get_prices(self) -> Dict[str, Any]:
        return await self._request("GET", "/api/v1/info/prices")

    async def get_mark_price(self, symbol: str) -> Decimal:
        prices = await self.get_prices()
        if prices.get("success") and prices.get("data"):
            for item in prices["data"]:
                if item.get("symbol") == symbol:
                    return Decimal(str(item.get("mark", "0")))
        return Decimal("0")

    # Private
    async def get_positions(self) -> Dict[str, Any]:
        return await self._request("GET", f"/api/v1/positions?account={self.config.account_address}")

    async def get_trade_history(self, symbol: Optional[str] = None, limit: int = 100) -> Dict[str, Any]:
        ep = f"/api/v1/trades/history?account={self.config.account_address}&limit={limit}"
        if symbol:
            ep += f"&symbol={symbol}"
        return await self._request("GET", ep)

    async def get_open_orders(self, symbol: Optional[str] = None) -> Dict[str, Any]:
        ep = f"/api/v1/orders?account={self.config.account_address}"
        if symbol:
            ep += f"&symbol={symbol}"
        return await self._request("GET", ep)

    async def create_limit_order(
        self,
        symbol: str,
        side: OrderSide,
        price: Decimal,
        amount: Decimal,
        reduce_only: bool = False,
        client_order_id: Optional[str] = None
    ) -> Dict[str, Any]:
        payload = {
            "symbol": symbol,
            "side": side.value,
            "price": str(price),
            "amount": str(amount),
            "tif": "ALO",                 # maker-only
            "reduce_only": bool(reduce_only),
        }
        if client_order_id:
            payload["client_order_id"] = client_order_id
        signed = self._sign_request(payload, "create_order")
        return await self._request("POST", "/api/v1/orders/create", signed)

    async def cancel_all_orders(self, symbol: Optional[str] = None) -> Dict[str, Any]:
        payload = {"all_symbols": symbol is None, "exclude_reduce_only": False}
        if symbol:
            payload["symbol"] = symbol
        signed = self._sign_request(payload, "cancel_all_orders")
        return await self._request("POST", "/api/v1/orders/cancel_all", signed)


# =============================================================================
# LIVE STATS
# =============================================================================

@dataclass
class LiveStats:
    start_time: float = 0
    duration: int = 600

    realized_pnl: Decimal = Decimal("0")
    unrealized_pnl: Decimal = Decimal("0")
    fees: Decimal = Decimal("0")

    total_volume: Decimal = Decimal("0")
    fill_count: int = 0

    position_size: Decimal = Decimal("0")
    position_side: str = ""
    entry_price: Decimal = Decimal("0")

    current_price: Decimal = Decimal("0")

    active_bids: int = 0
    active_asks: int = 0
    open_orders_api: int = 0

    seen_trade_ids: set = field(default_factory=set)

    max_loss: Decimal = Decimal("1")
    stop_loss_hit: bool = False

    last_error: str = ""

    @property
    def elapsed(self) -> float:
        return time.time() - self.start_time if self.start_time else 0

    @property
    def remaining(self) -> float:
        return max(0, self.duration - self.elapsed)

    @property
    def progress_pct(self) -> float:
        return min(100.0, (self.elapsed / self.duration) * 100.0) if self.duration > 0 else 0.0

    @property
    def total_pnl(self) -> Decimal:
        return self.realized_pnl + self.unrealized_pnl - self.fees


# =============================================================================
# BOT
# =============================================================================

class MarketMakerBotV2:
    def __init__(
        self,
        client: PacificaClient,
        symbol: str,
        margin: Decimal,
        leverage: int,
        duration: int,
        spread_bps: int = 1,
        grid_levels: int = 3,
        stop_loss_pct: Decimal = Decimal("10"),
        refresh_seconds: int = 5,
        grid_reset_threshold_pct: Decimal = Decimal("0.10"),
        debug: bool = True
    ):
        self.client = client
        self.symbol = symbol
        self.margin = margin
        self.leverage = leverage
        self.duration = duration
        self.spread_bps = spread_bps
        self.grid_levels = grid_levels
        self.stop_loss_pct = stop_loss_pct
        self.refresh_seconds = refresh_seconds
        self.grid_reset_threshold_pct = grid_reset_threshold_pct
        self.debug = debug

        specs = CONTRACT_SPECS.get(base_symbol(symbol), DEFAULT_SPEC)
        self.tick_size = Decimal(specs["tick_size"])
        self.lot_size = Decimal(specs["lot_size"])

        self.notional = margin * leverage
        self.max_loss = margin * stop_loss_pct / Decimal("100")

        self.stats = LiveStats(duration=duration, max_loss=self.max_loss)
        self.is_running = False
        self.grid_entry_price: Optional[Decimal] = None
        self._last_place_err_print: float = 0.0

    def round_price(self, price: Decimal, side: OrderSide) -> Decimal:
        if side == OrderSide.BID:
            return (price / self.tick_size).quantize(Decimal("1"), rounding=ROUND_DOWN) * self.tick_size
        return (price / self.tick_size).quantize(Decimal("1"), rounding=ROUND_UP) * self.tick_size

    def round_amount(self, amount: Decimal) -> Decimal:
        return (amount / self.lot_size).quantize(Decimal("1"), rounding=ROUND_DOWN) * self.lot_size

    async def update_stats_from_api(self) -> None:
        # Fetch trades and positions in parallel
        t_task = self.client.get_trade_history(symbol=self.symbol, limit=150)
        p_task = self.client.get_positions()
        
        trades, positions = await asyncio.gather(t_task, p_task, return_exceptions=True)

        # Process Trades
        if isinstance(trades, dict) and trades.get("success") and trades.get("data"):
            for t in trades["data"]:
                tid = t.get("history_id")
                if tid in self.stats.seen_trade_ids:
                    continue
                created_at = t.get("created_at", 0)
                if self.stats.start_time and created_at < int(self.stats.start_time * 1000):
                    continue

                self.stats.seen_trade_ids.add(tid)
                self.stats.fill_count += 1

                amt = Decimal(str(t.get("amount", "0")))
                px = Decimal(str(t.get("price", "0")))
                self.stats.total_volume += (amt * px)

                pnl = Decimal(str(t.get("pnl", "0")))
                self.stats.realized_pnl += pnl

                fee = Decimal(str(t.get("fee", "0")))
                self.stats.fees += fee
        elif isinstance(trades, Exception):
            if self.debug: self.stats.last_error = f"Trade fetch error: {str(trades)}"

        # Process Positions
        self.stats.position_size = Decimal("0")
        self.stats.unrealized_pnl = Decimal("0")
        if isinstance(positions, dict) and positions.get("success") and positions.get("data"):
            for p in positions["data"]:
                if p.get("symbol") != self.symbol:
                    continue

                amt = Decimal(str(p.get("amount", "0")))
                side = p.get("side", "")
                entry = Decimal(str(p.get("entry_price", "0")))

                self.stats.position_size = abs(amt)
                self.stats.position_side = side
                self.stats.entry_price = entry

                if self.stats.position_size > 0 and self.stats.current_price > 0:
                    if side == "bid":
                        self.stats.unrealized_pnl = (self.stats.current_price - entry) * self.stats.position_size
                    else:
                        self.stats.unrealized_pnl = (entry - self.stats.current_price) * self.stats.position_size
                break
        elif isinstance(positions, Exception):
             if self.debug: self.stats.last_error = f"Position fetch error: {str(positions)}"

    def check_grid_reset(self, current_price: Decimal) -> bool:
        if self.grid_entry_price is None or self.grid_entry_price <= 0:
            return False
        change_pct = (abs(current_price - self.grid_entry_price) / self.grid_entry_price) * Decimal("100")
        return change_pct >= self.grid_reset_threshold_pct

    def render_dashboard(self) -> None:
        clear_screen()

        print(f"{Colors.BOLD}{Colors.CYAN}╔══════════════════════════════════════════════════════════════╗{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}║ PACIFICA MARKET MAKER - LIVE DASHBOARD (ASYNC OPTIMIZED)     ║{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}╚══════════════════════════════════════════════════════════════╝{Colors.RESET}")
        print()
        print(f"  {Colors.BOLD}Symbol:{Colors.RESET} {Colors.YELLOW}{self.symbol}{Colors.RESET}    "
              f"{Colors.BOLD}Margin:{Colors.RESET} ${self.margin}    "
              f"{Colors.BOLD}Leverage:{Colors.RESET} {self.leverage}x    "
              f"{Colors.BOLD}Notional:{Colors.RESET} ${self.notional}")
        print()

        bar = progress_bar(self.stats.elapsed, self.duration, width=50)
        print(f"  {Colors.BOLD}Progress:{Colors.RESET} [{Colors.GREEN}{bar}{Colors.RESET}] {self.stats.progress_pct:.1f}%")
        print(f"           {Colors.DIM}Elapsed: {format_duration(self.stats.elapsed)} | Remaining: {format_duration(self.stats.remaining)}{Colors.RESET}")
        print()

        print(f"  {Colors.DIM}{'─' * 60}{Colors.RESET}")
        print()

        price_str = f"${self.stats.current_price:.6f}" if self.stats.current_price > 0 else "Loading..."
        print(f"  {Colors.BOLD}Current Price:{Colors.RESET} {Colors.WHITE}{price_str}{Colors.RESET}")
        print()

        total_pnl = self.stats.total_pnl
        print(f"  {Colors.BOLD}═══ PROFIT & LOSS ═══{Colors.RESET}")
        print(f"  Total PnL:      {format_pnl(total_pnl)}")
        print(f"  Realized:       {format_pnl(self.stats.realized_pnl)}")
        print(f"  Unrealized:     {format_pnl(self.stats.unrealized_pnl)}")
        print(f"  Fees:           {Colors.DIM}-${self.stats.fees:.6f}{Colors.RESET}")
        print()

        loss_pct = (abs(min(Decimal('0'), total_pnl)) / self.max_loss * Decimal("100")) if self.max_loss > 0 else Decimal("0")
        loss_pct_f = float(min(Decimal("100"), loss_pct))
        loss_bar = progress_bar(loss_pct_f, 100, width=30)
        loss_color = Colors.GREEN if loss_pct < 50 else (Colors.YELLOW if loss_pct < 80 else Colors.RED)
        print(f"  {Colors.BOLD}Stop Loss:{Colors.RESET} [{loss_color}{loss_bar}{Colors.RESET}] {loss_pct_f:.0f}% of ${self.max_loss}")
        print()

        print(f"  {Colors.BOLD}═══ VOLUME ═══{Colors.RESET}")
        print(f"  Total Volume:   {Colors.CYAN}${self.stats.total_volume:.2f}{Colors.RESET}")
        print(f"  Total Fills:    {self.stats.fill_count}")
        print()

        print(f"  {Colors.BOLD}═══ ORDERS ═══{Colors.RESET}")
        print(f"  Active (local): bids={self.stats.active_bids} asks={self.stats.active_asks}")
        print(f"  Open Orders API: {self.stats.open_orders_api}")
        print()

        if self.stats.position_size > 0:
            side_color = Colors.GREEN if self.stats.position_side == "bid" else Colors.RED
            side_text = "LONG" if self.stats.position_side == "bid" else "SHORT"
            print(f"  {Colors.BOLD}═══ POSITION ═══{Colors.RESET}")
            print(f"  Side:           {side_color}{side_text}{Colors.RESET}")
            print(f"  Size:           {self.stats.position_size} {base_symbol(self.symbol)}")
            print(f"  Entry:          ${self.stats.entry_price:.6f}")
            print()

        if self.stats.last_error:
            print(f"  {Colors.RED}{Colors.BOLD}Last API Error:{Colors.RESET} {Colors.RED}{self.stats.last_error}{Colors.RESET}")
            print()

        print(f"  {Colors.DIM}{'─' * 60}{Colors.RESET}")
        print(f"  {Colors.DIM}Press Ctrl+C to stop{Colors.RESET}")

        if self.stats.stop_loss_hit:
            print()
            print(f"  {Colors.BG_RED}{Colors.WHITE} ⚠️  STOP LOSS HIT - STOPPING BOT ⚠️  {Colors.RESET}")

    async def cancel_all_orders(self) -> None:
        res = await self.client.cancel_all_orders(symbol=self.symbol)
        if not res.get("success"):
            self.stats.last_error = res.get("error", "cancel_all_orders failed")
        self.stats.active_bids = 0
        self.stats.active_asks = 0

    async def place_grid_orders(self, mid_price: Decimal) -> None:
        spread = mid_price * Decimal(self.spread_bps) / Decimal("10000")
        per_order_notional = (self.notional / 2) / Decimal(self.grid_levels)

        self.stats.active_bids = 0
        self.stats.active_asks = 0

        # Create tasks for all grid levels and sides
        order_tasks = []
        # Store metadata to know which task corresponds to which side for stats updating
        # Tuple: (Task, side_enum)
        
        for i in range(self.grid_levels):
            offset = spread * Decimal(i + 1)

            bid_price = self.round_price(mid_price - offset, OrderSide.BID)
            ask_price = self.round_price(mid_price + offset, OrderSide.ASK)

            bid_amount = self.round_amount(per_order_notional / bid_price) if bid_price > 0 else Decimal("0")
            ask_amount = self.round_amount(per_order_notional / ask_price) if ask_price > 0 else Decimal("0")

            if bid_amount > 0:
                task = self.client.create_limit_order(
                    symbol=self.symbol,
                    side=OrderSide.BID,
                    price=bid_price,
                    amount=bid_amount,
                    reduce_only=False,
                    client_order_id=str(uuid.uuid4()),
                )
                order_tasks.append((task, OrderSide.BID))

            if ask_amount > 0:
                task = self.client.create_limit_order(
                    symbol=self.symbol,
                    side=OrderSide.ASK,
                    price=ask_price,
                    amount=ask_amount,
                    reduce_only=False,
                    client_order_id=str(uuid.uuid4()),
                )
                order_tasks.append((task, OrderSide.ASK))

        if not order_tasks:
            return

        # Execute all order placements in parallel
        # We need to unpack tasks from the tuple
        raw_tasks = [t[0] for t in order_tasks]
        results = await asyncio.gather(*raw_tasks, return_exceptions=True)

        for i, res in enumerate(results):
            side = order_tasks[i][1]
            if isinstance(res, dict):
                if res.get("success"):
                    if side == OrderSide.BID:
                        self.stats.active_bids += 1
                    else:
                        self.stats.active_asks += 1
                else:
                    self.stats.last_error = res.get("error", str(res))
            elif isinstance(res, Exception):
                self.stats.last_error = f"Order failed: {str(res)}"

        # Fetch open orders to verify
        oo = await self.client.get_open_orders(symbol=self.symbol)
        if oo.get("success") and isinstance(oo.get("data"), list):
            self.stats.open_orders_api = len(oo["data"])
        else:
            self.stats.open_orders_api = 0
            if oo.get("error"):
                self.stats.last_error = oo.get("error")

        now = time.time()
        if self.debug and self.stats.open_orders_api == 0 and self.stats.last_error:
            if now - self._last_place_err_print > 4:
                print(f"\n{Colors.RED}[ORDER DEBUG]{Colors.RESET} No open orders on API. Last error: {self.stats.last_error}\n")
                self._last_place_err_print = now

    async def run(self) -> None:
        self.stats.start_time = time.time()
        self.is_running = True
        
        # Ensure session is initialized
        await self.client.init_session()

        try:
            while self.is_running:
                if self.stats.remaining <= 0:
                    break

                # 1. Fetch Mark Price
                self.stats.current_price = await self.client.get_mark_price(self.symbol)

                if self.stats.current_price <= 0:
                    self.stats.last_error = "Mark price returned 0 (symbol mismatch or API issue)."
                    self.render_dashboard()
                    await asyncio.sleep(2)
                    continue

                if self.grid_entry_price is None:
                    self.grid_entry_price = self.stats.current_price
                elif self.check_grid_reset(self.stats.current_price):
                    self.grid_entry_price = self.stats.current_price

                # 2. Update stats (Trades + Positions)
                await self.update_stats_from_api()

                if self.stats.total_pnl < -self.max_loss:
                    self.stats.stop_loss_hit = True
                    self.render_dashboard()
                    break

                self.render_dashboard()

                # 3. Cycle Orders
                await self.cancel_all_orders()
                # Slight delay to ensure cancel propagation if needed, but async gather is fast
                await asyncio.sleep(0.1) 
                await self.place_grid_orders(self.stats.current_price)

                await asyncio.sleep(self.refresh_seconds)

        except KeyboardInterrupt:
            pass
        finally:
            self.is_running = False
            await self.cancel_all_orders()
            await self.client.close()
            self.render_final_summary()

    def render_final_summary(self) -> None:
        clear_screen()
        total_pnl = self.stats.total_pnl
        pnl_color = Colors.GREEN if total_pnl >= 0 else Colors.RED

        print()
        print(f"{Colors.BOLD}{Colors.CYAN}╔══════════════════════════════════════════════════════════════╗{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}║                    SESSION COMPLETE                          ║{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}╚══════════════════════════════════════════════════════════════╝{Colors.RESET}")
        print()
        print(f"  {Colors.BOLD}Symbol:{Colors.RESET}        {self.symbol}")
        print(f"  {Colors.BOLD}Duration:{Colors.RESET}      {format_duration(self.stats.elapsed)}")
        print()
        print(f"  {Colors.BOLD}═══ RESULTS ═══{Colors.RESET}")
        print(f"  Total PnL:     {pnl_color}{'+' if total_pnl >= 0 else ''}{total_pnl:.4f} USD{Colors.RESET}")
        print(f"  Realized PnL:  {format_pnl(self.stats.realized_pnl)}")
        print(f"  Fees Paid:     ${self.stats.fees:.6f}")
        print(f"  Total Volume:  ${self.stats.total_volume:.2f}")
        print(f"  Total Fills:   {self.stats.fill_count}")
        print(f"  Open Orders API (last): {self.stats.open_orders_api}")
        if self.stats.last_error:
            print(f"  Last Error:    {self.stats.last_error}")
        print()
        if self.stats.stop_loss_hit:
            print(f"  {Colors.RED}⚠️  Session ended due to STOP LOSS{Colors.RESET}")
        else:
            print(f"  {Colors.GREEN}✓ Session completed normally{Colors.RESET}")
        print()
        print(f"  {Colors.DIM}{'─' * 60}{Colors.RESET}")
        print()


# =============================================================================
# CLI
# =============================================================================

def parse_args():
    p = argparse.ArgumentParser(description="Pacifica Market Maker Bot v2 (Debug Dashboard)")
    p.add_argument("--symbol", "-s", default="NEAR", help="Symbol (NEAR or exact UI symbol e.g. NEAR-PERP-USDC)")
    p.add_argument("--margin", "-m", type=float, default=10, help="Margin in USD")
    p.add_argument("--leverage", "-l", type=int, default=10, help="Leverage")
    p.add_argument("--duration", "-d", type=int, default=120, help="Duration in seconds")
    p.add_argument("--spread", type=int, default=1, help="Spread in bps")
    p.add_argument("--grid-levels", "-g", type=int, default=3, help="Grid levels per side")
    p.add_argument("--stop-loss", type=float, default=10, help="Stop loss %% of margin")
    p.add_argument("--refresh", type=int, default=5, help="Seconds between cycles")
    p.add_argument("--grid-reset", type=float, default=0.10, help="Grid reset threshold percent")
    p.add_argument("--config", "-c", default="config.json", help="Config file path")
    p.add_argument("--no-debug", action="store_true", help="Disable debug prints")
    return p.parse_args()


async def main():
    args = parse_args()

    config = Config.from_file(args.config)
    env = Config.from_env()

    if env.account_address:
        config.account_address = env.account_address
    if env.agent_private_key:
        config.agent_private_key = env.agent_private_key
    if env.agent_public_key:
        config.agent_public_key = env.agent_public_key

    if not config.account_address or not config.agent_private_key or not config.agent_public_key:
        print(f"{Colors.RED}❌ Missing configuration. Set env vars or config.json:{Colors.RESET}")
        print("   PACIFICA_ACCOUNT, PACIFICA_AGENT_PRIVATE_KEY, PACIFICA_AGENT_PUBLIC_KEY")
        return

    client = PacificaClient(config)

    bot = MarketMakerBotV2(
        client=client,
        symbol=args.symbol.upper(),
        margin=Decimal(str(args.margin)),
        leverage=args.leverage,
        duration=args.duration,
        spread_bps=args.spread,
        grid_levels=args.grid_levels,
        stop_loss_pct=Decimal(str(args.stop_loss)),
        refresh_seconds=args.refresh,
        grid_reset_threshold_pct=Decimal(str(args.grid_reset)),
        debug=(not args.no_debug),
    )

    await bot.run()


if __name__ == "__main__":
    asyncio.run(main())
