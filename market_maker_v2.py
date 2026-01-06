#!/usr/bin/env python3
"""
Pacifica Market Maker Bot v2 (Optimized + Dashboard)
===================================================
Key improvements vs the original pasted script:
- Much lower API/order churn: the bot only re-quotes the grid when needed
  (price moved enough / missing orders / mismatch), instead of cancel+replace every cycle.
- HTTP resiliency: automatic retries with exponential backoff for transient failures (429/5xx).
- Safer inventory handling: optionally skew/disable the side that increases inventory.
- Trade-history polling optimization: incremental processing by timestamp to reduce repeated work.

Usage:
    python market_maker_v2.py --symbol NEAR --margin 10 --leverage 10 --duration 120
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import signal
import time
import uuid
from dataclasses import dataclass, field
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from enum import Enum
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

import base58
import requests
from nacl.signing import SigningKey
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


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


def clear_screen() -> None:
    print("\033[2J\033[H", end="")


def progress_bar(
    current: float,
    total: float,
    width: int = 40,
    fill_char: str = "█",
    empty_char: str = "░",
) -> str:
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


def clamp(value: Decimal, lo: Decimal, hi: Decimal) -> Decimal:
    return max(lo, min(hi, value))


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
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)

        allowed = {"account_address", "agent_private_key", "agent_public_key", "rest_base_url"}
        filtered = {k: v for k, v in data.items() if k in allowed}
        return cls(**filtered)


# =============================================================================
# CONSTANTS
# =============================================================================


class OrderSide(Enum):
    BID = "bid"
    ASK = "ask"


CONTRACT_SPECS: Dict[str, Dict[str, Any]] = {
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
            except Exception as e:
                raise ValueError("Invalid private key format (expected base58 or hex).") from e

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


def _retrying_session() -> requests.Session:
    # Retries for transient failures; POST retries are OK here because orders are
    # idempotent-ish via client_order_id and the API signature/timestamp.
    retry = Retry(
        total=3,
        connect=3,
        read=3,
        status=3,
        backoff_factor=0.45,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET", "POST"}),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry, pool_connections=10, pool_maxsize=10)
    s = requests.Session()
    s.mount("https://", adapter)
    s.mount("http://", adapter)
    s.headers.update({"Content-Type": "application/json", "Accept": "application/json"})
    return s


class PacificaClient:
    def __init__(self, config: Config, *, timeout_seconds: float = 12):
        self.config = config
        self.signer = PacificaSigner(config.agent_private_key) if config.agent_private_key else None
        self.session = _retrying_session()
        self.timeout_seconds = timeout_seconds

    def _sign_request(self, payload: Dict[str, Any], operation_type: str) -> Dict[str, Any]:
        if not self.signer:
            raise ValueError("Missing signer (agent private key).")
        ts = int(time.time() * 1000)
        full_payload = {"account": self.config.account_address, "timestamp": ts, "expiry_window": 30000, **payload}
        msg = create_signature_message(full_payload, operation_type)
        sig = self.signer.sign(msg)
        return {**full_payload, "signature": sig, "agent_wallet": self.config.agent_public_key}

    def _request(self, method: str, endpoint: str, data: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        url = f"{self.config.rest_base_url}{endpoint}"
        try:
            if method.upper() == "GET":
                r = self.session.get(url, params=data, timeout=self.timeout_seconds)
            else:
                r = self.session.post(url, json=data, timeout=self.timeout_seconds)

            try:
                payload = r.json()
            except Exception:
                payload = {"success": False, "error": f"Non-JSON response: {r.text[:200]}"}

            if r.status_code >= 400:
                payload.setdefault("success", False)
                payload.setdefault("error", f"HTTP {r.status_code}: {r.text[:200]}")
            return payload
        except requests.exceptions.RequestException as e:
            return {"success": False, "error": str(e)}

    # Public
    def get_prices(self) -> Dict[str, Any]:
        return self._request("GET", "/api/v1/info/prices")

    def get_mark_price(self, symbol: str) -> Decimal:
        symbol_u = symbol.upper()
        prices = self.get_prices()
        if prices.get("success") and prices.get("data"):
            for item in prices["data"]:
                sym = str(item.get("symbol", "")).upper()
                if sym == symbol_u:
                    return Decimal(str(item.get("mark", "0")))
        return Decimal("0")

    # Private
    def get_positions(self) -> Dict[str, Any]:
        return self._request("GET", f"/api/v1/positions?account={self.config.account_address}")

    def get_trade_history(self, symbol: Optional[str] = None, limit: int = 100) -> Dict[str, Any]:
        ep = f"/api/v1/trades/history?account={self.config.account_address}&limit={limit}"
        if symbol:
            ep += f"&symbol={symbol}"
        return self._request("GET", ep)

    def get_open_orders(self, symbol: Optional[str] = None) -> Dict[str, Any]:
        ep = f"/api/v1/orders?account={self.config.account_address}"
        if symbol:
            ep += f"&symbol={symbol}"
        return self._request("GET", ep)

    def create_limit_order(
        self,
        symbol: str,
        side: OrderSide,
        price: Decimal,
        amount: Decimal,
        reduce_only: bool = False,  # required by Pacifica
        client_order_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        payload: Dict[str, Any] = {
            "symbol": symbol,
            "side": side.value,
            "price": str(price),
            "amount": str(amount),
            "tif": "ALO",  # maker-only
            "reduce_only": bool(reduce_only),
        }
        if client_order_id:
            payload["client_order_id"] = client_order_id
        signed = self._sign_request(payload, "create_order")
        return self._request("POST", "/api/v1/orders/create", signed)

    def cancel_all_orders(self, symbol: Optional[str] = None) -> Dict[str, Any]:
        payload: Dict[str, Any] = {"all_symbols": symbol is None, "exclude_reduce_only": False}
        if symbol:
            payload["symbol"] = symbol
        signed = self._sign_request(payload, "cancel_all_orders")
        return self._request("POST", "/api/v1/orders/cancel_all", signed)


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

    # Trade polling optimization
    seen_trade_ids: Set[Any] = field(default_factory=set)
    last_trade_created_at_ms: int = 0

    max_loss: Decimal = Decimal("1")
    stop_loss_hit: bool = False

    last_error: str = ""

    # Quoting status
    last_quote_time: float = 0.0
    last_quote_reason: str = ""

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


def _parse_open_order_levels(open_orders_data: Any) -> Set[Tuple[str, Decimal]]:
    """
    Normalize API open orders into a set of (side, price) levels.
    The API shape can vary; this is defensive.
    """
    levels: Set[Tuple[str, Decimal]] = set()
    if not isinstance(open_orders_data, list):
        return levels
    for o in open_orders_data:
        if not isinstance(o, dict):
            continue
        side = str(o.get("side", "")).lower()
        if side not in ("bid", "ask"):
            continue
        try:
            price = Decimal(str(o.get("price", "0")))
        except Exception:
            continue
        if price > 0:
            levels.add((side, price))
    return levels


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
        debug: bool = True,
        *,
        requote_cooldown_seconds: int = 3,
        max_position_notional_usd: Decimal = Decimal("0"),
        inventory_skew: Decimal = Decimal("0.0"),
        jitter_seconds: Decimal = Decimal("0.25"),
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
        self.requote_cooldown_seconds = requote_cooldown_seconds
        self.max_position_notional_usd = max_position_notional_usd
        self.inventory_skew = clamp(inventory_skew, Decimal("0"), Decimal("1"))
        self.jitter_seconds = max(Decimal("0"), jitter_seconds)

        specs = CONTRACT_SPECS.get(base_symbol(symbol), DEFAULT_SPEC)
        self.tick_size = Decimal(specs["tick_size"])
        self.lot_size = Decimal(specs["lot_size"])
        self.max_leverage = int(specs.get("max_leverage", DEFAULT_SPEC["max_leverage"]))

        self.notional = margin * Decimal(leverage)
        self.max_loss = margin * stop_loss_pct / Decimal("100")

        self.stats = LiveStats(duration=duration, max_loss=self.max_loss)
        self.is_running = False
        self.grid_entry_price: Optional[Decimal] = None
        self._last_place_err_print: float = 0.0

        self._stop_requested = False
        self._install_signal_handlers()

    def _install_signal_handlers(self) -> None:
        def _handler(_signum: int, _frame: Any) -> None:
            self._stop_requested = True

        # SIGINT handled by KeyboardInterrupt; SIGTERM useful for remote runners.
        try:
            signal.signal(signal.SIGTERM, _handler)
        except Exception:
            pass

    def round_price(self, price: Decimal, side: OrderSide) -> Decimal:
        if side == OrderSide.BID:
            return (price / self.tick_size).quantize(Decimal("1"), rounding=ROUND_DOWN) * self.tick_size
        return (price / self.tick_size).quantize(Decimal("1"), rounding=ROUND_UP) * self.tick_size

    def round_amount(self, amount: Decimal) -> Decimal:
        return (amount / self.lot_size).quantize(Decimal("1"), rounding=ROUND_DOWN) * self.lot_size

    def _desired_grid_levels(self, mid_price: Decimal) -> Set[Tuple[str, Decimal]]:
        spread = mid_price * Decimal(self.spread_bps) / Decimal("10000")
        levels: Set[Tuple[str, Decimal]] = set()
        for i in range(self.grid_levels):
            offset = spread * Decimal(i + 1)
            bid_price = self.round_price(mid_price - offset, OrderSide.BID)
            ask_price = self.round_price(mid_price + offset, OrderSide.ASK)
            if bid_price > 0:
                levels.add(("bid", bid_price))
            if ask_price > 0:
                levels.add(("ask", ask_price))
        return levels

    def _inventory_adjustment(self) -> Tuple[Decimal, Decimal]:
        """
        Returns (bid_multiplier, ask_multiplier) in [0, 1].
        If in a long position, reduce bids (which increase long inventory).
        If in a short position, reduce asks.
        """
        skew = self.inventory_skew
        if skew <= 0 or self.stats.position_size <= 0:
            return (Decimal("1"), Decimal("1"))
        if self.stats.position_side == "bid":  # long
            return (Decimal("1") - skew, Decimal("1"))
        if self.stats.position_side == "ask":  # short
            return (Decimal("1"), Decimal("1") - skew)
        return (Decimal("1"), Decimal("1"))

    def _position_limit_hit(self) -> bool:
        if self.max_position_notional_usd <= 0:
            return False
        if self.stats.position_size <= 0 or self.stats.current_price <= 0:
            return False
        pos_notional = self.stats.position_size * self.stats.current_price
        return pos_notional >= self.max_position_notional_usd

    def update_stats_from_api(self) -> None:
        # Trades (incremental by created_at; still defensive with seen ids).
        trades = self.client.get_trade_history(symbol=self.symbol, limit=200)
        if trades.get("success") and trades.get("data"):
            newest_created_at = self.stats.last_trade_created_at_ms
            for t in trades["data"]:
                tid = t.get("history_id")
                if tid in self.stats.seen_trade_ids:
                    continue
                created_at = int(t.get("created_at", 0) or 0)
                if created_at <= 0:
                    continue
                if self.stats.start_time and created_at < int(self.stats.start_time * 1000):
                    continue
                if created_at <= self.stats.last_trade_created_at_ms:
                    continue

                self.stats.seen_trade_ids.add(tid)
                newest_created_at = max(newest_created_at, created_at)
                self.stats.fill_count += 1

                amt = Decimal(str(t.get("amount", "0")))
                px = Decimal(str(t.get("price", "0")))
                self.stats.total_volume += (amt * px)

                pnl = Decimal(str(t.get("pnl", "0")))
                self.stats.realized_pnl += pnl

                fee = Decimal(str(t.get("fee", "0")))
                self.stats.fees += fee

            # Bound memory usage in long runs
            if len(self.stats.seen_trade_ids) > 5000:
                self.stats.seen_trade_ids = set(list(self.stats.seen_trade_ids)[-2500:])
            self.stats.last_trade_created_at_ms = newest_created_at

        # Positions
        positions = self.client.get_positions()
        self.stats.position_size = Decimal("0")
        self.stats.unrealized_pnl = Decimal("0")
        self.stats.position_side = ""
        self.stats.entry_price = Decimal("0")

        if positions.get("success") and positions.get("data"):
            for p in positions["data"]:
                if str(p.get("symbol", "")).upper() != self.symbol.upper():
                    continue
                amt = Decimal(str(p.get("amount", "0")))
                side = str(p.get("side", "")).lower()
                entry = Decimal(str(p.get("entry_price", "0")))

                self.stats.position_size = abs(amt)
                self.stats.position_side = side
                self.stats.entry_price = entry

                if self.stats.position_size > 0 and self.stats.current_price > 0:
                    if side == "bid":
                        self.stats.unrealized_pnl = (self.stats.current_price - entry) * self.stats.position_size
                    elif side == "ask":
                        self.stats.unrealized_pnl = (entry - self.stats.current_price) * self.stats.position_size
                break

    def check_grid_reset(self, current_price: Decimal) -> bool:
        if self.grid_entry_price is None or self.grid_entry_price <= 0:
            return False
        change_pct = (abs(current_price - self.grid_entry_price) / self.grid_entry_price) * Decimal("100")
        return change_pct >= self.grid_reset_threshold_pct

    def render_dashboard(self) -> None:
        clear_screen()

        print(f"{Colors.BOLD}{Colors.CYAN}╔══════════════════════════════════════════════════════════════╗{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}║          PACIFICA MARKET MAKER - LIVE DASHBOARD              ║{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}╚══════════════════════════════════════════════════════════════╝{Colors.RESET}")
        print()
        print(
            f"  {Colors.BOLD}Symbol:{Colors.RESET} {Colors.YELLOW}{self.symbol}{Colors.RESET}    "
            f"{Colors.BOLD}Margin:{Colors.RESET} ${self.margin}    "
            f"{Colors.BOLD}Leverage:{Colors.RESET} {self.leverage}x    "
            f"{Colors.BOLD}Notional:{Colors.RESET} ${self.notional}"
        )
        print()

        bar = progress_bar(self.stats.elapsed, self.duration, width=50)
        print(f"  {Colors.BOLD}Progress:{Colors.RESET} [{Colors.GREEN}{bar}{Colors.RESET}] {self.stats.progress_pct:.1f}%")
        print(
            f"           {Colors.DIM}Elapsed: {format_duration(self.stats.elapsed)} | Remaining: {format_duration(self.stats.remaining)}{Colors.RESET}"
        )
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

        loss_pct = (abs(min(Decimal("0"), total_pnl)) / self.max_loss * Decimal("100")) if self.max_loss > 0 else Decimal("0")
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
        if self.stats.last_quote_time:
            ago = time.time() - self.stats.last_quote_time
            print(f"  Last Quote:     {ago:.1f}s ago ({self.stats.last_quote_reason})")
        print()

        if self.stats.position_size > 0:
            side_color = Colors.GREEN if self.stats.position_side == "bid" else Colors.RED
            side_text = "LONG" if self.stats.position_side == "bid" else "SHORT"
            print(f"  {Colors.BOLD}═══ POSITION ═══{Colors.RESET}")
            print(f"  Side:           {side_color}{side_text}{Colors.RESET}")
            print(f"  Size:           {self.stats.position_size} {base_symbol(self.symbol)}")
            print(f"  Entry:          ${self.stats.entry_price:.6f}")
            if self.max_position_notional_usd > 0 and self.stats.current_price > 0:
                pos_notional = self.stats.position_size * self.stats.current_price
                warn = f" {Colors.YELLOW}(LIMIT){Colors.RESET}" if pos_notional >= self.max_position_notional_usd else ""
                print(f"  Notional:       ${pos_notional:.2f} / ${self.max_position_notional_usd}{warn}")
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
        res = self.client.cancel_all_orders(symbol=self.symbol)
        if not res.get("success"):
            self.stats.last_error = res.get("error", "cancel_all_orders failed")
        self.stats.active_bids = 0
        self.stats.active_asks = 0

    async def place_grid_orders(self, mid_price: Decimal, *, reason: str) -> None:
        spread = mid_price * Decimal(self.spread_bps) / Decimal("10000")
        per_order_notional = (self.notional / 2) / Decimal(self.grid_levels)

        bid_mult, ask_mult = self._inventory_adjustment()
        if self._position_limit_hit():
            # Hard limit: only place orders that reduce inventory.
            if self.stats.position_side == "bid":
                bid_mult = Decimal("0")
            elif self.stats.position_side == "ask":
                ask_mult = Decimal("0")

        self.stats.active_bids = 0
        self.stats.active_asks = 0

        for i in range(self.grid_levels):
            offset = spread * Decimal(i + 1)

            bid_price = self.round_price(mid_price - offset, OrderSide.BID)
            ask_price = self.round_price(mid_price + offset, OrderSide.ASK)

            bid_amount = self.round_amount((per_order_notional * bid_mult) / bid_price) if bid_price > 0 else Decimal("0")
            ask_amount = self.round_amount((per_order_notional * ask_mult) / ask_price) if ask_price > 0 else Decimal("0")

            if bid_amount > 0:
                r = self.client.create_limit_order(
                    symbol=self.symbol,
                    side=OrderSide.BID,
                    price=bid_price,
                    amount=bid_amount,
                    reduce_only=False,
                    client_order_id=str(uuid.uuid4()),
                )
                if r.get("success"):
                    self.stats.active_bids += 1
                else:
                    self.stats.last_error = r.get("error", str(r))

            if ask_amount > 0:
                r = self.client.create_limit_order(
                    symbol=self.symbol,
                    side=OrderSide.ASK,
                    price=ask_price,
                    amount=ask_amount,
                    reduce_only=False,
                    client_order_id=str(uuid.uuid4()),
                )
                if r.get("success"):
                    self.stats.active_asks += 1
                else:
                    self.stats.last_error = r.get("error", str(r))

            await asyncio.sleep(0.05)

        oo = self.client.get_open_orders(symbol=self.symbol)
        if oo.get("success") and isinstance(oo.get("data"), list):
            self.stats.open_orders_api = len(oo["data"])
        else:
            self.stats.open_orders_api = 0
            if oo.get("error"):
                self.stats.last_error = oo.get("error")

        self.stats.last_quote_time = time.time()
        self.stats.last_quote_reason = reason

        now = time.time()
        if self.debug and self.stats.open_orders_api == 0 and self.stats.last_error:
            if now - self._last_place_err_print > 4:
                print(
                    f"\n{Colors.RED}[ORDER DEBUG]{Colors.RESET} "
                    f"No open orders on API. Last error: {self.stats.last_error}\n"
                )
                self._last_place_err_print = now

    def _should_requote(self, mid_price: Decimal) -> Tuple[bool, str]:
        now = time.time()
        if self.stats.last_quote_time and now - self.stats.last_quote_time < self.requote_cooldown_seconds:
            return (False, "cooldown")

        if self.grid_entry_price is None:
            return (True, "initial")

        if self.check_grid_reset(mid_price):
            return (True, "price_move")

        # Verify open orders are actually present and match expected levels.
        oo = self.client.get_open_orders(symbol=self.symbol)
        if not oo.get("success"):
            self.stats.last_error = oo.get("error", "get_open_orders failed")
            return (False, "open_orders_error")

        data = oo.get("data")
        if not isinstance(data, list):
            return (True, "open_orders_bad_shape")

        self.stats.open_orders_api = len(data)
        live_levels = _parse_open_order_levels(data)
        desired_levels = self._desired_grid_levels(mid_price)

        if not live_levels:
            return (True, "no_live_orders")

        # Allow extra orders (e.g., if exchange leaves old orders briefly),
        # but requote if any desired level is missing.
        missing = desired_levels - live_levels
        if missing:
            return (True, "missing_levels")

        return (False, "ok")

    async def run(self) -> None:
        if self.leverage > self.max_leverage:
            raise SystemExit(f"Leverage {self.leverage} exceeds max for {base_symbol(self.symbol)} ({self.max_leverage}).")

        self.stats.start_time = time.time()
        self.is_running = True

        try:
            while self.is_running and not self._stop_requested:
                if self.stats.remaining <= 0:
                    break

                self.stats.current_price = self.client.get_mark_price(self.symbol)
                if self.stats.current_price <= 0:
                    self.stats.last_error = "Mark price returned 0 (symbol mismatch or API issue)."
                    self.render_dashboard()
                    await asyncio.sleep(2)
                    continue

                if self.grid_entry_price is None:
                    self.grid_entry_price = self.stats.current_price

                self.update_stats_from_api()

                if self.stats.total_pnl < -self.max_loss:
                    self.stats.stop_loss_hit = True
                    self.render_dashboard()
                    break

                # Requote only when necessary.
                should, reason = self._should_requote(self.stats.current_price)
                if should:
                    self.grid_entry_price = self.stats.current_price
                    await self.cancel_all_orders()
                    await asyncio.sleep(0.15)
                    await self.place_grid_orders(self.stats.current_price, reason=reason)

                self.render_dashboard()

                # Sleep with a small jitter to avoid periodic alignment / thundering herd.
                jitter = float(self.jitter_seconds) * random.random()
                await asyncio.sleep(max(0.5, self.refresh_seconds + jitter))

        except KeyboardInterrupt:
            pass
        finally:
            self.is_running = False
            await self.cancel_all_orders()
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
        if self.stats.last_quote_time:
            print(f"  Last Quote:    {self.stats.last_quote_reason}")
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


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Pacifica Market Maker Bot v2 (Optimized Dashboard)")
    p.add_argument("--symbol", "-s", default="NEAR", help="Symbol (NEAR or exact UI symbol e.g. NEAR-PERP-USDC)")
    p.add_argument("--margin", "-m", type=float, default=10, help="Margin in USD")
    p.add_argument("--leverage", "-l", type=int, default=10, help="Leverage")
    p.add_argument("--duration", "-d", type=int, default=120, help="Duration in seconds")
    p.add_argument("--spread", type=int, default=1, help="Spread in bps")
    p.add_argument("--grid-levels", "-g", type=int, default=3, help="Grid levels per side")
    p.add_argument("--stop-loss", type=float, default=10, help="Stop loss %% of margin")
    p.add_argument("--refresh", type=int, default=5, help="Seconds between loops (dashboard + requote checks)")
    p.add_argument("--grid-reset", type=float, default=0.10, help="Grid reset threshold percent")
    p.add_argument("--config", "-c", default="config.json", help="Config file path")
    p.add_argument("--no-debug", action="store_true", help="Disable debug prints")

    # Optimizations / safety knobs
    p.add_argument("--requote-cooldown", type=int, default=3, help="Minimum seconds between requotes (anti-churn)")
    p.add_argument(
        "--max-position-notional",
        type=float,
        default=0,
        help="If >0, limits position notional (USD); bot stops quoting the side that increases inventory.",
    )
    p.add_argument(
        "--inventory-skew",
        type=float,
        default=0.0,
        help="0..1: reduce quoting size on the side that increases inventory (e.g. 0.5 halves that side).",
    )
    p.add_argument("--jitter", type=float, default=0.25, help="Seconds of random jitter added to sleep (0 disables)")
    return p.parse_args()


async def main() -> None:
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
        leverage=int(args.leverage),
        duration=int(args.duration),
        spread_bps=int(args.spread),
        grid_levels=int(args.grid_levels),
        stop_loss_pct=Decimal(str(args.stop_loss)),
        refresh_seconds=int(args.refresh),
        grid_reset_threshold_pct=Decimal(str(args.grid_reset)),
        debug=(not args.no_debug),
        requote_cooldown_seconds=int(args.requote_cooldown),
        max_position_notional_usd=Decimal(str(args.max_position_notional)),
        inventory_skew=Decimal(str(args.inventory_skew)),
        jitter_seconds=Decimal(str(args.jitter)),
    )

    await bot.run()


if __name__ == "__main__":
    asyncio.run(main())

