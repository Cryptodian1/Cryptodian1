#!/usr/bin/env python3
"""
Pacifica Market Maker Bot v3 (Enhanced & Optimized)
===================================================
Improvements over v2:
- Async HTTP with aiohttp for better performance
- Parallel order placement
- Retry logic with exponential backoff
- Proper logging module
- Inventory management with delta hedging
- Dynamic spread adjustment based on volatility
- Better type safety with TypedDict
- Graceful shutdown handling
- Connection pooling and rate limiting
- Position-aware order sizing

Usage:
    python market_maker_v3.py --symbol NEAR --margin 10 --leverage 10 --duration 120
"""

import asyncio
import json
import time
import uuid
import base58
import logging
import signal
import sys
from dataclasses import dataclass, field
from typing import Optional, Dict, Any, List, TypedDict, Literal
from decimal import Decimal, ROUND_DOWN, ROUND_UP, InvalidOperation
from collections import deque
from contextlib import asynccontextmanager
from nacl.signing import SigningKey
import argparse
import os
from enum import Enum

try:
    import aiohttp
except ImportError:
    print("aiohttp not installed. Run: pip install aiohttp")
    sys.exit(1)


# =============================================================================
# LOGGING SETUP
# =============================================================================

def setup_logging(debug: bool = False, log_file: Optional[str] = None) -> logging.Logger:
    """Configure logging with optional file output."""
    logger = logging.getLogger("market_maker")
    logger.setLevel(logging.DEBUG if debug else logging.INFO)
    
    # Clear existing handlers
    logger.handlers.clear()
    
    # Console handler (minimal output to not interfere with dashboard)
    console_handler = logging.StreamHandler()
    console_handler.setLevel(logging.WARNING)  # Only warnings/errors to console
    console_formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
    console_handler.setFormatter(console_formatter)
    logger.addHandler(console_handler)
    
    # File handler for detailed logs
    if log_file:
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(logging.DEBUG)
        file_formatter = logging.Formatter(
            '%(asctime)s - %(levelname)s - %(name)s - %(funcName)s:%(lineno)d - %(message)s'
        )
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)
    
    return logger


# =============================================================================
# TYPE DEFINITIONS
# =============================================================================

class PriceData(TypedDict):
    symbol: str
    mark: str
    index: str
    last: str


class TradeData(TypedDict):
    history_id: str
    symbol: str
    side: str
    amount: str
    price: str
    fee: str
    pnl: str
    created_at: int


class PositionData(TypedDict):
    symbol: str
    side: str
    amount: str
    entry_price: str
    liquidation_price: str
    unrealized_pnl: str


class OrderData(TypedDict):
    order_id: str
    symbol: str
    side: str
    price: str
    amount: str
    filled: str
    status: str


class APIResponse(TypedDict, total=False):
    success: bool
    data: Any
    error: str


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
    MAGENTA = "\033[95m"

    BG_RED = "\033[41m"
    BG_GREEN = "\033[42m"
    BG_YELLOW = "\033[43m"


def clear_screen():
    print("\033[2J\033[H", end="", flush=True)


def progress_bar(current: float, total: float, width: int = 40,
                 fill_char: str = "█", empty_char: str = "░") -> str:
    if total <= 0:
        return empty_char * width
    pct = min(1.0, max(0.0, current / total))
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


def format_percent(value: Decimal, show_sign: bool = True) -> str:
    if value > 0:
        sign = "+" if show_sign else ""
        return f"{Colors.GREEN}{sign}{value:.2f}%{Colors.RESET}"
    elif value < 0:
        return f"{Colors.RED}{value:.2f}%{Colors.RESET}"
    return f"{value:.2f}%"


# =============================================================================
# CONFIG
# =============================================================================

@dataclass
class Config:
    account_address: str = ""
    agent_private_key: str = ""
    agent_public_key: str = ""
    rest_base_url: str = "https://api.pacifica.fi"
    
    # Connection settings
    max_connections: int = 10
    request_timeout: int = 15
    
    # Rate limiting
    max_requests_per_second: float = 10.0

    def validate(self) -> List[str]:
        """Validate configuration and return list of errors."""
        errors = []
        if not self.account_address:
            errors.append("Missing account_address")
        if not self.agent_private_key:
            errors.append("Missing agent_private_key")
        if not self.agent_public_key:
            errors.append("Missing agent_public_key")
        return errors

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

        try:
            with open(path, "r") as f:
                data = json.load(f)
        except (json.JSONDecodeError, IOError) as e:
            logging.getLogger("market_maker").warning(f"Failed to load config: {e}")
            return cls()

        allowed = {
            "account_address", "agent_private_key", "agent_public_key",
            "rest_base_url", "max_connections", "request_timeout", "max_requests_per_second"
        }
        filtered = {k: v for k, v in data.items() if k in allowed}
        return cls(**filtered)


# =============================================================================
# CONSTANTS
# =============================================================================

class OrderSide(Enum):
    BID = "bid"
    ASK = "ask"


class OrderStatus(Enum):
    PENDING = "pending"
    OPEN = "open"
    FILLED = "filled"
    CANCELLED = "cancelled"
    REJECTED = "rejected"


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
    """Extract base symbol from trading pair (e.g., 'NEAR-PERP-USDC' -> 'NEAR')."""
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
# RATE LIMITER
# =============================================================================

class RateLimiter:
    """Token bucket rate limiter for API requests."""
    
    def __init__(self, rate: float, burst: int = 1):
        self.rate = rate  # requests per second
        self.burst = burst
        self.tokens = burst
        self.last_update = time.monotonic()
        self._lock = asyncio.Lock()
    
    async def acquire(self):
        async with self._lock:
            now = time.monotonic()
            elapsed = now - self.last_update
            self.tokens = min(self.burst, self.tokens + elapsed * self.rate)
            self.last_update = now
            
            if self.tokens < 1:
                wait_time = (1 - self.tokens) / self.rate
                await asyncio.sleep(wait_time)
                self.tokens = 0
            else:
                self.tokens -= 1


# =============================================================================
# ASYNC API CLIENT
# =============================================================================

class AsyncPacificaClient:
    """Async HTTP client with connection pooling, retries, and rate limiting."""
    
    def __init__(self, config: Config, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.signer = PacificaSigner(config.agent_private_key) if config.agent_private_key else None
        self.rate_limiter = RateLimiter(config.max_requests_per_second, burst=5)
        self._session: Optional[aiohttp.ClientSession] = None
        self._connector: Optional[aiohttp.TCPConnector] = None
    
    async def __aenter__(self) -> "AsyncPacificaClient":
        await self._create_session()
        return self
    
    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()
    
    async def _create_session(self):
        if self._session is None or self._session.closed:
            self._connector = aiohttp.TCPConnector(
                limit=self.config.max_connections,
                limit_per_host=self.config.max_connections,
                enable_cleanup_closed=True,
            )
            timeout = aiohttp.ClientTimeout(total=self.config.request_timeout)
            self._session = aiohttp.ClientSession(
                connector=self._connector,
                timeout=timeout,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                }
            )
    
    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()
        if self._connector:
            await self._connector.close()

    def _sign_request(self, payload: Dict[str, Any], operation_type: str) -> Dict[str, Any]:
        ts = int(time.time() * 1000)
        full_payload = {
            "account": self.config.account_address,
            "timestamp": ts,
            "expiry_window": 30000,
            **payload
        }
        msg = create_signature_message(full_payload, operation_type)
        sig = self.signer.sign(msg)
        return {**full_payload, "signature": sig, "agent_wallet": self.config.agent_public_key}

    async def _request(
        self,
        method: str,
        endpoint: str,
        data: Optional[Dict] = None,
        retries: int = 3,
        retry_delay: float = 0.5,
    ) -> APIResponse:
        """Make HTTP request with retries and exponential backoff."""
        await self._create_session()
        url = f"{self.config.rest_base_url}{endpoint}"
        
        last_error = ""
        for attempt in range(retries):
            await self.rate_limiter.acquire()
            
            try:
                if method.upper() == "GET":
                    async with self._session.get(url, params=data) as response:
                        payload = await self._parse_response(response)
                else:
                    async with self._session.post(url, json=data) as response:
                        payload = await self._parse_response(response)
                
                if payload.get("success", True):
                    return payload
                
                # Don't retry on business logic errors
                error = payload.get("error", "")
                if any(x in error.lower() for x in ["invalid", "insufficient", "unauthorized"]):
                    return payload
                    
                last_error = error
                
            except asyncio.TimeoutError:
                last_error = f"Request timeout after {self.config.request_timeout}s"
                self.logger.warning(f"Timeout on {endpoint} (attempt {attempt + 1}/{retries})")
            except aiohttp.ClientError as e:
                last_error = str(e)
                self.logger.warning(f"Client error on {endpoint}: {e} (attempt {attempt + 1}/{retries})")
            except Exception as e:
                last_error = str(e)
                self.logger.error(f"Unexpected error on {endpoint}: {e}")
                break
            
            if attempt < retries - 1:
                delay = retry_delay * (2 ** attempt)  # Exponential backoff
                await asyncio.sleep(delay)
        
        return {"success": False, "error": last_error}

    async def _parse_response(self, response: aiohttp.ClientResponse) -> APIResponse:
        try:
            payload = await response.json()
        except Exception:
            text = await response.text()
            payload = {"success": False, "error": f"Non-JSON response: {text[:200]}"}
        
        if response.status >= 400:
            payload.setdefault("success", False)
            payload.setdefault("error", f"HTTP {response.status}")
        
        return payload

    # Public endpoints
    async def get_prices(self) -> APIResponse:
        return await self._request("GET", "/api/v1/info/prices")

    async def get_mark_price(self, symbol: str) -> Decimal:
        prices = await self.get_prices()
        if prices.get("success") and prices.get("data"):
            for item in prices["data"]:
                if item.get("symbol") == symbol:
                    try:
                        return Decimal(str(item.get("mark", "0")))
                    except InvalidOperation:
                        return Decimal("0")
        return Decimal("0")

    # Private endpoints
    async def get_positions(self) -> APIResponse:
        return await self._request("GET", f"/api/v1/positions?account={self.config.account_address}")

    async def get_trade_history(self, symbol: Optional[str] = None, limit: int = 100) -> APIResponse:
        ep = f"/api/v1/trades/history?account={self.config.account_address}&limit={limit}"
        if symbol:
            ep += f"&symbol={symbol}"
        return await self._request("GET", ep)

    async def get_open_orders(self, symbol: Optional[str] = None) -> APIResponse:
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
    ) -> APIResponse:
        payload = {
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
        return await self._request("POST", "/api/v1/orders/create", signed)

    async def cancel_all_orders(self, symbol: Optional[str] = None) -> APIResponse:
        payload = {"all_symbols": symbol is None, "exclude_reduce_only": False}
        if symbol:
            payload["symbol"] = symbol
        signed = self._sign_request(payload, "cancel_all_orders")
        return await self._request("POST", "/api/v1/orders/cancel_all", signed)

    async def cancel_order(self, order_id: str) -> APIResponse:
        payload = {"order_id": order_id}
        signed = self._sign_request(payload, "cancel_order")
        return await self._request("POST", "/api/v1/orders/cancel", signed)


# =============================================================================
# VOLATILITY TRACKER
# =============================================================================

class VolatilityTracker:
    """Track price volatility for dynamic spread adjustment."""
    
    def __init__(self, window_size: int = 60):
        self.window_size = window_size
        self.prices: deque = deque(maxlen=window_size)
        self.timestamps: deque = deque(maxlen=window_size)
    
    def add_price(self, price: Decimal, timestamp: Optional[float] = None):
        self.prices.append(price)
        self.timestamps.append(timestamp or time.time())
    
    def get_volatility(self) -> Decimal:
        """Calculate simple volatility as percentage standard deviation."""
        if len(self.prices) < 2:
            return Decimal("0")
        
        prices = list(self.prices)
        mean = sum(prices) / len(prices)
        if mean == 0:
            return Decimal("0")
        
        variance = sum((p - mean) ** 2 for p in prices) / len(prices)
        std_dev = variance.sqrt() if hasattr(variance, 'sqrt') else Decimal(str(float(variance) ** 0.5))
        
        return (std_dev / mean) * Decimal("100")
    
    def get_price_change_pct(self, lookback: int = 10) -> Decimal:
        """Get percentage price change over lookback periods."""
        if len(self.prices) < 2:
            return Decimal("0")
        
        lookback = min(lookback, len(self.prices) - 1)
        old_price = self.prices[-lookback - 1]
        new_price = self.prices[-1]
        
        if old_price == 0:
            return Decimal("0")
        
        return ((new_price - old_price) / old_price) * Decimal("100")


# =============================================================================
# INVENTORY MANAGER
# =============================================================================

class InventoryManager:
    """Manage position inventory and adjust orders accordingly."""
    
    def __init__(
        self,
        target_inventory: Decimal = Decimal("0"),
        max_inventory: Decimal = Decimal("1000"),
        skew_factor: Decimal = Decimal("0.5"),
    ):
        self.target_inventory = target_inventory
        self.max_inventory = max_inventory
        self.skew_factor = skew_factor
        self.current_inventory = Decimal("0")
        self.inventory_side: Optional[str] = None
    
    def update_inventory(self, size: Decimal, side: str):
        """Update current inventory from position data."""
        self.current_inventory = size
        self.inventory_side = side if size > 0 else None
    
    def get_inventory_skew(self) -> Decimal:
        """
        Calculate order size skew based on inventory.
        Returns value from -1 to 1:
        - Positive: reduce asks, increase bids (we're short, want to buy)
        - Negative: reduce bids, increase asks (we're long, want to sell)
        """
        if self.max_inventory == 0 or self.current_inventory == 0:
            return Decimal("0")
        
        # Normalize inventory
        inventory_ratio = self.current_inventory / self.max_inventory
        
        # If we're long, skew negative (want to sell)
        # If we're short, skew positive (want to buy)
        if self.inventory_side == "bid":  # Long position
            skew = -inventory_ratio * self.skew_factor
        elif self.inventory_side == "ask":  # Short position
            skew = inventory_ratio * self.skew_factor
        else:
            skew = Decimal("0")
        
        return max(Decimal("-1"), min(Decimal("1"), skew))
    
    def adjust_order_sizes(
        self,
        bid_size: Decimal,
        ask_size: Decimal,
    ) -> tuple[Decimal, Decimal]:
        """Adjust bid/ask sizes based on inventory skew."""
        skew = self.get_inventory_skew()
        
        if skew > 0:
            # Want to buy more, increase bids, decrease asks
            adj_bid = bid_size * (Decimal("1") + skew)
            adj_ask = ask_size * (Decimal("1") - skew * Decimal("0.5"))
        elif skew < 0:
            # Want to sell more, decrease bids, increase asks
            adj_bid = bid_size * (Decimal("1") + skew * Decimal("0.5"))
            adj_ask = ask_size * (Decimal("1") - skew)
        else:
            adj_bid, adj_ask = bid_size, ask_size
        
        return max(Decimal("0"), adj_bid), max(Decimal("0"), adj_ask)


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
    
    bid_fills: int = 0
    ask_fills: int = 0

    position_size: Decimal = Decimal("0")
    position_side: str = ""
    entry_price: Decimal = Decimal("0")

    current_price: Decimal = Decimal("0")
    volatility: Decimal = Decimal("0")
    current_spread_bps: int = 0

    active_bids: int = 0
    active_asks: int = 0
    open_orders_api: int = 0
    
    order_success_rate: Decimal = Decimal("100")
    orders_attempted: int = 0
    orders_succeeded: int = 0

    seen_trade_ids: set = field(default_factory=set)

    max_loss: Decimal = Decimal("1")
    stop_loss_hit: bool = False

    last_error: str = ""
    error_count: int = 0
    
    cycle_count: int = 0
    avg_cycle_time_ms: float = 0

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
    
    def update_order_stats(self, success: bool):
        self.orders_attempted += 1
        if success:
            self.orders_succeeded += 1
        if self.orders_attempted > 0:
            self.order_success_rate = Decimal(self.orders_succeeded) / Decimal(self.orders_attempted) * Decimal("100")


# =============================================================================
# BOT
# =============================================================================

class MarketMakerBotV3:
    def __init__(
        self,
        client: AsyncPacificaClient,
        symbol: str,
        margin: Decimal,
        leverage: int,
        duration: int,
        spread_bps: int = 1,
        grid_levels: int = 3,
        stop_loss_pct: Decimal = Decimal("10"),
        refresh_seconds: int = 5,
        grid_reset_threshold_pct: Decimal = Decimal("0.10"),
        enable_dynamic_spread: bool = True,
        enable_inventory_management: bool = True,
        volatility_spread_multiplier: Decimal = Decimal("2"),
        max_spread_bps: int = 50,
        min_spread_bps: int = 1,
        logger: Optional[logging.Logger] = None,
    ):
        self.client = client
        self.symbol = symbol
        self.margin = margin
        self.leverage = leverage
        self.duration = duration
        self.base_spread_bps = spread_bps
        self.grid_levels = grid_levels
        self.stop_loss_pct = stop_loss_pct
        self.refresh_seconds = refresh_seconds
        self.grid_reset_threshold_pct = grid_reset_threshold_pct
        self.enable_dynamic_spread = enable_dynamic_spread
        self.enable_inventory_management = enable_inventory_management
        self.volatility_spread_multiplier = volatility_spread_multiplier
        self.max_spread_bps = max_spread_bps
        self.min_spread_bps = min_spread_bps
        self.logger = logger or logging.getLogger("market_maker")

        specs = CONTRACT_SPECS.get(base_symbol(symbol), DEFAULT_SPEC)
        self.tick_size = Decimal(specs["tick_size"])
        self.lot_size = Decimal(specs["lot_size"])
        self.max_leverage = specs["max_leverage"]
        
        # Validate leverage
        if leverage > self.max_leverage:
            self.logger.warning(f"Leverage {leverage} exceeds max {self.max_leverage}, using max")
            self.leverage = self.max_leverage

        self.notional = margin * self.leverage
        self.max_loss = margin * stop_loss_pct / Decimal("100")

        self.stats = LiveStats(duration=duration, max_loss=self.max_loss)
        self.volatility_tracker = VolatilityTracker(window_size=60)
        self.inventory_manager = InventoryManager(
            max_inventory=self.notional / Decimal("2"),
            skew_factor=Decimal("0.3"),
        )
        
        self.is_running = False
        self.grid_entry_price: Optional[Decimal] = None
        self._shutdown_event = asyncio.Event()
        self._cycle_times: deque = deque(maxlen=20)

    def round_price(self, price: Decimal, side: OrderSide) -> Decimal:
        if side == OrderSide.BID:
            return (price / self.tick_size).quantize(Decimal("1"), rounding=ROUND_DOWN) * self.tick_size
        return (price / self.tick_size).quantize(Decimal("1"), rounding=ROUND_UP) * self.tick_size

    def round_amount(self, amount: Decimal) -> Decimal:
        return (amount / self.lot_size).quantize(Decimal("1"), rounding=ROUND_DOWN) * self.lot_size

    def calculate_dynamic_spread(self) -> int:
        """Calculate spread based on volatility."""
        if not self.enable_dynamic_spread:
            return self.base_spread_bps
        
        volatility = self.volatility_tracker.get_volatility()
        
        # Scale spread with volatility
        # Base spread + (volatility * multiplier)
        dynamic_spread = self.base_spread_bps + int(float(volatility * self.volatility_spread_multiplier))
        
        # Clamp to min/max
        return max(self.min_spread_bps, min(self.max_spread_bps, dynamic_spread))

    async def update_stats_from_api(self) -> None:
        """Fetch trades and positions concurrently."""
        trades_task = self.client.get_trade_history(symbol=self.symbol, limit=150)
        positions_task = self.client.get_positions()
        
        trades, positions = await asyncio.gather(trades_task, positions_task)
        
        # Process trades
        if trades.get("success") and trades.get("data"):
            for t in trades["data"]:
                tid = t.get("history_id")
                if tid in self.stats.seen_trade_ids:
                    continue
                created_at = t.get("created_at", 0)
                if self.stats.start_time and created_at < int(self.stats.start_time * 1000):
                    continue

                self.stats.seen_trade_ids.add(tid)
                self.stats.fill_count += 1
                
                side = t.get("side", "")
                if side == "bid":
                    self.stats.bid_fills += 1
                else:
                    self.stats.ask_fills += 1

                try:
                    amt = Decimal(str(t.get("amount", "0")))
                    px = Decimal(str(t.get("price", "0")))
                    self.stats.total_volume += (amt * px)

                    pnl = Decimal(str(t.get("pnl", "0")))
                    self.stats.realized_pnl += pnl

                    fee = Decimal(str(t.get("fee", "0")))
                    self.stats.fees += fee
                except (InvalidOperation, ValueError) as e:
                    self.logger.warning(f"Failed to parse trade data: {e}")

        # Process positions
        self.stats.position_size = Decimal("0")
        self.stats.unrealized_pnl = Decimal("0")
        if positions.get("success") and positions.get("data"):
            for p in positions["data"]:
                if p.get("symbol") != self.symbol:
                    continue

                try:
                    amt = Decimal(str(p.get("amount", "0")))
                    side = p.get("side", "")
                    entry = Decimal(str(p.get("entry_price", "0")))

                    self.stats.position_size = abs(amt)
                    self.stats.position_side = side
                    self.stats.entry_price = entry
                    
                    # Update inventory manager
                    self.inventory_manager.update_inventory(self.stats.position_size, side)

                    if self.stats.position_size > 0 and self.stats.current_price > 0:
                        if side == "bid":
                            self.stats.unrealized_pnl = (self.stats.current_price - entry) * self.stats.position_size
                        else:
                            self.stats.unrealized_pnl = (entry - self.stats.current_price) * self.stats.position_size
                except (InvalidOperation, ValueError) as e:
                    self.logger.warning(f"Failed to parse position data: {e}")
                break

    def check_grid_reset(self, current_price: Decimal) -> bool:
        if self.grid_entry_price is None or self.grid_entry_price <= 0:
            return False
        change_pct = (abs(current_price - self.grid_entry_price) / self.grid_entry_price) * Decimal("100")
        return change_pct >= self.grid_reset_threshold_pct

    def render_dashboard(self) -> None:
        clear_screen()

        print(f"{Colors.BOLD}{Colors.CYAN}╔══════════════════════════════════════════════════════════════════╗{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}║          PACIFICA MARKET MAKER v3 - LIVE DASHBOARD               ║{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}╚══════════════════════════════════════════════════════════════════╝{Colors.RESET}")
        print()
        
        # Config row
        print(f"  {Colors.BOLD}Symbol:{Colors.RESET} {Colors.YELLOW}{self.symbol}{Colors.RESET}    "
              f"{Colors.BOLD}Margin:{Colors.RESET} ${self.margin}    "
              f"{Colors.BOLD}Leverage:{Colors.RESET} {self.leverage}x    "
              f"{Colors.BOLD}Notional:{Colors.RESET} ${self.notional}")
        print()

        # Progress bar
        bar = progress_bar(self.stats.elapsed, self.duration, width=50)
        print(f"  {Colors.BOLD}Progress:{Colors.RESET} [{Colors.GREEN}{bar}{Colors.RESET}] {self.stats.progress_pct:.1f}%")
        print(f"           {Colors.DIM}Elapsed: {format_duration(self.stats.elapsed)} | "
              f"Remaining: {format_duration(self.stats.remaining)} | "
              f"Cycle: {self.stats.cycle_count}{Colors.RESET}")
        print()

        print(f"  {Colors.DIM}{'─' * 66}{Colors.RESET}")
        print()

        # Price and volatility
        price_str = f"${self.stats.current_price:.6f}" if self.stats.current_price > 0 else "Loading..."
        vol_str = f"{self.stats.volatility:.3f}%" if self.stats.volatility else "N/A"
        spread_str = f"{self.stats.current_spread_bps} bps"
        
        print(f"  {Colors.BOLD}Price:{Colors.RESET} {Colors.WHITE}{price_str}{Colors.RESET}    "
              f"{Colors.BOLD}Volatility:{Colors.RESET} {vol_str}    "
              f"{Colors.BOLD}Spread:{Colors.RESET} {spread_str}")
        print()

        # PnL Section
        total_pnl = self.stats.total_pnl
        print(f"  {Colors.BOLD}═══ PROFIT & LOSS ═══{Colors.RESET}")
        print(f"  Total PnL:      {format_pnl(total_pnl)}")
        print(f"  Realized:       {format_pnl(self.stats.realized_pnl)}")
        print(f"  Unrealized:     {format_pnl(self.stats.unrealized_pnl)}")
        print(f"  Fees:           {Colors.DIM}-${self.stats.fees:.6f}{Colors.RESET}")
        print()

        # Stop loss progress
        loss_pct = (abs(min(Decimal('0'), total_pnl)) / self.max_loss * Decimal("100")) if self.max_loss > 0 else Decimal("0")
        loss_pct_f = float(min(Decimal("100"), loss_pct))
        loss_bar = progress_bar(loss_pct_f, 100, width=30)
        loss_color = Colors.GREEN if loss_pct < 50 else (Colors.YELLOW if loss_pct < 80 else Colors.RED)
        print(f"  {Colors.BOLD}Stop Loss:{Colors.RESET} [{loss_color}{loss_bar}{Colors.RESET}] {loss_pct_f:.0f}% of ${self.max_loss}")
        print()

        # Volume and fills
        print(f"  {Colors.BOLD}═══ TRADING ACTIVITY ═══{Colors.RESET}")
        print(f"  Total Volume:   {Colors.CYAN}${self.stats.total_volume:.2f}{Colors.RESET}")
        print(f"  Total Fills:    {self.stats.fill_count} (Bids: {self.stats.bid_fills}, Asks: {self.stats.ask_fills})")
        print(f"  Order Success:  {self.stats.order_success_rate:.1f}% ({self.stats.orders_succeeded}/{self.stats.orders_attempted})")
        print()

        # Orders
        print(f"  {Colors.BOLD}═══ ORDERS ═══{Colors.RESET}")
        print(f"  Active Grid:    {Colors.GREEN}Bids: {self.stats.active_bids}{Colors.RESET} | "
              f"{Colors.RED}Asks: {self.stats.active_asks}{Colors.RESET}")
        print(f"  Open (API):     {self.stats.open_orders_api}")
        print()

        # Position
        if self.stats.position_size > 0:
            side_color = Colors.GREEN if self.stats.position_side == "bid" else Colors.RED
            side_text = "LONG" if self.stats.position_side == "bid" else "SHORT"
            skew = self.inventory_manager.get_inventory_skew()
            skew_direction = "← BUY" if skew > 0 else ("→ SELL" if skew < 0 else "NEUTRAL")
            
            print(f"  {Colors.BOLD}═══ POSITION ═══{Colors.RESET}")
            print(f"  Side:           {side_color}{side_text}{Colors.RESET}")
            print(f"  Size:           {self.stats.position_size} {base_symbol(self.symbol)}")
            print(f"  Entry:          ${self.stats.entry_price:.6f}")
            print(f"  Inventory Skew: {float(skew):.2f} ({skew_direction})")
            print()

        # Error display
        if self.stats.last_error:
            error_display = self.stats.last_error[:60] + "..." if len(self.stats.last_error) > 60 else self.stats.last_error
            print(f"  {Colors.RED}{Colors.BOLD}Last Error:{Colors.RESET} {Colors.RED}{error_display}{Colors.RESET}")
            print(f"  {Colors.DIM}Total Errors: {self.stats.error_count}{Colors.RESET}")
            print()

        print(f"  {Colors.DIM}{'─' * 66}{Colors.RESET}")
        print(f"  {Colors.DIM}Press Ctrl+C to stop gracefully{Colors.RESET}")

        if self.stats.stop_loss_hit:
            print()
            print(f"  {Colors.BG_RED}{Colors.WHITE} ⚠️  STOP LOSS HIT - STOPPING BOT ⚠️  {Colors.RESET}")

    async def cancel_all_orders(self) -> None:
        res = await self.client.cancel_all_orders(symbol=self.symbol)
        if not res.get("success"):
            self.stats.last_error = res.get("error", "cancel_all_orders failed")
            self.stats.error_count += 1
        self.stats.active_bids = 0
        self.stats.active_asks = 0

    async def place_grid_orders(self, mid_price: Decimal) -> None:
        """Place grid orders with parallel execution."""
        spread_bps = self.calculate_dynamic_spread()
        self.stats.current_spread_bps = spread_bps
        
        spread = mid_price * Decimal(spread_bps) / Decimal("10000")
        per_order_notional = (self.notional / 2) / Decimal(self.grid_levels)

        self.stats.active_bids = 0
        self.stats.active_asks = 0
        
        # Prepare all orders
        orders_to_place = []
        
        for i in range(self.grid_levels):
            offset = spread * Decimal(i + 1)

            bid_price = self.round_price(mid_price - offset, OrderSide.BID)
            ask_price = self.round_price(mid_price + offset, OrderSide.ASK)

            base_bid_amount = self.round_amount(per_order_notional / bid_price) if bid_price > 0 else Decimal("0")
            base_ask_amount = self.round_amount(per_order_notional / ask_price) if ask_price > 0 else Decimal("0")
            
            # Apply inventory-based adjustments
            if self.enable_inventory_management:
                bid_amount, ask_amount = self.inventory_manager.adjust_order_sizes(base_bid_amount, base_ask_amount)
                bid_amount = self.round_amount(bid_amount)
                ask_amount = self.round_amount(ask_amount)
            else:
                bid_amount, ask_amount = base_bid_amount, base_ask_amount

            if bid_amount > 0:
                orders_to_place.append((OrderSide.BID, bid_price, bid_amount))
            if ask_amount > 0:
                orders_to_place.append((OrderSide.ASK, ask_price, ask_amount))

        # Place all orders in parallel
        async def place_single_order(side: OrderSide, price: Decimal, amount: Decimal) -> tuple[OrderSide, bool, str]:
            result = await self.client.create_limit_order(
                symbol=self.symbol,
                side=side,
                price=price,
                amount=amount,
                reduce_only=False,
                client_order_id=str(uuid.uuid4()),
            )
            success = result.get("success", False)
            error = result.get("error", "") if not success else ""
            return side, success, error

        # Execute all orders concurrently
        tasks = [place_single_order(side, price, amount) for side, price, amount in orders_to_place]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Process results
        for result in results:
            if isinstance(result, Exception):
                self.stats.last_error = str(result)
                self.stats.error_count += 1
                self.stats.update_order_stats(False)
            else:
                side, success, error = result
                self.stats.update_order_stats(success)
                if success:
                    if side == OrderSide.BID:
                        self.stats.active_bids += 1
                    else:
                        self.stats.active_asks += 1
                elif error:
                    self.stats.last_error = error
                    self.stats.error_count += 1

        # Verify orders via API
        oo = await self.client.get_open_orders(symbol=self.symbol)
        if oo.get("success") and isinstance(oo.get("data"), list):
            self.stats.open_orders_api = len(oo["data"])
        else:
            self.stats.open_orders_api = 0
            if oo.get("error"):
                self.stats.last_error = oo.get("error")

    def setup_signal_handlers(self):
        """Setup graceful shutdown handlers."""
        def signal_handler(sig, frame):
            self.logger.info(f"Received signal {sig}, initiating graceful shutdown...")
            self._shutdown_event.set()
        
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)

    async def run(self) -> None:
        self.setup_signal_handlers()
        self.stats.start_time = time.time()
        self.is_running = True

        try:
            while self.is_running and not self._shutdown_event.is_set():
                cycle_start = time.monotonic()
                
                if self.stats.remaining <= 0:
                    break

                # Fetch price
                self.stats.current_price = await self.client.get_mark_price(self.symbol)

                if self.stats.current_price <= 0:
                    self.stats.last_error = "Mark price returned 0 (symbol mismatch or API issue)."
                    self.render_dashboard()
                    await asyncio.sleep(2)
                    continue

                # Update volatility tracker
                self.volatility_tracker.add_price(self.stats.current_price)
                self.stats.volatility = self.volatility_tracker.get_volatility()

                # Grid management
                if self.grid_entry_price is None:
                    self.grid_entry_price = self.stats.current_price
                elif self.check_grid_reset(self.stats.current_price):
                    self.grid_entry_price = self.stats.current_price
                    self.logger.info(f"Grid reset at price {self.stats.current_price}")

                # Update stats
                await self.update_stats_from_api()

                # Check stop loss
                if self.stats.total_pnl < -self.max_loss:
                    self.stats.stop_loss_hit = True
                    self.logger.warning(f"Stop loss triggered at PnL: {self.stats.total_pnl}")
                    self.render_dashboard()
                    break

                self.render_dashboard()

                # Manage orders
                await self.cancel_all_orders()
                await asyncio.sleep(0.1)  # Brief pause
                await self.place_grid_orders(self.stats.current_price)

                # Track cycle time
                cycle_time = (time.monotonic() - cycle_start) * 1000
                self._cycle_times.append(cycle_time)
                self.stats.avg_cycle_time_ms = sum(self._cycle_times) / len(self._cycle_times)
                self.stats.cycle_count += 1

                # Wait for next cycle or shutdown
                try:
                    await asyncio.wait_for(
                        self._shutdown_event.wait(),
                        timeout=self.refresh_seconds
                    )
                    break  # Shutdown requested
                except asyncio.TimeoutError:
                    pass  # Normal timeout, continue loop

        except Exception as e:
            self.logger.error(f"Unexpected error in main loop: {e}", exc_info=True)
            self.stats.last_error = str(e)
        finally:
            self.is_running = False
            self.logger.info("Cancelling all orders before shutdown...")
            await self.cancel_all_orders()
            self.render_final_summary()

    def render_final_summary(self) -> None:
        clear_screen()
        total_pnl = self.stats.total_pnl
        pnl_color = Colors.GREEN if total_pnl >= 0 else Colors.RED

        print()
        print(f"{Colors.BOLD}{Colors.CYAN}╔══════════════════════════════════════════════════════════════════╗{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}║                      SESSION COMPLETE                            ║{Colors.RESET}")
        print(f"{Colors.BOLD}{Colors.CYAN}╚══════════════════════════════════════════════════════════════════╝{Colors.RESET}")
        print()
        print(f"  {Colors.BOLD}Symbol:{Colors.RESET}        {self.symbol}")
        print(f"  {Colors.BOLD}Duration:{Colors.RESET}      {format_duration(self.stats.elapsed)}")
        print(f"  {Colors.BOLD}Total Cycles:{Colors.RESET}  {self.stats.cycle_count}")
        print(f"  {Colors.BOLD}Avg Cycle:{Colors.RESET}     {self.stats.avg_cycle_time_ms:.0f}ms")
        print()
        print(f"  {Colors.BOLD}═══ RESULTS ═══{Colors.RESET}")
        print(f"  Total PnL:     {pnl_color}{'+' if total_pnl >= 0 else ''}{total_pnl:.4f} USD{Colors.RESET}")
        print(f"  Realized PnL:  {format_pnl(self.stats.realized_pnl)}")
        print(f"  Fees Paid:     ${self.stats.fees:.6f}")
        print()
        print(f"  {Colors.BOLD}═══ TRADING STATS ═══{Colors.RESET}")
        print(f"  Total Volume:  ${self.stats.total_volume:.2f}")
        print(f"  Total Fills:   {self.stats.fill_count} (Bids: {self.stats.bid_fills}, Asks: {self.stats.ask_fills})")
        print(f"  Order Success: {self.stats.order_success_rate:.1f}%")
        print(f"  Total Errors:  {self.stats.error_count}")
        print()
        if self.stats.last_error:
            print(f"  {Colors.DIM}Last Error: {self.stats.last_error}{Colors.RESET}")
            print()
        if self.stats.stop_loss_hit:
            print(f"  {Colors.RED}⚠️  Session ended due to STOP LOSS{Colors.RESET}")
        else:
            print(f"  {Colors.GREEN}✓ Session completed normally{Colors.RESET}")
        print()
        print(f"  {Colors.DIM}{'─' * 66}{Colors.RESET}")
        print()


# =============================================================================
# CLI
# =============================================================================

def parse_args():
    p = argparse.ArgumentParser(
        description="Pacifica Market Maker Bot v3 (Enhanced & Optimized)",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter
    )
    
    # Basic settings
    p.add_argument("--symbol", "-s", default="NEAR",
                   help="Symbol (NEAR or exact UI symbol e.g. NEAR-PERP-USDC)")
    p.add_argument("--margin", "-m", type=float, default=10,
                   help="Margin in USD")
    p.add_argument("--leverage", "-l", type=int, default=10,
                   help="Leverage multiplier")
    p.add_argument("--duration", "-d", type=int, default=120,
                   help="Duration in seconds")
    
    # Grid settings
    p.add_argument("--spread", type=int, default=1,
                   help="Base spread in bps")
    p.add_argument("--grid-levels", "-g", type=int, default=3,
                   help="Grid levels per side")
    p.add_argument("--grid-reset", type=float, default=0.10,
                   help="Grid reset threshold percent")
    
    # Risk settings
    p.add_argument("--stop-loss", type=float, default=10,
                   help="Stop loss %% of margin")
    
    # Timing
    p.add_argument("--refresh", type=int, default=5,
                   help="Seconds between cycles")
    
    # Advanced features
    p.add_argument("--dynamic-spread", action="store_true", default=True,
                   help="Enable dynamic spread based on volatility")
    p.add_argument("--no-dynamic-spread", dest="dynamic_spread", action="store_false",
                   help="Disable dynamic spread")
    p.add_argument("--inventory-management", action="store_true", default=True,
                   help="Enable inventory-based order skewing")
    p.add_argument("--no-inventory-management", dest="inventory_management", action="store_false",
                   help="Disable inventory management")
    p.add_argument("--min-spread", type=int, default=1,
                   help="Minimum spread in bps")
    p.add_argument("--max-spread", type=int, default=50,
                   help="Maximum spread in bps")
    p.add_argument("--vol-multiplier", type=float, default=2.0,
                   help="Volatility to spread multiplier")
    
    # Config
    p.add_argument("--config", "-c", default="config.json",
                   help="Config file path")
    p.add_argument("--log-file", type=str, default=None,
                   help="Log file path (optional)")
    p.add_argument("--debug", action="store_true",
                   help="Enable debug logging")
    
    return p.parse_args()


async def main():
    args = parse_args()
    
    # Setup logging
    logger = setup_logging(debug=args.debug, log_file=args.log_file)
    logger.info(f"Starting Market Maker Bot v3 for {args.symbol}")

    # Load config
    config = Config.from_file(args.config)
    env = Config.from_env()

    # Merge env vars (takes precedence)
    if env.account_address:
        config.account_address = env.account_address
    if env.agent_private_key:
        config.agent_private_key = env.agent_private_key
    if env.agent_public_key:
        config.agent_public_key = env.agent_public_key

    # Validate config
    errors = config.validate()
    if errors:
        print(f"{Colors.RED}❌ Configuration errors:{Colors.RESET}")
        for err in errors:
            print(f"   - {err}")
        print(f"\n{Colors.DIM}Set env vars or config.json:{Colors.RESET}")
        print("   PACIFICA_ACCOUNT, PACIFICA_AGENT_PRIVATE_KEY, PACIFICA_AGENT_PUBLIC_KEY")
        return

    # Create client and bot with async context manager
    async with AsyncPacificaClient(config, logger) as client:
        bot = MarketMakerBotV3(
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
            enable_dynamic_spread=args.dynamic_spread,
            enable_inventory_management=args.inventory_management,
            volatility_spread_multiplier=Decimal(str(args.vol_multiplier)),
            max_spread_bps=args.max_spread,
            min_spread_bps=args.min_spread,
            logger=logger,
        )

        await bot.run()


if __name__ == "__main__":
    asyncio.run(main())
