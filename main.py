#!/usr/bin/env python3
"""Paper-trading bot for the pumpfun-replay/v2 harness.

Protocol (newline-delimited JSON): the harness sends one ``hello`` line,
then one ``batch`` line per slot carrying events, marks, fills and the
account snapshot; this bot answers every batch with exactly one reply
line echoing the batch ``seq`` and carrying its ``orders`` for that slot.

Strategy in one paragraph: only buy young bonding-curve coins that are
already proving demand (many distinct buyers, buy volume dominating sell
volume, reserves actually accumulating) but have not yet run so far that
the entry is chasing a finished move.  Positions are small, capped by a
fraction of the coin's real SOL reserve, and are managed with a hard
stop-loss, a stagnation time-stop, one partial take-profit, and a
trailing stop that lets a genuine runner keep running.  A coin is bought
at most once, which also keeps the distinct-coin count climbing.  Every
decision is a pure function of the lines received so far: no clock, no
randomness, no network, and all iteration over candidates is sorted, so
two runs on the same data emit byte-identical order logs.
"""

import json
import sys
from collections import deque

LAMPORTS = 1_000_000_000

# --- entry window -----------------------------------------------------------
MIN_AGE_SLOTS = 25            # let the first sniper burst settle first
MAX_AGE_SLOTS = 1_600         # roughly eleven minutes after creation
MIN_REAL_RESERVE = 1_100_000_000    # 1.1 SOL actually in the curve
MAX_REAL_RESERVE = 34_000_000_000   # beyond this the easy part is over
MAX_PRICE_MULTIPLE = 4.2      # versus the price at creation
MIN_TRADES = 14
MIN_BUYERS = 9
MIN_BUY_SHARE = 0.68          # buys as a share of recent SOL volume
MAX_WHALE_SHARE = 0.38        # one buyer may not dominate buy volume
RECENT_WINDOW = 700           # slots of flow kept per coin

# --- sizing -----------------------------------------------------------------
BASE_ORDER = 42_000_000       # 0.042 SOL before the score multiplier
MIN_ORDER = 12_000_000        # above the 0.01 SOL round-trip guardrail
MAX_ORDER = 150_000_000       # 0.15 SOL hard cap per position
RESERVE_ORDER_BPS = 82        # stay under the 100 bps-of-reserve cap

# --- exits ------------------------------------------------------------------
STOP_LOSS = -0.26
PARTIAL_TP = 0.72             # sell part of the position here, once
PARTIAL_FRACTION = 0.45
TRAIL_ARM = 0.45              # trailing stop arms after this much gain
TRAIL_GIVEBACK = 0.34         # exit if value falls this far from its peak
STAGNATION_SLOTS = 1_900
STAGNATION_BAND = 0.06
MAX_HOLD_SLOTS = 6_500

# --- session shape ----------------------------------------------------------
EXPECTED_SPAN_SLOTS = 54_000  # six hours of ~0.4s slots
NO_NEW_BUYS_AFTER = 51_500
DISTINCT_TARGET = 24          # comfortably above the 20-coin guardrail
PENDING_TIMEOUT = 12          # slots before an unseen order is forgotten


class Coin:
    """Running aggregates for one mint, updated event by event."""

    __slots__ = (
        "mint", "created_slot", "creator", "first_price", "price",
        "real_reserve", "trades", "buyers", "buyer_volume", "flow",
        "creator_sold", "last_slot", "completed",
    )

    def __init__(self, mint, slot, creator):
        self.mint = mint
        self.created_slot = slot
        self.creator = creator
        self.first_price = None
        self.price = None
        self.real_reserve = 0
        self.trades = 0
        self.buyers = set()
        self.buyer_volume = {}
        self.flow = deque()       # (slot, buy_lamports, sell_lamports)
        self.creator_sold = False
        self.last_slot = slot
        self.completed = False

    def note_reserves(self, virtual_quote, virtual_token, real_quote):
        if virtual_token > 0 and virtual_quote > 0:
            self.price = virtual_quote / virtual_token
            if self.first_price is None:
                self.first_price = self.price
        if real_quote >= 0:
            self.real_reserve = real_quote

    def recent_flow(self, now):
        cutoff = now - RECENT_WINDOW
        while self.flow and self.flow[0][0] < cutoff:
            self.flow.popleft()
        buys = sells = 0
        for _, buy_amt, sell_amt in self.flow:
            buys += buy_amt
            sells += sell_amt
        return buys, sells

    def whale_share(self):
        total = sum(self.buyer_volume.values())
        if total <= 0:
            return 1.0
        return max(self.buyer_volume.values()) / total


class Position:
    """Bot-side memory for one open holding (account data stays truth)."""

    __slots__ = ("entry_slot", "peak_value", "took_partial")

    def __init__(self, slot):
        self.entry_slot = slot
        self.peak_value = 0.0
        self.took_partial = False


class Bot:
    def __init__(self):
        self.capital = 10 * LAMPORTS
        self.max_open = 5
        self.max_orders = 16
        self.coins = {}
        self.positions = {}       # mint -> Position
        self.pending = {}         # mint -> (side, slot sent)
        self.ever_bought = set()
        self.first_slot = None
        self.order_counter = 0
        self.cash = self.capital

    # -- harness messages ----------------------------------------------------

    def on_hello(self, msg):
        self.capital = int(msg.get("capital", {}).get("lamports", self.capital))
        self.cash = self.capital
        caps = msg.get("caps", {})
        self.max_open = int(caps.get("max_open_positions", self.max_open))
        self.max_orders = int(caps.get("max_orders_per_batch", self.max_orders))

    def coin_for(self, mint, slot, creator=""):
        coin = self.coins.get(mint)
        if coin is None:
            coin = Coin(mint, slot, creator)
            self.coins[mint] = coin
        elif creator and not coin.creator:
            coin.creator = creator
        return coin

    def on_event(self, ev, batch_slot):
        kind = ev.get("event")
        mint = ev.get("mint", "")
        if not mint:
            return
        slot = int(ev.get("slot", batch_slot))
        if kind == "CreateEvent":
            coin = self.coin_for(mint, slot, ev.get("creator", ""))
            coin.created_slot = slot
            coin.note_reserves(
                int(ev.get("virtual_quote_reserves", 0)),
                int(ev.get("virtual_token_reserves", 0)),
                0,
            )
            coin.last_slot = slot
        elif kind == "TradeEvent":
            coin = self.coin_for(mint, slot, ev.get("creator", ""))
            amount = int(ev.get("sol_amount", 0))
            coin.trades += 1
            coin.last_slot = slot
            coin.note_reserves(
                int(ev.get("virtual_quote_reserves", 0)),
                int(ev.get("virtual_token_reserves", 0)),
                int(ev.get("real_quote_reserves", 0)),
            )
            if ev.get("is_buy"):
                user = ev.get("user", "")
                if user:
                    if len(coin.buyers) < 400:
                        coin.buyers.add(user)
                    coin.buyer_volume[user] = coin.buyer_volume.get(user, 0) + amount
                coin.flow.append((slot, amount, 0))
            else:
                if ev.get("user") and ev.get("user") == coin.creator:
                    coin.creator_sold = True
                coin.flow.append((slot, 0, amount))
        elif kind == "CompleteEvent":
            coin = self.coin_for(mint, slot)
            coin.completed = True
            coin.last_slot = slot

    def on_fill(self, fill, batch_slot):
        mint = fill.get("mint", "")
        self.pending.pop(mint, None)
        if fill.get("status") != "filled":
            return
        if fill.get("side") == "buy":
            self.ever_bought.add(mint)
            if mint not in self.positions:
                self.positions[mint] = Position(int(fill.get("slot", batch_slot)))


    # -- candidate scoring ---------------------------------------------------

    def score(self, coin, now, relaxed):
        """Return a positive score for a buyable coin, else None."""
        if coin.completed or coin.creator_sold:
            return None
        if coin.mint in self.ever_bought or coin.mint in self.positions:
            return None
        if coin.mint in self.pending:
            return None
        if coin.price is None or not coin.first_price:
            return None
        age = now - coin.created_slot
        min_age = 12 if relaxed else MIN_AGE_SLOTS
        max_age = 3_200 if relaxed else MAX_AGE_SLOTS
        if age < min_age or age > max_age:
            return None
        if now - coin.last_slot > 90:
            return None                     # flow has gone quiet
        min_reserve = 700_000_000 if relaxed else MIN_REAL_RESERVE
        if coin.real_reserve < min_reserve or coin.real_reserve > MAX_REAL_RESERVE:
            return None
        multiple = coin.price / coin.first_price
        max_multiple = 6.0 if relaxed else MAX_PRICE_MULTIPLE
        if multiple < 1.05 or multiple > max_multiple:
            return None                     # no lift yet, or already gone
        if coin.trades < (8 if relaxed else MIN_TRADES):
            return None
        if len(coin.buyers) < (5 if relaxed else MIN_BUYERS):
            return None
        buys, sells = coin.recent_flow(now)
        total = buys + sells
        if total <= 0:
            return None
        buy_share = buys / total
        if buy_share < (0.58 if relaxed else MIN_BUY_SHARE):
            return None
        if coin.whale_share() > (0.5 if relaxed else MAX_WHALE_SHARE):
            return None
        # Demand quality: breadth of buyers, one-sided flow, real money in
        # the curve, and a move that has started but is not finished.
        breadth = min(len(coin.buyers), 60) / 60.0
        pressure = (buy_share - 0.5) * 2.0
        depth = min(coin.real_reserve / 12_000_000_000, 1.0)
        headroom = 1.0 - min(max(multiple - 1.0, 0.0) / 3.2, 1.0)
        flow_rate = min(buys / 3_000_000_000, 1.0)
        return (
            0.30 * breadth
            + 0.28 * pressure
            + 0.18 * depth
            + 0.12 * headroom
            + 0.12 * flow_rate
        )

    def order_size(self, coin, score, equity_ratio):
        size = BASE_ORDER * (0.55 + 1.15 * score)
        if equity_ratio < 0.88:
            size *= 0.55                    # protect a shrinking bankroll
        reserve_cap = coin.real_reserve * RESERVE_ORDER_BPS // 10_000
        size = int(min(size, MAX_ORDER, reserve_cap, self.cash // 4))
        return size

    # -- exits ---------------------------------------------------------------

    def exit_orders(self, account_positions, now):
        orders = []
        held = {p["mint"]: p for p in account_positions}
        for mint in sorted(held):
            if mint in self.pending:
                continue
            pos = self.positions.get(mint)
            if pos is None:
                pos = Position(now)
                self.positions[mint] = pos
            tokens = int(held[mint]["token_amount"])
            cost = int(held[mint]["cost_lamports"])
            coin = self.coins.get(mint)
            if tokens <= 0 or cost <= 0 or coin is None or coin.price is None:
                continue
            value = tokens * coin.price
            gain = value / cost - 1.0
            pos.peak_value = max(pos.peak_value, value)
            held_for = now - pos.entry_slot
            sell_all = False
            if coin.completed:
                sell_all = True
            elif gain <= STOP_LOSS:
                sell_all = True
            elif (
                pos.peak_value > cost * (1.0 + TRAIL_ARM)
                and value < pos.peak_value * (1.0 - TRAIL_GIVEBACK)
            ):
                sell_all = True
            elif held_for > STAGNATION_SLOTS and gain < STAGNATION_BAND:
                sell_all = True
            elif held_for > MAX_HOLD_SLOTS:
                sell_all = True
            if sell_all:
                orders.append(self.make_sell(mint, tokens, 1_800, now))
            elif gain >= PARTIAL_TP and not pos.took_partial:
                part = int(tokens * PARTIAL_FRACTION)
                if part > 0:
                    pos.took_partial = True
                    orders.append(self.make_sell(mint, part, 900, now))
        # Forget bot-side state for holdings the account no longer shows.
        for mint in sorted(list(self.positions)):
            if mint not in held and mint not in self.pending:
                del self.positions[mint]
        return orders, held

    # -- order construction --------------------------------------------------

    def next_id(self, tag):
        self.order_counter += 1
        return "%s-%d" % (tag, self.order_counter)

    def make_sell(self, mint, tokens, slippage_bps, now):
        self.pending[mint] = ("sell", now)
        return {
            "side": "sell",
            "client_id": self.next_id("s"),
            "mint": mint,
            "token_amount": str(int(tokens)),
            "max_slippage_bps": slippage_bps,
        }

    def make_buy(self, mint, lamports, now):
        self.pending[mint] = ("buy", now)
        return {
            "side": "buy",
            "client_id": self.next_id("b"),
            "mint": mint,
            "quote_lamports": str(int(lamports)),
            "max_slippage_bps": 1_400,
        }

    # -- one batch -------------------------------------------------------------

    def on_batch(self, msg):
        seq = int(msg.get("seq", 0))
        now = int(msg.get("slot", 0))
        if self.first_slot is None:
            self.first_slot = now
        for ev in msg.get("events", []):
            self.on_event(ev, now)
        for mark in msg.get("marks", []):
            coin = self.coin_for(mark.get("mint", ""), now)
            coin.note_reserves(
                int(mark.get("virtual_quote_reserves", 0)),
                int(mark.get("virtual_token_reserves", 0)),
                int(mark.get("real_quote_reserves", 0)),
            )
            coin.last_slot = max(coin.last_slot, int(mark.get("slot", now)))
        for fill in msg.get("fills", []):
            self.on_fill(fill, now)
        account = msg.get("account", {})
        self.cash = int(account.get("cash_lamports", self.cash))
        account_positions = account.get("positions", [])

        # Stale pending orders (never reported back) stop blocking us.
        for mint in sorted(list(self.pending)):
            if now - self.pending[mint][1] > PENDING_TIMEOUT:
                del self.pending[mint]

        orders, held = self.exit_orders(account_positions, now)

        elapsed = now - self.first_slot
        equity = self.cash
        for mint, held_pos in held.items():
            coin = self.coins.get(mint)
            if coin is not None and coin.price is not None:
                equity += int(int(held_pos["token_amount"]) * coin.price)
            else:
                equity += int(held_pos["cost_lamports"])
        equity_ratio = equity / self.capital if self.capital else 1.0

        open_slots = self.max_open - len(held) - sum(
            1 for side, _ in self.pending.values() if side == "buy"
        )
        distinct_short = len(self.ever_bought) < DISTINCT_TARGET
        behind_pace = len(self.ever_bought) < 8 and elapsed > EXPECTED_SPAN_SLOTS * 0.35
        relaxed = behind_pace or (distinct_short and elapsed > EXPECTED_SPAN_SLOTS * 0.55)
        may_buy = (
            open_slots > 0
            and elapsed < NO_NEW_BUYS_AFTER
            and equity_ratio > 0.72
            and len(orders) < self.max_orders
        )
        if may_buy:
            ranked = []
            for mint in sorted(self.coins):
                coin = self.coins[mint]
                value = self.score(coin, now, relaxed)
                if value is not None:
                    ranked.append((-value, mint))
            ranked.sort()
            for neg_score, mint in ranked:
                if open_slots <= 0 or len(orders) >= self.max_orders:
                    break
                coin = self.coins[mint]
                size = self.order_size(coin, -neg_score, equity_ratio)
                if size < MIN_ORDER:
                    continue
                orders.append(self.make_buy(mint, size, now))
                open_slots -= 1

        self.prune(now, held)
        return {"type": "reply", "seq": seq, "orders": orders[: self.max_orders]}

    def prune(self, now, held):
        """Drop long-dead coins so a six-hour stream stays light."""
        if len(self.coins) < 3_000:
            return
        for mint in sorted(list(self.coins)):
            coin = self.coins[mint]
            if mint in held or mint in self.pending:
                continue
            if now - coin.last_slot > 4_000 and now - coin.created_slot > 4_000:
                del self.coins[mint]


def main():
    bot = Bot()
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        kind = msg.get("type")
        if kind == "hello":
            bot.on_hello(msg)
        elif kind == "batch":
            reply = bot.on_batch(msg)
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
