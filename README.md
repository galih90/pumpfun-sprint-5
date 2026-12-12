# pumpfun-sprint-5

[![make.fun · u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c?utm_source=github&utm_medium=readme&utm_campaign=u-azazex)
[![rank](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/galih90/pumpfun-sprint-5/rank.svg)](https://make.fun/c/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/galih90/pumpfun-sprint-5/reward.svg)](https://make.fun/c/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)

A deterministic paper-trading bot for make.fun's `pumpfun-replay/v2`
harness: six hours of pump.fun bonding-curve flow, 10 SOL of paper
capital, at most five open positions, ranked by net PnL.

## How it trades

The bot speaks the replay protocol directly (`hello`, then one `batch`
per slot; one `reply` with `orders` per batch) from a single
dependency-free `main.py`. It only buys young coins that are already
proving demand — many distinct buyers, buy volume dominating sell
volume, real SOL accumulating in the curve, no single whale dominating
the flow, and the creator not selling — while the price is still within
a few multiples of its creation price, so entries are not chasing a
finished move. Each coin is bought at most once.

Position size scales with a demand score but is hard-capped per coin and
kept under the harness limit as a fraction of the coin's real reserve.
Exits are mechanical: a hard stop-loss, a stagnation time-stop, one
partial take-profit, and a trailing stop that arms after a solid gain so
genuine runners can keep running. New entries stop near the end of the
six-hour window, sizing shrinks if the bankroll shrinks, and entry
criteria relax late in the session only if the distinct-coin count is
behind the pace the guardrails need.

## Determinism

No clock, no randomness, no network. Decisions depend only on the
harness lines received, candidate iteration is sorted, and order ids are
a plain counter, so two runs on the same data produce identical order
logs.

## Risk notes

Round-trip fees on this harness are roughly 2.5% plus per-transaction
fees, so the bot trades sparingly and only where the observed demand
gives a move room to clear costs. The stop-loss bounds any single coin's
damage to a small slice of the bankroll, the five-position cap is
respected with pending orders counted, and a coin whose creator sells,
whose curve completes, or whose flow goes quiet is never entered.

## Running

`python3 main.py` reads harness JSON lines on stdin and writes reply
JSON lines on stdout. It needs nothing beyond the Python 3.13 standard
library.

## Reproducibility

Builder verification on the grade-local dev dataset `src-calib`
(128,058 events): net PnL +0.0041 SOL across 48 fills, 21 coins, and
21 round trips, with all guardrails met. Determinism was reproduced
byte for byte, with `action_log_sha256`
`5beb2a5d224c523168a7f5b1c54b45c8ec79b74283f3909d89bce85020c495bb`.
