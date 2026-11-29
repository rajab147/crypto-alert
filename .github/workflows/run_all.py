#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Runs OLD combined engine (UNCHANGED) + NEW market-flow scanner together.
No edits to orderflow_paper.py / choch_live.py / orderflow_choch_live.py."""
from __future__ import annotations
import asyncio, sys
from dotenv import load_dotenv
import orderflow_paper as of
import orderflow_choch_live as oc
import market_flow as mf


def main() -> None:
    load_dotenv()
    of.setup_logging()
    old = oc.CombinedEngine()
    new = mf.MarketFlowEngine()
    o, n = old.request_stop, new.request_stop

    def both(why: str) -> None:
        o(why)
        n(why)

    old.request_stop = both
    new.request_stop = both

    async def run() -> int:
        tasks = [asyncio.create_task(old.run()), asyncio.create_task(new.run())]
        done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for t in pending:
            both("sibling finished")
        res = await asyncio.gather(*tasks, return_exceptions=True)
        code = 0
        for r in res:
            if isinstance(r, Exception):
                of.log.error("[RUN] engine crashed: %s", r)
                code = 1
            elif isinstance(r, int) and r != 0:
                code = r
        return code

    code = 0
    try:
        code = asyncio.run(run())
    except KeyboardInterrupt:
        of.log.info("[RUN] interrupted")
    sys.exit(code)


if __name__ == "__main__":
    main()
