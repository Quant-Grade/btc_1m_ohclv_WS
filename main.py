import asyncio
import logging
import os
from src.okx_collector.db import init_db, DatabaseManager
from src.okx_collector.collector import CollectorEngine
from src.okx_collector.bot import BotEngine
from src.okx_collector.repair_agent import RepairAgent
from src.okx_collector.rate_limiter import RateLimiter

DB_FILE = "data/okx_market_data.db"

async def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    
    # 1. Initialize DB Schema if it doesn't exist
    await init_db(DB_FILE)
    
    # 2. Shared Resources
    event_bus = asyncio.Queue(maxsize=100)
    db_manager = DatabaseManager(DB_FILE)
    rate_limiter = RateLimiter(rate=10, per=2.0)
    
    # 3. Instantiate Engines
    collector = CollectorEngine(queue=event_bus, db_manager=db_manager)
    bot = BotEngine(queue=event_bus, bot_name="RaveBear_Hybrid_Bot")
    repair_agent = RepairAgent(db_manager=db_manager, rate_limiter=rate_limiter)
    
    # 4. Run all concurrently
    logging.info("Starting Hybrid Architecture: Collector, Bot & Repair Agent")
    await asyncio.gather(
        collector.run(),
        bot.run(),
        repair_agent.run()
    )

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("System gracefully shutting down.")
