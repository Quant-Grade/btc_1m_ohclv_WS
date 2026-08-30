import asyncio
import time
import logging

class RateLimiter:
    """
    A simple token bucket rate limiter stub for future REST Repair agent.
    Defaults to 10 requests per 2 seconds (conservative OKX public limits).
    """
    def __init__(self, rate: int = 10, per: float = 2.0):
        self.rate = rate
        self.per = per
        self.allowance = float(rate)
        self.last_check = time.monotonic()
        self.lock = asyncio.Lock()

    async def wait(self):
        async with self.lock:
            current = time.monotonic()
            time_passed = current - self.last_check
            self.last_check = current
            
            self.allowance += time_passed * (self.rate / self.per)
            if self.allowance > self.rate:
                self.allowance = self.rate
                
            if self.allowance < 1.0:
                sleep_time = (1.0 - self.allowance) * (self.per / self.rate)
                logging.warning(f"AUDIT EVENT: RateLimiter throttling. Sleeping for {sleep_time:.3f}s")
                await asyncio.sleep(sleep_time)
                self.allowance = 0.0 # Just consumed the token we waited for
                self.last_check = time.monotonic()
            else:
                self.allowance -= 1.0
