from typing import Optional, Any
from pydantic import BaseModel, Field, field_validator, model_validator

class OKXCandle(BaseModel):
    inst_id: str
    bar: str = "1m"
    ts: int = Field(..., description="Timestamp must be cleanly divisible by 60000")
    open: float
    high: float
    low: float
    close: float
    volume: float = Field(..., ge=0.0)
    vol_ccy: float
    vol_ccy_quote: float
    confirm: int = Field(..., ge=0, le=1)



    @field_validator('ts')
    def validate_ts(cls, v):
        if v % 60000 != 0:
            raise ValueError(f"Timestamp {v} is not minute-aligned")
        return v
    
    @model_validator(mode='after')
    def validate_ohlc_math(self):
        if self.high < self.low:
             raise ValueError("high cannot be less than low")
        if self.high < self.open:
             raise ValueError("high cannot be less than open")
        if self.high < self.close:
             raise ValueError("high cannot be less than close")
        if self.low > self.open:
             raise ValueError("low cannot be greater than open")
        if self.low > self.close:
             raise ValueError("low cannot be greater than close")
        if self.confirm not in (0, 1):
             raise ValueError("confirm must be 0 or 1")
        if self.volume < 0:
             raise ValueError("volume cannot be negative")
        return self
