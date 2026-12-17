from pydantic import BaseModel, ConfigDict, field_validator
from typing import Optional

CHANNELS = {
    "airspeed_kts": {"hz":10.0, "unit":"kts", "min": 0.0, "max": 1000.0},
    "baro_altitude_ft": {"hz":5.0, "unit":"ft", "min": -1000.0, "max": 60000.0},
    "bus_voltage_v": {"hz":1.0, "unit":"V", "min": 0.0, "max": 40.0},
}

class TelemetryEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    aircraft_id: str
    flight_id: str
    seq_num: int
    event_timestamp_ms: int
    ingest_timestamp_ms: int
    channel: str
    value: Optional[float]
    unit: str

    @field_validator("unit")
    @classmethod
    def check_unit(cls, v: str, info) -> str:
        ch = info.data.get("channel")
        if ch in CHANNELS and CHANNELS[ch]["unit"] != v:
            raise ValueError(f"Bad unit '{v}' for channel '{ch}', expected '{CHANNELS[ch]['unit']}'")
        return v

def in_bounds(event: TelemetryEvent) -> bool:
    spec = CHANNELS.get(event.channel)
    if not spec or event.value is None:
        return True
    return spec["min"] <= event.value <= spec["max"]