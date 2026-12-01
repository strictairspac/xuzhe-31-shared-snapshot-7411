from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.constants import BASELINE_BATCH, BASELINE_SEQ


PointCode = Annotated[str, Field(pattern=r"^[A-Z][A-Z0-9-]{0,19}$")]
BatchCode = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_-]{1,31}$")]
# 现场序号从 1 开始，序号 0 保留给基准建册事件
FieldSeq = Annotated[int, Field(strict=True, ge=BASELINE_SEQ + 1)]


class Reading(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    point: PointCode
    seq: FieldSeq
    load_kg: int = Field(ge=0, le=100_000)
    limit_kg: int = Field(ge=1, le=100_000)


class Withdraw(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    point: PointCode
    seq: FieldSeq


class IngestPayload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    batch_no: BatchCode
    readings: list[Reading] = Field(default_factory=list, max_length=150)
    withdraw: list[Withdraw] = Field(default_factory=list, max_length=150)

    @model_validator(mode="after")
    def validate_batch(self):
        if self.batch_no == BASELINE_BATCH:
            raise ValueError(f"批号 {BASELINE_BATCH} 为基准建册保留，现场补测不得使用")
        if not self.readings and not self.withdraw:
            raise ValueError("补测批次至少包含一条读数或撤点")
        # 读数与撤点共用同一点的序号空间，批内同点同序号直接视为格式错误
        seen: set[tuple[str, int]] = set()
        for event in [*self.readings, *self.withdraw]:
            key = (event.point, event.seq)
            if key in seen:
                raise ValueError(f"批次内测点 {event.point} 序号 {event.seq} 重复")
            seen.add(key)
        return self
