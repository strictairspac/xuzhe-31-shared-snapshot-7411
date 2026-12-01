from typing import Annotated

from pydantic import BaseModel, ConfigDict, Field, model_validator


Code = Annotated[str, Field(pattern=r"^[A-Z][A-Z0-9-]{0,19}$")]


class Point(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    point: Code
    load_kg: int = Field(ge=0, le=100_000)
    limit_kg: int = Field(ge=1, le=100_000)


class Payload(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    baseline: list[Point] = Field(min_length=1, max_length=150)
    corrections: list[Point] = Field(min_length=1, max_length=150)
    remove: list[Code] = Field(max_length=150)
    first_book: list[Code] = Field(max_length=150)

    @model_validator(mode="after")
    def validate_books(self):
        initial = {row.point for row in self.baseline}
        correction = {row.point for row in self.corrections}
        if len(initial) != len(self.baseline) or len(correction) != len(self.corrections):
            raise ValueError("同一清单中测点编号必须唯一")
        if not set(self.first_book) <= initial or len(set(self.first_book)) != len(self.first_book):
            raise ValueError("第一分册只接受不重复的基准测点")
        if not set(self.remove) <= initial or correction & set(self.remove) or len(set(self.remove)) != len(self.remove):
            raise ValueError("撤回清单只能包含唯一且未补测的基准测点")
        return self
