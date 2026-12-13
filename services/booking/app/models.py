from datetime import date

from pydantic import BaseModel, EmailStr, Field, model_validator

from .config import MAX_NIGHTS


class ReservationRequest(BaseModel):
    hotel_id: int
    room_type_id: int
    check_in: date
    check_out: date
    rooms: int = Field(1, ge=1, le=5)
    guest_name: str = Field(min_length=1, max_length=200)
    guest_email: EmailStr

    @model_validator(mode="after")
    def check_dates(self):
        self.guest_email = self.guest_email.lower()
        if self.check_out <= self.check_in:
            raise ValueError("check_out must be after check_in")
        if self.nights > MAX_NIGHTS:
            raise ValueError(f"max {MAX_NIGHTS} nights")
        if self.check_in < date.today():
            raise ValueError("check_in is in the past")
        return self

    @property
    def nights(self):
        return (self.check_out - self.check_in).days
