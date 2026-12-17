from __future__ import annotations

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, model_validator


class SessionStart(BaseModel):
    item_id: UUID | None = None
    project_id: UUID | None = None
    sprint_id: UUID | None = None
    device_id: str | None = Field(default=None, max_length=128)
    comment: str | None = Field(default=None, max_length=2000)
    agent_version: str | None = Field(default=None, max_length=32)
    platform: str | None = Field(default=None, max_length=32)


class StopIdleSegment(BaseModel):
    started_at: datetime
    ended_at: datetime
    idle_seconds: int = Field(ge=1)

    @model_validator(mode="after")
    def _ordered(self) -> StopIdleSegment:
        if self.ended_at <= self.started_at:
            raise ValueError("ended_at must be after started_at")
        return self


class SessionStop(BaseModel):
    elapsed_seconds: float | None = Field(default=None, ge=0)
    client_id: UUID | None = None
    comment: str | None = Field(default=None, max_length=2000)
    idle_segments: list[StopIdleSegment] = Field(default_factory=list, max_length=20)
    idle_seconds: int = Field(default=0, ge=0)
    idle_note: str | None = Field(default=None, max_length=500)


class IdleReport(BaseModel):
    session_id: UUID
    started_at: datetime
    ended_at: datetime
    idle_seconds: int = Field(ge=0)
    resolution: str = Field(pattern="^(AUTO|ACCEPTED|DISCARDED|TRUNCATED)$")
    comment: str | None = Field(default=None, max_length=500)

    @model_validator(mode="after")
    def _ordered(self) -> IdleReport:
        if self.ended_at < self.started_at:
            raise ValueError("ended_at must be after started_at")
        return self


class ManualEntry(BaseModel):
    item_id: UUID | None = None
    project_id: UUID | None = None
    sprint_id: UUID | None = None
    started_at: datetime
    ended_at: datetime
    duration_seconds: int | None = Field(default=None, ge=1)
    comment: str | None = Field(default=None, max_length=2000)
    client_id: UUID | None = None

    @model_validator(mode="after")
    def _ordered(self) -> ManualEntry:
        if self.ended_at <= self.started_at:
            raise ValueError("ended_at must be after started_at")
        return self


class EntryUpdate(BaseModel):
    item_id: UUID | None = None
    project_id: UUID | None = None
    sprint_id: UUID | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None
    duration_seconds: int | None = Field(default=None, ge=1)
    comment: str | None = Field(default=None, max_length=2000)


class SyncEntry(BaseModel):
    client_id: UUID
    item_id: UUID | None = None
    project_id: UUID | None = None
    sprint_id: UUID | None = None
    started_at: datetime
    ended_at: datetime
    duration_seconds: int = Field(ge=1)
    idle_segments: list[StopIdleSegment] = Field(default_factory=list, max_length=20)
    idle_seconds: int = Field(default=0, ge=0)
    idle_note: str | None = Field(default=None, max_length=500)
    source: str = Field(default="IMPORT", pattern="^(TIMER|MANUAL|IMPORT)$")
    comment: str | None = Field(default=None, max_length=2000)

    @model_validator(mode="after")
    def _ordered(self) -> SyncEntry:
        if self.ended_at <= self.started_at:
            raise ValueError("ended_at must be after started_at")
        return self


class SyncRequest(BaseModel):
    entries: list[SyncEntry] = Field(min_length=1, max_length=500)
    agent_version: str | None = Field(default=None, max_length=32)
    platform: str | None = Field(default=None, max_length=32)


class IdleNoteUpdate(BaseModel):
    note: str | None = Field(default=None, max_length=500)


class IdleReview(BaseModel):
    state: Literal["APPROVED", "REJECTED", "PENDING"]
