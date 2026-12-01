"""Configuration for the order account-switch drill."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Callable

from .pool import make_connect


@dataclass(frozen=True)
class Settings:
    old_label: str
    old_dsn: str
    candidate_label: str
    candidate_dsn: str
    invalid_dsn: str
    port: int
    connect: Callable[[str], object]

    @classmethod
    def from_env(cls) -> "Settings":
        old_dsn = os.environ.get(
            "OLD_DATABASE_URL",
            "postgresql://order_old:oldpass@db:5432/orders",
        )
        candidate_dsn = os.environ.get(
            "CANDIDATE_DATABASE_URL",
            "postgresql://order_new:newpass@db:5432/orders",
        )
        invalid_dsn = os.environ.get(
            "INVALID_DATABASE_URL",
            "postgresql://order_new:wrongpass@db:5432/orders",
        )
        return cls(
            old_label=os.environ.get("OLD_ACCOUNT_LABEL", "旧账号"),
            old_dsn=old_dsn,
            candidate_label=os.environ.get("CANDIDATE_ACCOUNT_LABEL", "新账号"),
            candidate_dsn=candidate_dsn,
            invalid_dsn=invalid_dsn,
            port=int(os.environ.get("PORT", "8080")),
            connect=make_connect(
                connect_timeout=float(os.environ.get("DB_CONNECT_TIMEOUT", "5"))
            ),
        )
