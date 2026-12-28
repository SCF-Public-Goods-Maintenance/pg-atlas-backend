"""
Database introspection helpers for PostgreSQL integration tests.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.sql import ClauseElement


async def explain(db_session: AsyncSession, statement: ClauseElement) -> str:
    """Compile a SQLAlchemy statement and return its PostgreSQL plan."""
    compiled = statement.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True})
    await db_session.execute(text("SET enable_seqscan = off"))
    result = await db_session.execute(text(f"EXPLAIN (COSTS OFF) {compiled}"))

    return "\n".join(str(row[0]) for row in result.all())
