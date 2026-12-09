from contextlib import asynccontextmanager

import asyncpg

from hw3.settings import get_dsn


@asynccontextmanager
async def get_pg_connection():
    connection = await asyncpg.connect(get_dsn(), timeout=5, command_timeout=30)
    try:
        yield connection
    finally:
        await connection.close()
