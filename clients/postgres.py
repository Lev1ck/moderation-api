from contextlib import asynccontextmanager

import asyncpg

from observability.metrics import pool_wait
from settings import get_dsn


@asynccontextmanager
async def get_pg_connection():
    connection = await asyncpg.connect(get_dsn(), timeout=5, command_timeout=30)
    try:
        yield connection
    finally:
        await connection.close()


class DatabaseUnavailable(Exception):
    pass


@asynccontextmanager
async def acquire(pool):
    if not isinstance(pool, asyncpg.Pool):
        yield pool
        return
    try:
        with pool_wait.time():
            connection = await pool.acquire(timeout=0.2)
    except (TimeoutError, OSError, asyncpg.PostgresError) as error:
        raise DatabaseUnavailable from error
    try:
        yield connection
    finally:
        await pool.release(connection, timeout=1)
