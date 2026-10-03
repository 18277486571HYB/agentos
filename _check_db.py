import asyncio
import asyncpg

async def main():
    conn = await asyncpg.connect('postgresql://postgres:postgres@127.0.0.1:5432/postgres')
    rows = await conn.fetch("SELECT datname FROM pg_database WHERE datname = 'agentos'")
    print('agentos db exists:', len(rows) > 0)
    await conn.close()

asyncio.run(main())
