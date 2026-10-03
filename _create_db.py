import asyncio
import asyncpg

async def main():
    conn = await asyncpg.connect(user='postgres', password='postgres', host='127.0.0.1', port=5432, database='postgres')
    dbs = await conn.fetch("SELECT datname FROM pg_database WHERE datname='agentos'")
    if dbs:
        print('DB agentos 已存在')
    else:
        await conn.execute('CREATE DATABASE agentos')
        print('DB agentos 创建成功')
    await conn.close()

asyncio.run(main())
