"""应用层用例包，每个用例对应一个明确的业务操作。

规则：
- 用例只依赖 domain 层实体、RunRepository Port 和 stdlib。
- 不得引入 FastAPI、ORM、SQL、asyncpg、Redis 或任何基础设施实现。
- 每个用例接受一个 Command/Query 对象，返回领域实体，调用方负责 DTO 转换。
"""
