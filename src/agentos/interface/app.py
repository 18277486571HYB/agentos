"""FastAPI 应用工厂与 lifespan 生命周期管理。

规则：
- 此模块是 interface 层的包入口，不包含任何业务逻辑。
- FastAPI 应用工厂 create_app() 已移至 bootstrap/api_factory.py（组合根），
  以确保 interface 层不直接依赖 bootstrap 或 infrastructure 层。
"""
