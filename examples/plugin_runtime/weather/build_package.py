"""把声明部分打成上传用的 zip：只含 plugin.json 与 tools/*.json。

.venv/Scripts/python.exe examples/plugin_runtime/weather/build_package.py
"""

from __future__ import annotations

import zipfile
from pathlib import Path

HERE = Path(__file__).parent
OUTPUT = HERE / "weather-plugin.zip"
INCLUDE = [HERE / "plugin.json", *(HERE / "tools").glob("*.json")]


def main() -> None:
    with zipfile.ZipFile(OUTPUT, "w", zipfile.ZIP_DEFLATED) as archive:
        for path in INCLUDE:
            archive.write(path, f"weather-plugin/{path.relative_to(HERE).as_posix()}")
    print(f"已生成 {OUTPUT}（{OUTPUT.stat().st_size} 字节，{len(INCLUDE)} 个文件）")
    with zipfile.ZipFile(OUTPUT) as archive:
        for name in archive.namelist():
            print(" -", name)


if __name__ == "__main__":
    main()
