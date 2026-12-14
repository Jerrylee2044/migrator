#!/usr/bin/env python3
"""用 PyInstaller 打单文件可执行程序（需在目标操作系统上分别构建）。

Linux:   python build.py          -> dist/migrator
macOS:   python build.py          -> dist/migrator
Windows: python build.py          -> dist\\migrator.exe
"""
import os
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME = "migrator"


def main() -> None:
    try:
        import PyInstaller  # noqa: F401
    except ImportError:
        print("未安装 PyInstaller，执行：python -m pip install pyinstaller")
        sys.exit(1)
    sep = os.pathsep  # Windows 是 ;，POSIX 是 :
    args = [
        sys.executable, "-m", "PyInstaller",
        "--noconfirm", "--clean", "--onefile",
        "--name", NAME,
        "--add-data", f"{HERE / 'static'}{sep}static",
        "--collect-submodules", "uvicorn",
        "--collect-submodules", "paramiko",
        str(HERE / "run.py"),
    ]
    print("执行：", " ".join(args))
    subprocess.check_call(args, cwd=str(HERE))
    out = HERE / "dist" / (NAME + (".exe" if os.name == "nt" else ""))
    print(f"完成：{out}")


if __name__ == "__main__":
    main()
