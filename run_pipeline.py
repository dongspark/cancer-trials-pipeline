import subprocess
import sys
import time
from pathlib import Path

# 项目根目录 = 这个文件所在的文件夹
PROJECT_ROOT = Path(__file__).resolve().parent
TRANSFORM_DIR = PROJECT_ROOT / "transform"

# 管道的步骤：(名称, 要执行的命令, 在哪个文件夹里执行)
STEPS = [
    ("extract",   [sys.executable, str(PROJECT_ROOT / "src" / "extract.py")], PROJECT_ROOT),
    ("dbt build", ["dbt", "build"],                                           TRANSFORM_DIR),
]


def main():
    pipeline_start = time.time()

    for name, command, workdir in STEPS:
        print(f"=== START {name} ===")
        step_start = time.time()

        # 执行这一步的命令，相当于你在终端里手动敲这条命令
        result = subprocess.run(command, cwd=workdir)

        duration = time.time() - step_start

        # 返回码不是 0 = 这一步失败了：立刻停止，不跑后面的步骤
        if result.returncode != 0:
            print(f"=== FAILED {name} after {duration:.1f}s (exit code {result.returncode}) ===")
            sys.exit(result.returncode)

        print(f"=== DONE {name} in {duration:.1f}s ===")

    print(f"Pipeline finished in {time.time() - pipeline_start:.1f}s")


if __name__ == "__main__":
    main()