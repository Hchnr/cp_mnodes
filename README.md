# cp_mnodes

## 安装

使用 Linux 和 Python 3.12。复制和监控使用 Python 标准库。多节点运行需要 SSH，各节点应能访问相同的源目录、目标目录和共享控制目录。

```bash
git clone https://github.com/Hchnr/cp_mnodes.git
cd cp_mnodes
```

## 使用

1. **查看复制进度。** 把示例中的绝对路径换成已有任务的控制目录。

   ```bash
   # 全闪到混闪迁移
   python3 tools/repo.py run migration_progress.py --control /path/to/control --watch
   # projset 复制
   python3 ops/copy/projset_progress.py --run /path/to/run --watch
   ```

2. **启动复制或恢复任务。** 按任务文档准备控制目录和节点配置。[projset 复制](ops/copy/README.md)、[projset 恢复](docs/operations/projset-recovery.md)、[固定清单补拷](docs/fixed-manifest-copy.md)。

3. **查找脚本、构建运行包或本地验证。**

   ```bash
   python3 tools/repo.py list
   python3 tools/repo.py build
   python3 tools/repo.py test test_projset_copy
   ```

   构建生成的运行包位于 `.build/`。需要执行其他入口时，用 `python3 tools/repo.py run 脚本名.py`，并为任务文件传入绝对路径。[目录结构与运行包说明](docs/repository-layout.md)。
