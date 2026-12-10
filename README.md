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

3. **多节点扫描存储占用。** 使用 GNU `du` 只读扫描 `/share-mixed/projset`，按磁盘分配字节汇总到第 5 层。将示例节点名换成能免交互 SSH 登录、已挂载该目录且安装了 GNU `du` 的节点别名。`--per-node` 指定每节点并行任务数。

   ```bash
   python3 ops/diagnostics/projset_usage.py start --nodes master-0 worker-0 --per-node 2
   python3 ops/diagnostics/projset_usage.py status --watch
   ```

   启动命令输出运行目录，扫描结束后可在其中查看 `directories-depth5.csv` 和 `REPORT.md`。状态为 `complete` 时表示扫描完成且没有记录错误。[扫描口径与结果说明](docs/analysis/projset-depth5-20261102/README.md)。

4. **查找脚本、构建运行包或本地验证。**

   ```bash
   python3 tools/repo.py list
   python3 tools/repo.py build
   python3 tools/repo.py test test_projset_copy
   ```

   构建生成的运行包位于 `.build/`。需要执行其他入口时，用 `python3 tools/repo.py run 脚本名.py`，并为任务文件传入绝对路径。[目录结构与运行包说明](docs/repository-layout.md)。
