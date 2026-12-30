# Queue Storage Compression (SQLite) / 队列存储压缩（SQLite）

The large per-job JSON columns (`prompt`, `extra_data`, `outputs_to_execute`) are stored compressed. Two tiers exist:

每个任务的大体积 JSON 列（`prompt`、`extra_data`、`outputs_to_execute`）以压缩形式落库，分两档：

- **Dictionary tier** (requires the optional `zstandard` package): a shared dictionary is trained from recent jobs and periodically retrained as new jobs arrive; rows are identified by content fingerprints, and unreferenced dictionaries are recycled automatically. Compresses history to a few percent of its original size.
- **字典档**（需要可选包 `zstandard`）：从近期任务训练共享字典，并随新任务定期重训；行以内容指纹标识，无引用的旧字典自动回收。历史数据可压缩到原始体积的百分之几。

- **Base tier** (stdlib only): per-row zlib compression without dictionaries.
- **基础档**（仅标准库）：逐行 zlib 压缩，不使用字典。

## Migration / 迁移

The first start after upgrading rewrites existing rows once (chunked, crash-safe) and shrinks the file via `VACUUM`. That migration locks in whichever tier is active at that moment, so if you want the dictionary tier, install `zstandard` (or set `COMFYUI_QUEUE_COMPRESSION=zstd`) before upgrading; switching tiers later never breaks readability - every row carries its own codec id and dictionary fingerprint in its header.

升级后首次启动会对既有数据做一次性重写（分块、断电安全），并通过 `VACUUM` 收缩文件。该迁移会锁定当时所处的档位——若想使用字典档，请先安装 `zstandard`（或设置 `COMFYUI_QUEUE_COMPRESSION=zstd`）再升级；之后再切换档位不会破坏任何行的可读性：每一行的头部都自带编码标识与字典指纹。

## Configuration / 配置

See [`.env.schema`](../.env.schema) for `COMFYUI_QUEUE_COMPRESSION`, `COMFYUI_QUEUE_ROTATION_INTERVAL`, `COMFYUI_QUEUE_DICT_SAMPLE_COUNT`, and `COMFYUI_QUEUE_DICT_TARGET_SIZE`.
