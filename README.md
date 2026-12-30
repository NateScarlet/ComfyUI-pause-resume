[**中文**](README.zh.md)

# ComfyUI Pause/Resume Proxy Gateway

A proxy/gateway that wraps ComfyUI to add pause/resume queue controls with persistent state across restarts.

## Features

- **Auto Recovery**: Automatically restores the saved queue on startup
- **Queue Backup**: Backs up the queue in real-time to prevent task loss from unexpected interruptions
- **Instant Queueing**: Tasks are queued instantly without validation — validation is deferred until execution, so submissions complete in milliseconds
- **Crash Recovery**: Automatically retries dispatch on transient errors; re-queues running tasks after a crash (up to 3 attempts per task before permanent failure)
- **Idle Restart**: Optionally restarts the downstream ComfyUI process after a configurable idle timeout to free resources
- **System Tray** (requires `pip install .[tray]`): Dynamic tray icon with queue count and estimated-time progress ring; right-click menu for pause/resume/restart/exit; auto-restores icon after display changes
- **Power Management**: Automatically prevents system sleep while tasks are running or external scripts are active
- **External Program Hooks**: Launches user-defined programs when the queue becomes busy or idle (e.g. GPU monitor, fan control, miner); programs are stopped when the opposite state triggers
- **Process Management**: Complete process startup, stop and monitoring
- **Flexible Configuration**: Supports `.env` file and environment variables

## Installation

### Option 1: Deploy script

The deploy location is read from git config, so the script contains no local paths:

```powershell
git config comfyui.deployPath "C:\ComfyUI"
.\scripts\deploy.ps1
```

`-TargetDir` can also be passed explicitly:

```powershell
.\scripts\deploy.ps1 -TargetDir "C:\ComfyUI"
```

This copies `start.cmd` and `gateway/` to the target directory and validates that a Python runtime exists.

### Option 2: Manual copy

Copy `start.cmd` and the `gateway/` folder into your ComfyUI portable root directory, next to `python_embeded/`.

## Usage

```cmd
start.cmd
```

The UI will show pause/resume buttons.

## Configuration

Create a `.env` file next to the script, or set environment variables directly. See [`.env.schema`](.env.schema) for the full variable list, defaults, and descriptions (Varlock schema).

## File Structure

- `start.cmd` - Entry script that starts the proxy gateway and ComfyUI, with pause/resume controls in the UI
- `gateway/` - Core gateway package
- `.env.schema` - Environment variable schema/defaults (Varlock)
- `gateway_data/` - Default data directory (configurable), containing:
  - `queue.db` - SQLite queue database (WAL mode)
  - `state.db` - SQLite gateway state database
  - `queue.json` / `queue.json.tmp` - Legacy JSON queue files (when SQLite queue is disabled)
  - `failed_workflows/` - Failed task records (errors, original request data, workflow JSON)
- `queue.json~<random_suffix>` - Backup left after automatic migration of legacy JSON queue data

## Technical Notes

This implementation uses the HTTP API for queue save and restore. Compared to [yara](https://github.com/Satellile/yara), it fully preserves the workflow's `extra_data`, ensuring accurate queue restoration.

For SQLite queue compression details, see [Queue storage compression](docs/queue-storage.md).

## Caveats

1. `start.cmd` and `gateway/` must be deployed to the ComfyUI portable root directory (use `scripts\deploy.ps1` or manual copy)
2. Pause waits for the current task to finish. To abandon current progress: use ComfyUI's native interrupt (the running task is discarded and won't re-execute on restart), or Ctrl+C / tray Exit (the running task will re-execute on next start)
3. If the process exits abnormally, the script will automatically attempt a restart
4. New task submissions always return success immediately (skipping validation); actual validation is deferred until execution. Workflows that encounter errors (e.g. 400-500 responses) are saved to the `failed_workflows/` directory under the data directory (including error details, original request data, and workflow JSON) for inspection and removed from the queue.
5. GET /queue always returns an empty `outputs_to_execute` since tasks are not parsed immediately on submission.
6. External programs do not block downstream auto-restarts: even while an external program (e.g. `COMFYUI_IDLE_PROGRAM`) is running, the idle-timeout restart (`COMFYUI_IDLE_RESTART_SEC`) and the "restart after pause" flow still trigger a downstream restart to free VRAM
7. While the queue is manually paused, only `COMFYUI_PAUSE_PROGRAM` runs (nothing if unset); when set to the same command as `COMFYUI_IDLE_PROGRAM`, that program's process is carried over across mode switches (pause/resume) and keeps running instead of being restarted
