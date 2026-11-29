"""封装第一刀判据：Windows 管道 cp936 不得弄坏 MCP stdio 帧。

侧载侦察（2026-11-24）五大风险①：Windows 管道默认 cp936 会坏 MCP 帧。
本仓源码曾 0 处 reconfigure，纪律只活在 Modulo 侧 β1 打包物里——
nexusloom 作为挂件被任意 Windows 宿主以 stdio 挂时起，第一刀把纪律收回本仓：
入口 run_mcp_server 先把三流重配成 utf-8。判据两条：
单测钉行为（假流 cp936 → 入口后 utf-8），子进程钉真契约
（PYTHONIOENCODING=cp936 下 initialize + tools/list，中文描述回帧按 utf-8 可解析）。
"""
import io
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

REPO = Path(__file__).resolve().parent.parent


def _cp936_stream():
    return io.TextIOWrapper(io.BytesIO(b""), encoding="cp936")


def test_run_mcp_server_reconfigures_cp936_streams():
    """入口先把 cp936 的 stdin/stdout/stderr 重配成 utf-8（假流，快）"""
    from loom_core.mcp_server import run_mcp_server

    class _Orch:
        pass

    sin = _cp936_stream()
    sout = _cp936_stream()
    serr = _cp936_stream()
    with patch.object(sys, "stdin", sin), patch.object(sys, "stdout", sout), patch.object(sys, "stderr", serr):
        run_mcp_server(orch=_Orch())
        for stream in (sin, sout, serr):
            assert stream.encoding.lower().replace("-", "") == "utf8"


def test_cp936_pipe_frame_roundtrip():
    """真子进程：cp936 管道下 initialize + tools/list，中文描述回帧按 utf-8 可解析"""
    code = "from loom_core.mcp_server import run_mcp_server\nrun_mcp_server()\n"
    env = dict(os.environ, PYTHONIOENCODING="cp936")
    frames = [
        {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05", "capabilities": {}}},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
    ]
    proc = subprocess.run(
        [sys.executable, "-c", code],
        input="".join(json.dumps(f) + "\n" for f in frames).encode("utf-8"),
        capture_output=True,
        timeout=45,
        env=env,
        cwd=str(REPO),
    )
    assert proc.returncode == 0, proc.stderr.decode("utf-8", "replace")[-2000:]
    lines = [ln for ln in proc.stdout.decode("utf-8").splitlines() if ln.strip()]
    assert len(lines) >= 2, proc.stdout[:500]
    by_id = {json.loads(ln)["id"]: json.loads(ln) for ln in lines}
    assert by_id[1]["result"]["serverInfo"]["name"] == "loom"
    assert "generate_document" in [t["name"] for t in by_id[2]["result"]["tools"]]
