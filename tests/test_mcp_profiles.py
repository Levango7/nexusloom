"""MCP 工具面 profile 判据（ability / ops / full，零破坏）。

ability=能力面 2 工具（generate_document/get_task）；ops=其余 7 个；
full=全部（缺省，现状不变）。非法值回落 full，不炸。
"""
from __future__ import annotations

from loom_core.mcp_server import PROFILE_ENV, MCPServer


def call(server, method, params=None, req_id=1):
    return server._handle_request(
        {"jsonrpc": "2.0", "id": req_id, "method": method, "params": params or {}})


def tool_names(server):
    resp = call(server, "tools/list")
    return [tool["name"] for tool in resp["result"]["tools"]]


def test_default_profile_is_full(monkeypatch):
    monkeypatch.delenv(PROFILE_ENV, raising=False)
    assert len(tool_names(MCPServer())) == 9


def test_ability_profile_exposes_only_capability_tools(monkeypatch):
    monkeypatch.setenv(PROFILE_ENV, "ability")
    assert tool_names(MCPServer()) == ["generate_document", "get_task"]


def test_ops_profile_excludes_capability_tools(monkeypatch):
    monkeypatch.setenv(PROFILE_ENV, "ops")
    names = tool_names(MCPServer())
    assert len(names) == 7
    assert "generate_document" not in names
    assert "get_task" not in names
    assert {"approve_task", "reject_task", "resume_task"} <= set(names)


def test_invalid_profile_falls_back_to_full(monkeypatch):
    monkeypatch.setenv(PROFILE_ENV, "gnarly")
    assert len(tool_names(MCPServer())) == 9


def test_ability_profile_rejects_ops_tools(monkeypatch):
    monkeypatch.setenv(PROFILE_ENV, "ability")
    resp = call(MCPServer(), "tools/call",
                {"name": "approve_task", "arguments": {"task_id": "t-1"}})
    assert "error" in resp
    assert "Unknown tool" in resp["error"]["message"]


def test_full_profile_rejects_unknown_tool(monkeypatch):
    monkeypatch.delenv(PROFILE_ENV, raising=False)
    resp = call(MCPServer(), "tools/call",
                {"name": "delete_everything", "arguments": {}})
    assert "Unknown tool" in resp["error"]["message"]
