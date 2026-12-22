"""Table parity tests for ``direct_tools.py`` mounted runner HTTP routes.

Derives the route list programmatically from ``register_resource_routes``
(never typed by hand) and compares status code + JSON shape between a
standalone reference FastAPI app and ``DirectToolsServer`` over its Unix
socket, for two isolated chats in separate git repos.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute

from omnigent.entities.session_resources import session_resource_view_to_dict
from omnigent.runner import direct_tools
from omnigent.runner.direct_tools import (
    TOKEN_ENV_VAR,
    DirectToolsServer,
    register_resource_error_handlers,
)
from omnigent.runner.resource_registry import SessionResourceRegistry
from omnigent.runner.resource_routes import register_resource_routes
from omnigent.runtime.filesystem_registry import create_filesystem_registry


def _init_git_repo(root: Path, filename: str, initial: str, modified: str) -> None:
    root.mkdir(parents=True, exist_ok=True)
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }
    subprocess.run(
        ["git", "init", "-b", "main"], cwd=root, env=env, check=True, capture_output=True
    )
    (root / filename).write_text(initial, encoding="utf-8")
    subprocess.run(["git", "add", filename], cwd=root, env=env, check=True, capture_output=True)
    subprocess.run(
        ["git", "commit", "-m", "init"], cwd=root, env=env, check=True, capture_output=True
    )
    (root / filename).write_text(modified, encoding="utf-8")


def _json_shape(value: Any) -> Any:
    """Return a structural JSON shape (keys + value types) for parity checks."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, (int, float)):
        return "num"
    if isinstance(value, str):
        return "str"
    if isinstance(value, list):
        return [_json_shape(value[0])] if value else []
    if isinstance(value, dict):
        return {k: _json_shape(v) for k, v in sorted(value.items())}
    return type(value).__name__


def _build_reference_app(
    workspace: Path,
) -> tuple[FastAPI, SessionResourceRegistry, httpx.AsyncClient]:
    app = FastAPI()
    register_resource_error_handlers(app)
    reg = SessionResourceRegistry(
        terminal_registry=None, runner_workspace=workspace, per_session_workspace=False
    )
    fs_reg = create_filesystem_registry(watch_path=workspace)
    server_client = httpx.AsyncClient(base_url="http://127.0.0.1:0")

    async def _noop_async(*_a: Any, **_k: Any) -> None:
        return None

    def _noop(*_a: Any, **_k: Any) -> None:
        return None

    async def _none(_sid: str) -> Any:
        return None

    async def _fs(_sid: str) -> Any:
        return fs_reg

    routes = register_resource_routes(
        app,
        _antigravity_terminal_ensure_locks={},
        _claude_terminal_ensure_locks={},
        _codex_terminal_ensure_locks={},
        _cursor_terminal_ensure_locks={},
        _devin_terminal_ensure_locks={},
        _discard_comment_relay=_noop,
        _ensure_comment_relay_started=_noop_async,
        _ensure_session_registered=_noop_async,
        _goose_terminal_ensure_locks={},
        _hermes_terminal_ensure_locks={},
        _kimi_terminal_ensure_locks={},
        _kiro_terminal_ensure_locks={},
        _native_pane_names=lambda _s: set(),
        _opencode_terminal_ensure_locks={},
        _pi_terminal_ensure_locks={},
        _publish_event=_noop,
        _qwen_terminal_ensure_locks={},
        _rebind_claude_bridge=_noop_async,
        _record_session_claude_launch_config=_noop,
        _repl_terminal_ensure_locks={},
        _repop_pending_cost_popup_on_attach=_noop_async,
        _resolve_session_agent_spec=_none,
        _resolve_session_agent_spec_or_none=_none,
        _resolve_session_claude_launch_config=_none,
        _resolve_session_fs_registry=_fs,
        _resolve_session_spec_entry=_none,
        _resp_to_conv={},
        _search_registry_for_root=lambda root: create_filesystem_registry(watch_path=root),
        _session_comment_relays={},
        _session_harness_name=lambda _s: "claude",
        auth_token_factory=lambda: None,
        filesystem_registry=fs_reg,
        resource_registry=reg,
        server_client=server_client,
        terminal_registry=None,
    )

    @app.post("/v1/sessions/{session_id}/resources/environments/{environment_id}/shell")
    async def run_shell(session_id: str, environment_id: str, request: Request) -> JSONResponse:
        from omnigent.runner.environment_filesystem import _run_os_env_async

        spec = await routes.require_os_env(session_id)
        env = reg.resolve_environment(session_id, environment_id, spec)
        body = await request.json()
        command = body.get("command")
        if not command or not isinstance(command, str):
            return JSONResponse(
                status_code=400,
                content={"error": {"code": "invalid_input", "message": "'command' is required"}},
            )
        timeout = body.get("timeout")
        if timeout is not None and (not isinstance(timeout, int) or isinstance(timeout, bool)):
            return JSONResponse(
                status_code=400,
                content={
                    "error": {"code": "invalid_input", "message": "'timeout' must be an integer"}
                },
            )
        result = await _run_os_env_async(env.shell, command, timeout)
        return JSONResponse(
            status_code=200,
            content={
                "object": "session.environment.shell_result",
                "stdout": result["stdout"],
                "stderr": result["stderr"],
                "exit_code": result["exit_code"],
                "timed_out": result["timed_out"],
                "cwd": result.get("cwd"),
            },
        )

    @app.get("/v1/sessions/{session_id}/resources/{resource_id}")
    async def get_resource(session_id: str, resource_id: str) -> JSONResponse:
        resource = reg.get_resource(session_id, resource_id)
        if resource is None:
            return JSONResponse(
                status_code=404,
                content={
                    "error": {
                        "code": "not_found",
                        "message": f"Resource {resource_id!r} not found",
                    }
                },
            )
        return JSONResponse(status_code=200, content=session_resource_view_to_dict(resource))

    @app.post("/v1/sessions/{conversation_id}/background-title")
    async def background_title(conversation_id: str) -> JSONResponse:
        del conversation_id
        return JSONResponse(
            status_code=501,
            content={
                "error": "not_implemented",
                "detail": "Background titles require a HarnessProcessManager.",
            },
        )

    return app, reg, server_client


async def _socket_http(
    sock_path: Path,
    token: str,
    method: str,
    path: str,
    *,
    query: str = "",
    body: bytes = b"",
    context: dict[str, Any] | None = None,
    req_id: str = "h1",
    stream_body: bool = False,
) -> tuple[int, list[list[str]], bytes]:
    reader, writer = await asyncio.open_unix_connection(str(sock_path))
    try:
        params: dict[str, Any] = {
            "method": method,
            "path": path,
            "query": query,
            "headers": [["content-type", "application/json"]] if body else [],
        }
        if context is not None:
            params["context"] = context
        if stream_body:
            params["body_streaming"] = True
        elif body:
            params["body_b64"] = base64.b64encode(body).decode("ascii")
        writer.write(
            (
                json.dumps(
                    {"id": req_id, "token": token, "method": "http/request", "params": params}
                )
                + "\n"
            ).encode("utf-8")
        )
        await writer.drain()
        if stream_body:
            chunk_size = 64 * 1024
            for off in range(0, max(1, len(body)), chunk_size):
                chunk = body[off : off + chunk_size]
                more = off + chunk_size < len(body)
                frame = {
                    "id": f"b_{off}",
                    "token": token,
                    "method": "http/body",
                    "params": {
                        "id": req_id,
                        "body_b64": base64.b64encode(chunk).decode("ascii"),
                        "more": more,
                    },
                }
                writer.write((json.dumps(frame) + "\n").encode("utf-8"))
                await writer.drain()
        status = 0
        headers: list[list[str]] = []
        chunks: list[bytes] = []
        while True:
            raw = await reader.readline()
            assert raw, "unexpected EOF waiting for HTTP response"
            msg = json.loads(raw.decode("utf-8"))
            if msg.get("id") != req_id:
                continue
            if "error" in msg:
                raise RuntimeError(msg["error"])
            kind = msg.get("kind")
            if kind == "http.head":
                status = int(msg["status"])
                headers = list(msg.get("headers") or [])
            elif kind == "http.body":
                chunks.append(base64.b64decode(msg.get("body_b64") or ""))
            elif kind == "http.end":
                break
        return status, headers, b"".join(chunks)
    finally:
        writer.close()
        await writer.wait_closed()


def _fill_route_template(template: str, session_id: str, filename: str) -> tuple[str, str]:
    path = (
        template.replace("{session_id}", session_id)
        .replace("{conversation_id}", session_id)
        .replace("{environment_id}", "default")
        .replace("{terminal_id}", "terminal_missing")
        .replace("{resource_id}", "default")
        .replace("{relative_path:path}", filename)
        .replace("{relative_path}", filename)
        .replace("{path:path}", "")
        .replace("{path}", "")
        .replace("{thread_id}", "t1")
        .replace("{comment_id}", "c1")
        .replace("{run_id}", "1")
        .replace("{check_id}", "1")
        .replace("{commit_sha}", "0000000")
        .replace("{sha}", "0000000")
    )
    query = ""
    if path.endswith("/repository-branches"):
        query = "repositories=" + json.dumps(
            [{"url": "https://github.com/example/repo.git", "path": "."}]
        )
    elif path.endswith(("/content-search", "/search")):
        query = "q=hello"
    return path, query


@pytest.mark.asyncio
async def test_derived_runner_routes_match_reference_app_and_isolate_chats(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bug caught: missing/drifted routes, shared workspace cache, or gh-absent mismatch."""
    repo_a = tmp_path / "repo-a"
    repo_b = tmp_path / "repo-b"
    outside = tmp_path / "outside.txt"
    outside.write_text("TOP_SECRET", encoding="utf-8")
    _init_git_repo(repo_a, "alpha.txt", "hello alpha\n", "hello alpha changed\n")
    _init_git_repo(repo_b, "beta.txt", "hello beta\n", "hello beta changed\n")
    os.symlink(outside, repo_a / "escape.txt")

    # Simulate `gh` absent by building an isolated bin dir with standard POSIX tools
    # (git, sh, env) and NO `gh`, so both the reference app and direct_tools see gh absent.
    isolated_bin = tmp_path / "bin-no-gh"
    isolated_bin.mkdir()
    for tool in ("git", "sh", "bash", "env", "cat", "ls", "python3", "python"):
        found = subprocess.run(["which", tool], text=True, capture_output=True)
        if found.returncode == 0 and found.stdout.strip():
            target = Path(found.stdout.strip())
            if not (isolated_bin / tool).exists():
                os.symlink(target, isolated_bin / tool)
    monkeypatch.setenv("PATH", str(isolated_bin))

    ref_app, ref_reg, ref_server_client = _build_reference_app(repo_a)
    sock_path = tmp_path / "dt" / "tools.sock"
    token = "routes-test-token"
    server = DirectToolsServer(sock_path, token)
    await server.start()
    serve_task = asyncio.create_task(server.serve_forever())

    # Derive EVERY HTTP route from the reference FastAPI app (not typed by hand).
    # Skip terminal launch/delete/transfer routes (terminals live in harnessd) and websockets.
    skip_suffixes = (
        "/resources/terminals",
        "/resources/terminals/{terminal_id}",
        "/resources/terminals/{terminal_id}/transfer",
        "/resources/terminals/{terminal_id}/shell",
        "/resources/terminals/{terminal_id}/files",
    )
    derived: list[tuple[str, str]] = []
    for route in ref_app.routes:
        if not isinstance(route, APIRoute):
            continue
        if not route.path.startswith("/v1/sessions/"):
            continue
        if any(route.path.endswith(s) for s in skip_suffixes):
            continue
        for method in sorted(route.methods or ()):
            if method in ("GET", "POST", "PUT", "PATCH", "DELETE"):
                derived.append((method, route.path))
    assert len(derived) >= 20, f"expected >=20 derived routes, got {derived}"

    # Sort mutating filesystem routes so PUT creates scratch.txt before PATCH edits it and
    # DELETE removes it (never mutating alpha.txt, which diff/changes read routes depend on).
    def _order_key(item: tuple[str, str]) -> tuple[int, str, str]:
        m, t = item
        if t.endswith("/filesystem/{relative_path:path}"):
            return ({"GET": 0, "PUT": 1, "PATCH": 2, "DELETE": 3}.get(m, 4), t, m)
        return (0, t, m)

    derived.sort(key=_order_key)

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=ref_app), base_url="http://ref"
        ) as ref_client:
            for method, template in derived:
                is_mutating_fs = template.endswith(
                    "/filesystem/{relative_path:path}"
                ) and method in ("PUT", "PATCH", "DELETE")
                target_file = "scratch.txt" if is_mutating_fs else "alpha.txt"
                path, query = _fill_route_template(template, "chat-a", target_file)
                if path.endswith("/shell"):
                    body = json.dumps({"command": "echo hi"}).encode("utf-8")
                elif is_mutating_fs and method == "PUT":
                    body = json.dumps({"content": "old text\n"}).encode("utf-8")
                elif is_mutating_fs and method == "PATCH":
                    body = json.dumps({"old_text": "old text", "new_text": "updated text"}).encode(
                        "utf-8"
                    )
                elif is_mutating_fs and method == "DELETE":
                    body = b""
                elif method in ("POST", "PUT", "PATCH"):
                    body = b"{}"
                else:
                    body = b""
                ref_url = f"{path}?{query}" if query else path
                if is_mutating_fs and method in ("PATCH", "DELETE"):
                    (repo_a / "scratch.txt").write_text("old text\n", encoding="utf-8")
                ref_res = await ref_client.request(
                    method,
                    ref_url,
                    content=body,
                    headers={"content-type": "application/json"} if body else None,
                )
                if is_mutating_fs and method in ("PATCH", "DELETE"):
                    (repo_a / "scratch.txt").write_text("old text\n", encoding="utf-8")
                dt_status, _dt_hdrs, dt_body = await _socket_http(
                    sock_path,
                    token,
                    method,
                    path,
                    query=query,
                    body=body,
                    context={"workspace": str(repo_a), "harness": "claude"},
                    req_id=f"cmp-{method}-{template}",
                )
                assert dt_status == ref_res.status_code, (
                    f"{method} {template}: direct={dt_status} ({dt_body[:200]!r}) "
                    f"vs ref={ref_res.status_code} ({ref_res.text[:200]!r})"
                )
                if "application/json" in ref_res.headers.get("content-type", ""):
                    assert _json_shape(json.loads(dt_body)) == _json_shape(ref_res.json()), (
                        f"{method} {template} JSON shape mismatch: "
                        f"direct={dt_body[:200]!r} vs ref={ref_res.text[:200]!r}"
                    )

        # Unknown route returns FastAPI's exact 404 {"detail": "Not Found"}.
        unk_status, _hdrs, unk_body = await _socket_http(
            sock_path, token, "GET", "/v1/sessions/chat-a/does-not-exist", req_id="unk"
        )
        assert unk_status == 404
        assert json.loads(unk_body) == {"detail": "Not Found"}

        # Strict per-chat isolation: chat-a sees alpha.txt, chat-b sees beta.txt.
        st_a, _h, body_a = await _socket_http(
            sock_path,
            token,
            "GET",
            "/v1/sessions/chat-a/resources/environments/default/filesystem",
            context={"workspace": str(repo_a)},
            req_id="iso-a",
        )
        st_b, _h, body_b = await _socket_http(
            sock_path,
            token,
            "GET",
            "/v1/sessions/chat-b/resources/environments/default/filesystem",
            context={"workspace": str(repo_b)},
            req_id="iso-b",
        )
        assert st_a == 200 and st_b == 200
        names_a = {entry["name"] for entry in json.loads(body_a)["data"]}
        names_b = {entry["name"] for entry in json.loads(body_b)["data"]}
        assert "alpha.txt" in names_a and "beta.txt" not in names_a
        assert "beta.txt" in names_b and "alpha.txt" not in names_b

        # Symlink outside workspace & traversal are refused (never returns TOP_SECRET).
        st_esc, _h, body_esc = await _socket_http(
            sock_path,
            token,
            "GET",
            "/v1/sessions/chat-a/resources/environments/default/filesystem/escape.txt",
            context={"workspace": str(repo_a)},
            req_id="esc",
        )
        assert st_esc in (400, 403, 404)
        assert b"TOP_SECRET" not in body_esc

        st_trav, _h, body_trav = await _socket_http(
            sock_path,
            token,
            "GET",
            "/v1/sessions/chat-a/resources/environments/default/filesystem/../../outside.txt",
            context={"workspace": str(repo_a)},
            req_id="trav",
        )
        assert st_trav in (400, 403, 404)
        assert b"TOP_SECRET" not in body_trav

        # Changes & diff are strictly isolated per chat.
        st_ca, _h, body_ca = await _socket_http(
            sock_path,
            token,
            "GET",
            "/v1/sessions/chat-a/resources/environments/default/changes",
            context={"workspace": str(repo_a)},
            req_id="chg-a",
        )
        st_cb, _h, body_cb = await _socket_http(
            sock_path,
            token,
            "GET",
            "/v1/sessions/chat-b/resources/environments/default/changes",
            context={"workspace": str(repo_b)},
            req_id="chg-b",
        )
        assert st_ca == 200 and st_cb == 200
        paths_a = {e["path"] for e in json.loads(body_ca)["data"]}
        paths_b = {e["path"] for e in json.loads(body_cb)["data"]}
        assert "alpha.txt" in paths_a and "beta.txt" not in paths_a
        assert paths_b == {"beta.txt"}
        st_diff_esc, _h, body_diff_esc = await _socket_http(
            sock_path,
            token,
            "GET",
            "/v1/sessions/chat-a/resources/environments/default/diff/escape.txt",
            context={"workspace": str(repo_a)},
            req_id="diff-esc",
        )
        assert st_diff_esc in (400, 403, 404)
        assert b"TOP_SECRET" not in body_diff_esc

        # Shell validation matches reference (missing command and bool timeout -> 400).
        for bad_id, bad_body in (
            ("sh-missing", b"{}"),
            ("sh-bool", json.dumps({"command": "echo hi", "timeout": True}).encode("utf-8")),
        ):
            st_bad, _h, data_bad = await _socket_http(
                sock_path,
                token,
                "POST",
                "/v1/sessions/chat-a/resources/environments/default/shell",
                body=bad_body,
                context={"workspace": str(repo_a)},
                req_id=bad_id,
            )
            assert st_bad == 400
            assert json.loads(data_bad)["error"]["code"] == "invalid_input"

        # Terminal transfer on helper returns 404 (harnessd owns real terminals).
        st_xfer, _h, data_xfer = await _socket_http(
            sock_path,
            token,
            "POST",
            "/v1/sessions/chat-a/resources/terminals/terminal_missing/transfer",
            body=json.dumps({"target_session_id": "chat-b"}).encode("utf-8"),
            context={"workspace": str(repo_a)},
            req_id="xfer",
        )
        assert st_xfer == 404
        assert json.loads(data_xfer)["error"]["code"] == "not_found"

        # Editor PUT/PATCH on chat-a updates only repo-a and rejects empty PATCH with 400.
        st_patch_bad, _h, data_patch_bad = await _socket_http(
            sock_path,
            token,
            "PATCH",
            "/v1/sessions/chat-a/resources/environments/default/filesystem/alpha.txt",
            body=b"{}",
            context={"workspace": str(repo_a)},
            req_id="patch-bad",
        )
        assert st_patch_bad == 400
        assert json.loads(data_patch_bad)["error"]["code"] == "invalid_path"

        st_put, _h, _ = await _socket_http(
            sock_path,
            token,
            "PUT",
            "/v1/sessions/chat-a/resources/environments/default/filesystem/created.txt",
            body=json.dumps({"content": "hi"}).encode("utf-8"),
            context={"workspace": str(repo_a)},
            req_id="put-a",
        )
        assert st_put == 200
        assert (repo_a / "created.txt").read_text(encoding="utf-8") == "hi"
        assert not (repo_b / "created.txt").exists()

        # DELETE /resources clears cached workspace state.
        st_del, _h, data_del = await _socket_http(
            sock_path,
            token,
            "DELETE",
            "/v1/sessions/chat-a/resources",
            context={"workspace": str(repo_a)},
            req_id="del-res",
        )
        assert st_del == 200
        assert json.loads(data_del)["cleaned"] is True
        assert server._sessions["chat-a"].resource_registry is None
        assert server._sessions["chat-a"].fs_registry is None

        # Workspace switch in context or tools/call invalidates stale caches.
        st_sw, _h, body_sw = await _socket_http(
            sock_path,
            token,
            "GET",
            "/v1/sessions/chat-a/resources/environments/default/filesystem",
            context={"workspace": str(repo_b)},
            req_id="sw-b",
        )
        assert st_sw == 200
        names_sw = {entry["name"] for entry in json.loads(body_sw)["data"]}
        assert "beta.txt" in names_sw and "alpha.txt" not in names_sw

        reader, writer = await asyncio.open_unix_connection(str(sock_path))
        try:
            writer.write(
                (
                    json.dumps(
                        {
                            "id": "tc-sw",
                            "token": token,
                            "method": "tools/call",
                            "params": {
                                "session_id": "chat-a",
                                "name": "nonexistent_tool_for_cache_check",
                                "arguments": {},
                                "workspace": str(repo_a),
                            },
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            await writer.drain()
            await reader.readline()
            assert server._sessions["chat-a"].workspace == str(repo_a)
            assert server._sessions["chat-a"].fs_registry_root == str(repo_a.resolve())
        finally:
            writer.close()
            await writer.wait_closed()

        # Streaming large request body (> 256 KiB) works cleanly without hitting line limits.
        big_payload = json.dumps({"command": "echo ok", "pad": "x" * 300_000}).encode("utf-8")
        st_big, _h, body_big = await _socket_http(
            sock_path,
            token,
            "POST",
            "/v1/sessions/chat-a/resources/environments/default/shell",
            body=big_payload,
            context={"workspace": str(repo_a)},
            req_id="big",
            stream_body=True,
        )
        assert st_big == 200
        parsed_big = json.loads(body_big)
        assert parsed_big["stdout"].strip() == "ok"
        assert parsed_big["cwd"] == str(repo_a.resolve())

        # Shutdown cleanly.
        reader, writer = await asyncio.open_unix_connection(str(sock_path))
        writer.write(
            (json.dumps({"id": "sd", "token": token, "method": "shutdown"}) + "\n").encode("utf-8")
        )
        await writer.drain()
        await reader.readline()
        writer.close()
        await writer.wait_closed()
    finally:
        await ref_reg.cleanup_session("chat-a")
        await ref_server_client.aclose()
        server._shutdown_event.set()
        await asyncio.wait_for(serve_task, timeout=5.0)


@pytest.mark.asyncio
async def test_github_route_matches_reference_when_gh_not_logged_in(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bug caught: unauthenticated gh returns a different status or JSON shape in direct mode."""
    repo = tmp_path / "repo"
    _init_git_repo(repo, "alpha.txt", "1\n", "2\n")
    stub_bin = tmp_path / "stub-bin"
    stub_bin.mkdir()
    for tool in ("git", "sh", "bash", "env"):
        found = subprocess.run(["which", tool], text=True, capture_output=True)
        if found.returncode == 0 and found.stdout.strip():
            os.symlink(Path(found.stdout.strip()), stub_bin / tool)
    gh_stub = stub_bin / "gh"
    gh_stub.write_text(
        "#!/bin/sh\necho 'not logged into any GitHub hosts' >&2\nexit 4\n", encoding="utf-8"
    )
    gh_stub.chmod(0o755)
    monkeypatch.setenv("PATH", str(stub_bin))

    ref_app, ref_reg, ref_server_client = _build_reference_app(repo)
    sock_path = tmp_path / "dt" / "tools.sock"
    token = "gh-auth-token"
    server = DirectToolsServer(sock_path, token)
    await server.start()
    serve_task = asyncio.create_task(server.serve_forever())
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=ref_app), base_url="http://ref"
        ) as ref_client:
            path = "/v1/sessions/chat-gh/resources/github"
            ref_res = await ref_client.get(path)
            dt_status, _hdrs, dt_body = await _socket_http(
                sock_path, token, "GET", path, context={"workspace": str(repo)}, req_id="gh-unauth"
            )
            assert dt_status == ref_res.status_code
            assert _json_shape(json.loads(dt_body)) == _json_shape(ref_res.json())
    finally:
        await ref_reg.cleanup_session("chat-gh")
        await ref_server_client.aclose()
        server._shutdown_event.set()
        await asyncio.wait_for(serve_task, timeout=5.0)


@pytest.mark.asyncio
async def test_slow_github_call_does_not_block_other_chat_and_cancel_works(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Bug caught: slow gh call stalls other chat's RPCs, or cancel/body-cap leaks tasks."""
    from omnigent.runner import pr_resource

    repo_a = tmp_path / "repo-a"
    repo_b = tmp_path / "repo-b"
    _init_git_repo(repo_a, "a.txt", "1\n", "2\n")
    _init_git_repo(repo_b, "b.txt", "1\n", "2\n")

    entered = threading.Event()
    release = threading.Event()

    def _blocked_pr_info(_root: str, **_kwargs: Any) -> dict[str, Any]:
        entered.set()
        release.wait(timeout=5.0)
        return {"object": "session.github.info", "ok": True}

    monkeypatch.setattr(pr_resource, "cached_pr_info", _blocked_pr_info)
    monkeypatch.setattr(direct_tools, "MAX_STREAMED_HTTP_BODY_BYTES", 1024)

    sock_path = tmp_path / "dt" / "tools.sock"
    token = "conc-token"
    server = DirectToolsServer(sock_path, token)
    await server.start()
    serve_task = asyncio.create_task(server.serve_forever())
    try:
        reader, writer = await asyncio.open_unix_connection(str(sock_path))
        try:
            # Start slow GitHub call for chat-a.
            writer.write(
                (
                    json.dumps(
                        {
                            "id": "slow-a",
                            "token": token,
                            "method": "http/request",
                            "params": {
                                "method": "GET",
                                "path": "/v1/sessions/chat-a/resources/github",
                                "query": "",
                                "headers": [],
                                "context": {"workspace": str(repo_a)},
                            },
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            await writer.drain()
            assert await asyncio.to_thread(entered.wait, 5.0)

            # Another chat's tool list and ping respond immediately while chat-a is blocked.
            writer.write(
                (
                    json.dumps(
                        {
                            "id": "ping-b",
                            "token": token,
                            "method": "ping",
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            writer.write(
                (
                    json.dumps(
                        {
                            "id": "tools-b",
                            "token": token,
                            "method": "tools/list",
                            "params": {"session_id": "chat-b"},
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            await writer.drain()
            got: dict[str, dict[str, Any]] = {}
            while "ping-b" not in got or "tools-b" not in got:
                msg = json.loads(
                    (await asyncio.wait_for(reader.readline(), timeout=2.0)).decode("utf-8")
                )
                got[str(msg.get("id"))] = msg
            assert got["ping-b"]["result"]["ok"] is True
            assert isinstance(got["tools-b"]["result"]["tool_names"], list)

            # Cancel slow-a and confirm we get -32002 (Cancelled) immediately.
            writer.write(
                (
                    json.dumps(
                        {
                            "id": "cancel-a",
                            "token": token,
                            "method": "cancel",
                            "params": {"id": "slow-a"},
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            await writer.drain()
            while "slow-a" not in got or "cancel-a" not in got:
                msg = json.loads(
                    (await asyncio.wait_for(reader.readline(), timeout=2.0)).decode("utf-8")
                )
                got[str(msg.get("id"))] = msg
            assert got["cancel-a"]["result"]["cancelled"] is True
            assert got["slow-a"]["error"]["code"] == -32002

            # Streamed body over MAX_STREAMED_HTTP_BODY_BYTES returns -32003 and cleans up.
            writer.write(
                (
                    json.dumps(
                        {
                            "id": "over-cap",
                            "token": token,
                            "method": "http/request",
                            "params": {
                                "method": "POST",
                                "path": "/v1/sessions/chat-b/resources/environments/default/shell",
                                "query": "",
                                "headers": [["content-type", "application/json"]],
                                "body_streaming": True,
                                "context": {"workspace": str(repo_b)},
                            },
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            writer.write(
                (
                    json.dumps(
                        {
                            "id": "over-body",
                            "token": token,
                            "method": "http/body",
                            "params": {
                                "id": "over-cap",
                                "body_b64": base64.b64encode(b"x" * 2048).decode("ascii"),
                                "more": False,
                            },
                        }
                    )
                    + "\n"
                ).encode("utf-8")
            )
            await writer.drain()
            while "over-body" not in got or "over-cap" not in got:
                msg = json.loads(
                    (await asyncio.wait_for(reader.readline(), timeout=2.0)).decode("utf-8")
                )
                got[str(msg.get("id"))] = msg
            assert got["over-body"]["error"]["code"] == -32003
            assert got["over-cap"]["error"]["code"] == -32003
            assert "over-cap" not in server._http_body_queues
            assert "over-cap" not in server._http_body_sizes
        finally:
            release.set()
            writer.close()
            await writer.wait_closed()
    finally:
        server._shutdown_event.set()
        await asyncio.wait_for(serve_task, timeout=5.0)


@pytest.mark.asyncio
async def test_direct_tools_http_first_call_time_and_rss(tmp_path: Path) -> None:
    """Measure real subprocess first-HTTP-call latency and RSS with resource_routes loaded."""
    repo = tmp_path / "repo"
    _init_git_repo(repo, "a.txt", "1\n", "2\n")
    sock_path = tmp_path / "bench" / "tools.sock"
    env = {**os.environ, TOKEN_ENV_VAR: "bench-token"}
    t0 = time.monotonic()
    proc = await asyncio.create_subprocess_exec(
        os.sys.executable,
        "-m",
        "omnigent.runner.direct_tools",
        "--socket",
        str(sock_path),
        env=env,
    )
    try:
        for _ in range(200):
            if sock_path.exists():
                break
            await asyncio.sleep(0.02)
        assert sock_path.exists()
        st, _h, body = await _socket_http(
            sock_path,
            "bench-token",
            "GET",
            "/v1/sessions/b1/resources/environments/default/changes",
            context={"workspace": str(repo)},
            req_id="first",
        )
        elapsed_ms = (time.monotonic() - t0) * 1000
        assert st == 200, body
        reader, writer = await asyncio.open_unix_connection(str(sock_path))
        writer.write(
            (json.dumps({"id": "p", "token": "bench-token", "method": "ping"}) + "\n").encode(
                "utf-8"
            )
        )
        await writer.drain()
        pong = json.loads((await reader.readline()).decode("utf-8"))
        rss_mb = pong["result"]["rss_bytes"] / (1024 * 1024)
        print(f"\nFIRST_HTTP_CALL_MS={elapsed_ms:.1f} RSS_MB={rss_mb:.1f}")
        assert rss_mb > 0
        writer.write(
            (json.dumps({"id": "sd", "token": "bench-token", "method": "shutdown"}) + "\n").encode(
                "utf-8"
            )
        )
        await writer.drain()
        await reader.readline()
        writer.close()
        await writer.wait_closed()
    finally:
        await asyncio.wait_for(proc.wait(), timeout=5.0)
