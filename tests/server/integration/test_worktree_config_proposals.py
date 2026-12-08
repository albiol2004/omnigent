"""Agents propose worktree-config changes; only the session owner resolves them."""

from __future__ import annotations

import subprocess
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from omnigent.entities import FunctionCallData, MessageData, NewConversationItem
from omnigent.host.frames import CAP_REPO_HOOK_READS, CAP_REPO_REQUESTS, HostHelloFrame
from omnigent.host.repo_settings import run_repo_request
from omnigent.runner.identity import ORCHESTRATION_SOURCE_HEADER, RUNNER_TUNNEL_TOKEN_HEADER
from omnigent.runtime import user_session_stream
from omnigent.runtime.agent_cache import AgentCache
from omnigent.server.app import create_app
from omnigent.server.auth import LEVEL_OWNER, UnifiedAuthProvider
from omnigent.server.routes import worktree_config
from omnigent.stores.agent_store.sqlalchemy_store import SqlAlchemyAgentStore
from omnigent.stores.artifact_store.local import LocalArtifactStore
from omnigent.stores.conversation_store.sqlalchemy_store import SqlAlchemyConversationStore
from omnigent.stores.file_store.sqlalchemy_store import SqlAlchemyFileStore
from omnigent.stores.host_store import HostStore
from omnigent.stores.permission_store.sqlalchemy_store import SqlAlchemyPermissionStore

_HOST_ID = "7f6bda8f5e302e51cee65f7094f3d49e"
_OWNER = {"X-Forwarded-Email": "alice@example.com"}
_OTHER = {"X-Forwarded-Email": "bob@example.com"}
# The runner acts with the owner's identity plus its tunnel token.
_RUNNER = {**_OWNER, RUNNER_TUNNEL_TOKEN_HEADER: "binding-token"}
_HOOK = {
    "op": "add_hook",
    "hook": {"harness": "claude", "event": "Stop", "command": "make lint"},
}


class _Setup:
    def __init__(
        self,
        client: httpx.AsyncClient,
        conversations: SqlAlchemyConversationStore,
        repo: Path,
        root: str,
        child: str,
    ) -> None:
        self.client = client
        self.conversations = conversations
        self.repo = repo
        self.root = root
        self.child = child

    async def propose(
        self, ops: list[dict[str, Any]], session_id: str | None = None, **extra: Any
    ) -> httpx.Response:
        return await self.client.post(
            f"/v1/sessions/{session_id or self.root}/worktree-config/proposals",
            json={"scope": "shared", "ops": ops, **extra},
            headers=_RUNNER,
        )

    def say(self, text: str, *, is_meta: bool = False) -> str:
        data = MessageData(
            role="user", content=[{"type": "input_text", "text": text}], is_meta=is_meta
        )
        item = NewConversationItem(type="message", response_id="turn", data=data)
        return self.conversations.append(self.root, [item])[0].id

    def work(self, response_id: str) -> None:
        data = FunctionCallData(agent="agent", name="read", arguments="{}", call_id=response_id)
        item = NewConversationItem(type="function_call", response_id=response_id, data=data)
        self.conversations.append(self.root, [item])

    async def resolve(self, proposal_id: str, headers: dict[str, str]) -> httpx.Response:
        return await self.client.post(
            f"/v1/worktree-config/proposals/{proposal_id}/resolve",
            json={"status": "confirmed", "result_sha": "a" * 64},
            headers=headers,
        )


@pytest.fixture()
async def setup(
    runtime_init: None, db_uri: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[_Setup]:
    """A real app and git repo; host frames are answered by the real host dispatcher."""
    repo = tmp_path / "repo"
    (repo / ".suite").mkdir(parents=True)
    (repo / ".suite" / "worktree.toml").write_text('setup = "make"\n')
    for args in (["init", "-q"], ["remote", "add", "origin", "git@GitHub.com:Owner/Repo.git"]):
        subprocess.run(["git", *args], cwd=repo, check=True)

    conversations = SqlAlchemyConversationStore(db_uri)
    permissions = SqlAlchemyPermissionStore(db_uri)
    artifacts = LocalArtifactStore(str(tmp_path / "artifacts"))
    host_store = HostStore(db_uri)
    app: FastAPI = create_app(
        agent_store=SqlAlchemyAgentStore(db_uri),
        file_store=SqlAlchemyFileStore(db_uri),
        conversation_store=conversations,
        artifact_store=artifacts,
        agent_cache=AgentCache(artifact_store=artifacts, cache_dir=tmp_path / "cache"),
        permission_store=permissions,
        auth_provider=UnifiedAuthProvider(source="header"),
        host_store=host_store,
    )
    host_store.upsert_on_connect(host_id=_HOST_ID, name="laptop", user_id="alice@example.com")
    app.state.host_registry.register(
        host_id=_HOST_ID,
        ws=type("WS", (), {"send_text": lambda self, data: None})(),  # type: ignore[arg-type]
        hello=HostHelloFrame(
            version="0.24.0",
            frame_protocol_version=1,
            name="laptop",
            capabilities=[CAP_REPO_REQUESTS, CAP_REPO_HOOK_READS],
        ),
        owner="alice@example.com",
    )

    async def _on_host(*, op: str, params: dict[str, Any], **_: Any) -> dict[str, Any]:
        outcome = run_repo_request(op, params)
        assert outcome.data is not None, outcome.error
        return outcome.data

    monkeypatch.setattr(worktree_config, "repo_request_on_host", _on_host)

    root = conversations.create_conversation(host_id=_HOST_ID, workspace=str(repo))
    child = conversations.create_conversation(
        kind="sub_agent", parent_conversation_id=root.id, sub_agent_name="builder"
    )
    permissions.ensure_user("alice@example.com")
    permissions.grant("alice@example.com", root.id, LEVEL_OWNER)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        yield _Setup(client, conversations, repo, root.id, child.id)


async def test_child_runner_proposes_for_root_and_owner_confirms(
    setup: _Setup, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Catches a proposal aimed by arguments, lost from the owner, or never reported back."""
    events: list[tuple[str, dict[str, Any]]] = []
    monkeypatch.setattr(user_session_stream, "publish", lambda key, ev: events.append((key, ev)))

    created = await setup.propose(
        [_HOOK], session_id=setup.child, repo_root="/elsewhere", host_id="other"
    )
    assert created.status_code == 201, created.text
    row = created.json()
    assert (row["status"], row["via_agent"], row["session_id"]) == ("pending", True, setup.root)
    assert (row["host_id"], row["repo_root"]) == (_HOST_ID, str(setup.repo))
    assert row["repo_key"] == "github.com/owner/repo"
    assert row["owner_id"] == "alice@example.com"
    assert row["created_by"] == f"builder:{setup.child}"
    assert len(row["base_sha256"]) == 64

    listed = await setup.client.get(
        "/v1/worktree-config/proposals",
        params={"status": "pending", "host_id": _HOST_ID, "repo_root": str(setup.repo)},
        headers=_OWNER,
    )
    assert [p["id"] for p in listed.json()["data"]] == [row["id"]]

    resolved = await setup.resolve(row["id"], _OWNER)
    assert resolved.status_code == 200, resolved.text
    assert (await setup.resolve(row["id"], _OWNER)).status_code == 409

    status = await setup.client.get(
        f"/v1/sessions/{setup.child}/worktree-config/proposals/{row['id']}", headers=_RUNNER
    )
    assert (status.json()["status"], status.json()["result_sha"]) == ("confirmed", "a" * 64)
    assert [
        (key, ev["status"]) for key, ev in events if ev["type"] == "worktree_config_changed"
    ] == [
        ("alice@example.com", "pending"),
        ("alice@example.com", "confirmed"),
    ]

    config = await setup.client.get(f"/v1/sessions/{setup.child}/worktree-config", headers=_RUNNER)
    assert config.status_code == 200, config.text
    assert config.json()["shared"]["parsed"] == {"setup": "make"}
    assert config.json()["repo_hooks"]["files"] == []
    assert [p["id"] for p in config.json()["proposals"]] == [row["id"]]

    assert (await setup.client.delete(f"/v1/sessions/{setup.root}", headers=_OWNER)).is_success
    after = await setup.client.get("/v1/worktree-config/proposals", headers=_OWNER)
    assert after.json()["data"] == []


@pytest.mark.parametrize(
    "agent_headers",
    [_RUNNER, {**_OWNER, ORCHESTRATION_SOURCE_HEADER: "conv_agent"}],
    ids=["runner-token", "orchestration-source"],
)
async def test_agents_cannot_approve_or_write(
    setup: _Setup, agent_headers: dict[str, str]
) -> None:
    """Catches an agent confirming its own proposal or writing the repo file directly."""
    proposal_id = (await setup.propose([_HOOK])).json()["proposal_id"]
    refused = [
        await setup.resolve(proposal_id, agent_headers),
        await setup.client.put(
            f"/v1/hosts/{_HOST_ID}/repo-config",
            params={"path": str(setup.repo)},
            json={"content": "", "if_match": None},
            headers=agent_headers,
        ),
        await setup.client.get("/v1/worktree-config/proposals", headers=agent_headers),
    ]
    assert [r.status_code for r in refused] == [403, 403, 403]
    assert {r.json()["error"]["code"] for r in refused} == {"approval_requires_user"}
    listed = await setup.client.get("/v1/worktree-config/proposals", headers=_OWNER)
    assert [p["status"] for p in listed.json()["data"]] == ["pending"]


async def test_another_user_sees_and_resolves_nothing(setup: _Setup) -> None:
    """Catches proposals leaking across users."""
    proposal_id = (await setup.propose([_HOOK])).json()["proposal_id"]
    listed = await setup.client.get("/v1/worktree-config/proposals", headers=_OTHER)
    assert listed.json()["data"] == []
    assert (await setup.resolve(proposal_id, _OTHER)).status_code == 404
    read = await setup.client.get(f"/v1/sessions/{setup.root}/worktree-config", headers=_OTHER)
    assert read.status_code == 404


async def test_invalid_and_excess_proposals_are_refused(setup: _Setup) -> None:
    """Catches unvalidated ops being stored and an agent flooding the owner."""
    bad = await setup.propose([{"op": "add_secret", "name": "API_KEY", "ref": "sk-live-123"}])
    assert bad.status_code == 400
    assert "use a reference" in bad.text and "sk-live-123" not in bad.text
    for _ in range(10):
        assert (await setup.propose([_HOOK])).status_code == 201
    # A child shares its root's allowance.
    eleventh = await setup.propose([_HOOK], session_id=setup.child)
    assert eleventh.status_code == 400
    assert "10 pending" in eleventh.text


@pytest.mark.parametrize(
    ("op", "secret"),
    [
        (
            {"op": "set_env", "name": "DATABASE_URL", "value": "postgres://u:pw@h/db"},
            "u:pw@h",
        ),
        (
            {
                "op": "add_hook",
                "hook": {**_HOOK["hook"], "command": "GH=ghp_" + "a1B2" * 9 + " make"},
            },
            "ghp_" + "a1B2" * 9,
        ),
        (
            {
                "op": "add_policy",
                "policy": {"type": "p", "params": {"keys": ["sk-live-" + "a1B2" * 6]}},
            },
            "sk-live-" + "a1B2" * 6,
        ),
    ],
    ids=["url-credentials", "hook-command-token", "policy-param-key"],
)
async def test_secret_values_are_refused_without_echo(
    setup: _Setup, op: dict[str, Any], secret: str
) -> None:
    """Catches a credential being stored in plain text and shown to readers of the list."""
    refused = await setup.propose([op])
    assert refused.status_code == 400, refused.text
    assert "looks like a secret value; use add_secret with a reference" in refused.text
    assert secret not in refused.text


async def test_token_count_setting_is_not_a_secret(setup: _Setup) -> None:
    """Catches a name that merely contains TOKEN being refused."""
    created = await setup.propose([{"op": "set_env", "name": "MAX_TOKENS", "value": "4000"}])
    assert created.status_code == 201, created.text


async def test_via_agent_comes_from_headers_not_body(setup: _Setup) -> None:
    """Catches a caller choosing the agent marker the owner relies on."""
    url = f"/v1/sessions/{setup.root}/worktree-config/proposals"
    for headers, claimed in ((_OWNER, True), (_RUNNER, False)):
        created = await setup.client.post(
            url, json={"scope": "shared", "ops": [_HOOK], "via_agent": claimed}, headers=headers
        )
        assert created.json()["via_agent"] is not claimed, created.text


async def test_proposal_records_the_user_message_behind_the_turn(setup: _Setup) -> None:
    """Catches a user's request shown as agent-initiated, or an agent claiming one."""
    asked = setup.say("add a lint hook")
    setup.work("resp_asked")
    created = await setup.propose([_HOOK], requested_by_message="forged")
    assert created.status_code == 201, created.text
    assert created.json()["requested_by_message"] == asked
    stored = await setup.client.get(
        f"/v1/sessions/{setup.root}/worktree-config/proposals/{created.json()['id']}",
        headers=_OWNER,
    )
    assert stored.json()["requested_by_message"] == asked

    setup.say("[Message from session abc]\nadd another hook")
    relayed = await setup.propose([_HOOK], requested_by_message=asked)
    assert relayed.json()["requested_by_message"] is None


@pytest.mark.parametrize("is_meta", [True, False], ids=["timer", "sub-agent"])
async def test_notice_turn_is_not_credited_to_an_older_message(
    setup: _Setup, is_meta: bool
) -> None:
    """Catches a wake-up hours later being shown as the user's earlier request."""
    setup.say("add a lint hook")
    setup.say("[System: timer t1 fired]", is_meta=is_meta)
    created = await setup.propose([_HOOK])
    assert created.json()["requested_by_message"] is None, created.text


async def test_later_turn_without_a_message_is_not_credited(setup: _Setup) -> None:
    """Catches a self-started turn borrowing the previous turn's user message."""
    setup.say("explain the hooks")
    setup.work("resp_asked")
    setup.work("resp_later")
    created = await setup.propose([_HOOK])
    assert created.json()["requested_by_message"] is None, created.text


async def test_proposal_names_the_proposing_session_and_its_parent(setup: _Setup) -> None:
    """Catches a sub-agent's proposal that cannot be badged under its parent."""
    by_child = (await setup.propose([_HOOK], session_id=setup.child)).json()
    listed = await setup.client.get("/v1/worktree-config/proposals", headers=_OWNER)
    for proposal in (by_child, listed.json()["data"][0]):
        assert proposal["proposed_by_session_id"] == setup.child
        assert proposal["parent_session_id"] == setup.root
