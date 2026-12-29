"""An agent of a Studio Team: the Host keeps the chat, so its session offers no transcript."""
import sys
import unittest

from native_support import EXECUTABLE, NativeSessions
from aelix_acp.runtime import transcript

PAGES = {"_meta": {transcript.META: transcript.PAGES}}
SERVER = """from mcp.server.fastmcp import FastMCP
server = FastMCP("fixture")
@server.tool()
def members() -> str: return "Alpha"
server.run()
"""


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeTeamTests(NativeSessions, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        (self.root / "server.py").write_text(SERVER, encoding="utf-8")

    def params(self, name, session_id=None):
        server = {"name": name, "command": sys.executable, "args": [str(self.root / "server.py")], "env": []}
        return {**self.open_params(session_id), "mcpServers": [server]}

    async def opened(self, name, session_id=None):
        """Open a session with an MCP server of this name. Its result, and what a client gets meanwhile."""
        client = await self.connect(capabilities=PAGES)
        method = "session/load" if session_id else "session/new"
        result = await client.request(method, self.params(name, session_id), timeout=120)
        return client, result, list(client.updates)

    @staticmethod
    def display(events):
        return [event["params"]["update"] for event in events if event.get("method") == "session/update"
                and event["params"]["update"]["sessionUpdate"] in transcript.DISPLAY_UPDATES]

    async def test_a_team_session_has_no_transcript_and_loads_without_history(self):
        client, created, _ = await self.opened("aionui-team")
        session_id = created["sessionId"]
        self.assertNotIn(transcript.CAPABILITY, created["_meta"])
        before = len(client.updates)
        await self.prompt(session_id, "USE_TOOL in the wrapped words of a Team", client=client)
        events = client.updates[before:]
        shown = self.display(events)
        self.assertIn("REPLY after the tool", [update.get("content", {}).get("text") for update in shown
                                               if update["sessionUpdate"] == "agent_message_chunk"])
        self.assertEqual(sum(update["sessionUpdate"] == "tool_call" for update in shown), 1)
        self.assertFalse([update for update in shown if transcript.META in update.get("_meta", {})])
        self.assertFalse([update for update in shown if update["sessionUpdate"] == "user_message_chunk"])
        self.assertFalse([event for event in events if event.get("method") == transcript.SETTLED])
        await client.close()

        client, loaded, events = await self.opened("aionui-team", session_id)
        self.assertNotIn(transcript.CAPABILITY, loaded["_meta"])
        self.assertNotIn(transcript.META, loaded["_meta"])
        self.assertEqual(self.display(events), [])
        # Native still has the history, and a later turn goes on with it.
        await self.prompt(session_id, "AGAIN", client=client)
        self.assertEqual([message["role"] for message in self.model_requests[-1]["messages"] if message["role"] != "system"],
                         ["user", "assistant", "tool", "assistant", "user"])
        await client.close()

        # The same session without the Team, as from the list of terminal sessions.
        client, loaded, events = await self.opened("another", session_id)
        self.assertEqual(loaded["_meta"][transcript.CAPABILITY], transcript.VERSION)
        self.assertEqual(loaded["_meta"][transcript.META]["totalMessages"], 6)
        users = [(update["content"]["text"], update["_meta"][transcript.META]["entryId"])
                 for update in self.display(events) if update["sessionUpdate"] == "user_message_chunk"]
        self.assertEqual([text for text, _ in users], ["USE_TOOL in the wrapped words of a Team", "AGAIN"])
        await client.close()
        # A Team chat that an earlier adapter has filled from the transcript can still ask for its older part.
        client, _, _ = await self.opened("aionui-team", session_id)
        page = await client.request(transcript.PAGE, {"sessionId": session_id, "beforeEntryId": users[1][1]})
        self.assertEqual(page["updates"][0]["content"]["text"], "USE_TOOL in the wrapped words of a Team")


if __name__ == "__main__":
    unittest.main()
