"""The text of a skill in the history, where the user did not write it: the chat shows what the user typed."""
import unittest

from native_support import EXECUTABLE, NativeSessions, TRANSCRIPT
from aelix_acp.runtime import transcript

# What Studio's Host declares: the relay, its byte source and the transcript.
HOST = {"_meta": {"aelix/sessionRelay": {"version": 1, "notifications": False}, "aelix/hostBytes": {"version": 1},
                  transcript.META: transcript.PAGES}}


def skill(name, root, body):
    """The format of aelix-studio-host (host-v0.2.2-aelix.15), crates/aionui-conversation/src/response_middleware.rs,
    `load_requested_skills`. turn_continuation_policy.rs joins several skills with a line break, and
    turn_orchestrator.rs sends the result as the next prompt of the turn."""
    return (f"[Skill: {name}]\nSkill root (resolve every relative path in this body against it): {root}\n\n{body}")


@unittest.skipUnless(EXECUTABLE, "Set AELIX_ACP_TEST_AELIX to a runtime-control-v1 Aelix executable")
class NativeSkillPromptTests(NativeSessions, unittest.IsolatedAsyncioTestCase):
    async def users(self, client, session_id, updates=None):
        """The text of each stored message of the user, and its place."""
        if updates is None:
            await client.request("session/load", self.open_params(session_id), timeout=120)
            updates = [event["params"]["update"] for event in client.updates if event.get("method") == "session/update"]
        found = {}
        for update in updates:
            if update["sessionUpdate"] == "user_message_chunk":
                place = update["_meta"][transcript.META]
                text, _ = found.get(place["sequence"], ("", None))
                found[place["sequence"]] = text + update["content"]["text"], place["entryId"]
        return [(sequence, *found[sequence]) for sequence in sorted(found)]

    async def test_the_text_of_a_skill_is_no_message_of_the_user(self):
        one = skill("cron", "/skills/auto-inject/cron", "# Schedules\n\nRun `scripts/add.py`.\n")
        two = one + "\n" + skill("my-skill_2", "C:\\Users\\한글\\skills\\my-skill_2", "Body")
        written = [
            "Please make a schedule",
            one,
            two,
            # A user can write about a skill, also with these words.
            "What does [Skill: cron] mean?",
            "[Skill: cron] does not work\nSkill root (resolve every relative path in this body against it): is in my log",
            "This was in the log:\n" + one,
        ]
        session_id = await self.new_session()
        for text in written:
            await self.prompt(session_id, text)
        self.assertEqual([message["content"] for message in self.model_requests[-1]["messages"] if message["role"] == "user"],
                         written)
        await self.client.close()

        client = await self.connect(capabilities=TRANSCRIPT)
        plain = await self.users(client, session_id)
        self.assertEqual([text for _, text, _ in plain], written)
        await client.close()
        host = await self.connect(capabilities=HOST)
        shown = await self.users(host, session_id)
        self.assertEqual([text for _, text, _ in shown], [written[0], "", "", *written[3:]])
        # Each message keeps its place, so that later keys, pages and forks do not move.
        self.assertEqual([(sequence, entry) for sequence, _, entry in shown], [(sequence, entry) for sequence, _, entry in plain])
        page = await host.request(transcript.PAGE, {"sessionId": session_id, "beforeEntryId": plain[3][2]})
        self.assertEqual(await self.users(host, session_id, page["updates"]), shown[:3])

    async def test_a_skill_command_is_shown_as_it_was_typed(self):
        """Native stores its expansion. The message keeps its place, also for a fork and an older page."""
        folder = self.root / "agent/skills/writing-notes"
        folder.mkdir(parents=True)
        body = "# Writing notes\n\nKeep them short.\n"
        (folder / "SKILL.md").write_text(
            f"---\nname: writing-notes\ndescription: How to write notes\n---\n{body}", encoding="utf-8")
        written = ["Hello", "/skill:writing-notes about  two\nlines\n\n[[AION_FILES]]\n/tmp/한글.txt", "/skill:writing-notes",
                   "What does /skill:writing-notes do?"]
        session_id = await self.new_session()
        for turn, text in enumerate(written):
            await self.prompt(session_id, text, **{"aelix/forkHead": f"turn-{turn}"})
        got = [message["content"] for message in self.model_requests[-1]["messages"] if message["role"] == "user"]
        self.assertEqual((got[0], got[3]), (written[0], written[3]))
        opening = f'<skill name="writing-notes" location="{folder / "SKILL.md"}">\nReferences are relative to {folder}.\n\n'
        for text, arguments in ((got[1], written[1].partition(" ")[2]), (got[2], "")):
            self.assertTrue(text.startswith(opening) and "Keep them short." in text, text)
            self.assertTrue(text.endswith("\n</skill>" + (f"\n\n{arguments}" if arguments else "")), text)
        forked = await self.client.request("session/fork", self.open_params(
            session_id, **{"aelix/forkPoint": {"turn": "turn-1"}}), timeout=120)
        await self.client.close()

        for capabilities in (TRANSCRIPT, HOST):
            client = await self.connect(capabilities=capabilities)
            shown = await self.users(client, session_id)
            self.assertEqual([text for _, text, _ in shown], written)
            entries = [entry for entry in self.native_entries(self.native_file(session_id)) if entry["type"] == "message"]
            self.assertEqual([entry for _, _, entry in shown],
                             [entry["id"] for entry in entries if entry["message"]["role"] == "user"])
            if capabilities is HOST:
                page = await client.request(transcript.PAGE, {"sessionId": session_id, "beforeEntryId": shown[2][2]})
                self.assertEqual(await self.users(client, session_id, page["updates"]), shown[:2])
            self.assertEqual([text for _, text, _ in await self.fork_users(client, forked["sessionId"])], written[:2])
            await client.close()

    async def fork_users(self, client, session_id):
        client.updates.clear()
        return await self.users(client, session_id)


if __name__ == "__main__":
    unittest.main()
