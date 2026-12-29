"""A user's `/skill:` command, read back from the text that native made of it (runtime/skill_commands.py)."""
import unittest

from aelix_acp.runtime.skill_commands import typed_command

BODY = "# Notes\n\nWrite <b>short</b> notes. A closing </skill> inside a line is text.\n\n- one\n- two\n"


def expansion(name, path, directory, text, arguments=""):
    """`format_skill_invocation` of aelix-ai v0.1.1, packages/aelix-agent-core/src/aelix_agent_core/harness/skills.py."""
    block = (f'<skill name="{name}" location="{path}">\n'
             f"References are relative to {directory}.\n\n"
             f"{text}\n"
             f"</skill>")
    return f"{block}\n\n{arguments}" if arguments else block


PLACES = (("notes", "/home/me/.aelix/agent/skills/notes/SKILL.md", "/home/me/.aelix/agent/skills/notes"),
          ("my.Notes_2", '/data/한글 "x"> v1.2/my.Notes_2/SKILL.md', '/data/한글 "x"> v1.2/my.Notes_2'),
          ("notes", "C:\\Users\\me\\skills\\notes\\SKILL.md", "C:\\Users\\me\\skills\\notes"),
          ("root", "/SKILL.md", "/"))
ARGUMENTS = ("", "please", "about  two\nlines\n\nand a third ", " two spaces in front", "\ta tab\n",
             "read it\n\n[[AION_FILES]]\n/tmp/a file.txt", 'what is <skill name="x" location="/x">?', "a </skill> in the line",
             "/skill:other text")


class SkillCommandTests(unittest.TestCase):
    def test_the_command_comes_back_as_it_was_typed(self):
        for name, path, directory in PLACES:
            for body in (BODY, "", "one line", "\n\nblank lines around\n\n", "Ends with\n</skill>"):
                for arguments in ARGUMENTS:
                    with self.subTest(name=name, path=path, body=body, arguments=arguments):
                        typed = f"/skill:{name} {arguments}" if arguments else f"/skill:{name}"
                        self.assertEqual(typed_command(expansion(name, path, directory, body, arguments)), typed)

    def test_the_format_is_the_one_of_native(self):
        try:
            from aelix_agent_core.harness.skills import Skill, format_skill_invocation
        except ImportError:
            self.skipTest("Needs the native package")
        for name, path, directory in PLACES:
            for arguments in ARGUMENTS:
                skill = Skill(name=name, description="d", content=BODY, file_path=path)
                self.assertEqual(format_skill_invocation(skill, arguments or None),
                                 expansion(name, path, directory, BODY, arguments))

    def test_any_other_text_stays(self):
        name, path, directory = PLACES[0]
        block = expansion(name, path, directory, BODY)
        for text in (
                "", "a question", "/skill:notes please",
                "This is in my log:\n" + block, " " + block, "\n" + block,
                'What does <skill name="notes" location="/x/SKILL.md"> mean?',
                expansion(name, path, "/home/me", BODY, "please"),  # Not the directory of the path.
                expansion("two words", path, directory, BODY),
                block.replace(f"References are relative to {directory}.\n\n", ""),
                block.replace("\n</skill>", ""), block + "\n", block + "\n\n", block + "\nplease", block + " please"):
            with self.subTest(text[:90]):
                self.assertIsNone(typed_command(text))

    def test_a_block_with_two_possible_ends_stays(self):
        """Nothing says which of the words are the user's."""
        name, path, directory = PLACES[0]
        for body, arguments in (("Close it with\n</skill>\n\nand go on.", "please"), ("Close it with\n</skill>\n\nit.", ""),
                                (BODY, "explain\n</skill>\n\nto me"), (BODY, "explain\n</skill>")):
            with self.subTest(body=body, arguments=arguments):
                self.assertIsNone(typed_command(expansion(name, path, directory, body, arguments)))


if __name__ == "__main__":
    unittest.main()
