"""The kit's MCP tools: the copy beside the code is the shared file, every tool is declared on its
domain with an area (off until an app names it), and no tool is a sign-in, a secret or a key.

Run from kits/python: PYTHONPATH=../../sdks/python ../../sdks/python/.venv/bin/python -m unittest tests.test_mcp
"""

import json
import re
import unittest
from pathlib import Path

from kernable import tools_of

from kit import KIT_TOOLS, kit_domains

HERE = Path(__file__).resolve().parent
AREAS = ["kit.directory", "kit.groups", "kit.invitations", "kit.memberships"]


class KitToolsTest(unittest.TestCase):
    def test_the_kits_copy_of_mcp_tools_json_is_the_shared_fixture(self):
        self.assertEqual((HERE.parent / "kit" / "mcp_tools.json").read_text(), (HERE.parent.parent / "fixtures" / "mcp-tools.json").read_text())

    def test_the_kit_offers_no_tool_until_an_app_names_its_area_then_exactly_the_files(self):
        domains = kit_domains()
        self.assertEqual(tools_of(domains), [])
        tools = tools_of(domains, "mcp", AREAS)
        self.assertEqual(sorted(f"{t.domain}.{t.type}" for t in tools), sorted(t["type"] for t in KIT_TOOLS))
        declared = {t["type"]: t for t in KIT_TOOLS}
        for t in tools:
            self.assertEqual(t.kind, declared[f"{t.domain}.{t.type}"]["kind"], t.name)
            self.assertEqual(t.description, declared[f"{t.domain}.{t.type}"]["description"])
        self.assertEqual(sorted(t.name for t in tools_of(domains, "mcp", ["kit.groups"])),
                         ["group_CreateGroup", "group_SetPermissions", "group_UpdateGroup"])

    def test_no_sign_in_secret_key_or_owner_is_ever_a_tool(self):
        never = re.compile(r"SignIn|Session|Password|Passkey|Totp|SecondFactor|RecoveryCodes|ApiKey|Sso|Account|Owner|DeleteTenant|SuspendTenant|Token|Accept|Join")
        for t in KIT_TOOLS:
            self.assertIsNone(never.search(t["type"]), t["type"])
        self.assertNotIn('"owner"', json.dumps(KIT_TOOLS), "owners cannot be invited by an agent")


if __name__ == "__main__":
    unittest.main()
