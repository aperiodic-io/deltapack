"""The site's integrations section shows every integration in docs/integrations.md, each with a
logo and its setup, and is what scripts/site_integrations.py makes of the guide today.

Run: python3 -m unittest tests/site/test_site.py
"""

import html
import os
import re
import subprocess
import sys
import unittest

ROOT = os.path.join(os.path.dirname(__file__), "..", "..")
DOCS = open(os.path.join(ROOT, "docs/integrations.md"), encoding="utf-8").read()
SITE = open(os.path.join(ROOT, "site/index.html"), encoding="utf-8").read()
CARDS = re.findall(r'<details class="int" data-name="([^"]+)">(.*?)</details>', SITE, re.S)
NAMES = {html.unescape(n) for n, _ in CARDS}


def section(heading):
    return DOCS.split(f"\n## {heading}\n", 1)[1].split("\n## ", 1)[0]


class Integrations(unittest.TestCase):
    def test_every_guide_section_has_a_card(self):
        # every ### under a category, but the two that introduce rather than name an integration
        headings = re.findall(r"^### (.+)$", DOCS, re.M)
        skip = {"Export to the collector"}
        missing = [h for h in headings if h not in skip and not h.startswith("No content over OTel")
                   and re.sub(r" \(.*\)$", "", h) not in NAMES]
        self.assertEqual(missing, [])

    def test_every_table_row_has_a_card(self):
        for heading in ("Forwarding to an observability backend", "Self-hosted inference servers",
                        "Provider upstreams"):
            rows = re.findall(r"^\| ([^|]+?) \|", section(heading), re.M)[1:]  # after the header
            self.assertTrue(rows, heading)
            missing = [r for r in rows if re.sub(r" \(.*\)$", "", r).replace("`", "") not in NAMES]
            self.assertEqual(missing, [], heading)

    def test_every_card_has_a_logo_and_a_setup(self):
        for name, body in CARDS:
            logo = re.search(r'<img src="(logos/[^"]+)"', body)
            if logo:
                self.assertTrue(os.path.exists(os.path.join(ROOT, "site", logo.group(1))), name)
            else:
                self.assertIn('class="mono"', body, name)
            self.assertRegex(body, r"<pre>|<p class=\"how\">", name)
            self.assertIn("docs/integrations.md#", body, name)

    def test_real_time_gateways_lead_and_batch_packing_trails(self):
        # the integrations that compress on the request path, in real time, come first; cloud logs
        # that can only be packed after they land in S3 or BigQuery come last
        groups = re.findall(r'<h3 class="label">([^<]+?) · \d+</h3>', SITE)
        self.assertEqual(groups[:3], ["LLM gateways", "Provider upstreams", "Self-hosted inference servers"])
        self.assertEqual(groups[-1], "Cloud platform logs")

    def test_site_is_generated_from_the_guide(self):
        run = subprocess.run([sys.executable, os.path.join(ROOT, "scripts/site_integrations.py"), "--check"])
        self.assertEqual(run.returncode, 0, "run scripts/site_integrations.py")


if __name__ == "__main__":
    unittest.main()
