# //// Neoffice — added file (no upstream equivalent). The composer and the activity feed of ui/ are shown as they are
# //// by the apps that build on them (Helpdesk): "Discard", "CC", "made 4 changes" were English for every reader.
"""No word of ui/'s composer and activity feed is written outside __()."""

import json
import re
import shutil
import subprocess
import unittest
from html import unescape
from pathlib import Path

COMPONENTS = Path(__file__).resolve().parents[2] / "ui" / "src" / "components"
FOLDERS = ("ActivityTimeline", "Composer")
WORD = r"[A-Za-z]{2}"
# an attribute a person reads or hears, given as a fixed text (":label" is an expression, "label" is not)
FIXED_ATTRIBUTE = re.compile(
	r'(?<![:\w-])(?:label|aria-label|title|placeholder|text|tooltip|alt|description)="[^"]*'
	+ WORD
	+ r'[^"]*"'
)
FIXED_TOAST = re.compile(r"""toast\.\w+\(\s*["'`]""")
COMMENT = re.compile(r"<!--.*?-->", re.S)
EXPRESSION = re.compile(r"\{\{.*?\}\}", re.S)
TAG = re.compile(r"""</?[A-Za-z](?:"[^"]*"|'[^']*'|[^>"'])*>""")
TOOLBAR = COMPONENTS / "Composer" / "toolbar"
# a toolbar of each kind of item frappe-ui has, built before the catalogue is in, read before and after
READ_A_TOOLBAR = """
const { readersToolbar } = await import(process.argv[1]);
let words = {};
const bold = { label: "Bold", icon: "lucide-bold", isActive: () => true };
const cells = { label: "Merge or split cells", getLabel: (editor) => (editor.merged ? "Split cell" : "Merge cells") };
const heading = { type: "group", label: "Heading", items: [{ label: "Heading 2" }] };
const bar = readersToolbar([bold, { type: "separator" }, heading, cells], (word) => words[word] || word);
const read = () => [bar[0].label, bar[1], bar[2].label, bar[2].items[0].label, bar[3].getLabel({ merged: true })];
const before = read();
words = JSON.parse(process.argv[2]);
const kept = [bar[0].icon, bar[0].isActive(), bold.label];
process.stdout.write(JSON.stringify({ before, after: read(), kept }));
"""


def shipped(pattern):
	for folder in FOLDERS:
		for path in sorted((COMPONENTS / folder).rglob(pattern)):
			if not {"stories", "tests"} & set(path.relative_to(COMPONENTS).parts):
				yield path


def fixed_words(source):
	"""The texts a template shows without passing by an expression."""
	template = COMMENT.sub("", source[source.index("<template>") : source.rindex("</template>")])
	found = [match.group() for match in FIXED_ATTRIBUTE.finditer(template)]
	texts = TAG.split(EXPRESSION.sub("", template))
	return found + [text.strip() for text in texts if re.search(WORD, unescape(text))]


class TestTheUiPackageSpeaksTheReadersLanguage(unittest.TestCase):
	def test_no_template_shows_a_fixed_word(self):
		found = {
			str(path.relative_to(COMPONENTS)): words
			for path in shipped("*.vue")
			if (words := fixed_words(path.read_text()))
		}
		self.assertEqual(found, {}, "write these through __() (ui/src/utils/translate.ts)")

	def test_no_message_is_a_fixed_text(self):
		found = [
			str(path.relative_to(COMPONENTS))
			for pattern in ("*.vue", "*.ts")
			for path in shipped(pattern)
			if FIXED_TOAST.search(path.read_text())
		]
		self.assertEqual(found, [], "write the message through __() (ui/src/utils/translate.ts)")

	def test_a_button_of_the_editor_is_named_in_the_readers_words(self):
		"""frappe-ui shows the name of an item as the tooltip of its button, and never translates it."""
		words = {"Bold": "Gras", "Heading": "Titre", "Heading 2": "Titre 2", "Split cell": "Scinder"}
		rule = (TOOLBAR / "readersToolbar.js").as_uri()
		command = [shutil.which("node"), "--input-type=module", "-e", READ_A_TOOLBAR, rule, json.dumps(words)]
		seen = json.loads(subprocess.run(command, capture_output=True, text=True, check=True).stdout)
		separator = {"type": "separator"}
		self.assertEqual(seen["before"], ["Bold", separator, "Heading", "Heading 2", "Split cell"])
		self.assertEqual(seen["after"], ["Gras", separator, "Titre", "Titre 2", "Scinder"])
		self.assertEqual(seen["kept"], ["lucide-bold", True, "Bold"], "the rest of an item does not change")

	def test_every_toolbar_of_the_composer_is_named_so(self):
		source = (TOOLBAR / "index.ts").read_text()
		toolbars = dict(re.findall(r"export const (\w+Toolbar): MenuItem\[\] = (named\()?\[", source))
		self.assertEqual(toolbars, {"fullToolbar": "named(", "compactToolbar": "named("})
		self.assertIn("=> readersToolbar(items, __);", source)

	def test_the_reader_sees_what_upstream_writes(self):
		"""The scan itself: the shapes upstream uses are seen, a translated one is not."""
		upstream = """<template>
			<Row label="CC"><b>made</b> {{ changes.length }} <Button aria-label="Attach file" /></Row>
		</template>"""
		self.assertEqual(fixed_words(upstream), ['label="CC"', 'aria-label="Attach file"', "made"])
		ours = """<template>
			<!-- the row's name -->
			<Row :label="__('CC')">{{ __("made {0}", [count]) }}</Row>
		</template>"""
		self.assertEqual(fixed_words(ours), [])
