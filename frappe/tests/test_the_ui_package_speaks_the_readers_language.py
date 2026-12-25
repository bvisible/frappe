# //// Neoffice — added file (no upstream equivalent). The composer and the activity feed of ui/ are shown as they are
# //// by the apps that build on them (Helpdesk): "Discard", "CC", "made 4 changes" were English for every reader.
"""No word of ui/'s composer and activity feed is written outside __()."""

import re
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
