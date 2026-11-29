from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional

import mwparserfromhell
import spacy
from mwparserfromhell.nodes import (
    Comment,
    ExternalLink,
    HTMLEntity,
    Heading,
    Tag,
    Template,
    Text,
    Wikilink,
)


# ============================================================
# Data model
# ============================================================


@dataclass
class HyperlinkCandidate:
    source_page_id: int
    source_title: str
    source_qid: Optional[str]

    # Original hyperlink destination
    target_title: str
    target_page_id: Optional[int]

    # Canonical destination after redirect resolution
    resolved_target_title: Optional[str]
    resolved_target_page_id: Optional[int]

    # QID of the canonical destination
    target_qid: Optional[str]

    # Visible hyperlink text
    anchor_text: str

    paragraph_id: int
    paragraph_text: str

    sentence_id: int
    sentence_text: str

    mention_start: int
    mention_end: int

    sentence_start: int
    sentence_end: int

    revision_id: Optional[int]



# ============================================================
# Wikipedia title normalization
# ============================================================

def normalize_wikipedia_title(title: str | None) -> str | None:
    """
    Normalize a Wikipedia article title/link target.

    Examples:
        'Amsterdam' -> 'Amsterdam'
        'amsterdam' -> 'Amsterdam'
        'Amsterdam#Geschiedenis' -> 'Amsterdam'
        'Amsterdam_(stad)' -> 'Amsterdam (stad)'
        'minister-president_van_Nederland'
            -> 'Minister-president van Nederland'

    Returns None for non-main-namespace links.
    """
    if not title:
        return None

    title = title.strip()

    # Remove fragment.
    title = title.split("#", 1)[0]

    # URL-like underscore normalization.
    title = title.replace("_", " ")

    # Collapse whitespace.
    title = " ".join(title.split())

    if not title:
        return None

    # Explicitly ignore links to other MediaWiki namespaces.
    #
    # We keep colons out of the main namespace. This catches:
    # Category:
    # File:
    # Help:
    # Template:
    # Wikipedia:
    # Portal:
    # etc.
    if ":" in title:
        return None

    # Wikipedia canonicalizes first character capitalization.
    title = title[0].upper() + title[1:]

    # Main page is not useful as an entity relation.
    if title.casefold() == "hoofdpagina":
        return None

    return title


# ============================================================
# Sentence segmentation
# ============================================================

class SentenceSegmenter:
    def __init__(
        self,
        model_name: str = "nl_core_news_sm",
        use_parser: bool = False,
    ):
        """
        Load Dutch spaCy.

        use_parser=False is recommended for large-scale processing.
        It uses the tokenizer + sentencizer and is much faster.
        """
        self.nlp = spacy.load(
            model_name,
            disable=[
                "ner",
                "lemmatizer",
                "tagger",
                "morphologizer",
            ],
        )

        if not use_parser:
            # Remove an existing parser/senter if present.
            if "parser" in self.nlp.pipe_names:
                self.nlp.remove_pipe("parser")

            if "senter" not in self.nlp.pipe_names:
                self.nlp.add_pipe("sentencizer")

    def split(self, text: str):
        """
        Return spaCy Span objects.

        IMPORTANT:
        We do not strip text before this operation because
        spaCy character offsets refer to the original string.
        """
        if not text:
            return []

        doc = self.nlp(text)

        return list(doc.sents)


# ============================================================
# Wikitext rendering with link offsets
# ============================================================

@dataclass
class RenderedLink:
    target_title: str
    anchor_text: str
    start: int
    end: int


class WikitextRenderer:
    """
    Converts a piece of MediaWiki wikitext into approximately
    human-readable text while preserving offsets of internal
    Wikipedia links.

    Example:

        "Hij werd geboren in [[Amsterdam]]."

    becomes:

        text = "Hij werd geboren in Amsterdam."

    and records:

        target_title = "Amsterdam"
        anchor_text = "Amsterdam"
        start = ...
        end = ...
    """

    def __init__(self):
        self.parts: list[str] = []
        self.links: list[RenderedLink] = []

    # --------------------------------------------------------
    # Text helpers
    # --------------------------------------------------------

    @property
    def text(self) -> str:
        return "".join(self.parts)

    def append(self, value: str):
        if value:
            self.parts.append(value)

    @property
    def current_offset(self) -> int:
        return sum(len(x) for x in self.parts)

    # --------------------------------------------------------
    # Recursive node renderer
    # --------------------------------------------------------

    def render(self, node):
        if isinstance(node, Text):
            self.append(str(node))
            return

        if isinstance(node, Comment):
            return

        if isinstance(node, Template):
            # Infoboxes, citation templates, navboxes, etc.
            # are not prose evidence.
            return

        if isinstance(node, Wikilink):
            self._render_wikilink(node)
            return

        if isinstance(node, ExternalLink):
            self._render_external_link(node)
            return

        if isinstance(node, HTMLEntity):
            self.append(str(node))
            return

        if isinstance(node, Heading):
            # Headings are handled separately and should not
            # become sentence evidence.
            return

        if isinstance(node, Tag):
            self._render_tag(node)
            return

        # Generic fallback:
        # Render children when the node exposes them.
        try:
            children = node.nodes
        except AttributeError:
            self.append(str(node))
            return

        for child in children:
            self.render(child)

    # --------------------------------------------------------
    # Wikilink
    # --------------------------------------------------------

    def _render_wikilink(self, node: Wikilink):
        raw_target = str(node.title)

        target_title = normalize_wikipedia_title(raw_target)

        # Visible anchor.
        if node.text is not None:
            anchor_text = str(node.text)
        else:
            anchor_text = raw_target

        # Clean up anchor markup.
        anchor_text = self.clean_visible_text(anchor_text)

        if not anchor_text:
            return

        start = self.current_offset

        self.append(anchor_text)

        end = self.current_offset

        if target_title is not None:
            self.links.append(
                RenderedLink(
                    target_title=target_title,
                    anchor_text=anchor_text,
                    start=start,
                    end=end,
                )
            )

    # --------------------------------------------------------
    # External link
    # --------------------------------------------------------

    def _render_external_link(self, node: ExternalLink):
        """
        External links are not Wikipedia entity links.

        We keep visible link text if it exists, but do not
        generate a relation candidate.
        """
        if node.title is not None:
            self.render(node.title)

    # --------------------------------------------------------
    # HTML tags
    # --------------------------------------------------------

    def _render_tag(self, node: Tag):
        tag_name = (node.tag or "").lower()

        # These elements should not become prose evidence.
        ignored_tags = {
            "ref",
            "references",
            "gallery",
            "math",
            "timeline",
            "nowiki",
            "pre",
            "source",
            "syntaxhighlight",
        }

        if tag_name in ignored_tags:
            return

        # For ordinary formatting tags, preserve visible contents.
        if node.contents is not None:
            self.render(node.contents)

    # --------------------------------------------------------
    # Text cleanup
    # --------------------------------------------------------

    @staticmethod
    def clean_visible_text(text: str) -> str:
        """
        Remove obvious residual markup while preserving readable
        visible text.
        """
        text = text.replace("\u00a0", " ")

        # Collapse whitespace.
        text = re.sub(r"\s+", " ", text)

        return text.strip()

    # --------------------------------------------------------
    # Paragraph rendering
    # --------------------------------------------------------

    def render_wikitext(self, wikitext: str):
        parsed = mwparserfromhell.parse(wikitext)

        for node in parsed.nodes:
            self.render(node)

        return self.text, self.links


# ============================================================
# Paragraph extraction
# ============================================================

def split_wikitext_into_paragraphs(wikitext: str) -> list[str]:
    """
    First-pass paragraph extraction.

    Splits on blank lines while excluding obvious non-prose
    blocks such as headings, tables, lists and template-only
    sections.

    This deliberately operates before mwparserfromhell rendering.
    """

    if not wikitext:
        return []

    # Normalize line endings.
    text = wikitext.replace("\r\n", "\n").replace("\r", "\n")

    # Split on blank lines.
    raw_blocks = re.split(r"\n\s*\n+", text)

    paragraphs: list[str] = []

    for block in raw_blocks:
        block = block.strip()

        if not block:
            continue

        # Headings.
        if re.match(r"^\s*=+\s*.*?\s*=+\s*$", block, re.DOTALL):
            continue

        # Tables.
        if block.startswith("{|") or block.endswith("|}"):
            continue

        # Horizontal rule.
        if re.match(r"^\s*----+\s*$", block):
            continue

        # Gallery.
        if re.match(r"^\s*<gallery\b", block, re.IGNORECASE):
            continue

        # Category declarations.
        if re.match(r"^\s*\[\[Categorie:", block, re.IGNORECASE):
            continue

        # Files/images.
        if re.match(r"^\s*\[\[(Bestand|File):", block, re.IGNORECASE):
            continue

        # Pure template blocks.
        stripped = block.strip()
        if (
            stripped.startswith("{{")
            and stripped.endswith("}}")
        ):
            continue

        # Pure list blocks.
        lines = block.splitlines()

        nonempty_lines = [
            line.strip()
            for line in lines
            if line.strip()
        ]

        if nonempty_lines:
            list_like = all(
                line.startswith(("*", "#", ";", ":"))
                for line in nonempty_lines
            )

            if list_like:
                continue

        paragraphs.append(block)

    return paragraphs


# ============================================================
# Link → sentence mapping
# ============================================================

def find_sentence_for_span(
    link_start: int,
    link_end: int,
    sentences,
):
    """
    Find the sentence containing a link span.
    """
    for sentence_id, sentence in enumerate(sentences):
        if (
            link_start >= sentence.start_char
            and link_end <= sentence.end_char
        ):
            return sentence_id, sentence

    return None, None


# ============================================================
# Main parser
# ============================================================

class WikipediaParser:

    def __init__(
        self,
        sentence_segmenter: SentenceSegmenter,
    ):
        self.sentence_segmenter = sentence_segmenter

    def parse_page(
        self,
        page_id: int,
        title: str,
        wikitext: str,
        source_qid: Optional[str] = None,
        revision_id: Optional[int] = None,
    ) -> list[HyperlinkCandidate]:

        candidates: list[HyperlinkCandidate] = []

        paragraphs = split_wikitext_into_paragraphs(wikitext)

        for paragraph_id, raw_paragraph in enumerate(paragraphs):

            renderer = WikitextRenderer()

            paragraph_text, links = renderer.render_wikitext(
                raw_paragraph
            )

            if not paragraph_text.strip():
                continue

            # Sentence segmentation.
            sentences = self.sentence_segmenter.split(
                paragraph_text
            )

            if not sentences:
                continue

            for link in links:

                sentence_id, sentence = find_sentence_for_span(
                    link.start,
                    link.end,
                    sentences,
                )

                if sentence is None:
                    continue

                # sentence-relative offsets
                mention_start = (
                    link.start - sentence.start_char
                )

                mention_end = (
                    link.end - sentence.start_char
                )

                sentence_text = sentence.text

                candidate = HyperlinkCandidate(
                    source_page_id=page_id,
                    source_title=title,
                    source_qid=source_qid,

                    target_title=link.target_title,
                    target_page_id=None,

                    resolved_target_title=None,
                    resolved_target_page_id=None,

                    target_qid=None,

                    anchor_text=link.anchor_text,

                    paragraph_id=paragraph_id,
                    paragraph_text=paragraph_text,

                    sentence_id=sentence_id,
                    sentence_text=sentence_text,

                    mention_start=mention_start,
                    mention_end=mention_end,

                    sentence_start=sentence.start_char,
                    sentence_end=sentence.end_char,

                    revision_id=revision_id,
                )

                candidates.append(candidate)


        return candidates