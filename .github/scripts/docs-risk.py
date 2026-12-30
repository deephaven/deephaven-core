#!/usr/bin/env python3
"""Score how risky a docs change is to merge, from its diff alone.

Usage: docs-risk.py MERGE_BASE HEAD [--known-ref REF]

Prints the level on stdout and the reasons on stderr. The levels are:

  barely            Formatting, or a link that still points at the same site.
  low               A link to a site the docs already use, a Deephaven version bump in a code block, a one-letter typo
                    fix, refreshed snapshot output, or a new example with the snapshot generated from it.
  needs-docs-owner  Everything else.

These are rules, not judgment. They cannot tell whether a reworded sentence keeps its meaning, so any edit that they
cannot show to be safe is needs-docs-owner. The pull request's files are only read from git, never checked out or run.
"""
import argparse
import difflib
import hashlib
import json
import re
import subprocess
import sys
from urllib.parse import urlsplit

LEVELS = ["barely", "low", "needs-docs-owner"]
BARELY, LOW, OWNER = range(3)
MAX_FILES = 60

LINK = re.compile(r"(?<!!)\[((?:[^\[\]]|\[[^\[\]]*\])*)\]\(([^()\s]*(?:\([^()\s]*\)[^()\s]*)*)\)")
FENCE = re.compile(r"^[\s>]*(`{3,}|~{3,})(.*)$")
VERSION = re.compile(r"(?i)(deephaven[^\s]{0,60}[\s:=\"'@v]{0,5})(\d+\.\d+(?:\.\d+)?)(?![\d.]*\w)")
SNAPSHOT = re.compile(r"docs/(python|groovy)/snapshots/([0-9a-f]{32})\.json")
UNSAFE_EXAMPLE = re.compile(r"(?i)https?://|password|secret|token|credential|subprocess|os\.system|runtime\b|\.execute\(|delete|rmtree")


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


class Scorer:
    def __init__(self, base, head, known_ref=None):
        self.base, self.head, self.known_ref = base, head, known_ref
        self.level, self.reasons = BARELY, []
        self.new_snapshots, self.used_snapshots = {}, set()

    def add(self, level, path, reason):
        self.level = max(self.level, level)
        self.reasons.append((level, path, reason))

    def count_in_docs(self, text, word=False):
        """How often the docs on the base branch contain this text."""
        cmd = ["git", "grep", "-ohF", *(["-w"] if word else []), "-e", text, *([self.known_ref] if self.known_ref else [])]
        out = subprocess.run([*cmd, "--", "docs/*.md"], capture_output=True, text=True)
        if out.returncode > 1:
            raise RuntimeError(out.stderr)
        return len(out.stdout.splitlines())

    def score(self):
        files = []
        for line in git("diff-tree", "-r", "-z", "--raw", "--no-renames", self.base, self.head).split("\0:"):
            if line.strip("\0"):
                meta, path = line.strip("\0").lstrip(":").split("\0")
                old_mode, new_mode, _, _, status = meta.split()
                files.append((path, status, old_mode, new_mode))
        if not files:
            self.add(OWNER, "(pull request)", "no changed files found")
        if len(files) > MAX_FILES:
            self.add(OWNER, "(pull request)", f"changes {len(files)} files; more than {MAX_FILES} is not scored")
            return
        pages = []
        for path, status, old_mode, new_mode in files:
            snapshot = SNAPSHOT.fullmatch(path)
            if not (snapshot or (path.startswith("docs/") and path.endswith(".md"))):
                self.add(OWNER, path, "is not a docs page or a snapshot")
            elif status == "D":
                self.add(OWNER, path, "is deleted or renamed")
            elif new_mode != "100644" or (status != "A" and old_mode != "100644"):
                self.add(OWNER, path, "is not a regular file, or its mode changed")
            elif snapshot and status == "A":
                self.new_snapshots[path] = json.loads(git("show", f"{self.head}:{path}"))
            elif snapshot:
                self.score_snapshot(path)
            elif status == "A":
                self.add(OWNER, path, "is a new page")
            else:
                pages.append(path)
        for path in pages:
            old, new = (git("show", f"{ref}:{path}").split("\n") for ref in (self.base, self.head))
            self.score_page(path, old, new)
        for path in self.new_snapshots.keys() - self.used_snapshots:
            self.add(OWNER, path, "is a new snapshot that matches no new example")

    # Snapshots

    @staticmethod
    def shape(snapshot):
        def of(obj):
            data = obj.get("data") if isinstance(obj, dict) else None
            return [obj.get("type"), data.get("columns") if isinstance(data, dict) else None] if isinstance(obj, dict) else type(obj).__name__
        return [snapshot.get("file"), {name: of(obj) for name, obj in snapshot.get("objects", {}).items()}]

    def score_snapshot(self, path):
        old, new = (json.loads(git("show", f"{ref}:{path}")) for ref in (self.base, self.head))
        if self.shape(old) == self.shape(new):
            self.add(LOW, path, "refreshed output with the same objects and columns")
        else:
            self.add(OWNER, path, "output has different objects or columns")

    # Pages

    @staticmethod
    def code_lines(lines):
        """For each line, whether it is in a fenced block, fences included."""
        flags, fence = [], None
        for line in lines:
            match = FENCE.match(line)
            if fence is None:
                if match:
                    fence = match[1]
                flags.append(match is not None)
            else:
                flags.append(True)
                if match and match[1][0] == fence[0] and len(match[1]) >= len(fence) and not match[2].strip():
                    fence = None
        return flags

    def score_page(self, path, old, new):
        if any("\0" in line for line in [*old, *new]):
            self.add(OWNER, path, "contains a null character")
            return
        old_code, new_code = self.code_lines(old), self.code_lines(new)
        for op, i1, i2, j1, j2 in difflib.SequenceMatcher(None, old, new, autojunk=False).get_opcodes():
            if op == "equal":
                continue
            where = f"{path}:{j1 + 1}"
            if op == "replace" and i2 - i1 == j2 - j1:
                for i, j in zip(range(i1, i2), range(j1, j2)):
                    if old_code[i] != new_code[j]:
                        self.add(OWNER, f"{path}:{j + 1}", "moves text into or out of a code block")
                    elif old_code[i]:
                        self.score_code(f"{path}:{j + 1}", old[i], new[j])
                    else:
                        self.score_prose(f"{path}:{j + 1}", old[i], new[j])
            elif op == "replace":
                self.add(OWNER, where, "rewrites lines")
            elif op == "delete":
                blank = not any(line.strip() for line in old[i1:i2]) and not any(old_code[i1:i2])
                self.add(BARELY if blank else OWNER, where, "removes blank lines" if blank else "removes text")
            elif not any(line.strip() for line in new[j1:j2]) and not any(new_code[j1:j2]):
                self.add(BARELY, where, "adds blank lines")
            else:
                self.score_insertion(path, new, j1, j2)

    def score_code(self, where, old, new):
        olds, news = VERSION.findall(old), VERSION.findall(new)
        number = lambda found: [tuple(map(int, version.split("."))) for _, version in found]
        same_rest = VERSION.sub(r"\1V", old) == VERSION.sub(r"\1V", new)
        if olds and same_rest and all(a <= b for a, b in zip(number(olds), number(news))):
            self.add(LOW, where, "updates a Deephaven version in a code block")
        else:
            self.add(OWNER, where, "changes a code block")

    @staticmethod
    def plain(line):
        """The words a reader sees: no link targets, backticks, bold, or italics."""
        code = []
        # Set inline code aside, because * and _ are not formatting there.
        line = re.sub(r"`([^`]*)`", lambda m: code.append(m[1]) or f"\0{len(code) - 1}\0", LINK.sub(r"\1", line))
        line = re.sub(r"\*\*(\S(?:.*?\S)?)\*\*", r"\1", line)
        line = re.sub(r"(?<!\w)_(\S(?:.*?\S)?)_(?!\w)", r"\1", line)
        return re.sub(r"\0(\d+)\0", lambda m: code[int(m[1])], line).rstrip()

    def score_prose(self, where, old, new):
        old_links, new_links = LINK.findall(old), LINK.findall(new)
        if self.plain(old) == self.plain(new):
            self.add(BARELY, where, "changes no words")
        elif self.is_typo(old, new):
            self.add(LOW, where, "fixes a one-letter typo")
        elif all(re.fullmatch(r"\s*[-*] " + LINK.pattern + r"\s*", line) for line in (old, new)):
            self.add(LOW, where, "replaces a link in a list of links")
        else:
            self.add(OWNER, where, "changes the wording")
            return
        if len(old_links) == len(new_links):
            for (_, before), (_, after) in zip(old_links, new_links):
                if before != after:
                    self.score_link(where, before, after)
        else:
            for target in {target for _, target in new_links} - {target for _, target in old_links}:
                self.score_link(where, None, target)
            self.add(LOW, where, "adds or removes a link")

    @staticmethod
    def site(target):
        """Who controls a link's target: '' for this site, None for one that is not an ordinary web link."""
        parts = urlsplit(target)
        if not parts.scheme and not parts.netloc:
            return ""
        if parts.scheme not in ("http", "https") or parts.username or not parts.hostname:
            return None
        depth = {"github.com": 1, "raw.githubusercontent.com": 1, "pypi.org": 2}.get(parts.hostname, 0)
        return "/".join([parts.netloc, *[part for part in parts.path.split("/") if part][:depth]])

    def score_link(self, where, before, after):
        site = self.site(after)
        if site is None:
            self.add(OWNER, where, "adds a link that is not an ordinary web link")
        elif before and site and not urlsplit(after).path.strip("/") and urlsplit(before).path.strip("/"):
            self.add(OWNER, where, "replaces a specific page with a site's home page")
        elif before is not None and site == self.site(before):
            self.add(BARELY, where, "updates a link on the same site")
        elif before and self.site(before) and site.endswith("." + self.site(before)):
            self.add(LOW, where, "links to a subdomain of the same site")
        elif site == "" or self.count_in_docs(f"://{site}/"):
            self.add(LOW, where, "links to a site the docs already use")
        else:
            self.add(OWNER, where, f"links to a new site: {site}")

    def is_typo(self, old, new):
        """One letter added, dropped, changed, or swapped, turning a word the docs hardly use into a common one."""
        if re.findall(r"`[^`]*`", old) != re.findall(r"`[^`]*`", new):
            return False
        olds, news = self.plain(old).split(), self.plain(new).split()
        changed = [(a, b) for a, b in zip(olds, news) if a != b]
        if len(olds) != len(news) or not changed:
            return False
        for a, b in changed:
            a_word, b_word = (re.fullmatch(r"(\W*)([a-z]{3,})(\W*)", word) for word in (a, b))
            if not a_word or not b_word or a_word[1] != b_word[1] or a_word[3] != b_word[3]:
                return False
            if not self.one_letter_apart(a_word[2], b_word[2]) or a_word[2][0] != b_word[2][0]:
                return False
            if self.count_in_docs(a_word[2], word=True) > 4 or self.count_in_docs(b_word[2], word=True) < 50:
                return False
        return True

    @staticmethod
    def one_letter_apart(a, b):
        if len(a) == len(b):
            diff = [i for i in range(len(a)) if a[i] != b[i]]
            return len(diff) == 1 or (len(diff) == 2 and diff[1] == diff[0] + 1 and a[diff[0]] == b[diff[1]] and a[diff[1]] == b[diff[0]])
        short, long = sorted((a, b), key=len)
        return len(long) == len(short) + 1 and any(long[:i] + long[i + 1:] == short for i in range(len(long)))

    def score_insertion(self, path, new, j1, j2):
        # A diff can start an inserted block a few lines early or late. Look for the position that holds whole blocks.
        starts = [(j1, j2)]
        a, b = j1, j2
        while a > 0 and new[a - 1] == new[b - 1]:
            a, b = a - 1, b - 1
            starts.append((a, b))
        a, b = j1, j2
        while b < len(new) and new[a] == new[b]:
            a, b = a + 1, b + 1
            starts.append((a, b))
        for a, b in starts:
            used = self.new_examples(path, new[a:b], any(self.code_lines(new[:a])[-1:]) and self.open_fence(new[:a]))
            if used:
                self.used_snapshots |= used
                self.add(LOW, f"{path}:{a + 1}", "adds an example with the snapshot generated from it")
                return
        self.add(OWNER, f"{path}:{j1 + 1}", "adds text, or an example without a matching snapshot")

    @classmethod
    def open_fence(cls, lines):
        """Whether the text ends inside a fenced block."""
        return cls.code_lines([*lines, "x"])[-1]

    def new_examples(self, path, lines, inside):
        """The snapshots of the examples that these lines consist of, or an empty set if they hold anything else."""
        if inside or self.open_fence(lines):
            return set()
        used, block, prose = set(), None, 0
        language = path.split("/")[1]
        for line, is_code in zip(lines, self.code_lines(lines)):
            if not is_code:
                if line.strip():
                    prose += 1
                    # One short line may introduce each example, with no link in it.
                    if not re.fullmatch(r"[A-Z][^\[\]<>]{0,150}:", line) or prose > len(used) + 1:
                        return set()
            elif block is None:
                match = re.fullmatch(r"```(\w+)([^`]*)", line)
                if not match or match[1] != language or "skip-test" in match[2]:
                    return set()
                block = []
            elif re.fullmatch(r"```\s*", line):
                code = "\n".join(block).strip()
                name = hashlib.md5(f"{code}-{language}".encode()).hexdigest()
                snapshot = f"docs/{language}/snapshots/{name}.json"
                found = self.new_snapshots.get(snapshot)
                if not found or f"docs/{language}/{found.get('file')}" != path or UNSAFE_EXAMPLE.search(code):
                    return set()
                used.add(snapshot)
                block = None
            else:
                block.append(line)
        return used if prose <= len(used) else set()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("base")
    parser.add_argument("head")
    parser.add_argument("--known-ref", help="look up existing links and words here, not in the working tree")
    args = parser.parse_args()
    scorer = Scorer(args.base, args.head, args.known_ref)
    try:
        scorer.score()
    except Exception as e:  # An unscored change must never look safe.
        scorer.add(OWNER, "(pull request)", f"could not be scored: {type(e).__name__}")
    for level, path, reason in sorted(scorer.reasons, key=lambda r: -r[0]):
        # Paths come from the pull request, so keep them from adding markup to the job summary.
        print(f"- **{LEVELS[level]}** `{re.sub(r'[^ -_a-~]', '?', path)}` {reason}", file=sys.stderr)
    print(LEVELS[scorer.level])


if __name__ == "__main__":
    main()
