---
name: deephaven-docs-review-full
description: >
  Run a complete deephaven-core (Community) documentation review the way a technical-book editor would: a developmental pass (purpose, audience, scope), then accuracy, structure, examples, and style, in an order that keeps one from undoing another, ending in a prioritized editorial report with author queries. **Use this skill when:** someone asks for a "full review," "comprehensive review," or "editorial review" of a doc, asks to "edit this like an O'Reilly editor," asks if a doc "is ready for production," or wants accuracy, structure, and style checked together, for a new doc, a substantially rewritten doc, or a doc PR that touches more than a small, isolated edit. **If the request just says "review" or "check" without saying how deep, use deephaven-docs-help first.** **Do NOT use for:** a single small edit such as a one-line fix or one snippet (use deephaven-core-accuracy-spot-check), working through existing PR or Copilot review comments (use deephaven-docs-address-review-comments), non-documentation code review, Enterprise/deephaven-ent docs, or when only one dimension is requested.
allowed-tools: Read, Grep, Glob, Edit, Skill, Bash(git diff *), Bash(awk *)
---

# Full deephaven-core documentation review

This skill sequences the existing review skills so a full pass always covers every dimension,
and so a later step's edits get re-checked against the earlier steps rather than assumed still
valid. It owns only what no other skill does: the developmental pass, the examples pass, and the
prioritized report. Steps are referred to by name elsewhere (e.g. "the re-verify step"), not by
number, so renumbering here doesn't strand cross-references.

The ordering principle, borrowed from technical-book editing: **a structural problem outranks a
comma.** Work from the biggest questions to the smallest, and weight the report the same way. A
page that doesn't tell the reader what they'll be able to do gains little from perfect backticks.

**Report by default; edit only if asked.** Like `deephaven-doc-structure-review`, this skill
produces one consolidated report unless the user has explicitly asked for fixes to be applied.
"Review this doc" or "run a full review" means report only — nothing below should be read as
license to rewrite the document on its own. If the user does ask for fixes, apply them in the
order below (accuracy, then structure, then examples, then style), since that's the order that
keeps one dimension from undoing another. The developmental pass never edits.

**"Apply the fixes" means fix, not rewrite.** When edits are requested, correct each finding in
place with the smallest change that makes the page right, and keep the page's existing outline,
examples, and title. Findings that call for more than that are recommendations, not edits: report
them and let the author decide. That includes a "needs restructuring" verdict, reordering or
merging sections, replacing an example with a new one, and retitling the page. Two reasons: an
author reviewing a PR can check a targeted fix but not a rewrite, and new or replaced examples
can't be verified without running them. Do the full restructure only if the user explicitly
asks for one ("restructure," "rewrite," "reorganize this page").

The line is between *repairing* what the page has and *replacing* it:

- **Targeted — apply these:** fixing broken code inside an existing example (a syntax error, an
  undefined name, a missing import, a wrong method call);
  adding the one or two lines an existing example needs to do what its own text says (for example, a
  missing cleanup or close call); correcting a wrong sentence, heading term, or code comment;
  deleting a duplicated sentence; moving one misplaced paragraph. A reviewer can check each of
  these against the original in a glance.
- **Rewrite — recommend, don't apply:** replacing an example with a different scenario or data
  source, adding a new example section, reordering or merging sections, retitling, or rewriting
  a section wholesale.

When a fix is targeted, don't defer it just because the example it touches has bigger problems
too; make the repair, and put the bigger change in the report.

**Audit and overhaul fixes are the explicit exception.** When the task is to fix a page from a
docs audit (for example a DOC-1560 page issue) or to overhaul a page, the request covers the whole
page, and the fix-not-rewrite limit above does not apply:

- For audit-driven work, start from the complete list of recorded findings for the page (a standalone
  overhaul of an unaudited page starts from the whole-page review instead). This skill can't read Jira, so
  the caller supplies the list: the page issue's checklist plus any readability or "Found during"
  comments and linked readability issues. If you weren't given it, ask for it before editing; a
  fresh review is not a substitute, because it won't reproduce every recorded minor and readability
  finding.
- Apply every recorded finding, of every severity: wrong, misleading, hard to follow, minor, and
  readability. Verify each finding first, as for any other claim: an audit can be stale or wrong,
  so record a disproved finding as not a problem, with the source, rather than applying it. Don't fix one severity now and leave the rest for a later pass; a page that is
  patched in one place and wrong two paragraphs down still sends readers the wrong way, and every
  later reviewer re-finds the open items.
- Restructure, replace an example, or rewrite a section where the findings cluster or the
  section can't be made clear by patching. Keep every accurate fact. This skill doesn't run
  examples: list each new or changed example as needing a snapshot run (`docs/updateSnapshots`), or
  run it yourself if the caller's environment allows, and fix any failure.
- Keep what is accurate. Full scope means fixing everything that is wrong, unclear, or badly
  organized, not rewording everything. Leave correct sentences, simple lists, accurate bullets and
  notes, needed vocabulary, correct code comments, and TODOs for work you didn't do as the author
  wrote them. Every change should trace to a finding or a verified problem, so a reviewer can see
  why it was made. Don't rename variables, tables, or headings, or reword a correct note into a
  different form, unless a finding calls for it; in the report, give the reason for every change you
  list.
- Keep the terms readers search for. A word the API, its parameters, or its developers use (for
  example "include" for the columns a join adds)
  is how readers find the page and match it to the code. Define such a term where it first
  appears rather than replacing it with a plainer synonym. A term the page itself defines (often in
  italics) stays word for word, even when you correct its
  definition.
- Edit only the pages in scope. When a wrong claim lives on another page, in a reference page
  that a different PR or ticket owns, or in source code such as a docstring, don't edit it there:
  other work may be in flight on that page, and source changes need their own review. List it as
  labeled follow-up work with the file, the wrong text, and the fix.
- Treat the recorded findings as a floor, not the scope. The audit missed things; fix what you
  find while working through the page, in the sibling language's page too unless the caller
  limited the task to one language or file.
- When the edits are done, review the finished page, not the diff: run the accuracy, structure,
  examples, and style steps again over the whole page, fix what they find, and repeat until a round finds
  nothing wrong, misleading, or hard to follow. Apply the minor and style findings from that last
  round too, without starting another round. Then do one adversarial read, assuming problems
  remain, before handing the page to a human or a bot reviewer.

**Reviewing a PR or a set of pages: cover every page with every step.** Before telling anyone a PR is ready, list every doc page the PR changes with `git diff --name-status -M <base>...HEAD -- 'docs/*.md'`, which keeps only Markdown and drops images, scripts, YAML, snapshots, and `sidebar.json`, in both languages. Review the pages marked `A` or `M` and the new path of each rename (`R`). A page the PR deletes (`D`) and the old path of each rename cannot be reviewed as pages: give each its own row with a reason in place of step marks, such as inbound links to the old path and sidebar entries checked. Run the whole sequence below on each page (category identification, developmental pass, accuracy, structure, re-verify when edits were applied, examples, style), including configuration pages, reference pages, and pages the PR only touches lightly: a page that received only an accuracy pass is the one a human reviewer finds walls of text and unlinked operation names on. Put a page-by-step table at the top of the report with a Category column next to each page (its category from `ref-deephaven-doc-categories`, which the directory decides, so fill it in at once) and one column per remaining step. Mark a step cell with a check only once that step has run on that page; until then write `pending`, or a reason such as `not run` or `n/a`, so a missing pass is visible instead of assumed.

## 0. Identify the doc's category

Read `ref-deephaven-doc-categories` and determine which of the four categories this doc is. Carry
that forward — the accuracy, structure, and style skills below all calibrate to it. Not every doc
fits one of the four: check that file's "Pages outside the four categories" section first (the
site's `intro.md` landing page and contributor-facing tooling docs such as `docs/README.md`) —
don't assume the doc or the categorization is broken just because it doesn't fit. For an
out-of-taxonomy page, skip category-specific calibration in every step below but still run every
check; the generic rules that aren't category-conditional still apply.

## 1. Developmental pass (big picture)

Read the whole page once as its target reader (per its category — for a Concept guide, a
developer who knows Python or Groovy basics but not this feature) before checking anything
line by line. Answer, in writing:

- **Purpose:** What will the reader be able to *do* after reading this page? State it in one
  sentence. If you can't, that's the top finding.
- **Key message:** What must the reader walk away with, and is it stated plainly and early? A
  page can be accurate throughout and still never say its main point (e.g. "Deephaven
  parallelizes queries for you; most queries need no changes — the controls below are for the
  exceptions").
- **Mental model:** What model of the system will the reader form from this page, and is it the
  right one? Write down the page's core claims as the reader would summarize them. Hand that
  list to the accuracy step as its first targets: a wrong mental model (a whole category of
  operations classified wrongly) is the most expensive error a page can make, and it's easy to
  miss by checking sentences one at a time.
- **Audience fit:** Concepts used before they're introduced; terms the reader won't know;
  internal jargon; explanations that talk down.
  When the PR edits a Python docstring or Javadoc, apply this check to it as to a page: a source
  docstring is user documentation. Describe observable behavior in plain terms. Cut engine terms
  the reader of that language doesn't use ("initial reference", "reference count", "goes through
  `Table.view`", names of internal attributes), trivia limits no real call will reach, but keep an enforced bound
  and its error condition in plain terms (a refresh interval over about 24.8 days fails
  immediately, so say so rather than quoting 2,147,483,647 ms), and comparisons to the other language's API (a Python docstring doesn't
  compare itself to a Java parameter).
- **Progression:** Does the page open with motivation, build one idea on the last, and close with
  a summary or next step? Would a reader know from the headings alone why to read each section?
- **Scope:** Tangents, implementation notes, or configuration detail that belong on a reference
  page, in a Configuration section, or on another page.

End with a verdict: **ready for technical review**, **needs revision**, or **needs
restructuring**. If it's "needs restructuring," still run the accuracy step in full (wrong claims
matter regardless of structure), but report structure and style findings as patterns with one
or two examples each rather than line by line — line-level edits on text that's about to be
reorganized are wasted effort for the author. In edit mode, the verdict doesn't license a
rewrite: apply the targeted fixes and put the restructuring plan in the report (see **"Apply the
fixes" means fix, not rewrite** above). Audit and overhaul fixes are the exception: restructure as
**Audit and overhaul fixes are the explicit exception** above describes.

This pass is report-only. It doesn't replace `deephaven-doc-structure-review`: that skill checks
specific organizational patterns; this pass asks whether the page is doing the right job at all.

## 2. Accuracy

Invoke `deephaven-core-accuracy-check` on the doc, starting from the core claims the
developmental pass wrote down. Review the whole page, not the diff: unchanged sentences next to an edit are in scope, and the accuracy check builds a claim ledger so coverage is visible. Facts before reorganizing: there's no point building a clean
structure around a wrong claim, and it's easier to verify claims against source while they're
still in their original location and context. Per the report-by-default rule above, this step
reports issues; only apply the fixes it finds if the user asked for edits. Claims the accuracy
check can't verify go into the report's author queries, not into hedged prose.

If a fix is applied and it corrects a shared, substantive claim in the cross-language sibling too
(`deephaven-core-accuracy-check`'s own cross-language-consistency check may have already edited
both files) — track that sibling as a second doc in scope. Run every later step on it as
well (not just structure and style — a structural edit to the sibling needs the re-verify step just
as much as the originally-requested file does), not just the originally-requested file; a sibling
edited by the accuracy pass but never structurally or style-reviewed is exactly the kind of
half-finished pass this skill exists to prevent.

## 3. Structure

Invoke `deephaven-doc-structure-review` as the middle step of this orchestrator — its own
instructions know to skip its standalone full accuracy/style re-run in that case and defer to
this workflow's re-verify and style steps instead, so don't expect or trigger that separately
here. In a report, this step may recommend moving, merging, cutting, reordering, or renaming sections.
When applying fixes, make only the targeted structural fixes allowed under **"Apply the fixes" means
fix, not rewrite** above (for example, delete a duplicate or move one paragraph), and report larger
restructuring instead, unless the user asked for a rewrite or the task is an audit or overhaul fix
(see **Audit and overhaul fixes are the explicit exception** above). Either way, content verified in the accuracy
step can change here, which is why the re-verify step exists.
Note everywhere content was moved, merged, cut, reordered, renamed, **or reworded in place**
(rewritten without changing location) — the re-verify step needs the complete list, since a rewrite that
changes a claim without moving its section would otherwise never reach the spot-check, and a
deleted caveat or a renamed-away section can invalidate an accuracy finding just as easily as a
literal move can.

## 4. Re-verify what structure touched

For every section from the structure step's list, handle it by what happened to it:

- **Moved, merged, or reworded** (surviving prose): re-run `deephaven-core-accuracy-spot-check`
  on it as the middle step of this orchestrator — its own instructions know to skip its local
  style step in that case and defer to this workflow's style step instead, so don't expect or trigger
  that separately here. Run it per its own scope (one paragraph, one snippet, one changed claim),
  not as a single call covering the whole section. If the section contains more than one claim or paragraph, call
  it once per claim/paragraph rather than handing it the whole section at once; a merge can
  combine two previously-separate claims into one that's subtly wrong even though both originals
  were correct individually, and a single oversized spot-check call is exactly the under-checking
  that scope exists to prevent. Escalate to a full `deephaven-core-accuracy-check` re-pass
  whenever any of those spot checks recommends escalating (its own criteria: the claim also
  appears elsewhere in the file, in the cross-language sibling, or is part of an enumerated list)
  — don't restate or narrow that criteria here; defer to the spot check's judgment.
- **Cut** (no surviving text): there's nothing left to hand the spot check — don't force this
  through the bullet above. Instead check whether the cut section contained a caveat, exception,
  or claim that existed *only* there and is now gone entirely from the doc; that's the next
  bullet's job, not a spot-check call.
- **Any caveat, exception, or cross-language distinction that was near content the structure step touched**
  (moved, merged, cut, or renamed): check the rest of the document first for where it may have
  landed or been restated, and flag it as dropped only if you can't find it after that check. If
  you're still not sure after checking, say so explicitly ("possibly dropped, unconfirmed — verify
  against the pre-edit version") rather than stating it as a confirmed finding — a false "this was
  dropped" claim costs a reviewer real time chasing content that's actually still there.
- **Links and anchors**: neither the spot check nor the style step validates that a link's
  *target* still resolves or that a heading's *anchor fragment* is still correct after an edit —
  `deephaven-writing-style` checks link wording and every-mention linking, but not target/anchor
  resolution. A heading rename, section move, merge, or cut can silently break an internal link
  or an anchor fragment (`#some-heading`) even when every claim in the doc remains correct. For
  any section the structure step moved, renamed, merged, or cut (not just moved/renamed): re-check that links
  *within* it still resolve from wherever it ended up (or, if cut, that nothing else in the doc
  still assumes it exists), and search **all** doc pages — not just this doc and its
  cross-language sibling — for links pointing *to* it, since any page in the corpus can link to
  any other (e.g. `conceptual/query-table-configuration.md` links to
  `query-engine/parallelization.md#controlling-concurrency-for-select-update-and-where`, a
  completely unrelated file). This corpus-wide inbound-link scan is mandatory and has no
  substitute — `deephaven-core-accuracy-check`'s own internal-link step only checks links inside
  the document being reviewed, not other pages' inbound links to it, so escalating to it does not
  cover this. If more than a couple of links or anchors were affected, run the corpus-wide scan
  *and* escalate to a full `deephaven-core-accuracy-check` re-pass for the document's own
  within-doc links — the two checks are complementary, not alternatives.

Do not skip this step under time pressure. It's the step that catches the compounding defect a
structural edit introduces into content nobody re-reads afterward.

## 5. Examples

For each code example (the structure review's structure map lists them), check what no other
step does. The accuracy check has verified its API use and claimed behavior against source, but it
doesn't run snippets. The docs snapshotter runs runnable examples when snapshots are regenerated
(`docs/README.md`), so an example edited in this review hasn't been run until then — say so in the
report rather than assuming it works. Blocks marked `syntax` or `skip-test` are never run
(`docs/snapshotter/README.md`), so nothing will validate them later; check those by reading. Then check:

- **Does it illustrate the concept its lead-in names?** An example introduced as "a formula with
  side effects" that has none, or a barrier example where the barrier isn't what makes the output
  correct, teaches the wrong lesson even when it runs. (The accuracy check's **Example-necessity
  check** covers whether the demonstrated API is load-bearing; this asks whether the example is
  the right one for the reader.)
- **Is every major concept shown, not just described?** Flag long conceptual stretches with no
  example, and concepts that would be clearer as a wrong-then-right pair (the unsafe query and its
  corrected form, with both outputs).
- **Does the traced result teach the concept?** The accuracy check has already traced each
  example's data through the code. Reuse those values and judge whether the output visibly shows
  what the lead-in says it will, to this page's reader. Trace an example the accuracy check skipped.
- **Do blocks that share a `test-set` agree on settings?** `docker-config` needs to appear on only one
  block in a set; the other blocks inherit it (`docs/snapshotter/README.md`). Flag a block that names a
  different `docker-config` from the rest of its set, which is an error, but not a block that omits it.
- **Is it executable and tested?** A `syntax` or `skip-test` block where a runnable one would work
  isn't validated by the docs snapshotter; flag it unless the page has a reason.
- **Is it readable in one view?** Short enough to follow, with realistic names, and with comments
  that explain *why* rather than restating the code.
- **Does the page work in order, on a clean machine?** Trace by reading (nothing is executed) each
  path a reader can actually take, top to bottom, as if they pasted each snippet into a fresh
  environment. Treat independent examples (each
  starting from the page's shared setup) and mutually exclusive alternatives as separate paths, and
  when the text tells the reader to insert a fragment into earlier code (inside an earlier `try`
  block, say), apply that instruction before judging the snippet. Track what each snippet creates, closes, or
  rebinds: sessions and connections, tables, threads and listeners, variables, imports. A snippet
  that uses a resource an earlier one closed, or that still expects the previous value or type of a
  name an earlier one rebound, fails for that reader even though each snippet runs alone. Rebinding
  a name is fine when every later use expects the new value. Then list what the steps assume without saying: which
  server or dev server must be running and on which port, how the default server expects the reader
  to log in, and any package, codec, or image the default distribution lacks. Each must be stated
  before the step that needs it and agree everywhere on the page (same port, URL, and login). Check
  the other language's page the same way. (Defaults, failure paths, and version pins are checked
  against source by the accuracy check's **Example robustness** (in its `references/examples.md`).) Blocks marked `syntax` or
  `skip-test` are traced the same way, and a snippet the page presents as a fragment is judged by where the text says it goes.

If the user asked for edits and you change an example's code or its comments, re-verify the
changed example with `deephaven-core-accuracy-spot-check` before moving on, as in the re-verify
step.

Also check each example's framing: a one-sentence lead-in says what it shows, and when the output is not obvious, one sentence after it says what the result demonstrates. An example the reader must decode alone is a finding.

## 6. Style last

Invoke `deephaven-writing-style` over the whole doc (both files, if the accuracy step put a
cross-language sibling in scope). Run it last because both the accuracy fixes and the structural
moves (plus their re-verification) introduce or relocate prose that hasn't had a dedicated style pass yet — running style
first would mean re-doing it. Per the report-by-default rule above, this step reports style
issues; if the user asked for edits to be applied here too, prefer a fix that only changes
formatting, wording style, or phrasing — if a style fix would also change what a sentence
technically claims (not just how it's worded), re-verify that reworded claim against source before
applying it, the same way the accuracy step would have. A style pass is not exempt from being wrong about
facts just because it isn't the accuracy step.

## Applying fixes: the placement gate

When the user asked for edits, every fix — from any step — passes one question before it's
applied: **does this fix belong here, or somewhere else?** A fix that adds a property name, a
default, or a threshold to Concept-guide or Tutorial narrative is usually true and still wrong for
the page; put the detail in a Configuration section or behind a reference link, and make the
narrative sentence correct at its own level of abstraction (see `deephaven-core-accuracy-check`'s
**Placement of configuration detail**). A hedge or caveat that isn't configuration detail (a
version, environment, or platform restriction) stays only if the reader needs it at that point, as
its own sentence; otherwise cut it. This matters most when
working through an external reviewer's comments over several rounds: each individually-correct
caveat passes validation while the page as a whole gets harder to read. After each round, re-read
every section that changed from top to bottom and consolidate what has accumulated. If a
requested fix is correct but belongs elsewhere, say so in the reply rather than applying it
inline.

The gate applies to prose you write yourself, not only to fixes a finding suggested. Before
finishing, read every sentence you added or rewrote and look for asides and caveats of your own:
em-dash or parenthetical qualifications ("— here, the console session's scope"), "which can
take…", "usually," "in most cases," "unless something else…". Keep one only if a reader of that
section would get something wrong without it; otherwise cut it, or move it to where the detail
belongs. A replacement sentence should be no longer or more qualified than it needs to be to be
correct.

Then run `deephaven-core-accuracy-spot-check` on every sentence the fix pass wrote or rewrote,
before the change is pushed. The Accuracy step ran against the page as it was; a
restructure that adds a summary table, a new intro sentence, or a reworded takeaway produces
claims that step never saw. Those are the sentences most likely to overstate, because they
compress several verified sentences into one: a table cell that turns a contract phrased as "never invoked
concurrently with itself" into a resource the contract never names, or a Crash Course sentence
that widens "shared mutable state" to any state at all. Treat the fix pass's own
output as unreviewed content, list each new or changed sentence that makes a claim, and verify
each against source. A review that finishes with "all findings applied" and no spot-check of the
applied text is not finished. This check runs after **Style last**, and the spot-check skill skips
its own style pass when this orchestrator invokes it, so if the spot-check changes any prose, run
the style step's mechanical checks on those lines again before pushing.

When the edits come from a set of review comments rather than from this review, triage
them with `deephaven-docs-address-review-comments` first — it sorts each one into apply,
redirect, decline, or ask before anything changes.

## 7. Report

Include the three hardest-to-read paragraphs on each reviewed page, each with a concrete rewrite (a reader-facing version, not advice). A review that says "wall of text" without showing the rewrite leaves the author to guess what a better paragraph looks like.

Return one review document, prioritized — biggest issue first within every section, not document
order. Note the doc's category at the top so a reviewer can sanity-check severity calls (e.g. an
orphaned aside flagged harder because the doc is a Reference guide). If a cross-language sibling
was pulled into scope by the accuracy step, report on both files.

```
## Page coverage (only when reviewing a PR or a set of pages)
The page-by-step table from "Reviewing a PR or a set of pages": one row per changed page, both
languages, a Category column (the category name, filled in at once), one column per remaining step, a check only for a step that has run and `pending` or a stated reason otherwise. Place it above the
editorial summary. Omit this section for a single page.

## Editorial summary
2–4 sentences: overall assessment, the single biggest issue, and the developmental verdict
(ready for technical review / needs revision / needs restructuring).

## Developmental notes
Numbered, highest impact first. Each: what, where, why it matters to the reader, suggested fix.

## Accuracy
Findings from the accuracy and re-verify steps, highest impact first (a wrong mental model or
misclassified category before a wrong parameter name).

## Structure
Findings from the structure step.

## Examples
Findings from the examples step.

## Style
Patterns with one or two examples each and a count, not one row per instance. Line-level rows
only for findings that aren't part of a pattern.

## Author queries
Questions the review couldn't resolve from source — mostly technical claims that need an SME.
Format: AQ1 [heading, para N or line N]: question

## Release notes and missing docs
Only when the page or PR describes a user-facing code change (a new or changed API, behavior,
configuration property, or breaking change). Reviewing a page's wording never checks these, so
state both answers even when the answer is "no":
- **Release notes:** does the change need a release-notes entry? Say whether the PR carries
  `ReleaseNotesNeeded` or `NoReleaseNotesNeeded` and whether that matches the change. Don't draft
  the entry here; release-notes drafting lives in the `deephaven-release-notes` skill in the
  deephaven.io repo.
- **Missing docs:** search `docs/` for each user-facing change. List any change with no page that
  covers it (a new method with no reference entry, a new property absent from the configuration
  reference), and whether the PR carries `DocumentationNeeded` or `NoDocumentationNeeded`. For
  release-wide gaps, point to `deephaven-documentation-needs-check`.

## Coverage
Factual or behavioral claims in prose, headings, lists, tables, captions, and code comments (the
accuracy check's claim ledger): how many rows, how many were verified against source, and how many
are author queries. Include the ledger table itself, one row per claim, so a reader can see which
sentences were checked. A page with no ledger was not fully reviewed. In edit mode, report the ledger for the finished
page: update it after the edits, so it drops removed claims and includes rewritten ones.

## Strengths
1–3 specific things that work and should be kept, so a revision doesn't remove them.
```

Each finding names the step that surfaced it and its location (heading plus line number). Be
specific: "unclear" isn't a finding — say what is unclear, and to which reader. Don't rewrite
whole sections in the report; show one example of the fix and let the author apply the pattern.
Tone toward the author: collegial and candid.
