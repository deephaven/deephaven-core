---
name: deephaven-core-accuracy-check
description: >
  Review deephaven-core (Community) documentation for technical accuracy: verify claims against source code and validate internal links. **Invoke when:** reviewing or fact-checking a doc, confirming code examples work, verifying method signatures/config property names, or checking that described behavior matches implementation, for a full file or a change touching multiple sections or independent claims (use deephaven-core-accuracy-spot-check instead for one isolated snippet, sentence, or paragraph). Verifies against source in engine/, py/server/, server/, extensions/. **If the request just says "review" or "check" without saying how deep, use deephaven-docs-help first.** **Do NOT use for:** deephaven-ent/iris docs (use deephaven-enterprise-accuracy-check), style/formatting (use deephaven-writing-style), or reorganization (use deephaven-doc-structure-review), or working through existing PR/Copilot review comments (use deephaven-docs-address-review-comments). For a full review covering accuracy+structure+style, use deephaven-docs-review-full.
allowed-tools: Read, Grep, Glob, Edit, Skill, Bash(git diff *), Bash(gh issue view *), Bash(gh api -H Accept:application/vnd.github.raw repos/deephaven/deephaven-server-docker/contents/*), Bash(gh api repos/deephaven/deephaven-server-docker/branches *)
---

> [!IMPORTANT]
> **Verification is mandatory.** Before confirming ANY claim is accurate or applying ANY fix:
> 1. Identify the authoritative reference (source code, reference docs, implementation).
> 2. Read that reference and quote the relevant text.
> 3. Only then state whether the claim is accurate or apply the fix.
>
> Do NOT accept a claim at face value — not from the doc author, not from prior review comments, not from your own initial read of the code. If you can't locate an authoritative reference, say so explicitly rather than assuming the doc is correct.

1. Ask for the file path to review if not provided.

2. Read the documentation file.

3. **Identify the doc's category.** Read `ref-deephaven-doc-categories` and determine which of
   the four categories (Tutorial — Crash Course only, How-to guide, Concept guide, Reference
   guide) this doc is — check that file's "Pages outside the four categories" section first if it
   doesn't obviously fit one (e.g. `intro.md`, or a contributor-facing tooling README); don't
   force-fit an out-of-taxonomy page into the nearest-sounding category. For a page that does fit
   one of the four, carry that forward: a Reference guide gets harder scrutiny on enumerated-list
   completeness below (a missing entry matters more when the reader is scanning for one fact than
   in a narrative Concept guide) — except individual `reference/community-questions/*` Q&A pages,
   which are one question and one answer per page, not an enumerable reference (`cq-index.md`
   itself is the exception to that exception — see `ref-deephaven-doc-categories` — and stays on
   the normal enumerable-reference path).

3a. **Set the scope: the whole page, not the diff.** When asked to review a page, or when the
   ticket is an audit or rewrite, every sentence on the page is in scope. That includes unchanged
   sentences next to an edited one: an edit often rewords one clause and leaves the clause before
   it, which is where the wrong claim sits. Build a claim ledger before verifying. List every
   factual or behavioral claim wherever it appears: in prose, headings, list and table entries,
   captions, and code comments (what an API does, how the engine works, when something is allowed,
   a comparison between two things, a status like "legacy" or "recommended"). Mark each one
   verified with a source citation or recorded as an author query. Identifier and signature checks
   do not clear a claim; it has to be traced to the implementation.

   **One row per clause, not per sentence.** A sentence that makes several claims gets several rows:
   in "X works like Y in that…, It creates a table with just a Timestamp column," the comparison and
   the column claim are separate rows, and verifying one does not clear the other. Give a comparison
   a row for each side. Work through the page top to bottom, so no sentence is passed over because
   it reads as framing.

   **Show the ledger in the report** as a table with one row per claim: location, a few words of
   the claim, verdict (verified, wrong, or author query), and the source checked. A reader should be
   able to see which sentences were checked and which were not. State the row count and the number
   of unverified claims above the table.

   A claim with nothing in source to check it against — marketing ("industry-leading"), a statement
   of the company's goals, or a judgment such as "easiest" or "fastest" — is never "verified". Record it as an
   author query so a human decides whether it stays.

4. **Technical accuracy review:**
   - **For EVERY code snippet**, search the source code FIRST. Never write or "correct" an example from memory.
     - Engine/server code: `engine/`, `server/`, `extensions/`
     - Python API: `py/server/deephaven/`, `py/client/pydeephaven/`
     - Python scripting integration: `Integrations/src/main/java/io/deephaven/integrations/python/`
     - Groovy scripting integration: `engine/table/src/main/java/io/deephaven/engine/util/GroovyDeephavenSession.java`, `server/src/main/java/io/deephaven/server/console/groovy/`
   - Search the source to verify method signatures, parameters, and return types — don't infer them from the doc's own prose.
   - Check that code examples use correct, current syntax and API calls.
   - Verify that described behavior matches the actual implementation, not just what sounds plausible.
   - **For service/component names**, search `server/src/main/java/io/deephaven/server/` for the exact `*ServiceGrpcImpl` class name — don't guess between similarly named alternatives.
   - For configuration properties, search `Configuration/src/main/java/io/deephaven/configuration/` and `props/**/src/main/resources/*.prop` (e.g. `props/configs/src/main/resources/dh-defaults.prop`, `props/test-configs/src/main/resources/dh-tests.prop`) for actual property names — never invent one. Verifying a property name is not the same as recommending that the doc name it: see **Placement of configuration detail** below before proposing to add a property name, default, or threshold anywhere.
   - For gRPC/proto examples, verify against `proto/proto-backplane-grpc/src/main/proto/deephaven_core/proto/`.
   - If you cannot find the source to verify a snippet, flag it: "⚠️ Could not verify: [snippet]"

   **Shell scripts, CLI, and configuration:**
   - Launch scripts are generated by Gradle's CreateStartScripts; verify against `server/jetty-app/build.gradle` for launcher names and `buildSrc/src/main/resources/unixStartScript.txt` for the template — there is no repo-root `bin/` directory.
   - Verify environment variable names by searching the startup script templates — do NOT assume variable names.
   - Check CLI flags/arguments against actual Gradle task configurations.
   - Verify file paths exist in the repository structure.

   **Docker and deployment:**
   - **Published images come from another repo.** The `ghcr.io/deephaven/*` images readers pull (`server`, `server-slim`, `server-all-ai`, and the rest) are built from [deephaven/deephaven-server-docker](https://github.com/deephaven/deephaven-server-docker), not from this repo's `docker/` directory, which builds local and CI images and can differ. For any claim about what a published image contains — installed Python packages and versions, default properties, environment variables, JVM options — the source is that repo: the Dockerfile and property files under the image's `contexts/` directory. Read a file from the release branch that matches the image tag, not the default branch, which can hold unreleased changes: `gh api -H Accept:application/vnd.github.raw "repos/deephaven/deephaven-server-docker/contents/<path>?ref=release/v<version>"` (for example `contexts/<image>/Dockerfile` with `ref=release/v42.6` for `:42.6`; for `:latest`, use the newest `release/v*` branch, which `gh api repos/deephaven/deephaven-server-docker/branches --paginate -q '.[].name'` lists). If you can't read it, ask the caller to fetch the file or record an author query; don't cite `docker/` as evidence about a published image. A setting can come from a property file rather than an environment variable, so check every file the image copies in before calling a claim wrong.
   - Image names and tags are declared in Compose files (e.g., `containers/python/base/docker-compose.yml`) and external build-image mappings in `docker/registry/*/gradle.properties` — see `docker/README.md` for the registry structure. Do NOT rely solely on Dockerfiles for image names.
   - Check docker-compose examples against real compose files in the repository.
   - Verify port numbers, volume mounts, and network configurations.

   > [!CAUTION]
   > **Stay in scope.** This skill checks accuracy and links ONLY. Do not comment on:
   > - Prose style (backticks, capitalization, em dashes, link wording)
   > - Document structure (heading order, topic flow, which section a topic belongs in)
   > - Tone or voice
   > 
   > Those are `deephaven-writing-style` and `deephaven-doc-structure-review` concerns. If you catch yourself writing "consider capitalizing..." or "the link format differs...", stop — that's out of scope.
   >
   > One exception: **where your own fix goes** is in scope. When a correct fix would put configuration detail into narrative prose, name the destination (Configuration section or reference link) as part of the finding — see **Placement of configuration detail** and the **Placement gate** under "Before applying any fixes." That is part of making the fix accurate, not a structure review. Broader placement problems (a section in the wrong spot, content that belongs on another page) still go to `deephaven-doc-structure-review`.

   **Reference files (part of this step).** Some step 4 rules live in `references/` so this file
   stays readable. They are not optional. Before checking claims, decide which files the page
   needs and read them in full:

   | File | Read it when the page... |
   |---|---|
   | `references/engine-semantics.md` | describes refreshing, ticking, or blink tables; the update graph, locks, or threads; listeners; formulas (`select`, `update`, `view`, `where`); `ii`; parallelism; snapshots; `update_by`, aggregations, or joins on refreshing tables; `transform` callbacks; says data is copied, materialized, or accessed directly (for example `to_pandas` or `to_numpy`); or paraphrases any method's documented guarantee ("always", "never", "guarantees", "thread-safe", "in order") |
   | `references/examples.md` | has any code block |
   | `references/types-and-numbers.md` | names data types, null or NaN handling, conversions, file formats, or Python properties, or states a specific number |

   If you are unsure whether a file applies, read it. Name the files you read at the top of the
   report, and for each file you skipped, say why in one phrase.

   **Common accuracy pitfalls to check specifically:**
   - **Mandatory claims ("must", "required", "necessary"):** When a doc says users "must" do something, verify that's actually true. Claims like "this is required for X to work" are often overstated — the engine may handle it automatically. Check what happens if the user omits the supposedly required step, under the conditions the doc's readers actually run in (usually a console script session). If the engine does it for them there, the "must" is wrong. The reverse mistake is just as costly: don't strike a "must" because the engine handles the step in *some* code path — confirm it's handled in the reader's path, and if the doc has a runnable example, run the snapshotter on the changed example before concluding.
   - **Absolute statements:** Are comments like "this won't produce X" actually warnings? (Parallelism makes ordering non-deterministic, but serial execution can still produce sequential results.)
   - **Classifications are absolutes in disguise:** A heading, table, or list that sorts operations into categories — "What gets parallelized" / "What does not get parallelized," "supported" / "unsupported," "incremental" / "recomputed" — makes a universal claim about every member without using the words "all," "never," or "only," so the absolute-statement and self-contradiction checks don't fire on it. Treat every row of such a classification as an absolute claim: verify each member against source *under every evaluation mode it can run in* (initialization vs. update, eager vs. deferred, static vs. refreshing), and check that the dividing line itself is the one the engine draws rather than one inferred from an API's name or a single code path.
   - **Variant matrix for behavior claims:** A sentence that says what a consumer receives or observes (callbacks, snapshots, deltas, ordering, timing, errors, conversion results) is usually true for some variants and false for others, and a rewrite creates a new claim with variants of its own. Before accepting one, list the variants the source distinguishes: table kind (refreshing, blink, append-only, add-only, static), size (one task or split into many, one snapshot round or several), scope (within one column or between columns, first update or later updates, initialization or ongoing updates), input type and how the column is stored (primitive numeric, `char`, Boolean, `String`, `Instant` or `ZonedDateTime`, primitive-backed or object-backed, array or vector), relationship (the row itself, its descendants, its ancestors, rows already joined), the layer that sets the value (a server default vs. what a client such as `dh.TreeTable` sends; a `.prop` file vs. a system property in `START_OPTS`), and success or failure path. For a claim about which rows a tree, rollup, filter, or join keeps, hides, or updates, test a row two levels away (an orphan's descendants, a non-matching ancestor of a match) and a row that already exists when the joined or refreshed table changes. Before stating a default, find every caller that passes an explicit value: a server default that the shipped client always overrides is not the reader's default. Test the sentence against each variant by reading the dispatching code, not the common case. A property that batches, splits, or coalesces is not a rate limit or an ordering guarantee until the source shows it bounds delivery or order. When a variant breaks the sentence, prefer restating it at a level that holds for every variant over adding one caveat per variant (see **Placement of configuration detail** and the placement gate in step 7). Re-run this on every sentence rewritten during a fix pass. This is the per-claim form of **Classifications are absolutes in disguise**, for sentences that aren't classifications.
   - **"Unexplained" is not "unsupported":** When a claim looks unsupported — because the page never explains it, or because a reviewer calls it unsupported — search the source for its basis (javadoc contracts, the implementing method) before recommending removal. If the source supports it, the claim stays; at most, add a plain-language reason. Deleting a true, load-bearing statement because its mechanism isn't on the page is a defect in the review, not a fix. Only recommend removal when you've looked and the source doesn't back the claim, and say where you looked.
   - **Prescriptive rows claim sufficiency:** A table, list, or summary that maps a situation to a remedy — a quick-reference "Scenario → Solution" table, a "Choosing an approach" section, a "Use X when…" takeaway — asserts that the remedy is *enough* for that situation, not just that the syntax is valid. Verify every row against the remedy's documented contract, not the scenario's name: `with_serial` promises that an expression "will never be invoked concurrently with itself" and that its rows are evaluated in row-set order, but nothing about other columns, so a row prescribing it alone for a shared counter, file, or non-thread-safe library is wrong whenever more than one column can touch that resource (that also takes barriers or implicit barriers). These summary sections are the most-read part of a page and restate the body in compressed form, which is exactly where a qualification the body gets right ("you often need both") drops out. Check them as claims in their own right — a sweep that finds the body correct and reports "the quick reference repeats nothing that is wrong" without checking each row against the contract hasn't checked them.
   - **How-it-works and comparison sentences:** A sentence of the form "X works similarly to Y in that…", "under the hood Deephaven does Z," or "this is faster because…" makes two claims, one about each side, and neither is checked by confirming the names exist. Read the implementation of both sides.
   - **Restrictions: derive the full condition from the check that enforces it.** For "only works on X" and "can't be used with Y," find the validator or guard and state its whole condition, including every table type it applies to or exempts. Walk every branch and early return in that check, not only the main condition: a return that skips the check for some tables or attributes is part of the condition, and the doc has to state it. A paraphrase that sounds right usually drops one dimension, or states the default behavior as unconditional when a configuration property can turn the check off. Say "by default" and name the override when one exists. Name the exact collection the check reads, not a paraphrase: `RollupTableImpl` rejects filters on `AggregationPairs` input names only, so "columns an aggregation reads" is wrong, because a weight column passes. Replace "inputs," "dependencies," "only," and "always" in a restriction with the validator's own term.
   - **Read the implementing method to its last line before writing a behavior sentence.** For any sentence about what a method returns, converts, skips, defaults to, or guarantees, open the method and read to the end. List every early return, `else` or `except` fallback, and option-dependent step. For each input the sentence covers, ask the five questions that were missed in review: a null paired with a NaN or infinite value; the `false` setting of a boolean option; a negative or zero size; a configuration that skips a check (an explicit mapping, a non-empty `cols`); and a second property the same check also requires (for example, component type). Qualify the sentence by the branch, or state only what holds on every branch. A "default in the signature" is not "optional": check whether a call that uses it raises.
   - **Counterexamples live on other pages:** For a thesis or universal claim ("queries are indifferent to static or streaming data," "works on real-time tables," "the native plotting library"), search the corpus for a restriction before accepting it: the reference pages for that operation family, restriction tables such as `special-variables.md`, and status notes such as "no longer under active development." The self-contradiction check below covers only the same paragraph; this one covers the whole docs tree. When a rule is stated on more than one page, the pages must agree: grep the corpus for its key terms and use the other pages as evidence. If one outside the requested scope disagrees, list it as follow-up work, clearly labeled, and don't report it as a finding against the page under review.
   - **Changed sentences against the sentences they replaced:** When reviewing a diff or a fix pass, compare each rewritten claim with the old wording and verify the new one against source. A rewrite for readability can quietly narrow, widen, or invert a fact (an unconditional "throws" that is true only for one default; "all" replacing "some"). The new sentence must be at least as accurate as the old one.
   - **Broad quantifiers against source:** "all," "every," "only," "never," "always," "any," "the inverse of," and "follows X's rules" each claim the whole set. Verify them against the implementation, not just against the page's own text (the self-contradiction check below covers that). Most need narrowing to exactly the cases the source supports, or an explicit, complete list taken from the source (no trailing "…").
   - **Current recommendations:** When a page tells readers which tool or API to use, check it is the one the project currently recommends and that product names are current. For example, a Python plotting page should point to Deephaven Express (`deephaven.plot.express`) rather than present only the built-in plotting API, which is no longer under active development. Search the docs tree and the source for "legacy," "no longer under active development," and "use X instead" before accepting a recommendation.
   - **Docstrings and Javadoc can be stale:** They are evidence, not the final word. When a docstring or Javadoc disagrees with the implementation and the tests that exercise it, trust the implementation and tests, and say which you checked. A docstring can keep calling an option unsupported long after the engine implemented it and tests exercised it. Report the stale docstring as follow-up work on the source, not as a finding against the page.
   - **When the source doesn't settle a claim, say what to run:** If reading the implementation leaves the behavior ambiguous and no test covers the exact case the page describes, don't reason your way to a verdict. Mark the claim unverified, and give the smallest example that would settle it and what each outcome would mean, so the caller can run it through the snapshotter. Tests often cover only the common form of an API, so a claim about a less common form may have no test behind it either way.
   - **Diagrams, flowcharts, and screenshots are claims:** Every label, branch, and arrow in an image asserts something. For an SVG, read its `<text>` elements and render it to follow the arrows; for a raster image, look at it. Check each branch and label against the page's prose and the source: a decision chart can be accurate branch by branch yet omit an option the page teaches. Note when one image is shared by several pages, because a fix changes all of them.
   - **TODOs and issue links describe work that may be stale:** A TODO comment or a link to an issue claims that the work is still open and that the issue describes it. Check the issue's state (`gh issue view <number> -R <owner>/<repo>`). If you can't read the issue, record an author query asking for its state rather than assuming it is open. An issue can be closed, sometimes in a bulk cleanup, without the work being done. When that happens, report it so the TODO can point to a live ticket; don't delete a TODO for work that was never done.
   - **Repo scope:** Flag any feature described as available in deephaven-core if it's actually Enterprise-only (Persistent Query lifecycle, Controller/Worker/Dispatcher model, kv store/etcd config) — those live in deephaven-ent, not here.
   - **Duplicate claim propagation:** A wrong claim is rarely stated only once. When you find and correct one, grep the whole file — and its cross-language sibling, the concept guide, the reference page, the Python docstring, and the Javadoc of the same method, its overloads, and its implementing class (`TableOperations`, `DynamicWhereFilter`, and the `where_in` docstring all carried one "only when" claim) — for every other place asserting the same fact. When one root cause appears on sibling operations (`wavgBy` and `wsumBy`), check every sibling, and correct every copy in one push or list the copies left and why. Places to look: quick-reference tables, "operation pattern" summaries, cheat-sheet bullets, a one-line callout that restates the prose above it in different words, or an inline comment inside a fenced code block that gives the same (now-outdated) rationale for a line of code. Code comments are prose too, and are easy to forget precisely because they read as "just code" — treat them as a first-class sweep target, not an afterthought. The same wrong claim two screens below the paragraph you just fixed is a near-certainty, not a hypothetical; leaving it is what turns one review round into three.
   - **Self-contradiction radius:** After writing or reviewing any absolute claim ("all", "every", "only", "always", "never", "produces X"), scan the rest of its paragraph and section for an exception the doc's own text already names — e.g., asserting "transformations preserve refreshing behavior" right before describing `snapshot`, which deliberately returns a static result. An absolute claim sitting next to its own counterexample is a defect even when each sentence is individually defensible in isolation.
   - **Exhaustive path enumeration:** For any "N implementation paths/categories" framing (formula compilation routes, parallelization mechanisms, RowSet/ColumnSource sharing rules), don't just verify the N items listed — independently derive the complete set from source (every branch of the dispatching method, every distinct code path) and confirm N is actually the right count, *and* that each item's own description holds under its real conditions rather than in only the common case. Don't round a conditional off to "always" or "never" from a single read of the code. Case in point: a claim about which code path in `DhFormulaColumn` compiles a Java class for a vectorizable Python UDF went through four rounds of review on this exact bullet, each fix removing one inaccuracy the previous fix had missed and, at least once, introducing a new one in the process — as of the fourth round it still isn't clear the claim is fully correct, only that three earlier versions of it were each independently wrong. (Deliberately not restating any version of that claim here, "final" or otherwise — see this bullet's own edit history if you want it, and verify it fresh yourself rather than inheriting anyone else's confidence.) Treat four-plus rounds as the realistic cost of exhaustive verification on a deeply-branching method, not an outlier, and don't treat your own correction as the end of the check — it needs the same skepticism you'd apply to the claim it replaced.
   - **Placement of configuration detail:** An accuracy finding about a threshold, default, or tunable behavior has two parts — *what is true* (this skill's job) and *where the precise detail belongs* (not necessarily the sentence that was flagged). In a **Concept guide** (and a Tutorial), keep property names, defaults, and thresholds out of the narrative: rewrite the sentence at the level of abstraction the section is working at ("once the table is large enough to be worth splitting," "the engine assumes formulas are stateless by default") and put the exact property and value in one Configuration section at the end of the page, or link to the configuration reference (`docs/{python,groovy}/conceptual/query-table-configuration.md`) instead. A parenthetical `(QueryTable.someProperty, default N)` dropped mid-explanation is the tell — Chip Kent's review of the parallelization guide called this "configuration injection": it breaks the reader's train of thought and scatters the values where nobody can find them. Reference guides and configuration pages are the opposite case — there, the property name and default *are* the content. When a fix would add configuration detail to narrative prose, report the finding with the proposed destination (Configuration section or reference link) instead of the inline edit.
   - **Moved content is still in scope:** When a diff relocates a paragraph (deleted from one spot, added back verbatim elsewhere) rather than editing its wording, that text is touched by this PR and its factual claims are fair game for re-verification — a claim that was correct in its original context can go stale once moved (an internal link or cross-reference that no longer resolves after the move, a claim that depended on context — a preceding definition, a nearby caveat — that didn't move with it). Don't skip re-checking it just because the words themselves didn't change. (Whether a positional reference like "as shown above" still reads correctly after the move is `deephaven-doc-structure-review`'s concern, not this skill's; style implications are `deephaven-writing-style`'s.)

   - Flag any outdated or incorrect information.

   Style, prose, and page-structure concerns are out of scope — see the CAUTION box above.

4a. **Cross-language consistency check (mandatory when a sibling exists):**
   - If reviewing `docs/python/.../X.md`, **immediately check** whether `docs/groovy/.../X.md` exists (or vice versa).
   - If a sibling exists, diff substantive claims between them:
     - Numeric thresholds, "cannot be used with..." restrictions
     - Enumerated lists ("N ways this works," "these methods are supported")
     - Mandatory claims ("must", "required") — if one says users must do X and the other doesn't, investigate
   - Flag any divergence that isn't explained by an actual language-level API difference.
   - Verify each language's claims independently against that language's own source — don't assume a claim confirmed in Python also holds for Groovy.
   - **When fixing a shared claim, fix both siblings in the same pass.** Don't fix Python and leave Groovy broken for later.

   **Completeness check (for docs that enumerate a fixed set of things):** When a doc lists mechanisms, config properties, or methods ("Deephaven parallelizes in N ways," a table of filter functions, etc.), independently derive the exhaustive list from source (grep for all static factory methods on the relevant class, all properties in the config file, all mechanisms documented in the related conceptual doc) and diff it against what the doc actually lists. Flag missing entries, not just wrong ones — an omission that leaves out a real, user-relevant capability is as much a defect as a false claim.

5. **Internal link review:**
   - Identify methods, classes, or concepts mentioned without links.
   - Suggest links to appropriate reference pages in `docs/{python,groovy}/reference/`.
   - Check that existing links are valid and point to the correct pages.
   - **Before suggesting any new link:** confirm the target file actually exists in the repo (search/list the directory for it) rather than assuming a path is correct by pattern-matching similar pages.
   - **Related documentation upkeep (when the page has the section):** prune and complete the list against the page body. (a) Remove or fix entries whose target no longer exists, was renamed or moved, or points at a page that no longer covers the topic. (b) Remove entries for methods the page no longer uses. (c) Add entries for methods the page now uses that aren't listed, and for any concept guide, how-to, or reference page the body relies on. (d) Check the API-docs entries are language-correct — Pydoc only on Python pages, Javadoc only on Groovy pages — and that each API link resolves to the named class or method. A Javadoc entry on a Python page is valid only if no Pydoc exists for that API: search `py/server/deephaven/` (and the Pydoc index) for a wrapper before accepting it, and flag the entry if one exists. Don't re-check the section's order, bullet punctuation, or whether it must exist; those are `deephaven-writing-style`'s.
   - Whether a "Related documentation" section exists at all is `deephaven-writing-style`'s Page-structure rule, not this step's — don't duplicate that check here even though it's link-shaped.

6. Report findings organized by category with specific suggestions for fixes, followed by the
   claim ledger table from step 3a.

7. **Before applying any fixes:**
   - For each fix, show the reference source (quoted, briefly) that confirms it's correct.
   - For any link additions, show what confirmed the target file's existence.
   - Do NOT batch fixes without verification — verify each one individually, even under time pressure.
   - **Placement gate — does this fix belong here?** A fix can be verified-true and still make the doc worse. Before applying one, check whether it adds a property name or default, a hedge ("in some cases," "depending on configuration"), a parenthetical caveat, or an exception clause to narrative prose. If it does, ask whether a reader of *this section* needs that detail to follow the idea, or whether it belongs in a Configuration section, a reference page, or a link (see **Placement of configuration detail**). Prefer making the sentence correct at a *lower* resolution over making it precise at a higher one. This matters most when working through an external reviewer's comments (e.g. a Copilot review loop): that loop rewards each locally-correct caveat, and ten rounds of individually-true caveats produce a concept guide nobody can read. After each round of fixes, re-read the whole section — not just the flagged lines — and consolidate if caveats, hedges, or repeated pointers to the same setting have accumulated. If a requested fix is correct but structurally wrong, say so and propose where it should go rather than applying it inline.
   - **Author queries instead of hedges:** If you can't verify a claim and can't resolve it from source, don't soften the sentence with a hedge to make it defensible. Record it as an author query — `AQ1 [heading, para N]: question` — so a human SME resolves it and the prose stays direct.

8. **Completeness sweep — do this before considering the review finished, not just once at the start:** For every issue you found — whether you applied the fix or only reported it (a review-only pass has just as much to sweep as one that edits the file) — re-grep the file and its cross-language sibling for the same claim, number, or pattern restated elsewhere (see **Duplicate claim propagation** above). A review that flags an issue in prose but misses the same issue in a table five lines away, or catches it in Python but not Groovy, isn't finished — it just guarantees the next review round finds the leftover. Only report the review as complete once this sweep turns up nothing new for every finding, applied or proposed. If you're reviewing in response to an external reviewer's comments (e.g., a bot leaving PR review comments), triage them first with `deephaven-docs-address-review-comments`. For each comment triaged as a real defect ("apply"), assume the same defect appears elsewhere in the file even if only one location was flagged, and check before moving on — don't wait for a follow-up comment to tell you. Don't sweep for, or propagate, a suggestion that was redirected or declined: spreading a misplaced caveat to every similar sentence is how a review loop degrades a page.

**Quick verification checklist:**
Items tagged (engine), (examples), or (types) come from the matching file in `references/`.
If the page needed that file, read it before ticking the item.
- [ ] Cross-language sibling checked (if `docs/python/.../X.md`, check if `docs/groovy/.../X.md` exists)
- [ ] Every "must"/"required"/"necessary" claim verified — does the engine actually require it, or does it handle it automatically?
- [ ] Every method/function name verified against source
- [ ] Every parameter name and type verified
- [ ] Every import statement verified against actual package structure
- [ ] (engine) Every size threshold describes the rows the operation processes (initialization vs. update, per filter), not the table's size
- [ ] Every configuration property verified
- [ ] Every script path and variable name verified
- [ ] Every CLI command verified against actual scripts
- [ ] Every internal link target file exists
- [ ] Every external link flagged for manual verification
- [ ] Every absolute/universal claim checked against the rest of its own paragraph and section for a self-contradicting exception already in the text
- [ ] Every corrected or proposed-but-not-yet-applied claim re-searched for duplicate occurrences — tables, cheat sheets, summaries, and code comments inside fenced blocks — in the cross-language sibling too, where one exists
- [ ] Every enumerated "N categories/paths" list independently re-derived from source, not just spot-checked against what's listed
- [ ] (examples) Every runtime-behavior example (ordering, parallelism, timing) traced against the actual execution path, not assumed from the general feature description
- [ ] (engine) Every paraphrase of a method's documented contract checked word-by-word against the source's exact guarantee, including prose written earlier in this same review that wasn't re-verified when the review moved on
- [ ] (examples) Every worked example demonstrating "you need X" checked for whether X is actually load-bearing, given every other mechanism already active in that example
- [ ] Every classification (supported/unsupported, parallelized/not parallelized, incremental/recomputed) verified member-by-member under every evaluation mode, including deferred evaluation on the reader's thread
- [ ] Every prescriptive row (quick-reference Scenario → Solution tables, "Choosing an approach," "Use X when…" takeaways) checked for whether the remedy's documented contract is actually sufficient for that scenario
- [ ] Every proposed fix that adds a property name, default, or threshold to Concept-guide or Tutorial narrative redirected to a Configuration section or reference link instead; a non-configuration caveat the reader needs at that point kept as its own sentence, and any other caveat cut
- [ ] Claim ledger built for the whole page (unchanged sentences next to edits included), each entry verified with a citation or recorded as an author query, with its size reported
- [ ] Every "X works like Y" or "under the hood" sentence verified against the implementation of both sides
- [ ] Every restriction ("only," "can't") traced to the check that enforces it, and its full condition stated
- [ ] (examples) Every API called in an example checked for deprecation, in the sibling language's page too unless the request limits the scope
- [ ] (examples) Every Deephaven class, constructor, method, and field an example imports or calls checked for a `public` declaration in source; any non-public use (Groovy included) replaced with public API or the example ended or removed, never kept with a warning
- [ ] Every sentence describing what a consumer receives or observes tested against each variant the source distinguishes (table kind, size, scope, input type, success or failure), including every sentence rewritten during a fix pass
- [ ] (examples) Every runnable example checked for default-environment fit (authentication, ports, architecture, supported versions), version pins against newer releases, failure and Ctrl+C cleanup paths, unlocked shared state, and whether the code does what the prose says
- [ ] (examples) Every sentence that introduces or follows a code block compared with what the block does
- [ ] Every broad quantifier ("all," "every," "only," "inverse," "follows X's rules") verified against source and narrowed or enumerated where needed
- [ ] Every "use X" recommendation checked against what the project currently recommends
- [ ] Every universal or thesis claim searched for counterexamples across the docs tree, and every other page stating the same rule compared, with disagreeing pages outside the requested scope listed as labeled follow-up
- [ ] (examples) Every example's data traced through the code to confirm it shows what the prose says
- [ ] Every claim about a published Docker image checked against deephaven/deephaven-server-docker, not this repo's `docker/`
- [ ] Every docstring or Javadoc used as evidence cross-checked against the implementation and its tests
- [ ] Every claim the source couldn't settle marked unverified, with the example that would settle it
- [ ] Every diagram, flowchart, and screenshot checked label by label and branch by branch
- [ ] Every TODO and issue link checked against the issue's current state
- [ ] Every claim you couldn't verify recorded as an author query, not hedged
- [ ] (engine) Every sentence about an operation's result on a refreshing table checked against blink-table behavior
- [ ] (types) Every "supported types", "preserves nulls", or conversion claim checked against the dispatch code's branches, and every specific number traced to its source
- [ ] No style or structure comments included (those are out of scope), except the destination for a fix that would otherwise inject configuration detail
