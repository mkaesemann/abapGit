# Performance Design Gate (Final Re-review)

TASK_ID=POST_PUSH_FULL_TREE_WALK_PERFORMANCE_FINAL_GATE
MODE=DESIGN_GATE
BASELINE_COMMIT=b4f41e38372a0fe9f67483f71e968b1885b594c1
DESIGN=.memory/logs/post_push_full_tree_walk_design.md
VERDICT=APPROVE_WITH_MINOR_REVISIONS

## Note on `.memory/state.md`

`.memory/state.md` currently reads `RECORD_STATUS=FINALIZED`,
`NO_ACTIVE_TOPIC=TRUE`, `NO_RESUME_ALLOWED=TRUE` and instructs treating
every other memory artifact as historical evidence only, not inferred work.
This gate was run because the parent task explicitly requested an approved
post-push performance proposal, supplied an exact
`DESIGN_ARTIFACT`/output path, and forbade state edits — i.e. it is an
explicit orchestrator-directed review of an existing artifact, not inferred
resumption from `NEXT`/`PENDING` text. Flagged as a contradiction for the
orchestrator to reconcile; not treated as a blocking finding for this
review, and `.memory/state.md` is left untouched per `STATE_WRITE_ALLOWED=no`.

## Scope and Evidence

- Final re-review of the fully revised design (§0.2, §2.1 Change D, §5, §6
  INV-07, §8, §9.4) against all three required closures: PPDG-001,
  PPDG-002, and the exact PPDG-003 correction (no `it_old_objects` payload
  copy; direct existing-SHA-key lookup).
- Current productive source re-independently verified (fresh reads this
  pass, not reused from the prior review's cache):
  - `grep_search` for `lt_old_objects_by_sha1`, `build_new_files`,
    `lt_resolved_by_sha1` in
    `src/ortec/git/zcl_abapgit_ortec_porcelain.clas.abap` → zero matches.
    Confirms `build_new_files` has not been implemented yet (no productive
    edit exists, consistent with `FORBIDDEN_CHANGES`) and that no drift or
    partial implementation of either rejected duplicate-table shape has
    been introduced.
  - `src/zif_abapgit_definitions.intf.abap:117` — `ty_objects_tt` declares
    `WITH NON-UNIQUE SORTED KEY sha COMPONENTS sha1`, exactly the key
    PPDG-003's fix (`READ TABLE it_old_objects ... USING KEY sha`) depends
    on. `src/ortec/git/zcl_abapgit_ortec_delta.clas.abap:642` already uses
    the identical `USING KEY sha` read pattern in this codebase — the fix
    is not a novel technique, it is a proven, precedented one.
  - `src/git/zif_abapgit_git_definitions.intf.abap:33-35` — `ty_files_tt`
    declares `WITH UNIQUE SORTED KEY file_path COMPONENTS path filename`,
    confirming the `it_old_files` lookup key Change D's flat pass depends
    on still exists, unchanged.
  - `src/ortec/git/zcl_abapgit_ortec_walk_prep.clas.abap` `fetch_blobs_bulk`
    body — `lc_key_chunk_size = 2000`, `lc_byte_budget = 67108864` (64
    MiB), confirmed present, unmodified, and already called from
    `zcl_abapgit_ortec_porcelain.clas.abap:440` inside the existing `pull()`
    path — the exact same, already-proven primitive Change D reuses for
    `push()`; no new SQL shape is introduced.
- Static scan: no task-scoped `ortec-abapgit-performance-scan` output exists
  for this revision; source-verified design analysis substitutes per the
  mode's evidence-priority order.
- Evidence remains source-verified design analysis only — no unit, SAT,
  ST05, SQL Monitor, or synthetic scale scenario has run, consistent with
  `FORBIDDEN_CHANGES` (no productive edit exists yet to execute) and
  `AC-04` for this task.

## Verified Call Shape

The revised `build_new_files` (§2.1 Change D) replaces the post-push recursive
`walk` with a single flat pass over `lt_expanded`. For each row it tries, in
order: this push's own staged blobs (`lt_staged_by_sha1`, built from
`it_blobs` - bounded by K, the files this push stages), the caller's optional
`it_old_files` baseline (direct `READ TABLE ... WITH TABLE KEY file_path`, no
duplicate built), objects already resident in `it_old_objects`, and finally
one bulk, chunked `fetch_blobs_bulk` read for whatever remains. Each
`lt_batch_objects` window (≤2,000 keys, ≤64 MiB, confirmed against the current
`fetch_blobs_bulk`/`get_objects` bodies) is written straight into `rt_files`
inside the same `WHILE` iteration and discarded on the next iteration's
reassignment - the PPDG-001 cross-window accumulator (`lt_resolved_by_sha1`)
is genuinely gone; no equivalent structure exists in the redesigned method.
No new HTTP is proposed beyond the existing receive-pack request, and the
method owns no transaction or cache invalidation.

## Scale Model

| Stored N / required K | Warm baseline | Cold or stale baseline |
|---|---|---|
| 1 / 1 | 0 SQL, 0 new HTTP; one flat row | 2 SQL (1 metadata + 1 payload), confirmed exact via `c_select_package_size = 1000` and the 2,000-key window |
| 1,000 / 1,000 | 0 SQL, 0 new HTTP; O(K) rows | 2 SQL, same reasoning (N ≤ 1,000 fits one payload chunk) |
| 40,000 / 40,000 | 0 SQL, 0 new HTTP; O(K) rows | 20 metadata SQL (40,000/2,000) + up to 40 payload SQL (40,000/1,000) |
| 1,000,000 / 100 changed, all baseline hits | 0 SQL, 0 new HTTP; `it_old_objects` (up to 1,000,000 rows) is read via its existing `USING KEY sha` secondary key only - no duplicate table, PPDG-003 fix verified | 1 metadata SQL + 1 payload SQL for the 100 unresolved unique SHAs |
| 1,000,000 / 1,000,000 cold | 0 SQL is not applicable | ~500 metadata SQL + up to 1,000 payload SQL; actual windows may be smaller under 64 MiB |

The flat pass avoids post-push graph traversal; the pre-push recursive
metadata walk remains out of scope (DR-002, already dispositioned by the
correctness review) and still has singleton tree-store reads on sparse cold
inputs. `build_new_files` itself has zero writes, zero commits, and zero
cache invalidations.

## Findings

### PPDG-001 - RESOLVED

Verified against the current redesign (§2.1 Change D): the cross-window
`lt_resolved_by_sha1` accumulator no longer exists. `lt_pending` and
`lt_missing_sha1`/`lt_remaining_sha1s`/`lt_unresolved_sha1` hold only
`(sha1, index)` tuples or bare SHA1 strings, bounded by K (the number of
files this push needs resolved), never by blob byte volume. Each bulk window
is written directly into `rt_files` and discarded within the same iteration.
This closes the exact defect the prior gate blocked on. **Disposition:
ACCEPTED.**

### PPDG-002 - RESOLVED

§9 adds three executable ABAP Unit scale fixtures (N = 1/100/1000) with a
live-trace protocol (SQL count via `SAPDiagnose(action="traces",
analysis="dbAccesses")`, a `zif_abapgit_progress` spy for call counts, and
`cl_abap_memory_utilities=>get_data_size` for output-size scaling), exact
acceptance thresholds derived from and cross-checked against the current
`fetch_blobs_bulk`/`get_objects` chunk sizes (both confirmed above), a static
analytic fallback usable with no live system, and a permanent structural
regression guard (§9.4, now grepping for both `lt_resolved_by_sha1` AND
`lt_old_objects_by_sha1`/any equivalent `it_old_objects`-duplicate shape -
the required addition from the prior gate is present). This is a genuine
executable protocol, not a restated estimate table, and is accepted for the
1/100/1000 scale point as the mode allows; §5's 40,000/1,000,000 scenarios
remain the mandatory large-repository acceptance criteria, unaffected.
**Disposition: ACCEPTED**, closed - no remaining required addition.

### PPDG-003 - RESOLVED

The blocking finding from the prior gate (`lt_old_objects_by_sha1`, a full
structure-and-XSTRING-byte copy of every blob-type row of `it_old_objects`,
sized O(size of `it_old_objects`) - up to O(N), not O(K)) is fixed in the
current design revision:

- §2.1 Change D no longer constructs `lt_old_objects_by_sha1`. The
  `LOOP AT it_old_objects ... INSERT ... INTO TABLE lt_old_objects_by_sha1`
  block is gone. In its place, each missing SHA1 is resolved with
  `READ TABLE it_old_objects INTO ls_object WITH KEY sha1 = lv_sha1
  USING KEY sha.`, filtering `ls_object-type = c_type-blob` on the read
  result (defensive parity with the pre-fix filter, not required for
  correctness since a blob's SHA1 already uniquely identifies type-tagged
  content).
- Independently re-verified this pass (not just re-reading the design's own
  claim): `src/zif_abapgit_definitions.intf.abap:117` confirms
  `ty_objects_tt` really does declare
  `WITH NON-UNIQUE SORTED KEY sha COMPONENTS sha1` on the live interface
  definition, and `src/ortec/git/zcl_abapgit_ortec_delta.clas.abap:642`
  shows the identical `USING KEY sha` pattern already proven working
  elsewhere in this codebase - the fix is not speculative.
- §5's peak-memory table and §6 INV-07 are corrected to state
  `it_old_objects` is a pre-existing input read via its own secondary key,
  never copied - matching the treatment already given to `it_old_files`.
  Re-checked in this pass: the peak-memory row now lists exactly two
  payload-bearing components (`rt_files`, one `lt_batch_objects` window)
  and explicitly calls out `it_old_objects` as read-only-via-secondary-key,
  with no third table.
- §8's rejected-alternatives list now documents the original
  `lt_old_objects_by_sha1` draft as an explicitly rejected alternative,
  with the same reasoning as this finding.
- §9.4's structural regression guard greps for both `lt_resolved_by_sha1`
  (PPDG-001) and `lt_old_objects_by_sha1`/equivalent (PPDG-003) - confirmed
  present.
- `grep_search` against the current (unimplemented) source confirms zero
  occurrences of `lt_old_objects_by_sha1` exist anywhere in the repository
  today, consistent with this being a pure design correction with no
  partial/drifted implementation.

**Disposition: ACCEPTED, closed.** No further design revision required for
this finding.

## Invariant Matrix

| Invariant | Status | Basis |
|---|---|---|
| INV-03 no post-push full traversal | PASS | Flat `lt_expanded` pass replaces the second `walk`, confirmed against current source; pre-push traversal remains intentionally unchanged (DR-002, filed as an out-of-scope known follow-up). |
| INV-04 exact merged tree | PASS | `lt_expanded` remains the unmodified input to `build_trees`; `build_new_files` runs strictly after tree encoding and does not influence it. |
| INV-05 no per-file DB/HTTP/unbounded payload | PASS | SQL/HTTP batching is sound (PPDG-001), and the PPDG-003 duplicate payload buffer keyed off `it_old_objects` is removed - re-verified this pass via source grep and secondary-key confirmation. |
| INV-06 stage edge cases | PASS, design only | Empty blobs, adds, removals, stale baseline, and sparse objects have focused proposed tests (§4); not yet executed (no productive edit exists per `FORBIDDEN_CHANGES`/`AC-04`). |
| INV-07 memory scales with stage payload bound, not repository payload | PASS | `it_old_objects` is read directly via its pre-existing `sha` secondary key, never copied; only `rt_files` (contractually O(N), per INV-02 - the full snapshot, unavoidable and unchanged from today's `mt_remote`) and one bounded `lt_batch_objects` window are payload-bearing. No structure in the redesigned method scales with repository size beyond that contractual output. |

## Disposition Summary (AC-02)

- PPDG-001: ACCEPTED, closed (cross-window accumulator removed; verified
  against current source and design text).
- PPDG-002: ACCEPTED, closed (executable 1/100/1000 protocol with live and
  static-fallback paths; §9.4 structural guard now covers both
  `lt_resolved_by_sha1` and `lt_old_objects_by_sha1`).
- PPDG-003: ACCEPTED, closed (duplicate `it_old_objects` copy removed;
  direct `USING KEY sha` lookup confirmed against the live secondary-key
  declaration and a precedented usage elsewhere in the codebase).

All three required closures (`REQUIRED_CLOSURE`) are resolved. No new
blocking or major finding was identified in this final pass.

## Minor, non-blocking note (carried forward, not required for approval)

DR-002 (already dispositioned by the correctness review, reconfirmed here as
out of scope for this design) - the pre-push `walk_tree` metadata walk still
issues one singleton `zcl_abapgit_ortec_obj_store=>get_object( )` call per
missing tree node when `it_objects` is sparse (COLD_BRANCH/WARM_UNCHANGED),
unbatched, proportional to directory count. This is pre-existing behavior,
unchanged and not worsened by this design, and is not part of
`REQUIRED_CLOSURE` for this gate. Recorded here only so it is not lost as a
future, separately-scoped performance follow-up once this design ships.

## Validation Matrix (AC-03 confirmation)

| Check | Result |
|---|---|
| No O(N) payload duplication remaining | CONFIRMED - `lt_old_objects_by_sha1` removed; `it_old_objects` read via existing secondary key only; `rt_files`'s O(N) size is the pre-existing, contractual `new_files` output (INV-02), not a new duplication. |
| No per-file DB/HTTP in the redesigned hot path | CONFIRMED - all blob resolution not satisfied by in-memory sources goes through the existing, unmodified, bulk/chunked `fetch_blobs_bulk` (≤2,000 keys / ≤64 MiB per window); zero new HTTP. |
| All PPDG dispositions explicit | CONFIRMED - PPDG-001/002/003 each carry an explicit ACCEPTED/closed disposition above. |
| No productive edits made by this review | CONFIRMED - only `.memory/reviews/post_push_full_tree_walk_performance_design.md` was written; source was read-only (grep/read_file) for verification. |

## Required Next Action

Design is implementation-eligible. Hand off to
`ortec-abapgit-implementation-senior` (per this agent's implementation-scope
routing rule) to implement §2.1 Changes A-D, §2.2, and §2.3 exactly as
specified, then execute §4's focused tests and §9's executable measurement
protocol (live where a reachable system exists, static fallback otherwise)
before requesting `IMPLEMENTATION_AUDIT`. The orchestrator decides whether
this closes/reopens `.memory/state.md`'s active-topic contradiction noted
above; this review does not write to `.memory/state.md`.