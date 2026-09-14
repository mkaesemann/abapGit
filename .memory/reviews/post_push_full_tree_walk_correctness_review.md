# Design Review

TASK_ID=POST_PUSH_FULL_TREE_WALK_DESIGN_REREVIEW
BASELINE_COMMIT=b4f41e38372a0fe9f67483f71e968b1885b594c1
DESIGN_ARTIFACT=.memory/logs/post_push_full_tree_walk_design.md
DISCOVERY_ARTIFACT=.memory/logs/post_push_full_tree_walk_discovery.md
PRIOR_REVIEW_VERDICT=APPROVE_WITH_MINOR_REVISIONS (DR-001 required)

## Verdict
- APPROVE

## Confidence
High

## Strengths

- Every ANCHOR re-checked byte-for-byte against current source
  ([zcl_abapgit_repo_online.clas.abap](src/repo/zcl_abapgit_repo_online.clas.abap#L324-L376),
  [zcl_abapgit_git_porcelain.clas.abap](src/git/zcl_abapgit_git_porcelain.clas.abap#L40-L60),
  [zcl_abapgit_ortec_porcelain.clas.abap](src/ortec/git/zcl_abapgit_ortec_porcelain.clas.abap#L821-L935)):
  no drift since the prior review; the design has not been implemented
  (`build_new_files`/`it_old_files` do not yet exist in source), consistent
  with FORBIDDEN_CHANGES for this and prior tasks.
- **DR-001 verified fixed.** §2.3's replacement gates the new
  `get_files_remote( )` call behind
  `zcl_abapgit_ortec_git_switch=>is_active_for_repo( get_url( ) ) = abap_true`.
  Confirmed `is_active_for_repo` takes exactly `iv_url TYPE string` (matches
  the call). For a non-ORTEC repo, `lt_old_files` stays initial/empty: no new
  call, no new `remove_locally_excluded_files` scan, no new exception
  surface — INV-01 restored exactly as the prior review required.
- The "zero extra cost in the common (warm) case" claim for ORTEC-active
  repos is independently verified: `get_objects( )` calls `fetch_remote( )`,
  which (guarded by `mv_request_remote_refresh`) sets both `mt_remote` and
  `mt_objects` from the same pulled commit
  ([zcl_abapgit_repo_online.clas.abap](src/repo/zcl_abapgit_repo_online.clas.abap#L78-L111));
  `get_files_remote( )` returns `rt_files = mt_remote` plus filters
  ([zcl_abapgit_repo.clas.abap](src/repo/zcl_abapgit_repo.clas.abap#L714-L726))
  — calling it right after `get_objects( )` is genuinely a no-op fetch.
- `build_new_files`'s chunked `fetch_blobs_bulk` loop (WHILE + reused
  variable for `it_sha1s`/`ct_remaining_sha1s`) exactly matches the
  already-proven pattern used by `pull()`'s own caller
  ([zcl_abapgit_ortec_porcelain.clas.abap](src/ortec/git/zcl_abapgit_ortec_porcelain.clas.abap#L434-L457))
  — no new batching mechanism invented.
- `ty_files_tt`'s `file_path` unique sorted secondary key
  ([zif_abapgit_git_definitions.intf.abap](src/git/zif_abapgit_git_definitions.intf.abap#L34))
  and `fetch_blobs_bulk`'s exact signature
  ([zcl_abapgit_ortec_walk_prep.clas.abap](src/ortec/git/zcl_abapgit_ortec_walk_prep.clas.abap#L16-L20))
  both confirmed to match the design's usage precisely.
- Critical invariant respected: a blob that cannot be resolved anywhere
  (staged/baseline/in-memory/bulk-store) raises `zcx_abapgit_exception`
  rather than being silently treated as absent/deleted — no missing-data-
  as-deletion conflation. Deletions are handled upstream, independently, via
  `lt_expanded` exclusion, before `build_new_files` ever runs.
- **DR-002 verified fixed as documentation-only.** §8's rejected-alternative
  entry for removing the pre-push walk now explicitly states `walk_tree`
  issues one `get_object( )` call per missing tree node in the cold path,
  unbatched, filed as a known follow-up rather than asserted cheap — matches
  the requested wording. Source-confirmed accurate against `walk_tree`'s
  `TRY`/`get_object` branch
  ([zcl_abapgit_ortec_porcelain.clas.abap](src/ortec/git/zcl_abapgit_ortec_porcelain.clas.abap#L1161-L1188)),
  unmodified by this design.
- Test plan (§4) includes a direct behavioral-equivalence test against the
  pre-fix `walk()` output (test 9), not just isolated unit assertions.

## Issues

### DR-001 (from prior review)
- Status: ACCEPTED_AND_FIXED, re-verified against current source. No
  residual concern.

### DR-002 (from prior review)
- Status: ACCEPTED_AND_FIXED (documentation caveat only; no code change
  required or made). No residual concern.

### DR-003
- Type: performance
- Severity: minor (optional, not blocking; quantitative verdict owned by
  the dedicated performance reviewer per this mode's review-boundary rule)
- Evidence: the DR-001 gate scopes the new `get_files_remote( )` call to
  "ORTEC active" rather than "ORTEC active AND a bulk resolve is actually
  needed". `get_files_remote( )` still runs `remove_locally_excluded_files`
  ([zcl_abapgit_repo.clas.abap](src/repo/zcl_abapgit_repo.clas.abap#L725))
  over the full in-memory `mt_remote` — an O(exclude_patterns × repo_size)
  CPU-only in-memory scan — on every ORTEC push, regardless of whether the
  resulting `it_old_files` cache ends up being used (e.g. a push that only
  touches already-staged/in-memory blobs).
- Why it matters: no SQL/HTTP is added (§5's model remains accurate), so
  this does not trip the mode's mandatory blocking gates, but it is a new
  unconditional CPU cost on every ORTEC push at up to 1,000,000-file scale,
  not previously incurred at this call site.
- Fix (optional, not required for this task): none needed now; if a future
  profile shows this scan is measurable at scale, consider evaluating
  `get_files_remote( )` lazily (only when `build_new_files` has unresolved
  entries) or caching the excluded-file filter result for the push's
  lifetime.

## Required revisions

None.

## Optional improvements

- DR-003 (see above).
- Carried over from prior review, still unaddressed and still optional:
  rename `build_new_files`'s `it_old_objects` parameter (it actually
  receives `rs_result-new_objects`, i.e. new + old objects, at the call
  site) to avoid confusion with the `it_old_files` parameter — naming only,
  no behavior impact.

## Handoff

Correctness review complete; AC-01..AC-04 satisfied. Per this mode's
review-boundary rule, hand off to `ortec-abapgit-performance-review` in
`DESIGN_GATE` mode for the quantitative performance verdict before
implementation begins.
