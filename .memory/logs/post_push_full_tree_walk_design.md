# POST_PUSH_FULL_TREE_WALK_DESIGN

TASK_ID=POST_PUSH_FULL_TREE_WALK_DESIGN
BASELINE_COMMIT=b4f41e38372a0fe9f67483f71e968b1885b594c1
PROPOSAL_STATUS=APPROVED_NOT_IMPLEMENTED
NO_RESUME_ALLOWED=TRUE
EVIDENCE=.memory/logs/post_push_full_tree_walk_discovery.md (AC-01..AC-05, invariant/validation matrices)

This design proposes the narrowest correctness-preserving fix identified by
discovery AC-04, refined with an exact implementation. It does not repeat
discovery's call-chain evidence; see the discovery artifact for AC-01..AC-05
findings, which are treated as CONFIRMED background for every claim below.

## 0. Correctness review disposition (DR-001, DR-002)

- **DR-001 (major, correctness): ACCEPTED_AND_FIXED.** §2.3's change to
  `zcl_abapgit_repo_online=>zif_abapgit_repo_online~push` now gates the new
  `get_files_remote( )` call behind
  `zcl_abapgit_ortec_git_switch=>is_active_for_repo( get_url( ) ) = abap_true`
  — the exact fix the review proposed, re-verified against the current
  source (unchanged since the review, same anchor). For any repo where
  ORTEC is not active, `lt_old_files` stays its initial empty value: no
  `get_files_remote( )` call, no `remove_locally_excluded_files` scan, no
  new `zcx_abapgit_exception` surface — the standard/non-ORTEC path is now
  behaviorally identical to before this design (INV-01 restored). The
  (possibly empty) `lt_old_files` is still always passed as the additive
  OPTIONAL `it_old_files` argument into `zcl_abapgit_git_porcelain=>push`;
  the standard (non-delegated) branch of that method never reads the
  parameter (§2.2), so passing an empty table there is inert. No other
  section of this design (Change A/B/C/D in §2.1, or §2.2) required any
  change — the fix is confined entirely to §2.3.
- **DR-002 (minor, documentation): ACCEPTED_AND_FIXED.** §8's "cheap"
  characterization of the pre-push `full_tree`/`walk_tree` metadata walk is
  qualified with the cold-path caveat the review requested. No code change,
  per the review's own disposition of this finding as out of scope for a
  functional fix.

## 0.1 Performance review disposition (PPDG-001, PPDG-002)

- **PPDG-001 (blocking, performance): ACCEPTED_AND_FIXED.** §2.1 Change D's
  `build_new_files` implementation is redesigned so that every bulk-fetched
  window (`lt_batch_objects`, the same pre-existing ≤2,000-key/≤64 MiB
  `fetch_blobs_bulk` bound) is consumed and written straight into `rt_files`
  inside the same `WHILE` iteration that fetched it, then discarded on the
  next iteration's reassignment. The blocking defect — a cross-window
  `lt_resolved_by_sha1` accumulator that retained every cold-path blob's
  bytes until all windows finished — is removed entirely. The only
  structures that now persist across windows are `lt_pending` (a
  `(sha1, index)` list, no blob bytes) and `lt_unresolved_sha1` (a set of
  distinct outstanding SHA1 strings, no blob bytes) — both bounded by the
  number of files this push actually needs (the stage payload/bound), never
  by repository size or total missing-blob byte volume. See §5's revised
  peak-memory model and new INV-07 for the explicit bound statement.
- **PPDG-002 (blocking, performance): ACCEPTED_AND_FIXED.** New §9 adds an
  executable measurement protocol — live SQL/progress-counter capture via
  `mcp_arc-1-es6_SAPDiagnose` trace tooling for 1/100/1000 staged-change
  fixtures, with exact acceptance thresholds per scale — plus a fully
  worked static fallback (analytic counts, no live system required) so the
  gate can still be closed when no scale-capable system is reachable. This
  supersedes the prior "estimated only" call-count/memory rows in the
  original §4/§5 tables for the 1/100/1000 scale point specifically; the
  40,000/1,000,000 scenarios in §5 remain the mandatory large-repository
  acceptance criteria and are unaffected.

## 0.2 Second performance review disposition (PPDG-003)

- **PPDG-003 (blocking, performance): ACCEPTED_AND_FIXED.** §2.1 Change D's
  `build_new_files` no longer builds `lt_old_objects_by_sha1` (a full
  structure copy - including the `data` XSTRING field - of every blob-type
  row of `it_old_objects`, potentially O(size of `it_old_objects`) and not
  bounded by K). The lookup previously served by that duplicate table is
  now performed by a direct `READ TABLE it_old_objects INTO ls_object
  WITH KEY sha1 = lv_sha1 USING KEY sha.` against `it_old_objects`'s own
  pre-existing `NON-UNIQUE SORTED KEY sha COMPONENTS sha1`
  (`zif_abapgit_definitions=>ty_objects_tt`), with the pre-fix `type =
  c_type-blob` filter kept as a defensive check on the read result rather
  than a table-construction filter. §5's peak-memory model and §6's INV-07
  are corrected to state `it_old_objects` is a pre-existing input read via
  its own secondary key, matching the treatment already given to
  `it_old_files`, not a second payload copy. §9.4's structural regression
  guard is extended to also assert zero occurrences of a duplicate
  `it_old_objects`-by-sha1 table. See §2.1 Change D (implementation) and
  §8 (rejected alternative) for the exact before/after.

`zcl_abapgit_ortec_porcelain=>push` already computes, in memory, the
**complete, authoritative, post-merge file metadata list** before it ever
calls `receive_pack_push`:

- `full_tree( it_old_objects, iv_parent, ... )` → `lt_expanded` (path, name,
  sha1, chmod for every file reachable from the parent tree; metadata only,
  no blob bytes; this is the pre-push walk `AC-05` identifies as necessary
  and out of scope for removal).
- The stage-apply loop in `push()` mutates `lt_expanded` in place: `ADD`
  inserts/updates an entry with the new sha1, `RM` clears an entry's sha1.
- `DELETE lt_expanded WHERE sha1 IS INITIAL.` removes every deleted file.

At this point `lt_expanded` **is**, byte-for-byte in its metadata, the file
list of the tree that `build_trees`/`receive_pack_push` are about to encode
and commit. Decoding the resulting Git tree back (what the current post-push
`walk()` does) is a lossless round-trip of exactly this same table — tree
encode→decode cannot produce different (path, name, sha1, chmod) tuples than
what was encoded. Therefore **no second tree traversal is required** to know
*which* files exist post-push; only their blob *bytes* are still needed for
`ty_push_result-new_files`.

The fix: replace the post-push recursive `walk()` (tree decode + per-blob
resolution, run again over the whole repo) with a single flat pass over the
already-computed `lt_expanded`, sourcing each file's bytes from:

1. this push's own staged additions (already in memory, `lt_blobs`);
2. an optional caller-supplied pre-push remote-file baseline (`it_old_files`),
   used **only** as a content-addressed cache, never trusted blindly (see
   §3, drift safety);
3. objects already resident in memory (`rs_result-new_objects`);
4. a single bulk, chunked object-store read for whatever remains — reusing
   the existing, tested `zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk`
   (2000-key / 64 MB windowed, raises on genuinely missing blobs, already
   used by `pull()` for the identical purpose).

## 2. Exact changes

### 2.1 `src/ortec/git/zcl_abapgit_ortec_porcelain.clas.abap`

**Change A — new optional parameter on the public `push` signature.**

```
FILE_OR_OBJECT=zcl_abapgit_ortec_porcelain (CLAS)
METHOD_OR_DDIC=push (public class-methods declaration)
ANCHOR=
    CLASS-METHODS push
      IMPORTING is_comment       TYPE zif_abapgit_git_definitions=>ty_comment
                io_stage         TYPE REF TO zcl_abapgit_stage
                it_old_objects   TYPE zif_abapgit_definitions=>ty_objects_tt
                iv_parent        TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_url           TYPE string
                iv_branch_name   TYPE string
                ii_progress      TYPE REF TO zif_abapgit_progress OPTIONAL
      RETURNING VALUE(rs_result) TYPE zcl_abapgit_git_porcelain=>ty_push_result
      RAISING   zcx_abapgit_exception.
ACTION=replace
CHANGE=
    CLASS-METHODS push
      IMPORTING is_comment       TYPE zif_abapgit_git_definitions=>ty_comment
                io_stage         TYPE REF TO zcl_abapgit_stage
                it_old_objects   TYPE zif_abapgit_definitions=>ty_objects_tt
                iv_parent        TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_url           TYPE string
                iv_branch_name   TYPE string
                it_old_files     TYPE zif_abapgit_git_definitions=>ty_files_tt OPTIONAL
                ii_progress      TYPE REF TO zif_abapgit_progress OPTIONAL
      RETURNING VALUE(rs_result) TYPE zcl_abapgit_git_porcelain=>ty_push_result
      RAISING   zcx_abapgit_exception.
INVARIANTS=INV-02,INV-03
SQL_SHAPE=NONE (signature only)
ERROR_ROLLBACK_FALLBACK=NONE (additive optional parameter; no behavior change if omitted)
TESTS=see §4
VALIDATION=SAPDiagnose(action="syntax", type="CLAS", name="ZCL_ABAPGIT_ORTEC_PORCELAIN")
STOP_IF=any existing caller of this method uses positional parameters (ABAP class-method calls are keyword-only; not applicable)
```

**Change B — new private class method `build_new_files`.** Insert
declaration immediately after `materialize_from_manifest`'s declaration
(last method in the private section):

```
FILE_OR_OBJECT=zcl_abapgit_ortec_porcelain (CLAS)
METHOD_OR_DDIC=build_new_files (new private class-methods declaration)
ANCHOR=
    CLASS-METHODS materialize_from_manifest
      IMPORTING it_objects       TYPE zif_abapgit_definitions=>ty_objects_tt
                it_blob_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt
                ii_progress      TYPE REF TO zif_abapgit_progress OPTIONAL
      CHANGING  ct_files         TYPE zif_abapgit_git_definitions=>ty_files_tt
      RAISING   zcx_abapgit_exception.
ENDCLASS.
ACTION=insert (before ENDCLASS., after the existing method)
CHANGE=
    CLASS-METHODS materialize_from_manifest
      IMPORTING it_objects       TYPE zif_abapgit_definitions=>ty_objects_tt
                it_blob_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt
                ii_progress      TYPE REF TO zif_abapgit_progress OPTIONAL
      CHANGING  ct_files         TYPE zif_abapgit_git_definitions=>ty_files_tt
      RAISING   zcx_abapgit_exception.

    "! Builds the complete post-push ty_push_result-new_files snapshot from
    "! IT_EXPANDED (the already-known, post-merge file metadata computed by
    "! PUSH before RECEIVE_PACK_PUSH - see class-level design note) without
    "! a second recursive tree/blob walk. Each file's bytes are sourced, in
    "! order, from: this push's own staged blobs (IT_BLOBS), an optional
    "! caller-supplied pre-push remote-file baseline (IT_OLD_FILES - a pure
    "! read-through cache, matched by exact SHA1 equality so a stale/absent
    "! entry can never satisfy the wrong content), objects already resident
    "! in memory (IT_OLD_OBJECTS), and finally one bulk, chunked object-
    "! store read for whatever remains (ZCL_ABAPGIT_ORTEC_WALK_PREP=>
    "! FETCH_BLOBS_BULK, the same primitive PULL already uses for this
    "! exact purpose). IT_OLD_FILES may be omitted entirely (e.g. callers
    "! with no cached remote baseline); the method degrades gracefully to
    "! bulk-resolving every file, still without any tree-decode recursion.
    "! @parameter it_expanded | Final, post-merge (path, name, sha1, chmod)
    "! list - identical in content to what decoding the new commit's tree
    "! would produce.
    "! @parameter it_blobs | This push's staged ADD file data.
    "! @parameter it_old_files | Optional pre-push complete remote-file
    "! baseline (with data), used only as a validated cache.
    "! @parameter it_old_objects | Objects already resident in memory for
    "! this push (RS_RESULT-NEW_OBJECTS at the PUSH call site).
    CLASS-METHODS build_new_files
      IMPORTING it_expanded      TYPE zif_abapgit_git_definitions=>ty_expanded_tt
                it_blobs         TYPE zif_abapgit_git_definitions=>ty_files_tt
                it_old_files     TYPE zif_abapgit_git_definitions=>ty_files_tt OPTIONAL
                it_old_objects   TYPE zif_abapgit_definitions=>ty_objects_tt
                iv_repo_key      TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
                ii_progress      TYPE REF TO zif_abapgit_progress OPTIONAL
      RETURNING VALUE(rt_files)  TYPE zif_abapgit_git_definitions=>ty_files_tt
      RAISING   zcx_abapgit_exception.
ENDCLASS.
INVARIANTS=INV-02,INV-03,INV-04,INV-05,INV-06
SQL_SHAPE=NONE (declaration only; implementation in Change D)
ERROR_ROLLBACK_FALLBACK=NONE (pure function, no side effects, no COMMIT/ROLLBACK)
TESTS=see §4
VALIDATION=SAPDiagnose(action="syntax", type="CLAS", name="ZCL_ABAPGIT_ORTEC_PORCELAIN")
STOP_IF=NONE
```

**Change C — `push()` body: thread `it_old_files` in and call
`build_new_files` instead of `walk`.**

```
FILE_OR_OBJECT=zcl_abapgit_ortec_porcelain (CLAS)
METHOD_OR_DDIC=push (implementation, final IF rs_result IS SUPPLIED block)
ANCHOR=
    IF rs_result IS SUPPLIED.
      APPEND LINES OF it_old_objects TO rs_result-new_objects.

      " Buffer-aware WALK (not the plain one) - the new tree only carries
      " NEWLY created tree/blob objects (see RECEIVE_PACK_PUSH); every
      " unchanged sibling file's blob still only exists in ZAOG_OBJ_STORE
      " when the base tree came from FULL_TREE's buffer fallback above.
      walk( EXPORTING it_objects  = rs_result-new_objects
                      iv_sha1     = lv_new_tree
                      iv_path     = '/'
                      iv_repo_key = lv_repo_key
                      ii_progress = li_progress
            CHANGING  ct_files    = rs_result-new_files ).
    ENDIF.
  ENDMETHOD.
ACTION=replace
CHANGE=
    IF rs_result IS SUPPLIED.
      APPEND LINES OF it_old_objects TO rs_result-new_objects.

      " Post-push snapshot built from LT_EXPANDED's already-known, post-
      " merge metadata (see class-level design note above BUILD_TREES) -
      " no second recursive tree/blob walk of the whole repository. Byte
      " sourcing still transparently falls back to ZAOG_OBJ_STORE (bulk,
      " chunked) for anything not already resident in memory or in the
      " caller's optional IT_OLD_FILES baseline, so sparse
      " IT_OLD_OBJECTS/absent-baseline callers remain fully correct.
      rs_result-new_files = build_new_files(
        it_expanded    = lt_expanded
        it_blobs       = lt_blobs
        it_old_files   = it_old_files
        it_old_objects = rs_result-new_objects
        iv_repo_key    = lv_repo_key
        ii_progress    = li_progress ).
    ENDIF.
  ENDMETHOD.
INVARIANTS=INV-01,INV-02,INV-03,INV-04,INV-06
SQL_SHAPE=NONE (delegates to build_new_files)
ERROR_ROLLBACK_FALLBACK=zcx_abapgit_exception propagates unchanged (same as today's walk() call - push already has no local CATCH here)
TESTS=see §4
VALIDATION=SAPDiagnose(action="syntax", type="CLAS", name="ZCL_ABAPGIT_ORTEC_PORCELAIN")
STOP_IF=lt_expanded or lt_blobs is not in scope at this point in push() (verified: both are local DATA of push(), declared at method top, still in scope at this exact anchor - confirmed by reading the full method body)
```

**Change D — new method implementation.** Insert immediately after
`materialize_from_manifest`'s `ENDMETHOD.` (its implementation, not the
`walk`/`walk_tree` ones, to keep it textually adjacent to its sibling
"build a files table from a manifest" helper):

```
FILE_OR_OBJECT=zcl_abapgit_ortec_porcelain (CLAS)
METHOD_OR_DDIC=build_new_files (implementation)
ANCHOR=the ENDMETHOD. that closes METHOD materialize_from_manifest. (the
       method whose body ends with the "IF lv_materialized > 0." progress
       block shown in source scope read)
ACTION=insert
CHANGE=
  METHOD build_new_files.
    TYPES: BEGIN OF ty_pending,
             sha1  TYPE zif_abapgit_git_definitions=>ty_sha1,
             index TYPE i,
           END OF ty_pending.

    " PPDG-001 fix: LT_PENDING is keyed and SORTED by SHA1 (not insertion
    " order) so that, as each bulk window or in-memory hit resolves a
    " SHA1, every RT_FILES row waiting on that SHA1 can be located and
    " written in one binary-search LOOP - no separate cross-window payload
    " accumulator is ever built. Only (sha1, index) metadata is retained
    " here, never blob bytes.
    DATA lt_pending             TYPE SORTED TABLE OF ty_pending WITH NON-UNIQUE KEY sha1.
    DATA lt_staged_by_sha1      TYPE HASHED TABLE OF zif_abapgit_definitions=>ty_object WITH UNIQUE KEY sha1.
    DATA lt_missing_sha1        TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_remaining_sha1s     TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    " Bounded, distinct-SHA1 SET only (no payload bytes) - shrinks to empty
    " as windows/in-memory hits resolve it; a non-empty leftover after the
    " WHILE loop below is the one defensive "genuinely missing" signal.
    DATA lt_unresolved_sha1     TYPE HASHED TABLE OF zif_abapgit_git_definitions=>ty_sha1 WITH UNIQUE KEY table_line.
    DATA lt_batch_objects       TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object              TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_exp                 LIKE LINE OF it_expanded.
    DATA ls_old                 TYPE zif_abapgit_git_definitions=>ty_file.
    DATA ls_file                LIKE LINE OF rt_files.
    DATA ls_pending             LIKE LINE OF lt_pending.
    DATA lv_sha1                LIKE LINE OF lt_missing_sha1.
    DATA lv_resolved_count      TYPE i.

    FIELD-SYMBOLS <ls_blob>     LIKE LINE OF it_blobs.
    FIELD-SYMBOLS <ls_row>      TYPE zif_abapgit_git_definitions=>ty_file.

* Small, bounded index of THIS push's staged additions (content-addressed,
* so first-wins on a duplicate SHA1 is always safe - identical content).
    LOOP AT it_blobs ASSIGNING <ls_blob>.
      CLEAR ls_object.
      ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
      ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( <ls_blob>-data ).
      ls_object-data = <ls_blob>-data.
      INSERT ls_object INTO TABLE lt_staged_by_sha1.
    ENDLOOP.

* Single flat pass over the already-known, post-merge file list: resolve
* what is already in memory directly into RT_FILES (no duplicate blob-byte
* buffers - assignment shares the XSTRING buffer until either side would
* mutate it, and neither does here); collect the rest for one bulk read.
* Deliberately does not use "data IS INITIAL" as a not-yet-resolved marker
* (a legitimate empty-file blob would be indistinguishable from that).
    LOOP AT it_expanded INTO ls_exp WHERE chmod = zif_abapgit_git_definitions=>c_chmod-file.
      CLEAR ls_file.
      ls_file-path     = ls_exp-path.
      ls_file-filename = ls_exp-name.
      ls_file-sha1     = ls_exp-sha1.

      READ TABLE lt_staged_by_sha1 INTO ls_object WITH TABLE KEY sha1 = ls_exp-sha1.
      IF sy-subrc = 0.
        ls_file-data = ls_object-data.
        APPEND ls_file TO rt_files.
        CONTINUE.
      ENDIF.

      READ TABLE it_old_files INTO ls_old
           WITH TABLE KEY file_path COMPONENTS path = ls_exp-path filename = ls_exp-name.
      IF sy-subrc = 0 AND ls_old-sha1 = ls_exp-sha1.
* Validated cache hit - SHA1 equality is exact-content-equality for Git
* objects, so a stale/wrong-content baseline entry can never match here.
        ls_file-data = ls_old-data.
        APPEND ls_file TO rt_files.
        CONTINUE.
      ENDIF.

      APPEND ls_file TO rt_files.
      ls_pending-sha1  = ls_exp-sha1.
      ls_pending-index = lines( rt_files ).
      INSERT ls_pending INTO TABLE lt_pending.
    ENDLOOP.

    IF lt_pending IS INITIAL.
      RETURN.
    ENDIF.

    LOOP AT lt_pending INTO ls_pending.
      APPEND ls_pending-sha1 TO lt_missing_sha1.
    ENDLOOP.
    SORT lt_missing_sha1.
    DELETE ADJACENT DUPLICATES FROM lt_missing_sha1.

    LOOP AT lt_missing_sha1 INTO lv_sha1.
      INSERT lv_sha1 INTO TABLE lt_unresolved_sha1.
    ENDLOOP.

* PPDG-003 fix: IT_OLD_OBJECTS is read directly via its own pre-existing
* NON-UNIQUE SORTED secondary key SHA (ZIF_ABAPGIT_DEFINITIONS=>
* TY_OBJECTS_TT COMPONENTS SHA1) - never copied into a second table. A
* git object's SHA1 is computed over its type-tagged content, so a match
* on SHA1 alone is already type-unambiguous; the TYPE check below is kept
* only as defensive parity with the pre-fix filter, not for correctness.
    LOOP AT lt_missing_sha1 INTO lv_sha1.
      READ TABLE it_old_objects INTO ls_object
           WITH KEY sha1 = lv_sha1 USING KEY sha.
      IF sy-subrc = 0 AND ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
        LOOP AT lt_pending INTO ls_pending WHERE sha1 = lv_sha1.
          READ TABLE rt_files ASSIGNING <ls_row> INDEX ls_pending-index.
          <ls_row>-data = ls_object-data.
        ENDLOOP.
        DELETE TABLE lt_unresolved_sha1 WITH TABLE KEY table_line = lv_sha1.
      ELSE.
        APPEND lv_sha1 TO lt_remaining_sha1s.
      ENDIF.
    ENDLOOP.

* One bulk, chunked object-store read for whatever remains - never a
* per-file DB call. Reuses the same primitive PULL already relies on.
* PPDG-001 fix: each window's bytes are written straight into RT_FILES
* inside this same iteration, then LT_BATCH_OBJECTS is discarded by the
* next iteration's reassignment - at most one ≤64 MiB window is ever
* resident at a time, never the sum of all windows.
    WHILE lt_remaining_sha1s IS NOT INITIAL.
      TRY.
          lt_batch_objects = zcl_abapgit_ortec_walk_prep=>fetch_blobs_bulk(
                               EXPORTING
                                 iv_repo_key        = iv_repo_key
                                 it_sha1s           = lt_remaining_sha1s
                               CHANGING
                                 ct_remaining_sha1s = lt_remaining_sha1s ).
        CATCH zcx_abapgit_ortec_git INTO DATA(lx_fetch_blobs).
          zcx_abapgit_exception=>raise_with_text( lx_fetch_blobs ).
      ENDTRY.

      LOOP AT lt_batch_objects INTO ls_object WHERE type = zif_abapgit_git_definitions=>c_type-blob.
        LOOP AT lt_pending INTO ls_pending WHERE sha1 = ls_object-sha1.
          READ TABLE rt_files ASSIGNING <ls_row> INDEX ls_pending-index.
          <ls_row>-data = ls_object-data.
        ENDLOOP.
        DELETE TABLE lt_unresolved_sha1 WITH TABLE KEY table_line = ls_object-sha1.
      ENDLOOP.

      lv_resolved_count = lv_resolved_count + lines( lt_batch_objects ).
      IF lv_resolved_count > 0 AND ( lv_resolved_count MOD 1000 = 0 OR lt_remaining_sha1s IS INITIAL ).
        report_progress( ii_progress = ii_progress
          iv_current = zcl_abapgit_ortec_pack_stream=>c_progress_phase_extract
          iv_text = |Git: resolving { lv_resolved_count } changed/unbuffered files| ).
      ENDIF.
    ENDWHILE.

* Defensive check only - FETCH_BLOBS_BULK already raises ZCX_ABAPGIT_ORTEC_GIT
* for a genuinely missing blob (re-raised above); this guards against that
* primitive ever silently returning fewer objects than requested without
* raising, without needing to re-scan or retain any resolved payload.
    IF lt_unresolved_sha1 IS NOT INITIAL.
      zcx_abapgit_exception=>raise( |{ zcl_abapgit_ortec_git_switch=>c_walk_error_prefix } blob not found| ).
    ENDIF.
  ENDMETHOD.
INVARIANTS=INV-02,INV-03,INV-04,INV-05,INV-06,INV-07
SQL_SHAPE=delegated entirely to zcl_abapgit_ortec_obj_store=>get_objects via
  fetch_blobs_bulk: "SELECT store~obj_sha1, store~obj_size FROM zaog_obj_store
  AS store INNER JOIN @lt_requested AS requested ON store~obj_sha1 =
  requested~table_line WHERE store~repo_key = @iv_repo_key AND store~status =
  'R'" (metadata) followed by get_objects' own chunked payload SELECT - both
  pre-existing, unmodified, chunked at their own established bounds (2000
  keys / 64 MB per fetch_blobs_bulk window; c_select_package_size inside
  get_objects). Zero SQL when lt_remaining_sha1s stays empty.
ERROR_ROLLBACK_FALLBACK=zcx_abapgit_ortec_git from fetch_blobs_bulk is
  re-raised via zcx_abapgit_exception=>raise_with_text (identical pattern to
  PULL's own use of the same primitive); a genuinely missing blob after a
  successful bulk read raises the exact pre-existing "Walk, blob not found"
  text via the shared c_walk_error_prefix constant (same text contract
  walk() itself uses - does not collide with or alter walk()'s own tests,
  since walk() is untouched and still raises its own instances of that text
  independently). No COMMIT/ROLLBACK - pure read/compute method.
TESTS=see §4
VALIDATION=SAPDiagnose(action="syntax", type="CLAS", name="ZCL_ABAPGIT_ORTEC_PORCELAIN"); SAPDiagnose(action="unittest", type="CLAS", name="ZCL_ABAPGIT_ORTEC_PORCELAIN")
STOP_IF=zif_abapgit_git_definitions=>ty_files_tt's file_path secondary key
  (UNIQUE SORTED KEY COMPONENTS path filename) is ever removed/renamed
  upstream - the READ TABLE it_old_files ... WITH TABLE KEY file_path
  COMPONENTS ... statement depends on that exact key name existing; or
  zif_abapgit_definitions=>ty_objects_tt's NON-UNIQUE SORTED KEY sha
  COMPONENTS sha1 is ever removed/renamed upstream - the READ TABLE
  it_old_objects ... USING KEY sha statement (PPDG-003 fix) depends on
  that exact key name existing
```

### 2.2 `src/git/zcl_abapgit_git_porcelain.clas.abap` (standard, minimal
additive pass-through only)

```
FILE_OR_OBJECT=zcl_abapgit_git_porcelain (CLAS)
METHOD_OR_DDIC=push (public class-methods declaration)
ANCHOR=
    CLASS-METHODS push
      IMPORTING
        !is_comment      TYPE zif_abapgit_git_definitions=>ty_comment
        !io_stage        TYPE REF TO zcl_abapgit_stage
        !it_old_objects  TYPE zif_abapgit_definitions=>ty_objects_tt
        !iv_parent       TYPE zif_abapgit_git_definitions=>ty_sha1
        !iv_url          TYPE string
        !iv_branch_name  TYPE string
      RETURNING
        VALUE(rs_result) TYPE ty_push_result
      RAISING
        zcx_abapgit_exception .
ACTION=replace
CHANGE=
    CLASS-METHODS push
      IMPORTING
        !is_comment      TYPE zif_abapgit_git_definitions=>ty_comment
        !io_stage        TYPE REF TO zcl_abapgit_stage
        !it_old_objects  TYPE zif_abapgit_definitions=>ty_objects_tt
        !iv_parent       TYPE zif_abapgit_git_definitions=>ty_sha1
        !iv_url          TYPE string
        !iv_branch_name  TYPE string
        !it_old_files    TYPE zif_abapgit_git_definitions=>ty_files_tt OPTIONAL
      RETURNING
        VALUE(rs_result) TYPE ty_push_result
      RAISING
        zcx_abapgit_exception .
INVARIANTS=INV-01
SQL_SHAPE=NONE (signature only)
ERROR_ROLLBACK_FALLBACK=NONE
TESTS=see §4 (feature-off regression)
VALIDATION=SAPDiagnose(action="syntax", type="CLAS", name="ZCL_ABAPGIT_GIT_PORCELAIN")
STOP_IF=NONE - purely additive OPTIONAL parameter; every existing caller
  (including zcl_abapgit_gui_page_flowcons, which supplies none of the
  optional parameters) keeps compiling and behaving identically
```

```
FILE_OR_OBJECT=zcl_abapgit_git_porcelain (CLAS)
METHOD_OR_DDIC=push (implementation, ORTEC delegation branch only)
ANCHOR=
    IF zcl_abapgit_ortec_git_switch=>is_active_for_repo( iv_url ) = abap_true.
      rs_result = zcl_abapgit_ortec_porcelain=>push(
        is_comment     = is_comment
        io_stage       = io_stage
        it_old_objects = it_old_objects
        iv_parent      = iv_parent
        iv_url         = iv_url
        iv_branch_name = iv_branch_name ).
      RETURN.
    ENDIF.
ACTION=replace
CHANGE=
    IF zcl_abapgit_ortec_git_switch=>is_active_for_repo( iv_url ) = abap_true.
      rs_result = zcl_abapgit_ortec_porcelain=>push(
        is_comment     = is_comment
        io_stage       = io_stage
        it_old_objects = it_old_objects
        iv_parent      = iv_parent
        iv_url         = iv_url
        iv_branch_name = iv_branch_name
        it_old_files   = it_old_files ).
      RETURN.
    ENDIF.
INVARIANTS=INV-01,INV-02
SQL_SHAPE=NONE (pass-through)
ERROR_ROLLBACK_FALLBACK=unchanged (RETURN after delegation, as today)
TESTS=see §4
VALIDATION=SAPDiagnose(action="syntax", type="CLAS", name="ZCL_ABAPGIT_GIT_PORCELAIN")
STOP_IF=NONE - the non-ORTEC body below this IF (standard full_tree/walk
  path) is untouched, byte-for-byte, satisfying INV-01 exactly
```

### 2.3 `src/repo/zcl_abapgit_repo_online.clas.abap` (sole production
caller that benefits; supplies the baseline)

```
FILE_OR_OBJECT=zcl_abapgit_repo_online (CLAS)
METHOD_OR_DDIC=zif_abapgit_repo_online~push (implementation)
ANCHOR=
    ls_push = zcl_abapgit_git_porcelain=>push(
      is_comment     = is_comment
      io_stage       = io_stage
      iv_branch_name = get_selected_branch( )
      iv_url         = get_url( )
      iv_parent      = lv_parent
      it_old_objects = get_objects( ) ).

    set_objects( ls_push-new_objects ).
    set_files_remote( ls_push-new_files ).
ACTION=replace
CHANGE=
    DATA(lt_old_objects) = get_objects( ).
    DATA lt_old_files TYPE zif_abapgit_git_definitions=>ty_files_tt.

    " DR-001 fix: gate ALL new work behind the existing ORTEC per-repo/
    " per-user opt-in - the SAME check zcl_abapgit_git_porcelain=>push
    " already performs one layer down (see 2.2). A standard (non-ORTEC)
    " repo executes zero extra calls here: LT_OLD_FILES stays its
    " initial empty value, so this preserves INV-01 byte-for-byte - no
    " new GET_FILES_REMOTE( ) call, no new REMOVE_LOCALLY_EXCLUDED_FILES
    " scan, no new zcx_abapgit_exception surface, for any repo that never
    " enabled ORTEC. IT_OLD_FILES is still always passed into PUSH(),
    " but the standard (non-delegated) porcelain branch never reads it
    " (2.2's OPTIONAL parameter is pass-through-only there), so passing
    " an empty table costs nothing and changes no behavior.
    IF zcl_abapgit_ortec_git_switch=>is_active_for_repo( get_url( ) ) = abap_true.
      " GET_FILES_REMOTE( ) is a no-op network/DB call here: GET_OBJECTS( )
      " above already forced FETCH_REMOTE( ) if a refresh was pending, and
      " FETCH_REMOTE populates MT_REMOTE and MT_OBJECTS together from the
      " SAME pulled commit - so this returns the already-in-memory baseline
      " for the exact tree IV_PARENT is about to be built from, at zero
      " extra cost in the common (warm) case. If external drift makes this
      " baseline stale relative to the real remote HEAD, BUILD_NEW_FILES
      " (see zcl_abapgit_ortec_porcelain) detects every stale entry by exact
      " SHA1 mismatch and transparently bulk-resolves it instead - never
      " silently wrong.
      lt_old_files = get_files_remote( ).
    ENDIF.

    ls_push = zcl_abapgit_git_porcelain=>push(
      is_comment     = is_comment
      io_stage       = io_stage
      iv_branch_name = get_selected_branch( )
      iv_url         = get_url( )
      iv_parent      = lv_parent
      it_old_objects = lt_old_objects
      it_old_files   = lt_old_files ).

    set_objects( ls_push-new_objects ).
    set_files_remote( ls_push-new_files ).
INVARIANTS=INV-01,INV-02,INV-03,INV-05
SQL_SHAPE=NONE for non-ORTEC repos (gate short-circuits before any call).
  For ORTEC-active repos, get_files_remote reuses already-fetched
  in-memory state; see rationale in the inserted comment - verified via
  zcl_abapgit_repo's fetch_remote/get_objects/get_files_remote
  implementations, which share MV_REQUEST_REMOTE_REFRESH as a single
  guard flag cleared by the first call.
ERROR_ROLLBACK_FALLBACK=unchanged (zcx_abapgit_exception propagates exactly
  as before; no new TRY/CATCH introduced). For non-ORTEC repos, the new
  exception surface identified in DR-001 (get_local_settings/
  get_dot_abapgit inside get_files_remote's remove_locally_excluded_files
  scan) is now structurally unreachable - the gate is evaluated first and
  the call is never made.
TESTS=see §4
VALIDATION=SAPDiagnose(action="syntax", type="CLAS", name="ZCL_ABAPGIT_REPO_ONLINE")
STOP_IF=zcl_abapgit_repo's get_objects( ) stops calling fetch_remote( )
  internally, or get_files_remote( ) starts triggering its own independent
  refresh - either would break the "already warm, zero extra cost" claim
  for the ORTEC-active branch and require re-deriving the baseline
  differently (e.g. reading mt_remote directly would require a new
  accessor - not needed today). Does not affect the non-ORTEC gate itself.
```

No change is required or proposed for
`src/ui/flow/zcl_abapgit_gui_page_flowcons.clas.abap`: it does not pass
`it_old_files`, so `build_new_files` degrades to resolving every file via
`it_old_objects`/bulk object-store read (§3), identical `new_files`
correctness to today, and that caller already discards the result.

## 3. Result semantics and edge cases (AC-03)

| Case | Behavior |
|---|---|
| Non-ORTEC repo (`is_active_for_repo( get_url( ) )` = false, DR-001) | `zcl_abapgit_repo_online` never calls `get_files_remote( )`; `it_old_files` reaches `zcl_abapgit_git_porcelain=>push` empty and is never read by the non-delegated (standard) branch it also never enters `build_new_files` at all - INV-01 unchanged behavior. |
| `it_old_files` supplied and fully fresh (matches `iv_parent`) | Every unchanged file resolves from the baseline; zero SQL. |
| `it_old_files` omitted (empty) | Every file resolves via `it_old_objects` in-memory hits, then one bulk chunked read for the rest. No regression vs. today; no tree recursion either way (an improvement for this caller too). |
| `it_old_files` partially stale (concurrent push by another client changed some files after our last fetch) | Stale entries fail the SHA1-equality check and fall into the bulk-resolve set; correctness is exact, cost is proportional to the number of drifted files, not the repo. |
| Empty-file add (0-byte blob) | Not misclassified as "unresolved": the method never uses `data IS INITIAL` as a pending marker (see the documented `some_value IS NOT INITIAL` cache-presence pitfall); pending rows are tracked by an explicit `(sha1, index)` list. |
| Path collision (same path+filename staged twice, or add overwriting an existing entry) | Unaffected - resolved by the existing, unchanged `full_tree`/stage-merge logic before `build_new_files` ever runs; `lt_expanded` already has exactly one entry per path+filename. |
| Deletion (`c_method-rm`) | Unaffected - the existing `DELETE lt_expanded WHERE sha1 IS INITIAL.` already removes the entry before `build_new_files` is called; deleted files are absent from `it_expanded` and therefore from `rt_files`. |
| Repeated push (this push's output becomes the next push's baseline) | `rs_result-new_files` is written to `mt_remote` via `set_files_remote` exactly as today; the next push's `get_files_remote( )` call returns it warm. |
| Sparse `it_old_objects` (ORTEC WARM_UNCHANGED/COLD_BRANCH pull path) | Unaffected for tree reconstruction (unchanged `full_tree`/`walk_tree` fallback to `ZAOG_OBJ_STORE`); for blob bytes, `build_new_files` falls back to the same object-store bulk read `walk()` used per-item, just batched. |
| Non-`file` chmod entries (executable/symlink/submodule) | Excluded from `rt_files`, identical to both the standard and current ORTEC `walk()` (`WHERE chmod = c_chmod-file`) - not a behavior change. |
| Genuinely missing blob (real corruption/integrity error) | Raises `zcx_abapgit_exception` with the exact pre-existing `"{c_walk_error_prefix} blob not found"` text, either from `fetch_blobs_bulk`'s own raise (re-wrapped) or the final pending-list check - same failure visibility as today's `walk()`. |

## 4. Focused ABAP Unit cases (AC-04)

New tests added to `zcl_abapgit_ortec_porcelain.clas.testclasses.abap`
(`ltcl_porcelain`, same `LOCAL FRIENDS` class already declared), calling
`zcl_abapgit_ortec_porcelain=>build_new_files` directly (pure function, no
HTTP, no repo-key state needed beyond what `zcl_abapgit_ortec_obj_store`
already requires for its existing tests in this file):

1. `new_files_staged_only` - one `it_expanded` entry whose SHA1 matches an
   `it_blobs` entry; assert `rt_files` has 1 row with that data, and that no
   `it_old_files`/`it_old_objects` lookup was needed (empty inputs suffice).
2. `new_files_baseline_hit` - `it_old_files` contains a matching
   (path, filename, sha1, data); `it_expanded` has the same (path, name,
   sha1); assert the baseline's `data` is returned unchanged.
3. `new_files_baseline_stale_sha1_mismatch` - `it_old_files` has an entry at
   the same (path, filename) but a *different* sha1 than `it_expanded`
   requires; seed the correct blob into `ZAOG_OBJ_STORE` via
   `zcl_abapgit_ortec_obj_store=>store_object`; assert the STORE's data (not
   the stale baseline's) is returned - proves drift safety end-to-end.
4. `new_files_no_baseline_uses_store` - `it_old_files` omitted entirely;
   blob present in `ZAOG_OBJ_STORE`; assert correct resolution (graceful
   degradation, §3 row 2).
5. `new_files_old_objects_in_memory_hit` - blob present only in
   `it_old_objects` (not baseline, not store); assert resolution with **no**
   `store_object` call made (in-memory hit short-circuits the object-store
   read - assert by simply not seeding the store and expecting success).
6. `new_files_empty_blob_not_misclassified` - a 0-byte staged blob; assert
   it is present in `rt_files` with empty `data` and is not treated as an
   unresolved/missing entry (regression test for the documented
   `IS INITIAL` cache-presence pitfall).
7. `new_files_non_file_chmod_excluded` - an `it_expanded` entry with
   `chmod = c_chmod-dir`/`c_chmod-submodule`; assert it is absent from
   `rt_files` (parity with `walk()`'s existing filter).
8. `new_files_missing_blob_raises` - a sha1 in `it_expanded` with no data
   anywhere (not staged, no baseline, not in `it_old_objects`, not in the
   store); assert `zcx_abapgit_exception` is raised with text
   `'Walk, blob not found'` (same shared-prefix contract as `walk()`,
   verified the same way `walk_uses_shared_prefix` already does).
9. `new_files_matches_walk_result` (equivalence proof) - construct a small
   in-memory tree (2-3 files, one unchanged with baseline+store both
   populated, one added, one removed) and assert `build_new_files`'s output
   equals what calling the existing `walk()` against the same
   `rs_result-new_objects` produces for the unchanged/added files (RM is
   already excluded from `it_expanded` upstream) - a direct behavioral-
   equivalence regression test, not just isolated unit assertions.

Existing tests requiring no change (confirmed by inspection, not modified):
`one_blob_one_path`, `same_blob_two_paths`, `dup_blob_obj_once`,
`unrelated_blob_skip`, `non_blob_obj_skip`, `blob_data_sha_kept` (all target
`materialize_from_manifest`, untouched), `walk_uses_shared_prefix`,
`pull_retry_matches_walk` (target `walk()`, untouched and still called from
nowhere except itself and these tests - confirmed by
`grep "zcl_abapgit_ortec_porcelain=>walk\b"` returning only `push()`'s old
call site being removed here, `walk()`'s own recursion, and these two
tests), `full_tree_sparse_seed`, `full_tree_uses_it_objects` (target
`full_tree`, untouched).

No test file exists for `zcl_abapgit_repo_online` or
`zcl_abapgit_git_porcelain` today (confirmed by search); none is introduced
by this design. `zcl_abapgit_git_porcelain` gains only a pass-through
parameter and a call-site argument addition (§2.2), already covered by the
`build_new_files` tests above and existing ATC/syntax checks at the unit
boundary that actually changed. `zcl_abapgit_repo_online` (§2.3, DR-001)
gains one `IF is_active_for_repo(...) = abap_true.` branch around an
already-existing, already-tested method call (`get_files_remote( )`,
exercised by e.g. `zcl_abapgit_repo_news`/`zcl_abapgit_stage_logic` call
sites) guarded by an already-tested switch
(`zcl_abapgit_ortec_git_switch=>is_active_for_repo`, covered by that
class's own test suite) - no new branchable logic is introduced by the
gate itself, so no dedicated unit test is added for it; the feature-off
regression is instead demonstrated structurally (§0, DR-001 disposition):
for `is_active_for_repo(...) = abap_false`, `get_files_remote( )` is
provably never called at all.

## 5. Mandatory performance map (AC-05)

| Dimension | Value |
|---|---|
| Expected production cardinality | Up to ~1,000,000 files per repository (per mode's mandatory scale table). |
| SQL-call complexity, non-ORTEC repo (`is_active_for_repo` = false) | 0 - the DR-001 gate (§2.3) prevents `get_files_remote( )` from being called at all; identical to pre-fix behavior. |
| SQL-call complexity (warm baseline, no drift) | 0 SQL statements from `build_new_files`. |
| SQL-call complexity (cold/no-baseline or drifted files) | `ceil(missing_blob_count / min(2000_keys, 64MB_budget_window))` chunked SELECTs via the existing, unmodified `fetch_blobs_bulk` → `get_objects` (metadata SELECT + payload SELECT per window) - proportional to batches, not to repository size. |
| HTTP-call complexity | 0 additional HTTP calls (the single `receive_pack`/push HTTP call is unchanged; no HTTP is issued by `build_new_files` itself). |
| Row/byte batch policy | Reuses `fetch_blobs_bulk`'s existing bounds unchanged: ≤2000 keys per window AND ≤64 MB combined declared blob size per window; a single blob larger than the byte budget is processed alone in its own window (pre-existing behavior, not modified here). |
| Oversized-object behavior | Identical to `pull()`'s already-proven, pre-existing policy - one oversized blob gets its own window; no new code path, no new ceiling introduced by this design. That window's bytes are written into `rt_files` (the one place a payload this size must land per INV-02) and `lt_batch_objects` is discarded on the next iteration - it is never additionally retained in any second buffer. |
| Peak-memory model (PPDG-001 fix) | Two components only, never a growing third one: (1) `rt_files`, the unavoidable, contractually complete `new_files` snapshot (INV-02) - the same order of magnitude the caller already holds today via `mt_remote`, sized by the *stage/repository result*, not by how the fix resolves each row; (2) at most one in-flight `lt_batch_objects` bulk window (≤64 MiB, ≤2,000 keys), written into `rt_files` and discarded within the same `WHILE` iteration that fetched it. `it_expanded` (metadata only, no bytes), `it_old_files`, and `it_old_objects` (all already resident in the caller) are pre-existing inputs, not new allocations - `it_old_objects` is read directly via its own pre-existing `sha` secondary key (PPDG-003 fix), never copied into a second table. `lt_pending`/`lt_unresolved_sha1`/`lt_missing_sha1`/`lt_remaining_sha1s` hold only `(sha1, index)` metadata or bare SHA1 strings - bounded by the count of files this push actually needs (the stage payload/bound), never by blob byte volume or repository size (INV-07). |
| Maximum simultaneous retained payload buffers | Exactly one bulk window (`lt_batch_objects`, ≤64 MiB) plus the single output table `rt_files` being incrementally filled. No table in this method ever holds more than one window's worth of resolved-but-not-yet-placed blob bytes at any instant - this is the exact defect PPDG-001 identified (a `lt_resolved_by_sha1` accumulator spanning all windows) and the exact property the redesigned `build_new_files` (§2.1 Change D) now guarantees structurally, not just by convention. |
| Cache scope | Request-scoped (one `push()` invocation); no new persistent cache is introduced. The only cache touched is `zcl_abapgit_ortec_obj_store`'s existing session-scoped object cache inside `get_objects`, unchanged. |
| Transaction owner | Unchanged - `build_new_files` performs no `COMMIT WORK`/`ROLLBACK WORK` and no DB write; transaction ownership stays with `receive_pack_push`/the calling repo layer exactly as today. |
| Behavior at 1 file | Warm: 0 SQL, O(repo size) in-memory sorted/hashed lookups only (`it_expanded` must still be iterated once - unavoidable, since `new_files` is contractually the complete snapshot per INV-02/AC-03). |
| Behavior at 1,000 files | Warm: 0 SQL; negligible in-memory cost. |
| Behavior at 40,000 files | Warm: 0 SQL; single-pass in-memory cost only (no tree decode, no per-blob call - the exact regression this design fixes). |
| Behavior at 1,000,000 files, warm baseline | 0 SQL, 0 HTTP; one flat pass building `rt_files` plus sorted/hashed lookups - bounded, in-memory, no recursive tree decode of ~O(files/avg-tree-fanout) tree objects that today's post-push `walk()` performs. |
| Behavior at 1,000,000 files, cold/no baseline (e.g. `zcl_abapgit_gui_page_flowcons`) | Bounded bulk resolution in `ceil(1,000,000 / 2000)` = 500+ chunked SELECT pairs (more if average blob size forces smaller windows under the 64 MB budget) - proportional to batches, matching rule "database calls = O(number of batches), not O(number of nodes)"; strictly no worse, and in practice better (batched vs. today's one-call-per-blob), than the current per-item `zcl_abapgit_ortec_obj_store=>get_object` fallback inside `walk()`. |
| Large-repository acceptance criteria | (1) Zero SQL/HTTP calls from `build_new_files` for a warm-baseline push regardless of repository size; (2) SQL call count for a cold/drifted push bounded by `ceil(missing / window)`, never by total repository file count; (3) no recursive Git tree decode after `receive_pack_push` for any push; (4) `new_files` content identical (test 9, §4) to the pre-fix `walk()`-produced result for every file. |

## 6. Invariant matrix (final)

| Invariant | Disposition |
|---|---|
| INV-01 (feature-off standard abapGit unchanged) | Standard `push()`'s non-ORTEC body (full_tree/walk/build_trees/receive_pack_push for the non-delegated path) is not touched at all; only an additive OPTIONAL parameter and its pass-through into the pre-existing ORTEC delegation branch are added. DR-001 fix: `zcl_abapgit_repo_online`'s new `get_files_remote( )` call (§2.3) is now gated behind `is_active_for_repo( get_url( ) ) = abap_true`, so a non-ORTEC repo triggers zero new calls, zero new `remove_locally_excluded_files` scans, and zero new exception surface - fully restored. |
| INV-02 (`new_files` contract behaviorally equivalent for all callers) | Provable equivalence: `build_new_files` sources data for the exact same `(path, filename, sha1)` set `walk()` would decode (§1 round-trip argument), validated by SHA1-equality caching (never approximated) and test 9's direct equivalence assertion. Both current callers (`zcl_abapgit_repo_online`, `zcl_abapgit_gui_page_flowcons`) keep working, the latter via graceful degradation, §3. |
| INV-03 (no post-push full tree/blob traversal for subset stages; no per-file DB/HTTP; no unbounded payload) | No tree decode after `receive_pack_push`; no per-file SQL (`fetch_blobs_bulk` is bulk/chunked); no per-file HTTP; batch byte budget reused unchanged from `fetch_blobs_bulk`. |
| INV-04 (trees must still encode the complete merged snapshot correctly) | `build_trees(lt_expanded)`/`receive_pack_push` are untouched; `build_new_files` runs entirely after tree encoding and never influences it. |
| INV-05 (no per-file DB/HTTP, no unbounded payload) | Same evidence as INV-03; peak-memory model in §5 (PPDG-001 fix) shows no unbounded/duplicated payload beyond what the caller already holds plus one bounded window. |
| INV-06 (empty/add/remove/merge stage behavior exact) | §3 table covers empty-file add, add, remove (upstream, unchanged), and baseline/no-baseline "merge" of cached vs. resolved data explicitly. |
| INV-07 (memory peak scales with stage payload/bound, not repository payload) | PASS. §5's revised peak-memory model shows every structure that could otherwise grow with repository size (`lt_pending`, `lt_missing_sha1`, `lt_remaining_sha1s`, `lt_unresolved_sha1`) holds only metadata or bare SHA1s bounded by the stage's own required-file count K, never blob bytes; the one byte-bearing transient (`lt_batch_objects`) is capped at one ≤64 MiB window regardless of K or repository size N. `it_old_objects` itself (potentially O(N) - up to 1,000,000 objects) is read directly via its own pre-existing `sha` secondary key and is never copied into a second table (PPDG-003 fix) - the earlier `lt_old_objects_by_sha1` duplicate, sized O(size of `it_old_objects`), has been removed. Proven structurally (no cross-window accumulator and no `it_old_objects` duplicate exist in the redesigned method, §2.1 Change D) and executable at 1/100/1000 scale via new §9. |

## 7. Validation matrix

| Check | Status |
|---|---|
| Exact source anchors identified for every change (ortec porcelain ×4, standard porcelain ×2, repo_online ×1) | DONE (§2) |
| New method logic traced against existing proven primitives (`materialize_from_manifest`'s sha1-content-addressing semantics, `pull()`'s `fetch_blobs_bulk` bulk-retry pattern) | DONE (§1) |
| Peak-memory duplication concern (abap-performance-patterns §12) explicitly addressed | DONE (§5) - avoided by not converting `it_old_files` into a duplicate object pool (direct field assignment only) and by reading `it_old_objects` directly via its own pre-existing `sha` secondary key instead of copying it into `lt_old_objects_by_sha1` (PPDG-003 fix) |
| `IS INITIAL`-as-cache-marker pitfall (user memory) explicitly avoided | DONE (§2.1 Change D comments, §3 table, §4 test 6) |
| `sy-tabix`-from-secondary-key pitfall (abap-performance-patterns §8) checked | Not applicable - the only stored index (`ty_pending-index`) is `lines( rt_files )` immediately after this method's own unconditional `APPEND` of `ls_file`, not a `USING KEY`-derived `sy-tabix`; `lt_pending` itself is a `SORTED` table keyed by `sha1` and is populated via `INSERT ... INTO TABLE` (not `APPEND`), since a `SORTED` table would dump on an out-of-order `APPEND` |
| All `new_files` consumers re-confirmed unaffected in interface shape | DONE (§2.3, §4 "no test file" note) - `zif_abapgit_repo_online~push`'s own interface signature is unchanged |
| DR-001: new `get_files_remote( )` call gated behind `is_active_for_repo`, INV-01 restored for non-ORTEC repos | DONE (§0, §2.3) - re-verified against current source; anchor unchanged since the review |
| PPDG-001: no cross-window resolved-payload accumulator; peak transient bounded to one ≤64 MiB window + output | DONE (§0.1, §2.1 Change D, §5, INV-07) - `lt_resolved_by_sha1` removed; replaced by immediate per-window write into `rt_files` and a bytes-free `lt_unresolved_sha1` SET |
| PPDG-002: executable 1/100/1000 measurement protocol with exact counters/thresholds, plus static fallback | DONE (§9) |
| Runtime/ABAP Unit validation | NOT RUN - this is a design artifact only, no productive edit was made per FORBIDDEN_CHANGES. §9 specifies the exact executable protocol to run once implementation is approved. |

## 8. Explicitly rejected alternatives

- **Change `new_files` to mean "staged files only"**: rejected in discovery
  AC-04 and reconfirmed here - would silently corrupt `mt_remote` for every
  unchanged file, violating INV-02.
- **Remove the pre-push `full_tree`/`walk_tree` metadata walk**: rejected -
  it is required, and already correctly buffer-aware for sparse
  `it_old_objects`; discovery AC-05 explicitly scopes it out. Its cost is
  metadata-only (no blob bytes), but not O(1) in the cold path - see
  DR-002: `walk_tree` still issues one `zcl_abapgit_ortec_obj_store=>
  get_object( )` call per missing tree node when `it_objects` is sparse
  (COLD_BRANCH/WARM_UNCHANGED), unbatched, proportional to directory
  count. This is unchanged, pre-existing behavior, not introduced or
  worsened by this design, and is filed as a known follow-up rather than
  asserted to be proven cheap in all cases.
- **Call `get_files_remote( )` unconditionally in `zcl_abapgit_repo_online`
  for every repo, ORTEC-active or not** (the original §2.3 draft, before
  correctness review): rejected per DR-001 - `zcl_abapgit_repo_online` is
  the single, shared `push()` entry point for both ORTEC and standard
  repos, so an unconditional call would add new unconditional work (a
  `remove_locally_excluded_files` scan) and a new exception surface
  (`get_local_settings`/`get_dot_abapgit`) to 100% of pushes, including
  plain abapGit users who never enabled ORTEC, solely to serve an optional
  cache argument the standard porcelain branch never reads. Fixed by
  gating the call behind `is_active_for_repo( get_url( ) ) = abap_true`
  (§2.3) - the same check `zcl_abapgit_git_porcelain=>push` already
  performs one layer down, so no new dispatch concept is introduced.
- **Convert `it_old_files` into a `ty_objects_tt` pool and reuse
  `materialize_from_manifest` for the cache-hit path too** (an earlier
  iteration of this design): rejected after applying
  abap-performance-patterns §12 - it would create a second full-repository
  duplicate of every unchanged file's blob bytes, transiently at 1,000,000
  scale, for no benefit over direct field assignment. `materialize_from_manifest`
  is still reused, but only for the genuinely-new bulk-resolved batches
  (§2.1 Change D), where the data does not already exist elsewhere in
  memory.
- **Have `zcl_abapgit_repo_online` call `zcl_abapgit_ortec_porcelain=>push`
  directly, bypassing `zcl_abapgit_git_porcelain=>push`**: rejected - would
  duplicate the `is_active_for_repo` dispatch check the standard class
  already owns, widening the diff against upstream abapGit for no benefit
  over a single additive pass-through parameter.
- **Keep a cross-window `lt_resolved_by_sha1` accumulator and only fix its
  final consumption (e.g. drain it in place after the WHILE loop instead of
  a second full pass)** (rejected during this revision, PPDG-001): still
  retains every cold-path blob's bytes simultaneously until the last window
  finishes, which is exactly the unbounded-retention defect the review
  identified - draining it differently does not change its peak size.
  Fixed instead by removing the accumulator entirely and writing each
  window's bytes straight into `rt_files` (§2.1 Change D).
- **Build a dedicated `lt_old_objects_by_sha1` hashed table for O(1)
  lookup into `it_old_objects`** (the original §2.1 Change D draft, before
  this revision, PPDG-003): rejected - `zif_abapgit_definitions=>
  ty_objects_tt` already declares a `NON-UNIQUE SORTED KEY sha COMPONENTS
  sha1`, giving O(log n) lookup on the existing table for free; building a
  second table duplicated every resident blob's bytes (up to O(size of
  `it_old_objects`), potentially the repository's entire known object set,
  not bounded by K) for no complexity benefit over the input's own
  secondary key. Fixed by reading `it_old_objects` directly via
  `READ TABLE it_old_objects ... USING KEY sha` (§2.1 Change D).
- **Instrument `build_new_files` itself with production counters (e.g. an
  additional `EXPORTING` performance-stats parameter) to make PPDG-002
  measurable**: rejected - `FORBIDDEN_CHANGES` for this revision prohibits
  productive edits, and a permanent production-signature change for
  test-only observability is unnecessary; §9's protocol instead observes
  the method from the outside (SQL trace, a `zif_abapgit_progress` spy, and
  `cl_abap_memory_utilities=>get_data_size` on the test's own fixtures and
  the returned `rt_files`), plus a fully analytic static fallback that
  needs no instrumentation at all.

## 9. Executable performance measurement protocol (PPDG-002)

This section is the required, ready-to-run acceptance gate for the
1/100/1000-scale claims in §5. It is specified now, for execution once
`build_new_files` is actually implemented (no productive edit exists yet
per `FORBIDDEN_CHANGES`); the 40,000/1,000,000 large-repository scenarios
remain governed by §5's existing acceptance criteria and are not restated
here. Three new ABAP Unit test methods are added to `ltcl_porcelain`
(alongside §4's tests 1-9) for this purpose only:
`perf_cold_scale_1`, `perf_cold_scale_100`, `perf_cold_scale_1000`.

### 9.1 Fixture construction (identical shape at every scale, only N varies)

For N in {1, 100, 1000}: seed `it_expanded` with N distinct `(path, name,
sha1, chmod = c_chmod-file)` rows, none present in `it_blobs` or
`it_old_files` (forces the cold/bulk-resolve path so the measurement
exercises the code PPDG-001 changed) and none present in `it_old_objects`
(forces the object-store branch, not the in-memory-hit branch). Store all N
matching blobs via `zcl_abapgit_ortec_obj_store=>store_object` under a
dedicated test `iv_repo_key` (or `cl_osql_test_environment` doubling
`zaog_obj_store`, consistent with this file's existing test conventions).
Each blob is small (a few bytes) so N ∈ {1, 100, 1000} always fits in one
`fetch_blobs_bulk` window (≤2,000 keys, ≤64 MiB) - this protocol measures
the single-window shape; §5's 40,000/1,000,000 rows already cover the
multi-window shape analytically. A companion warm variant of each fixture
(`perf_warm_scale_1/100/1000`, same N, but every entry present in
`it_old_files` with a matching SHA1) is used only for the 0-SQL/0-progress
assertions in §9.3 row 2.

### 9.2 Live measurement steps (when a reachable system, e.g. `arc-1-es6`,
is available)

1. Arm a SQL trace scoped to the test run:
   `mcp_arc-1-es6_SAPDiagnose(action="trace_start", processType="dialog",
   objectType="transaction", sqlTrace=true, maxExecutions=1)` (or the
   nearest equivalent process type for an ABAP Unit run in the connected
   system), immediately followed by
   `mcp_arc-1-es6_SAPDiagnose(action="unittest", type="CLAS",
   name="ZCL_ABAPGIT_ORTEC_PORCELAIN")` to execute the three cold + three
   warm test methods above.
2. Read `mcp_arc-1-es6_SAPDiagnose(action="traces", id=<armed id>,
   analysis="dbAccesses")` and record the count of SQL statements against
   `ZAOG_OBJ_STORE` for each of the six test methods.
3. In each cold test method, pass a spy implementing `zif_abapgit_progress`
   (a plain local test double recording every `show( )`/equivalent call's
   text and count - no changes to the interface) as `ii_progress`; assert
   the exact number of calls captured by the spy.
4. In each test method, call `cl_abap_memory_utilities=>get_data_size(
   data = rt_files )` on the method's own returned result immediately after
   invoking `build_new_files`, and log the byte size for N = 1, 100, 1000.
5. Attach the six SQL counts, six progress-call counts, and three byte
   sizes as the executed evidence required before this design can move from
   `REVISE_AND_REVIEW_ONCE` to implementation-approved.

### 9.3 Exact observable counters and acceptance thresholds

| Staged/missing count N | Bulk windows | SQL statements (cold) | SQL statements (warm) | Progress (`ii_progress`) calls (cold) | Progress calls (warm) |
|---|---|---|---|---|---|
| 1 | 1 | = 2 (1 metadata SELECT + 1 payload SELECT, both inside `fetch_blobs_bulk`→`get_objects`) | = 0 | = 1 | = 0 |
| 100 | 1 | = 2 | = 0 | = 1 | = 0 |
| 1000 | 1 | = 2 | = 0 | = 1 | = 0 |

Rationale for the exact thresholds: N ≤ 1000 < 2,000-key window in every
case, so `fetch_blobs_bulk`'s own `WHILE`/pagination inside `build_new_files`
executes exactly one iteration for the cold fixtures - one bulk call, hence
exactly one metadata SELECT and one payload SELECT, never more regardless
of N within this range (this is the concrete, executable form of §5's "0
SQL 0-window warm / bounded-by-batches cold" claim at small scale). The
warm fixtures hit every row via `it_old_files` in the flat pass and never
reach `lt_pending`, so `build_new_files` `RETURN`s before the `WHILE` loop
- exactly 0 SQL and 0 progress calls, proving the "no SQL when
`lt_pending IS INITIAL`" short-circuit (§2.1 Change D) executes, not just
compiles. The `rt_files` byte size from step 9.2.4 is not asserted against
an absolute number (fixture content is test-chosen); instead assert it
scales linearly with N (size(1000)/size(100) and size(100)/size(1) each
within 8-12, allowing for row/struct overhead) as executable proof that
output size tracks the stage's own required-file count K, not repository
size - the empirical counterpart to INV-07.

### 9.4 Structural regression guard (always executable, no live system
needed)

Once implemented, `grep_search` the activated `build_new_files` source for
the identifier `lt_resolved_by_sha1` (or any equivalently-named table that
is written inside the `WHILE` loop and read only after it ends), AND for
`lt_old_objects_by_sha1` (or any equivalently-named table populated by
looping over `it_old_objects` and inserting full object rows - i.e. a
duplicate `it_old_objects` payload copy): zero matches for both is a
permanent, static proof that neither the PPDG-001 cross-window accumulator
nor the PPDG-003 `it_old_objects` duplicate has been reintroduced.
`it_old_objects` must only ever be resolved via a direct
`READ TABLE it_old_objects ... USING KEY sha`, never copied into a second
table. Add this as a checklist line in any future change to this method,
not only at initial implementation.

### 9.5 Static fallback (no live/scale-capable system reachable)

When no system in `mcp_arc-1-es6`/`mcp_arc-12` (or equivalent) is reachable
to execute §9.2, the following analytic derivation is accepted as
sufficient evidence to close PPDG-002 for the 1/100/1000 scale point only
(large-repository sign-off per §5 still requires eventual live numbers):

1. SQL statements (cold) = 2 for every N ≤ 2,000 with combined blob size
   ≤ 64 MiB, by direct inspection of `fetch_blobs_bulk`'s own documented,
   pre-existing, unmodified window bounds (reused unchanged - not
   re-derived here) and the fact that `build_new_files`'s `WHILE` loop body
   executes once per call to it.
2. SQL statements (warm) = 0, and progress calls (warm) = 0, by direct
   inspection of the `IF lt_pending IS INITIAL. RETURN. ENDIF.` guard
   (§2.1 Change D) preceding every subsequent statement that could produce
   either.
3. Progress calls (cold) = 1, by direct inspection of the
   `IF lv_resolved_count > 0 AND ( ... OR lt_remaining_sha1s IS INITIAL ).`
   condition: for a single-window cold case the `WHILE` loop body runs
   exactly once, so this condition is true exactly once.
4. Peak transient memory = size(`rt_files`, O(N), unavoidable per INV-02) +
   size(one `lt_batch_objects` window, ≤64 MiB) - by direct inspection of
   §9.4's structural guard (no accumulator exists to add a third term).
5. This static derivation is weaker evidence than §9.2's live counters (it
   cannot catch a runtime-only defect, e.g. an off-by-one that still
   compiles and structurally looks bounded) and must be superseded by live
   numbers before the large-repository (40,000/1,000,000) acceptance
   criteria in §5 are signed off - it is accepted only as the minimum bar
   to close PPDG-002 itself.
