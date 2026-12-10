"! <p class="shorttext synchronized">ORTEC Git Repository State Manager</p>
"! Manages persistent repository/branch state in ZAOG_REPO_STATE.
CLASS zcl_abapgit_ortec_repo_state DEFINITION
  PUBLIC
  FINAL
  CREATE PUBLIC.

  PUBLIC SECTION.

    TYPES ty_repo_key TYPE c LENGTH 12.

    TYPES: BEGIN OF ty_state,
             repo_key     TYPE ty_repo_key,
             branch_name  TYPE string,
             remote_url   TYPE string,
             curr_commit  TYPE zif_abapgit_git_definitions=>ty_sha1,
             fetch_commit TYPE zif_abapgit_git_definitions=>ty_sha1,
             fetch_ts     TYPE timestampl,
             is_shallow   TYPE abap_bool,
             deepen_lvl   TYPE i,
           END OF ty_state.

    "! Get state for repo+branch.
    "! @parameter iv_repo_key |
    "! Repository key
    "! @parameter iv_branch_name |
    "! Branch ref name
    "! @parameter rs_state |
    "! State record
    CLASS-METHODS get_state
      IMPORTING iv_repo_key     TYPE ty_repo_key
                iv_branch_name  TYPE string
      RETURNING VALUE(rs_state) TYPE ty_state.

    "! Update state after successful fetch.
    "! @parameter iv_repo_key |
    "! Repository key
    "! @parameter iv_branch_name |
    "! Branch ref name
    "! @parameter iv_url |
    "! Remote URL
    "! @parameter iv_commit |
    "! Fetched commit SHA1
    "! @parameter iv_deepen |
    "! Deepen level
    "! @raising zcx_abapgit_ortec_git |
    "! On error
    CLASS-METHODS update_after_fetch
      IMPORTING iv_repo_key    TYPE ty_repo_key
                iv_branch_name TYPE string
                iv_url         TYPE string
                iv_commit      TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_deepen      TYPE i DEFAULT 1
      RAISING   zcx_abapgit_ortec_git.

    "! Check if state exists for repo+branch.
    "! @parameter iv_repo_key |
    "! Repository key
    "! @parameter iv_branch_name |
    "! Branch ref name
    "! @parameter rv_has |
    "! ABAP_TRUE if state exists
    CLASS-METHODS has_state
      IMPORTING iv_repo_key    TYPE ty_repo_key
                iv_branch_name TYPE string
      RETURNING VALUE(rv_has)  TYPE abap_bool.

    "! Clear state for a repository.
    "! @parameter iv_repo_key |
    "! Repository key
    CLASS-METHODS clear_state
      IMPORTING iv_repo_key TYPE ty_repo_key.

    "! Reset fetch_commit for a single branch so the next fetch negotiation
    "! sends no have-lines for that branch, forcing the server to deliver
    "! a complete (non-thin) pack. The object store is NOT touched; existing
    "! objects remain as delta-base context for the fresh fetch.
    "! @parameter iv_repo_key |
    "! Repository key
    "! @parameter iv_branch_name |
    "! Branch ref name whose fetch_commit should be blanked
    CLASS-METHODS reset_fetch_commit
      IMPORTING iv_repo_key    TYPE ty_repo_key
                iv_branch_name TYPE string.

    "! Derive repo_key from URL.
    "! Looks up existing entries by URL hash.
    "! @parameter iv_url |
    "! Remote URL
    "! @parameter rv_key |
    "! Repository key (empty if not found)
    CLASS-METHODS get_repo_key_for_url
      IMPORTING iv_url        TYPE string
      RETURNING VALUE(rv_key) TYPE ty_repo_key.

    "! Get all fully-materialised commit SHA1s for a repository.
    "! Returns commits recorded in ZAOG_COMMIT_HIST; falls back to
    "! ZAOG_REPO_STATE fetch_commit entries if the history table is empty.
    "! @parameter iv_repo_key |
    "! Repository key
    "! @parameter rt_commits |
    "! Table of known-complete commit SHA1s
    CLASS-METHODS get_complete_commits
      IMPORTING iv_repo_key       TYPE ty_repo_key
      RETURNING VALUE(rt_commits) TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    "! Derive repo_key from URL, creating a new key if none exists.
    "! Uses first 12 chars of SHA1(URL) as key.
    "! @parameter iv_url |
    "! Remote URL
    "! @parameter rv_key |
    "! Repository key (always non-empty)
    CLASS-METHODS get_or_create_repo_key_for_url
      IMPORTING iv_url        TYPE string
      RETURNING VALUE(rv_key) TYPE ty_repo_key.

    "! Invalidate a tip commit from history and state so the next have-negotiation
    "! does not advertise it as fully materialised. Used when the object store
    "! is found to be tree-incomplete for this commit. Existing objects are kept
    "! as delta bases for the subsequent repair fetch.
    "! @parameter iv_repo_key | Repository key
    "! @parameter iv_commit | Commit SHA1 to de-register as complete
    "! @parameter iv_branch_name | Branch ref name (optional; if omitted, all
    "!   state rows for this commit are cleared)
    CLASS-METHODS invalidate_tip_commit
      IMPORTING iv_repo_key    TYPE ty_repo_key
                iv_commit      TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_branch_name TYPE string OPTIONAL.

    "! Invalidate ALL fully-materialised commit history and ALL branches'
    "! fetch_commit pointers for this repository (not just one commit or
    "! branch). Stronger self-heal than invalidate_tip_commit/
    "! reset_fetch_commit, used when a walk failure shows the persistent
    "! store is missing objects for a commit ZAOG_COMMIT_HIST claims is
    "! complete, but it is unclear WHICH commit or shared ancestor is
    "! actually incomplete - all branches of a repo share the same have-set,
    "! so per-commit/per-branch invalidation is not reliable in that case.
    "! With no haves left to advertise, the next fetch negotiation degrades
    "! to a deepen/full-clone request, guaranteeing a complete,
    "! self-contained pack from the server. Existing objects in the
    "! persistent store are NOT deleted; they remain available as
    "! delta-base/walk-recovery context.
    "! @parameter iv_repo_key | Repository key
    CLASS-METHODS invalidate_all_history
      IMPORTING iv_repo_key TYPE ty_repo_key.

    CLASS-METHODS prepare_full_snapshot
      IMPORTING
        iv_repo_key    TYPE ty_repo_key
        iv_branch_name TYPE string
        iv_url         TYPE string
        iv_commit      TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING
        zcx_abapgit_ortec_git.

  PROTECTED SECTION.
  PRIVATE SECTION.
    " Unit-test fault injection only; never set by production code.
    CLASS-DATA gv_test_fail_hash   TYPE abap_bool.
    CLASS-DATA gv_test_fail_modify TYPE abap_bool.

    "! Raises when the unit-test URL hash fault is injected
    "! @raising zcx_abapgit_exception | Simulated hash failure
    CLASS-METHODS raise_if_test_fail_hash
      RAISING zcx_abapgit_exception.

    "! MODIFY zaog_repo_state; returns sy-subrc (test seam)
    CLASS-METHODS modify_row
      IMPORTING is_row          TYPE zaog_repo_state
      RETURNING VALUE(rv_subrc) TYPE sysubrc.
ENDCLASS.


CLASS zcl_abapgit_ortec_repo_state IMPLEMENTATION.
  METHOD prepare_full_snapshot.

    DATA lv_branch TYPE c LENGTH 255.
    DATA lv_ts     TYPE timestampl.
    DATA ls_row    TYPE zaog_repo_state.

    lv_branch = iv_branch_name.
    GET TIME STAMP FIELD lv_ts.

    SELECT SINGLE * FROM zaog_repo_state
      INTO ls_row
      WHERE repo_key    = iv_repo_key
        AND branch_name = lv_branch.

    IF sy-subrc <> 0.
      CLEAR ls_row.
      ls_row-repo_key    = iv_repo_key.
      ls_row-branch_name = lv_branch.
    ENDIF.

    ls_row-remote_url = iv_url.

    TRY.
        raise_if_test_fail_hash( ).
        ls_row-url_hash = zcl_abapgit_hash=>sha1_string( iv_url ).
      CATCH zcx_abapgit_exception INTO DATA(lx_hash).
        RAISE EXCEPTION NEW zcx_abapgit_ortec_git( iv_text  = |Failed to hash repository URL|
                                                   previous = lx_hash ).
    ENDTRY.

    ls_row-curr_commit  = iv_commit.
    ls_row-fetch_commit = iv_commit.
    ls_row-fetch_ts     = lv_ts.
    ls_row-is_shallow   = abap_false.
    ls_row-deepen_lvl   = 0.
    ls_row-changed_by   = sy-uname.
    ls_row-changed_at   = lv_ts.

    " SNAP_STATE is intentionally not set here.
    " Publication remains owned by MAT_STATE.
    IF modify_row( ls_row ) <> 0.
      zcx_abapgit_ortec_git=>raise( |Failed to prepare repository state for { iv_commit }| ).
    ENDIF.

  ENDMETHOD.

  METHOD get_state.
    DATA ls_row TYPE zaog_repo_state.
    DATA lv_branch TYPE c LENGTH 255.
    lv_branch = iv_branch_name.
    SELECT SINGLE * FROM zaog_repo_state INTO ls_row
      WHERE repo_key    = iv_repo_key
        AND branch_name = lv_branch.
    IF sy-subrc = 0.
      rs_state-repo_key     = ls_row-repo_key.
      rs_state-branch_name  = ls_row-branch_name.
      rs_state-remote_url   = ls_row-remote_url.
      rs_state-curr_commit  = ls_row-curr_commit.
      rs_state-fetch_commit = ls_row-fetch_commit.
      rs_state-fetch_ts     = ls_row-fetch_ts.
      rs_state-is_shallow   = ls_row-is_shallow.
      rs_state-deepen_lvl   = ls_row-deepen_lvl.
    ENDIF.
  ENDMETHOD.

  METHOD update_after_fetch.
    DATA ls_row TYPE zaog_repo_state.
    DATA lv_ts  TYPE timestampl.
    GET TIME STAMP FIELD lv_ts.
    ls_row-repo_key     = iv_repo_key.
    ls_row-branch_name  = iv_branch_name.
    ls_row-remote_url   = iv_url.
    TRY.
        raise_if_test_fail_hash( ).
        ls_row-url_hash = zcl_abapgit_hash=>sha1_string( iv_url ).
      CATCH zcx_abapgit_exception.
        ls_row-url_hash = ''.
    ENDTRY.
    ls_row-curr_commit  = iv_commit.
    ls_row-fetch_commit = iv_commit.
    ls_row-fetch_ts     = lv_ts.
    ls_row-is_shallow   = abap_true.
    ls_row-deepen_lvl   = iv_deepen.
    ls_row-changed_by   = sy-uname.
    ls_row-changed_at   = lv_ts.
    IF modify_row( ls_row ) <> 0.
      zcx_abapgit_ortec_git=>raise( |Failed to update repo state| ).
    ENDIF.
  ENDMETHOD.

  METHOD has_state.
    DATA lv_dummy TYPE c LENGTH 12.
    DATA lv_branch TYPE c LENGTH 255.
    lv_branch = iv_branch_name.
    SELECT SINGLE repo_key FROM zaog_repo_state INTO lv_dummy
      WHERE repo_key    = iv_repo_key
        AND branch_name = lv_branch.
    rv_has = boolc( sy-subrc = 0 ).
  ENDMETHOD.

  METHOD reset_fetch_commit.
    DATA lv_branch TYPE c LENGTH 255.
    lv_branch = iv_branch_name.
    UPDATE zaog_repo_state
      SET fetch_commit = ''
      WHERE repo_key    = iv_repo_key
        AND branch_name = lv_branch.
  ENDMETHOD.

  METHOD clear_state.
    DELETE FROM zaog_repo_state WHERE repo_key = iv_repo_key.
  ENDMETHOD.

  METHOD get_repo_key_for_url.
    DATA lv_url_hash TYPE c LENGTH 40.
    TRY.
        raise_if_test_fail_hash( ).
        lv_url_hash = zcl_abapgit_hash=>sha1_string( iv_url ).
      CATCH zcx_abapgit_exception.
        RETURN.
    ENDTRY.
    SELECT SINGLE repo_key FROM zaog_repo_state INTO rv_key
      WHERE url_hash = lv_url_hash.
  ENDMETHOD.

  METHOD get_complete_commits.
    DATA lv_fc      TYPE zaog_repo_state-fetch_commit.
    DATA lt_fc      TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_hist    TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_seen    TYPE HASHED TABLE OF zif_abapgit_git_definitions=>ty_sha1
                         WITH UNIQUE KEY table_line.
    DATA lv_commit  TYPE zif_abapgit_git_definitions=>ty_sha1.

    " Every branch's own recorded fetch_commit is an equally valid "have"
    " candidate as anything in the history table - each is independently
    " verified (is_commit_complete) before ever being trusted, so offering
    " more candidates only helps have-negotiation find a useful shared
    " ancestor, never hurts. Previously this was "history table OR (if
    " empty) repo_state", which meant a single stale/incomplete history-
    " table row could permanently hide every other branch's fetch_commit
    " from negotiation, even though those branches were fully fetched and
    " typically share most of their object graph as common ancestry.
    SELECT DISTINCT commit_sha1 FROM zaog_commit_hist
      INTO TABLE lt_hist
      WHERE repo_key = iv_repo_key.
    LOOP AT lt_hist INTO lv_commit.
      IF NOT line_exists( lt_seen[ table_line = lv_commit ] ).
        INSERT lv_commit INTO TABLE lt_seen.
        APPEND lv_commit TO rt_commits.
      ENDIF.
    ENDLOOP.

    SELECT DISTINCT fetch_commit FROM zaog_repo_state
      INTO TABLE @lt_fc
      WHERE repo_key    = @iv_repo_key
        AND fetch_commit <> ''.
    LOOP AT lt_fc INTO lv_fc.
      IF NOT line_exists( lt_seen[ table_line = lv_fc ] ).
        INSERT lv_fc INTO TABLE lt_seen.
        APPEND lv_fc TO rt_commits.
      ENDIF.
    ENDLOOP.
  ENDMETHOD.

  METHOD get_or_create_repo_key_for_url.
    " Try existing lookup first
    rv_key = get_repo_key_for_url( iv_url ).
    IF rv_key IS NOT INITIAL.
      RETURN.
    ENDIF.
    " Generate new key: first 12 chars of SHA1(URL)
    DATA lv_sha TYPE c LENGTH 40.
    TRY.
        raise_if_test_fail_hash( ).
        lv_sha = zcl_abapgit_hash=>sha1_string( iv_url ).
      CATCH zcx_abapgit_exception.
        lv_sha = '000000000000'.
    ENDTRY.
    rv_key = lv_sha(12).
  ENDMETHOD.

  METHOD invalidate_all_history.
    DELETE FROM zaog_commit_hist WHERE repo_key = iv_repo_key.
    UPDATE zaog_repo_state
      SET fetch_commit = ''
      WHERE repo_key = iv_repo_key.
  ENDMETHOD.

  METHOD invalidate_tip_commit.
    DATA lv_branch TYPE c LENGTH 255.
    " Remove this commit from the complete-commit history so have-negotiation
    " no longer advertises it as fully materialised.
    DELETE FROM zaog_commit_hist
      WHERE repo_key    = iv_repo_key
        AND commit_sha1 = iv_commit.
    " Blank fetch_commit in state row(s) referencing this commit so Phase 3
    " (reconstitute from store) does not fire for it again.
    IF iv_branch_name IS SUPPLIED AND iv_branch_name IS NOT INITIAL.
      lv_branch = iv_branch_name.
      UPDATE zaog_repo_state
        SET fetch_commit = ''
        WHERE repo_key    = iv_repo_key
          AND branch_name = lv_branch
          AND fetch_commit = iv_commit.
    ELSE.
      " Branch unknown - clear all state rows with this commit as tip (safe:
      " forces a fresh fetch for every branch that had it as their tip).
      UPDATE zaog_repo_state
        SET fetch_commit = ''
        WHERE repo_key    = iv_repo_key
          AND fetch_commit = iv_commit.
    ENDIF.
  ENDMETHOD.

  METHOD raise_if_test_fail_hash.
    IF gv_test_fail_hash = abap_true.
      zcx_abapgit_exception=>raise( 'Simulated URL hash failure (unit test)' ).
    ENDIF.
  ENDMETHOD.

  METHOD modify_row.
    IF gv_test_fail_modify = abap_true.
      rv_subrc = 4.
      RETURN.
    ENDIF.
    MODIFY zaog_repo_state FROM is_row.
    rv_subrc = sy-subrc.
  ENDMETHOD.

ENDCLASS.
