CLASS ltcl_repo_state_faults DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_repo_state DEFINITION LOCAL FRIENDS ltcl_repo_state_faults.

CLASS ltcl_repo_state DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_url TYPE string VALUE 'https://test.example.com/repo.git'.
    "! ABAP SQL test doubles: every read and write of the ZAOG tables goes to the doubles, never to the live DB
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS get_or_create_key        FOR TESTING RAISING cx_static_check.
    METHODS get_or_create_idempotent FOR TESTING RAISING cx_static_check.
    METHODS state_roundtrip          FOR TESTING RAISING cx_static_check.
    METHODS stale_tip_invalidated FOR TESTING RAISING cx_static_check.
    METHODS invalidate_all_history_wide FOR TESTING RAISING cx_static_check.
    "! Regression: get_complete_commits must union commit_hist and
    "! repo_state fetch_commit entries, not treat commit_hist as the sole
    "! source whenever it has any row at all.
    METHODS commits_union_repo_state FOR TESTING RAISING cx_static_check.
ENDCLASS.
CLASS ltcl_repo_state IMPLEMENTATION.
  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' )
      ( 'ZAOG_OBJ_INDEX' )
      ( 'ZAOG_OBJ_COVER' )
      ( 'ZAOG_OBJ_PIDX' )
      ( 'ZAOG_COMMIT_HIST' )
      ( 'ZAOG_REPO_STATE' )
      ( 'ZAOG_PACK_META' )
      ( 'ZAOG_PACK_IDX' )
      ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_FETCH_SESS' ) ) ).
  ENDMETHOD.
  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.
  METHOD setup.
    gi_environment->clear_doubles( ).
  ENDMETHOD.
  METHOD get_or_create_key.
    DATA lv_key TYPE c LENGTH 12.
    lv_key = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( mc_url ).
    cl_abap_unit_assert=>assert_not_initial( act = lv_key msg = 'Key must be generated' ).
  ENDMETHOD.
  METHOD get_or_create_idempotent.
    DATA lv1 TYPE c LENGTH 12. DATA lv2 TYPE c LENGTH 12.
    lv1 = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( mc_url ).
    lv2 = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( mc_url ).
    cl_abap_unit_assert=>assert_equals( act = lv1 exp = lv2 msg = 'Must be idempotent' ).
  ENDMETHOD.
  METHOD state_roundtrip.
    DATA lv_key TYPE c LENGTH 12. DATA ls_state TYPE zcl_abapgit_ortec_repo_state=>ty_state.
    lv_key = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( mc_url ).
    zcl_abapgit_ortec_repo_state=>update_after_fetch( iv_repo_key = lv_key
      iv_branch_name = 'refs/heads/main' iv_url = mc_url
      iv_commit = 'aabbccddee00112233445566778899aabbccddee'
      iv_deepen = 250 ).
    DATA lv_found TYPE c LENGTH 12.
    lv_found = zcl_abapgit_ortec_repo_state=>get_repo_key_for_url( mc_url ).
    cl_abap_unit_assert=>assert_equals( act = lv_found exp = lv_key msg = 'DB lookup should find key' ).
    ls_state = zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = lv_key iv_branch_name = 'refs/heads/main' ).
    cl_abap_unit_assert=>assert_equals( act = ls_state-fetch_commit
      exp = 'aabbccddee00112233445566778899aabbccddee' msg = 'Commit must match' ).
    " Phase 1 (architecture hardening plan, .memory/state.md, 2026-07-20):
    " an explicit deepen level must round-trip so the next fetch can use it
    " as its starting baseline instead of always restarting from 1.
    cl_abap_unit_assert=>assert_equals( act = ls_state-deepen_lvl exp = 250
      msg = 'An explicit deepen level passed to update_after_fetch must round-trip through get_state' ).
  ENDMETHOD.
  METHOD stale_tip_invalidated.
    " Phase 7 coverage: the "stale-tip fallback" behavior relied on by
    " zcl_abapgit_ortec_filter_walk (and the walk/walk_tree repair path) is
    " driven by invalidate_tip_commit removing the "fully materialised"
    " signal that get_complete_commits/have-negotiation trust. Once a live
    " remote tip no longer matches what's cached, invalidating the tip must
    " make the read path treat it as no longer safe to serve from the local
    " store - forcing a fallback/re-fetch instead of silently serving stale
    " data.
    DATA lv_key TYPE c LENGTH 12.
    DATA lt_commits TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    CONSTANTS lc_commit TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'cccc000000000000000000000000000000000009'.

    lv_key = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( mc_url ).
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = lv_key iv_branch_name = 'refs/heads/main'
      iv_url = mc_url iv_commit = lc_commit ).

    " ZAOG_COMMIT_HIST is what actually marks a commit as fully materialised
    " for get_complete_commits/have-negotiation purposes.
    INSERT zaog_commit_hist FROM @( VALUE #(
      repo_key = lv_key commit_sha1 = lc_commit branch_name = 'refs/heads/main' ) ).
    COMMIT WORK.

    lt_commits = zcl_abapgit_ortec_repo_state=>get_complete_commits( lv_key ).
    READ TABLE lt_commits WITH KEY table_line = lc_commit TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc(
      msg = 'Commit must be considered fully materialised before invalidation' ).

    zcl_abapgit_ortec_repo_state=>invalidate_tip_commit(
      iv_repo_key = lv_key iv_commit = lc_commit iv_branch_name = 'refs/heads/main' ).

    CLEAR lt_commits.
    lt_commits = zcl_abapgit_ortec_repo_state=>get_complete_commits( lv_key ).
    READ TABLE lt_commits WITH KEY table_line = lc_commit TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_equals( act = sy-subrc exp = 4
      msg = 'A stale/invalidated tip must no longer be considered fully materialised, ' &&
            'forcing the read path to fall back instead of trusting cached data' ).

    DATA(ls_state) = zcl_abapgit_ortec_repo_state=>get_state(
      iv_repo_key = lv_key iv_branch_name = 'refs/heads/main' ).
    cl_abap_unit_assert=>assert_initial( act = ls_state-fetch_commit
      msg = 'fetch_commit must be blanked so a stale tip cannot be reused for Phase 3 reconstitution' ).
  ENDMETHOD.
  METHOD invalidate_all_history_wide.
    " ES6 incident coverage: pull_by_branch's self-heal must guarantee an
    " empty have-set on retry (forcing a full/deepen pack), not just clear
    " the ONE commit/branch that happened to fail its walk. Reproduces two
    " branches sharing one repo, both marked fully materialised, then
    " verifies invalidate_all_history wipes ZAOG_COMMIT_HIST for the WHOLE
    " repo and blanks fetch_commit for EVERY branch, not just one.
    DATA lv_key TYPE c LENGTH 12.
    DATA lt_commits TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    CONSTANTS lc_commit_main TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'dddd000000000000000000000000000000000001'.
    CONSTANTS lc_commit_dev TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'dddd000000000000000000000000000000000002'.

    lv_key = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( mc_url ).
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = lv_key iv_branch_name = 'refs/heads/main'
      iv_url = mc_url iv_commit = lc_commit_main ).
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = lv_key iv_branch_name = 'refs/heads/dev'
      iv_url = mc_url iv_commit = lc_commit_dev ).
    INSERT zaog_commit_hist FROM @( VALUE #(
      repo_key = lv_key commit_sha1 = lc_commit_main branch_name = 'refs/heads/main' ) ).
    INSERT zaog_commit_hist FROM @( VALUE #(
      repo_key = lv_key commit_sha1 = lc_commit_dev branch_name = 'refs/heads/dev' ) ).
    COMMIT WORK.

    lt_commits = zcl_abapgit_ortec_repo_state=>get_complete_commits( lv_key ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_commits ) exp = 2
      msg = 'Both branches'' commits must be considered fully materialised before invalidation' ).

    zcl_abapgit_ortec_repo_state=>invalidate_all_history( lv_key ).

    lt_commits = zcl_abapgit_ortec_repo_state=>get_complete_commits( lv_key ).
    cl_abap_unit_assert=>assert_initial( act = lt_commits
      msg = 'invalidate_all_history must leave NO commit advertisable as a have, ' &&
            'so the retry degrades to a full/deepen pack instead of repeating the same thin fetch' ).

    DATA(ls_main) = zcl_abapgit_ortec_repo_state=>get_state(
      iv_repo_key = lv_key iv_branch_name = 'refs/heads/main' ).
    DATA(ls_dev) = zcl_abapgit_ortec_repo_state=>get_state(
      iv_repo_key = lv_key iv_branch_name = 'refs/heads/dev' ).
    cl_abap_unit_assert=>assert_initial( act = ls_main-fetch_commit
      msg = 'fetch_commit must be blanked for EVERY branch, not just the one that failed its walk' ).
    cl_abap_unit_assert=>assert_initial( act = ls_dev-fetch_commit
      msg = 'fetch_commit must be blanked for EVERY branch, not just the one that failed its walk' ).
  ENDMETHOD.
  METHOD commits_union_repo_state.
    " Regression: get_complete_commits previously used zaog_commit_hist as
    " the ONLY source whenever it had ANY row at all for the repo, silently
    " hiding every OTHER branch's own recorded fetch_commit in
    " zaog_repo_state from have-negotiation - even though those branches
    " were fully fetched and typically share most of their object graph as
    " common ancestry with the branch being switched to. Reproduces exactly
    " that: one branch tracked only in commit_hist, a second tracked only
    " via its own repo_state fetch_commit (never added to commit_hist) -
    " both must be offered as candidates.
    DATA lv_key TYPE c LENGTH 12.
    DATA lt_commits TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    CONSTANTS lc_commit_hist_only TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'eeee000000000000000000000000000000000001'.
    CONSTANTS lc_commit_state_only TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'eeee000000000000000000000000000000000002'.

    lv_key = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( mc_url ).
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = lv_key iv_branch_name = 'refs/heads/history-branch'
      iv_url = mc_url iv_commit = lc_commit_hist_only ).
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = lv_key iv_branch_name = 'refs/heads/state-only-branch'
      iv_url = mc_url iv_commit = lc_commit_state_only ).
    INSERT zaog_commit_hist FROM @( VALUE #(
      repo_key = lv_key commit_sha1 = lc_commit_hist_only branch_name = 'refs/heads/history-branch' ) ).
    COMMIT WORK.

    lt_commits = zcl_abapgit_ortec_repo_state=>get_complete_commits( lv_key ).

    READ TABLE lt_commits WITH KEY table_line = lc_commit_hist_only TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc(
      msg = 'The commit_hist-tracked commit must be a candidate' ).
    READ TABLE lt_commits WITH KEY table_line = lc_commit_state_only TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc(
      msg = 'A second branch tracked ONLY via its own repo_state fetch_commit ' &&
            '(never added to commit_hist) must ALSO be a candidate, not hidden ' &&
            'just because commit_hist happens to have an unrelated row' ).
  ENDMETHOD.

ENDCLASS.

CLASS ltcl_repo_full_snapshot DEFINITION
  FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT
  FINAL.

  PRIVATE SECTION.

    CONSTANTS c_repo TYPE zcl_abapgit_ortec_repo_state=>ty_repo_key
      VALUE 'ZAOGT_REPS01'.

    CONSTANTS c_branch TYPE string
      VALUE 'refs/heads/unit-repo-state'.

    CONSTANTS c_url TYPE string
      VALUE 'https://unit.example.com/repo-state.git'.

    CONSTANTS c_commit TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'dddddddddddddddddddddddddddddddddddddddd'.

    "! ABAP SQL test doubles: every read and write of the ZAOG tables goes to the doubles, never to the live DB
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    METHODS prepare_full_new_row
      FOR TESTING
      RAISING cx_static_check.

    METHODS prepare_preserves_fields
      FOR TESTING
      RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_repo_full_snapshot IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' )
      ( 'ZAOG_OBJ_INDEX' )
      ( 'ZAOG_OBJ_COVER' )
      ( 'ZAOG_OBJ_PIDX' )
      ( 'ZAOG_COMMIT_HIST' )
      ( 'ZAOG_REPO_STATE' )
      ( 'ZAOG_PACK_META' )
      ( 'ZAOG_PACK_IDX' )
      ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_FETCH_SESS' ) ) ).
  ENDMETHOD.


  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.


  METHOD setup.
    gi_environment->clear_doubles( ).
  ENDMETHOD.


  METHOD prepare_full_new_row.

    zcl_abapgit_ortec_repo_state=>prepare_full_snapshot(
      iv_repo_key    = c_repo
      iv_branch_name = c_branch
      iv_url         = c_url
      iv_commit      = c_commit ).

    SELECT SINGLE *
      FROM zaog_repo_state
      INTO @DATA(ls_row)
      WHERE repo_key    = @c_repo
        AND branch_name = @c_branch.

    cl_abap_unit_assert=>assert_equals(
      act = sy-subrc
      exp = 0 ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_row-repo_key
      exp = c_repo ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_row-branch_name
      exp = c_branch ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_row-remote_url
      exp = c_url ).

    DATA(lv_expected_hash) =
      zcl_abapgit_hash=>sha1_string( c_url ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_row-url_hash
      exp = lv_expected_hash ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_row-curr_commit
      exp = c_commit ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_row-fetch_commit
      exp = c_commit ).

    cl_abap_unit_assert=>assert_not_initial(
      act = ls_row-fetch_ts ).

    cl_abap_unit_assert=>assert_initial(
      act = ls_row-is_shallow ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_row-deepen_lvl
      exp = 0 ).

    cl_abap_unit_assert=>assert_not_initial(
      act = ls_row-changed_by ).

    cl_abap_unit_assert=>assert_not_initial(
      act = ls_row-changed_at ).

    " PREPARE does not publish the snapshot.
    cl_abap_unit_assert=>assert_differs(
      act = ls_row-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).

  ENDMETHOD.


  METHOD prepare_preserves_fields.

    DATA ls_before TYPE zaog_repo_state.
    DATA lv_ts     TYPE timestampl.

    GET TIME STAMP FIELD lv_ts.

    ls_before-repo_key    = c_repo.
    ls_before-branch_name = c_branch.
    ls_before-remote_url  = 'https://old.example.com/repository.git'.
    ls_before-url_hash =
      zcl_abapgit_hash=>sha1_string( conv #( ls_before-remote_url ) ).

    ls_before-curr_commit =
      'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'.

    ls_before-fetch_commit =
      'ffffffffffffffffffffffffffffffffffffffff'.

    ls_before-fetch_ts   = lv_ts.
    ls_before-is_shallow = abap_true.
    ls_before-deepen_lvl = 99.
    ls_before-snap_state =
      zcl_abapgit_ortec_mat_state=>cs_snap_state-invalid.
    ls_before-changed_by = sy-uname.
    ls_before-changed_at = lv_ts.

    MODIFY zaog_repo_state FROM ls_before.

    cl_abap_unit_assert=>assert_equals(
      act = sy-subrc
      exp = 0 ).

    zcl_abapgit_ortec_repo_state=>prepare_full_snapshot(
      iv_repo_key    = c_repo
      iv_branch_name = c_branch
      iv_url         = c_url
      iv_commit      = c_commit ).

    SELECT SINGLE *
      FROM zaog_repo_state
      INTO @DATA(ls_after)
      WHERE repo_key    = @c_repo
        AND branch_name = @c_branch.

    cl_abap_unit_assert=>assert_equals(
      act = sy-subrc
      exp = 0 ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_after-remote_url
      exp = c_url ).

    DATA(lv_expected_hash) =
      zcl_abapgit_hash=>sha1_string( c_url ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_after-url_hash
      exp = lv_expected_hash ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_after-curr_commit
      exp = c_commit ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_after-fetch_commit
      exp = c_commit ).

    cl_abap_unit_assert=>assert_not_initial(
      act = ls_after-fetch_ts ).

    cl_abap_unit_assert=>assert_initial(
      act = ls_after-is_shallow ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_after-deepen_lvl
      exp = 0 ).

    " Prepare must not publish or overwrite the existing snapshot state.
    cl_abap_unit_assert=>assert_equals(
      act = ls_after-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-invalid ).

  ENDMETHOD.

ENDCLASS.

"! has_state, reset_fetch_commit and the branch-less invalidate_tip_commit
"! path. Uses its own repository key only.
CLASS ltcl_repo_state_branches DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS c_repo TYPE zcl_abapgit_ortec_repo_state=>ty_repo_key VALUE 'ZAOGT_REPS02'.
    CONSTANTS c_url TYPE string VALUE 'https://unit.example.com/repo-state-branches.git'.
    CONSTANTS c_main TYPE string VALUE 'refs/heads/unit-main'.
    CONSTANTS c_dev TYPE string VALUE 'refs/heads/unit-dev'.
    CONSTANTS c_other TYPE string VALUE 'refs/heads/unit-other'.
    CONSTANTS c_commit TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '1111111111111111111111111111111111111111'.
    CONSTANTS c_commit_other TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '2222222222222222222222222222222222222222'.

    "! ABAP SQL test doubles: every read and write of the ZAOG tables goes to the doubles, never to the live DB
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS has_state_and_reset_fetch FOR TESTING RAISING cx_static_check.
    METHODS invalidate_tip_all_branches FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_repo_state_branches IMPLEMENTATION.
  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' )
      ( 'ZAOG_OBJ_INDEX' )
      ( 'ZAOG_OBJ_COVER' )
      ( 'ZAOG_OBJ_PIDX' )
      ( 'ZAOG_COMMIT_HIST' )
      ( 'ZAOG_REPO_STATE' )
      ( 'ZAOG_PACK_META' )
      ( 'ZAOG_PACK_IDX' )
      ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_FETCH_SESS' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
  ENDMETHOD.

  METHOD has_state_and_reset_fetch.
    DATA ls_state TYPE zcl_abapgit_ortec_repo_state=>ty_state.

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_repo_state=>has_state( iv_repo_key = c_repo iv_branch_name = c_main )
      msg = 'No state may exist before the first fetch' ).

    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key    = c_repo
      iv_branch_name = c_main
      iv_url         = c_url
      iv_commit      = c_commit ).

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_repo_state=>has_state( iv_repo_key = c_repo iv_branch_name = c_main )
      msg = 'State must exist after a fetch' ).
    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_repo_state=>has_state( iv_repo_key = c_repo iv_branch_name = c_dev )
      msg = 'State is per branch' ).

    zcl_abapgit_ortec_repo_state=>reset_fetch_commit( iv_repo_key = c_repo iv_branch_name = c_main ).

    ls_state = zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = c_repo iv_branch_name = c_main ).
    cl_abap_unit_assert=>assert_initial( act = ls_state-fetch_commit
      msg = 'reset_fetch_commit must blank fetch_commit' ).
    cl_abap_unit_assert=>assert_equals( act = ls_state-curr_commit exp = c_commit
      msg = 'reset_fetch_commit must keep curr_commit' ).
  ENDMETHOD.

  METHOD invalidate_tip_all_branches.
    DATA lt_commits TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = c_repo iv_branch_name = c_main iv_url = c_url iv_commit = c_commit ).
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = c_repo iv_branch_name = c_dev iv_url = c_url iv_commit = c_commit ).
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = c_repo iv_branch_name = c_other iv_url = c_url iv_commit = c_commit_other ).
    INSERT zaog_commit_hist FROM @( VALUE #(
      repo_key = c_repo commit_sha1 = c_commit branch_name = c_main ) ).
    COMMIT WORK.

    " No branch name: every branch whose tip is this commit is cleared.
    zcl_abapgit_ortec_repo_state=>invalidate_tip_commit( iv_repo_key = c_repo iv_commit = c_commit ).

    cl_abap_unit_assert=>assert_initial(
      act = zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = c_repo iv_branch_name = c_main )-fetch_commit ).
    cl_abap_unit_assert=>assert_initial(
      act = zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = c_repo iv_branch_name = c_dev )-fetch_commit ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = c_repo iv_branch_name = c_other )-fetch_commit
      exp = c_commit_other
      msg = 'A branch with a different tip must not be touched' ).

    lt_commits = zcl_abapgit_ortec_repo_state=>get_complete_commits( c_repo ).
    cl_abap_unit_assert=>assert_equals( act = lt_commits exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( c_commit_other ) )
      msg = 'Only the untouched branch tip may remain a have candidate' ).
  ENDMETHOD.
ENDCLASS.

"! Failure paths (URL hash failure, MODIFY failure) via the private
"! fault-injection flags. Uses its own repository key only.
CLASS ltcl_repo_state_faults DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS c_repo TYPE zcl_abapgit_ortec_repo_state=>ty_repo_key VALUE 'ZAOGT_REPS03'.
    CONSTANTS c_url TYPE string VALUE 'https://unit.example.com/repo-state-faults.git'.
    CONSTANTS c_branch TYPE string VALUE 'refs/heads/unit-faults'.
    CONSTANTS c_commit TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '3333333333333333333333333333333333333333'.

    "! ABAP SQL test doubles: every read and write of the ZAOG tables goes to the doubles, never to the live DB
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    METHODS reset_seams.
    METHODS hash_fail_key_lookup FOR TESTING RAISING cx_static_check.
    METHODS hash_fail_update_blank_hash FOR TESTING RAISING cx_static_check.
    METHODS hash_fail_prepare_raises FOR TESTING RAISING cx_static_check.
    METHODS modify_fail_update_raises FOR TESTING RAISING cx_static_check.
    METHODS modify_fail_prepare_raises FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_repo_state_faults IMPLEMENTATION.
  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' )
      ( 'ZAOG_OBJ_INDEX' )
      ( 'ZAOG_OBJ_COVER' )
      ( 'ZAOG_OBJ_PIDX' )
      ( 'ZAOG_COMMIT_HIST' )
      ( 'ZAOG_REPO_STATE' )
      ( 'ZAOG_PACK_META' )
      ( 'ZAOG_PACK_IDX' )
      ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_FETCH_SESS' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    reset_seams( ).
    gi_environment->clear_doubles( ).
  ENDMETHOD.

  METHOD teardown.
    reset_seams( ).
  ENDMETHOD.

  METHOD reset_seams.
    zcl_abapgit_ortec_repo_state=>gv_test_fail_hash = abap_false.
    zcl_abapgit_ortec_repo_state=>gv_test_fail_modify = abap_false.
  ENDMETHOD.

  METHOD hash_fail_key_lookup.
    zcl_abapgit_ortec_repo_state=>gv_test_fail_hash = abap_true.

    cl_abap_unit_assert=>assert_initial(
      act = zcl_abapgit_ortec_repo_state=>get_repo_key_for_url( c_url )
      msg = 'A hash failure must yield "not found", never an exception' ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( c_url )
      exp = '000000000000'
      msg = 'A hash failure must fall back to the all-zero key' ).
  ENDMETHOD.

  METHOD hash_fail_update_blank_hash.
    zcl_abapgit_ortec_repo_state=>gv_test_fail_hash = abap_true.

    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key = c_repo iv_branch_name = c_branch iv_url = c_url iv_commit = c_commit ).

    SELECT SINGLE * FROM zaog_repo_state INTO @DATA(ls_row)
      WHERE repo_key = @c_repo AND branch_name = @c_branch.
    cl_abap_unit_assert=>assert_subrc( msg = 'The state row must still be written' ).
    cl_abap_unit_assert=>assert_initial( act = ls_row-url_hash
      msg = 'A hash failure must store a blank url_hash' ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-fetch_commit exp = c_commit ).
  ENDMETHOD.

  METHOD hash_fail_prepare_raises.
    zcl_abapgit_ortec_repo_state=>gv_test_fail_hash = abap_true.

    TRY.
        zcl_abapgit_ortec_repo_state=>prepare_full_snapshot(
          iv_repo_key = c_repo iv_branch_name = c_branch iv_url = c_url iv_commit = c_commit ).
        cl_abap_unit_assert=>fail( 'A hash failure must raise zcx_abapgit_ortec_git' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_bound( act = lx_error->previous
          msg = 'The hash exception must be chained as previous' ).
    ENDTRY.

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_repo_state=>has_state( iv_repo_key = c_repo iv_branch_name = c_branch )
      msg = 'Nothing may be written when hashing fails' ).
  ENDMETHOD.

  METHOD modify_fail_update_raises.
    zcl_abapgit_ortec_repo_state=>gv_test_fail_modify = abap_true.

    TRY.
        zcl_abapgit_ortec_repo_state=>update_after_fetch(
          iv_repo_key = c_repo iv_branch_name = c_branch iv_url = c_url iv_commit = c_commit ).
        cl_abap_unit_assert=>fail( 'A failed MODIFY must raise zcx_abapgit_ortec_git' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*update repo state*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD modify_fail_prepare_raises.
    zcl_abapgit_ortec_repo_state=>gv_test_fail_modify = abap_true.

    TRY.
        zcl_abapgit_ortec_repo_state=>prepare_full_snapshot(
          iv_repo_key = c_repo iv_branch_name = c_branch iv_url = c_url iv_commit = c_commit ).
        cl_abap_unit_assert=>fail( 'A failed MODIFY must raise zcx_abapgit_ortec_git' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = |*{ c_commit }*| ).
    ENDTRY.
  ENDMETHOD.
ENDCLASS.
