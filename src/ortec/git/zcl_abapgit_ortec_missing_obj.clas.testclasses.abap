CLASS ltcl_missing_obj DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_missing_obj DEFINITION LOCAL FRIENDS ltcl_missing_obj.

CLASS ltcl_missing_obj DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_MISOB2'.
    CONSTANTS mc_url TYPE string VALUE 'https://example.invalid/seam-remote.git'.

    DATA mv_active TYPE abap_bool.

    "! ABAP SQL test doubles: the object store, the certification tables and ZABAPGIT (read by the
    "! unbound switch seam via the ORTEC repository settings) never touch live rows
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    METHODS reset_seams.
    "! Binds the switch and remote-fetch seams: the repository counts as
    "! opted in and the "remote" delivers IT_FETCHED.
    METHODS bind_remote
      IMPORTING it_fetched TYPE zif_abapgit_definitions=>ty_objects_tt OPTIONAL.
    METHODS store_blob
      IMPORTING iv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   zcx_abapgit_ortec_git.

    METHODS fetch_fills_missing      FOR TESTING RAISING cx_static_check.
    METHODS fetch_error_propagated   FOR TESTING RAISING cx_static_check.

    " Variant B D2 TIME_OUT incident fix regression tests
    " (.memory/logs/variant_b_d2_timeout_fix_design.md §13). ensure_available's
    " own no-network gate tests (already-buffered short-circuit, no-URL raise,
    " opt-in-off raise) are ported here unchanged from the legacy aggregate
    " class (zcl_abapgit_ortec_git_tests.clas.testclasses.abap~ltcl_missing_objects)
    " to confirm the Step 2/3 rewrite preserves every pre-existing guarantee -
    " the legacy class's own copies are left untouched (not deleted), per the
    " run brief's "do not add tests to the legacy aggregate class" instruction
    " for NEW tests; both copies passing is itself evidence of behavior
    " preservation.
    METHODS topup_narrows_to_blobs   FOR TESTING RAISING cx_static_check.
    METHODS no_fetch_without_url     FOR TESTING RAISING cx_static_check.
    METHODS no_fetch_when_opt_in_off FOR TESTING RAISING cx_static_check.

    METHODS unexpected_extra_ignored   FOR TESTING RAISING cx_static_check.
    METHODS attempt_cleanup_preserved  FOR TESTING RAISING cx_static_check.
    METHODS mostly_shared_cold_branch  FOR TESTING RAISING cx_static_check.

    " Steps 2/3 (negotiated fetch + bounded retry), exercised through the
    " class's private GR_TEST_ACTIVE / GV_TEST_REMOTE seams (no HTTP).
    METHODS missing_after_topup_raises FOR TESTING RAISING cx_static_check.
    METHODS no_repo_wide_topup         FOR TESTING RAISING cx_static_check.
    METHODS retry_is_bounded           FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_missing_obj IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' )
      ( 'ZAOG_COMMIT_HIST' )
      ( 'ZAOG_REPO_STATE' )
      ( 'ZABAPGIT' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    reset_seams( ).
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD teardown.
    reset_seams( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD reset_seams.
    CLEAR zcl_abapgit_ortec_missing_obj=>gr_test_active.
    CLEAR zcl_abapgit_ortec_missing_obj=>gv_test_remote.
    CLEAR zcl_abapgit_ortec_missing_obj=>gt_test_fetched.
    CLEAR zcl_abapgit_ortec_missing_obj=>gx_test_fetch_error.
    CLEAR zcl_abapgit_ortec_missing_obj=>gt_test_requested.
    CLEAR zcl_abapgit_ortec_missing_obj=>gv_test_fetch_calls.
  ENDMETHOD.

  METHOD bind_remote.
    mv_active = abap_true.
    zcl_abapgit_ortec_missing_obj=>gr_test_active = REF #( mv_active ).
    zcl_abapgit_ortec_missing_obj=>gv_test_remote = abap_true.
    zcl_abapgit_ortec_missing_obj=>gt_test_fetched = it_fetched.
  ENDMETHOD.

  METHOD store_blob.
    DATA lv TYPE xstring.
    lv = '35'.
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = iv_sha1
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv ).
  ENDMETHOD.

  " One object buffered, one missing: only the missing one is requested,
  " the double stores it and the retry check finds the set complete.
  METHOD fetch_fills_missing.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_fetched TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_missing TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    store_blob( '1111111111111111111111111111111111111111' ).
    APPEND '1111111111111111111111111111111111111111' TO lt_sha1s.
    APPEND '2222222222222222222222222222222222222222' TO lt_sha1s.

    ls_object-sha1 = '2222222222222222222222222222222222222222'.
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-data = '36'.
    APPEND ls_object TO lt_fetched.
    bind_remote( lt_fetched ).

    zcl_abapgit_ortec_missing_obj=>ensure_available(
      iv_repo_key = mc_repo
      iv_url      = mc_url
      iv_commit   = '8888888888888888888888888888888888888888'
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_missing_obj=>gv_test_fetch_calls
      exp = 1 ).
    cl_abap_unit_assert=>assert_equals(
      act = lines( zcl_abapgit_ortec_missing_obj=>gt_test_requested )
      exp = 1
      msg = 'Only the missing SHA1 may be requested' ).
    lt_missing = zcl_abapgit_ortec_obj_store=>get_missing_sha1s(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).
    cl_abap_unit_assert=>assert_initial( lt_missing ).
  ENDMETHOD.

  " A failing negotiated fetch is propagated unchanged (same instance).
  METHOD fetch_error_propagated.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lx_expected TYPE REF TO zcx_abapgit_ortec_git.
    DATA lx_act TYPE REF TO zcx_abapgit_ortec_git.

    APPEND '3333333333333333333333333333333333333333' TO lt_sha1s.
    bind_remote( ).
    TRY.
        zcx_abapgit_ortec_git=>raise( 'simulated fetch failure' ).
      CATCH zcx_abapgit_ortec_git INTO lx_expected.
    ENDTRY.
    zcl_abapgit_ortec_missing_obj=>gx_test_fetch_error = lx_expected.

    TRY.
        zcl_abapgit_ortec_missing_obj=>ensure_available(
          iv_repo_key = mc_repo
          iv_url      = mc_url
          iv_commit   = '8888888888888888888888888888888888888888'
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'Fetch failure must propagate' ).
      CATCH zcx_abapgit_ortec_git INTO lx_act.
        cl_abap_unit_assert=>assert_equals(
          act = lx_act
          exp = lx_expected
          msg = 'Exception must not be re-wrapped' ).
    ENDTRY.
  ENDMETHOD.

  METHOD topup_narrows_to_blobs.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv TYPE xstring.
    lv = '31'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = '7777777777777777777777777777777777777777'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv ).
    APPEND '7777777777777777777777777777777777777777' TO lt_sha1s.

    " Everything is already buffered, so this must return without ever
    " attempting a network call - a blank/unreachable URL would fail
    " loudly if a fetch were attempted (materialize_missing_batches would
    " try to init an HTTP client against it).
    zcl_abapgit_ortec_missing_obj=>ensure_available(
      iv_repo_key = mc_repo
      iv_url      = 'https://example.invalid/not-a-real-remote.git'
      iv_commit   = '8888888888888888888888888888888888888888'
      it_sha1s    = lt_sha1s ).
  ENDMETHOD.

  METHOD no_fetch_without_url.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    APPEND '9999999999999999999999999999999999999999' TO lt_sha1s.

    TRY.
        zcl_abapgit_ortec_missing_obj=>ensure_available(
          iv_repo_key = mc_repo
          iv_url      = ''
          iv_commit   = '8888888888888888888888888888888888888888'
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'Missing object without a URL must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.

  METHOD no_fetch_when_opt_in_off.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    APPEND 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' TO lt_sha1s.

    TRY.
        zcl_abapgit_ortec_missing_obj=>ensure_available(
          iv_repo_key = mc_repo
          iv_url      = 'https://example.invalid/opt-in-off-repo.git'
          iv_commit   = '8888888888888888888888888888888888888888'
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'Missing object with opt-in inactive must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.

  METHOD unexpected_extra_ignored.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv TYPE xstring.
    lv = '32'.

    " Pre-store an unrelated "extra" object for the same repo that is not
    " part of the caller's actual need - proves a subsequent no-fetch-needed
    " check for a disjoint target set is unaffected by other buffered
    " content (this is a natural property of GET_MISSING_SHA1S' own
    " set-based lookup, not new behavior introduced by this fix, but is
    " worth locking in as a regression anchor for the rewritten Step 1).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = 'cccccccccccccccccccccccccccccccccccccccc'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv ).
    APPEND 'cccccccccccccccccccccccccccccccccccccccc' TO lt_sha1s.

    zcl_abapgit_ortec_missing_obj=>ensure_available(
      iv_repo_key = mc_repo
      iv_url      = 'https://example.invalid/not-a-real-remote.git'
      iv_commit   = '8888888888888888888888888888888888888888'
      it_sha1s    = lt_sha1s ).
  ENDMETHOD.

  METHOD attempt_cleanup_preserved.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv TYPE xstring.
    DATA lt_hist TYPE STANDARD TABLE OF zaog_commit_hist.
    lv = '33'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = 'dddddddddddddddddddddddddddddddddddddddd'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv ).
    APPEND 'dddddddddddddddddddddddddddddddddddddddd' TO lt_sha1s.

    " A successful (no-fetch-needed) call must never touch certification
    " state - ensure_available's rewritten Step 2 (materialize_missing_
    " batches) is never even reached here (Step 1's short-circuit fires
    " first), so no ZAOG_COMMIT_HIST row should exist for this repo
    " afterwards.
    zcl_abapgit_ortec_missing_obj=>ensure_available(
      iv_repo_key = mc_repo
      iv_url      = 'https://example.invalid/not-a-real-remote.git'
      iv_commit   = '8888888888888888888888888888888888888888'
      it_sha1s    = lt_sha1s ).

    SELECT * FROM zaog_commit_hist
      INTO TABLE @lt_hist
      WHERE repo_key = @mc_repo.
    cl_abap_unit_assert=>assert_initial(
      act = lt_hist
      msg = 'ensure_available must never write ZAOG_COMMIT_HIST' ).
  ENDMETHOD.

  METHOD mostly_shared_cold_branch.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv TYPE xstring.
    DATA lv_idx TYPE i.
    DATA lv_idx_c TYPE c LENGTH 4.
    DATA lv_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    " Simulate "several other branches already loaded": most of the
    " requested set is already buffered (shared blobs), only a small
    " minority is genuinely missing - matching the incident's own
    " "mostly shared history" scenario at the local-side (pre-fetch) shape.
    DO 20 TIMES.
      lv_idx = sy-index.
      lv_idx_c = lv_idx.
      lv = '34' && lv_idx_c.
      lv_sha = zcl_abapgit_hash=>sha1_blob( lv ).
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = lv_sha
        iv_type     = zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv ).
      APPEND lv_sha TO lt_sha1s.
    ENDDO.

    " Two genuinely missing blobs, not locally present.
    APPEND 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' TO lt_sha1s.
    APPEND 'ffffffffffffffffffffffffffffffffffffffff' TO lt_sha1s.

    TRY.
        zcl_abapgit_ortec_missing_obj=>ensure_available(
          iv_repo_key = mc_repo
          iv_url      = ''
          iv_commit   = '8888888888888888888888888888888888888888'
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'Genuinely missing objects with no URL must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_ortec).
        " Step 1's bulk get_missing_sha1s must correctly narrow the 22-entry
        " request down to exactly the 2 genuinely missing SHA1s before ever
        " reaching the URL/opt-in gate - the raised text (from the no-URL
        " gate, using lines( lt_missing )) must reflect that narrowed count,
        " not the full 22-entry input set.
        cl_abap_unit_assert=>assert_true(
          xsdbool( lx_ortec->get_text( ) CS '2 object(s)' ) ).
    ENDTRY.
  ENDMETHOD.

  " Step 3: the fetch "succeeds" but delivers nothing - the retry check
  " must report the still-missing objects.
  METHOD missing_after_topup_raises.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lx_ortec TYPE REF TO zcx_abapgit_ortec_git.

    APPEND '4444444444444444444444444444444444444444' TO lt_sha1s.
    bind_remote( ).

    TRY.
        zcl_abapgit_ortec_missing_obj=>ensure_available(
          iv_repo_key = mc_repo
          iv_url      = mc_url
          iv_commit   = '8888888888888888888888888888888888888888'
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'Objects missing after the fetch must raise' ).
      CATCH zcx_abapgit_ortec_git INTO lx_ortec.
        cl_abap_unit_assert=>assert_true(
          xsdbool( lx_ortec->get_text( ) CS 'still missing after negotiated fetch' ) ).
    ENDTRY.
  ENDMETHOD.

  " The fetch is scoped to the caller's missing SHA1s, never to the
  " commit's graph: buffered entries and iv_commit never reach the wire.
  METHOD no_repo_wide_topup.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_fetched TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object TYPE zif_abapgit_definitions=>ty_object.

    store_blob( '5555555555555555555555555555555555555555' ).
    APPEND '5555555555555555555555555555555555555555' TO lt_sha1s.
    APPEND '6666666666666666666666666666666666666666' TO lt_sha1s.
    ls_object-sha1 = '6666666666666666666666666666666666666666'.
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-data = '37'.
    APPEND ls_object TO lt_fetched.
    bind_remote( lt_fetched ).

    zcl_abapgit_ortec_missing_obj=>ensure_available(
      iv_repo_key = mc_repo
      iv_url      = mc_url
      iv_commit   = '8888888888888888888888888888888888888888'
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_missing_obj=>gt_test_requested
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( '6666666666666666666666666666666666666666' ) ) ).
  ENDMETHOD.

  " Exactly one fetch per call, even if objects stay missing afterwards.
  METHOD retry_is_bounded.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND '7777777777777777777777777777777777777777' TO lt_sha1s.
    APPEND 'abababababababababababababababababababab' TO lt_sha1s.
    bind_remote( ).

    TRY.
        zcl_abapgit_ortec_missing_obj=>ensure_available(
          iv_repo_key = mc_repo
          iv_url      = mc_url
          iv_commit   = '8888888888888888888888888888888888888888'
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'Unresolved objects must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_missing_obj=>gv_test_fetch_calls
      exp = 1
      msg = 'ensure_available must fetch at most once' ).
  ENDMETHOD.

ENDCLASS.
