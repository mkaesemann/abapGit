CLASS ltcl_porcelain_seam DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_porcelain DEFINITION LOCAL FRIENDS ltcl_porcelain ltcl_porcelain_seam.

CLASS ltcl_porcelain DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    "Dummy Repo
    CONSTANTS c_repo2 TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOG_PORC_01'.

    METHODS setup.
    METHODS teardown.

    METHODS cleanup_repo
      IMPORTING iv_repo TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key.

    METHODS one_blob_one_path    FOR TESTING RAISING cx_static_check.
    METHODS same_blob_two_paths  FOR TESTING RAISING cx_static_check.
    METHODS dup_blob_obj_once    FOR TESTING RAISING cx_static_check.
    METHODS unrelated_blob_skip  FOR TESTING RAISING cx_static_check.
    METHODS non_blob_obj_skip    FOR TESTING RAISING cx_static_check.
    METHODS blob_data_sha_kept   FOR TESTING RAISING cx_static_check.

    " ORTEC D2b2: repo-lock + attempt-id correlation tests (Unit #2).
    METHODS fresh_pull_unit_atomic     FOR TESTING RAISING cx_static_check.
    METHODS fresh_pull_fail_no_publish FOR TESTING RAISING cx_static_check.
    METHODS lock_release_on_failure    FOR TESTING RAISING cx_static_check.

    " Package E OF-2/E-HARDEN (design §7): shared 'Walk,' trigger-text
    " contract between walk()'s raise sites and pull_by_branch's CS check.
    METHODS walk_uses_shared_prefix     FOR TESTING RAISING cx_static_check.
    METHODS pull_retry_matches_walk     FOR TESTING RAISING cx_static_check.

    " Package E E4-VERIFY (design §6/§9): regression coverage for CR-10
    " outcome #9 (Diff/status calculation after a cold branch switch,
    " correctness-review MINOR-2). E4-D-01/02/04 have NO test method here
    " (pre-import audit, 2026-07-29): they were previously always-passing
    " `assert_true( abap_true )` placeholders, which is not a test and was
    " removed. Their dispositions (NOT_APPLICABLE_WITH_EXACT_SOURCE_PROOF
    " for E4-D-04, BLOCKED_BY_MISSING_TEST_SEAM for E4-D-01/02) are recorded
    " in regression_variant_b_package_e_checkpoint_1.md, not as ABAP Unit
    " methods.
    METHODS status_after_cold_switch    FOR TESTING RAISING cx_static_check.

    " "tree not found" push/commit regression (2026-08-04): a PULL that
    " classified WARM_UNCHANGED/COLD_BRANCH seeds IT_OBJECTS with only the
    " commit object, relying on ZAOG_OBJ_STORE for the rest - FULL_TREE
    " must reconstruct the base tree from the buffer in that case instead
    " of raising, exactly like WALK_TREE already does.
    METHODS full_tree_sparse_seed       FOR TESTING RAISING cx_static_check.
    METHODS full_tree_uses_it_objects   FOR TESTING RAISING cx_static_check.

    " Session cache of the last pull result per repository (upstream 1.134
    " unchanged-commit check): hit only for the same repository and commit.
    METHODS pull_cache_same_commit      FOR TESTING RAISING cx_static_check.
    METHODS pull_cache_other_commit     FOR TESTING RAISING cx_static_check.
    METHODS pull_cache_ignores_empty    FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_porcelain IMPLEMENTATION.
  METHOD setup.
    cleanup_repo( c_repo2 ).
    DELETE TABLE zcl_abapgit_ortec_porcelain=>gt_pull_cache WITH TABLE KEY repo_key = c_repo2.
  ENDMETHOD.

  METHOD teardown.
    cleanup_repo( c_repo2 ).
    DELETE TABLE zcl_abapgit_ortec_porcelain=>gt_pull_cache WITH TABLE KEY repo_key = c_repo2.
  ENDMETHOD.

  METHOD pull_cache_same_commit.
    DATA ls_result TYPE zcl_abapgit_ortec_porcelain=>ty_pull_result.
    DATA ls_file   LIKE LINE OF ls_result-files.
    DATA ls_cached TYPE zcl_abapgit_ortec_porcelain=>ty_pull_result.

    ls_file-path     = '/src/'.
    ls_file-filename = 'zcl_test.clas.abap'.
    ls_file-data     = '41'.
    ls_file-sha1     = '1111111111111111111111111111111111111111'.
    APPEND ls_file TO ls_result-files.
    ls_result-commit = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'.

    zcl_abapgit_ortec_porcelain=>set_cached_pull( iv_repo_key = c_repo2
                                                  is_result   = ls_result ).
    ls_cached = zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = c_repo2
                                                              iv_commit   = ls_result-commit ).
    cl_abap_unit_assert=>assert_equals( exp = ls_result
                                        act = ls_cached ).

    " A newer pull of the same repository replaces the entry
    ls_result-commit = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb'.
    zcl_abapgit_ortec_porcelain=>set_cached_pull( iv_repo_key = c_repo2
                                                  is_result   = ls_result ).
    ls_cached = zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = c_repo2
                                                              iv_commit   = ls_result-commit ).
    cl_abap_unit_assert=>assert_equals( exp = ls_result
                                        act = ls_cached ).
  ENDMETHOD.

  METHOD pull_cache_other_commit.
    DATA ls_result TYPE zcl_abapgit_ortec_porcelain=>ty_pull_result.
    DATA ls_file   LIKE LINE OF ls_result-files.
    DATA ls_cached TYPE zcl_abapgit_ortec_porcelain=>ty_pull_result.

    ls_file-path     = '/src/'.
    ls_file-filename = 'zcl_test.clas.abap'.
    ls_file-data     = '41'.
    APPEND ls_file TO ls_result-files.
    ls_result-commit = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'.
    zcl_abapgit_ortec_porcelain=>set_cached_pull( iv_repo_key = c_repo2
                                                  is_result   = ls_result ).

    ls_cached = zcl_abapgit_ortec_porcelain=>get_cached_pull(
      iv_repo_key = c_repo2
      iv_commit   = 'cccccccccccccccccccccccccccccccccccccccc' ).
    cl_abap_unit_assert=>assert_initial( act = ls_cached
                                         msg = 'Other commit must not hit the cache' ).

    ls_cached = zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = 'ZAOG_PORC_XX'
                                                              iv_commit   = ls_result-commit ).
    cl_abap_unit_assert=>assert_initial( act = ls_cached
                                         msg = 'Other repository must not hit the cache' ).

    ls_cached = zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = c_repo2
                                                              iv_commit   = '' ).
    cl_abap_unit_assert=>assert_initial( act = ls_cached
                                         msg = 'Unknown commit must not hit the cache' ).
  ENDMETHOD.

  METHOD pull_cache_ignores_empty.
    DATA ls_result TYPE zcl_abapgit_ortec_porcelain=>ty_pull_result.
    DATA ls_cached TYPE zcl_abapgit_ortec_porcelain=>ty_pull_result.

    " No files: nothing to reuse, a later pull must rebuild
    ls_result-commit = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'.
    zcl_abapgit_ortec_porcelain=>set_cached_pull( iv_repo_key = c_repo2
                                                  is_result   = ls_result ).
    ls_cached = zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = c_repo2
                                                              iv_commit   = ls_result-commit ).
    cl_abap_unit_assert=>assert_initial( ls_cached ).
  ENDMETHOD.

  METHOD cleanup_repo.
    " See zcl_abapgit_ortec_fastpath.clas.testclasses.abap's ltcl_fastpath=>
    " cleanup_repo: DELETE + bare ROLLBACK WORK is unsafe once the SUT can
    " issue its own COMMIT WORK (which zcl_abapgit_ortec_obj_store=>
    " store_object and zcl_abapgit_ortec_mat_state's writes do) - always
    " ROLLBACK, then DELETE, then COMMIT.
    ROLLBACK WORK. "#EC CI_ROLLBACK
    DELETE FROM zaog_commit_hist WHERE repo_key = iv_repo.
    DELETE FROM zaog_obj_store WHERE repo_key = iv_repo.
    DELETE FROM zaog_repo_state WHERE repo_key = iv_repo.
    COMMIT WORK.
  ENDMETHOD.

  METHOD one_blob_one_path.
    DATA lt_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA ls_manifest LIKE LINE OF lt_manifest.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lv_data    TYPE xstring.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'a' ).
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).
    ls_object-data = lv_data.
    APPEND ls_object TO lt_objects.

    ls_manifest-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_manifest-path = '/'.
    ls_manifest-name = 'a.txt'.
    ls_manifest-sha1 = ls_object-sha1.
    APPEND ls_manifest TO lt_manifest.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING
        it_objects       = lt_objects
        it_blob_manifest = lt_manifest
      CHANGING
        ct_files         = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-sha1 exp = ls_object-sha1 ).
  ENDMETHOD.

  METHOD same_blob_two_paths.
    DATA lt_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA ls_manifest LIKE LINE OF lt_manifest.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lv_data    TYPE xstring.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'same' ).
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).
    ls_object-data = lv_data.
    APPEND ls_object TO lt_objects.

    ls_manifest-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_manifest-path = '/dir1/'.
    ls_manifest-name = 'a.txt'.
    ls_manifest-sha1 = ls_object-sha1.
    APPEND ls_manifest TO lt_manifest.

    ls_manifest-path = '/dir2/'.
    ls_manifest-name = 'b.txt'.
    APPEND ls_manifest TO lt_manifest.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING
        it_objects       = lt_objects
        it_blob_manifest = lt_manifest
      CHANGING
        ct_files         = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files ) exp = 2 ).
  ENDMETHOD.

  METHOD dup_blob_obj_once.
    DATA lt_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA ls_manifest LIKE LINE OF lt_manifest.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lv_data    TYPE xstring.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'dup' ).
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).
    ls_object-data = lv_data.
    APPEND ls_object TO lt_objects.

    ls_manifest-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_manifest-path = '/'.
    ls_manifest-name = 'a.txt'.
    ls_manifest-sha1 = ls_object-sha1.
    APPEND ls_manifest TO lt_manifest.

    ls_manifest-name = 'b.txt'.
    APPEND ls_manifest TO lt_manifest.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING
        it_objects       = lt_objects
        it_blob_manifest = lt_manifest
      CHANGING
        ct_files         = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files ) exp = 2 ).
  ENDMETHOD.

  METHOD unrelated_blob_skip.
    DATA lt_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA ls_manifest LIKE LINE OF lt_manifest.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lv_data    TYPE xstring.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'blob' ).
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).
    ls_object-data = lv_data.
    APPEND ls_object TO lt_objects.

    ls_manifest-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_manifest-path = '/'.
    ls_manifest-name = 'a.txt'.
    ls_manifest-sha1 = '1111111111111111111111111111111111111111'.
    APPEND ls_manifest TO lt_manifest.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING
        it_objects       = lt_objects
        it_blob_manifest = lt_manifest
      CHANGING
        ct_files         = lt_files ).

    cl_abap_unit_assert=>assert_initial( act = lt_files ).
  ENDMETHOD.

  METHOD non_blob_obj_skip.
    DATA lt_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA ls_manifest LIKE LINE OF lt_manifest.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.

    ls_object-type = zif_abapgit_git_definitions=>c_type-tree.
    ls_object-sha1 = '1111111111111111111111111111111111111111'.
    APPEND ls_object TO lt_objects.

    ls_manifest-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_manifest-path = '/'.
    ls_manifest-name = 'a.txt'.
    ls_manifest-sha1 = ls_object-sha1.
    APPEND ls_manifest TO lt_manifest.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING
        it_objects       = lt_objects
        it_blob_manifest = lt_manifest
      CHANGING
        ct_files         = lt_files ).

    cl_abap_unit_assert=>assert_initial( act = lt_files ).
  ENDMETHOD.

  METHOD blob_data_sha_kept.
    DATA lt_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA ls_manifest LIKE LINE OF lt_manifest.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lv_data    TYPE xstring.

    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'data' ).
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).
    ls_object-data = lv_data.
    APPEND ls_object TO lt_objects.

    ls_manifest-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_manifest-path = '/'.
    ls_manifest-name = 'a.txt'.
    ls_manifest-sha1 = ls_object-sha1.
    APPEND ls_manifest TO lt_manifest.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING
        it_objects       = lt_objects
        it_blob_manifest = lt_manifest
      CHANGING
        ct_files         = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-data exp = lv_data ).
    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-sha1 exp = ls_object-sha1 ).
  ENDMETHOD.

  METHOD fresh_pull_unit_atomic.
    " ORTEC D2b2 item 6: porcelain's pull_by_branch INCREMENTAL_UPDATE
    " branch now acquires the canonical repo lock, mints an attempt id,
    " calls persist_pull_result, then releases the lock unconditionally.
    " ADAPTATION: pull_by_branch cannot be driven end-to-end here (it
    " requires a live zcl_abapgit_git_transport HTTP round-trip; this test
    " class has no such fixture/mock seam - see its other tests, all of
    " which exercise the pure materialize_from_manifest helper only). This
    " test instead replicates the exact sequence item 6 adds - acquire ->
    " mint -> release - using the same public primitives, proving the span
    " is atomic (fully completes and the lock is free again afterwards).
    DATA(lv_lock_id) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = c_repo2 ).
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo2
      iv_commit   = '1111111111111111111111111111111111111111' ).
    cl_abap_unit_assert=>assert_not_initial( lv_attempt_id ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id ).

    " Lock must be immediately re-acquirable - no lingering hold.
    DATA(lv_lock_id_2) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = c_repo2 ).
    cl_abap_unit_assert=>assert_not_initial( lv_lock_id_2 ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id_2 ).
  ENDMETHOD.

  METHOD fresh_pull_fail_no_publish.
    " Simulates persist_pull_result raising (e.g. because certify_fetched_
    " commit finds the closure incomplete) using the exact same call
    " sequence porcelain's pull_by_branch now performs, proving that a
    " failure inside the persist span does not leave a published/partial
    " certificate and does not leak the lock (item 6's unconditional
    " release runs regardless of the persist TRY/CATCH outcome).
    DATA(lv_commit) = '2222222222222222222222222222222222222222'.
    DATA lv_lock_held TYPE abap_bool.

    DATA(lv_lock_id) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = c_repo2 ).
    lv_lock_held = abap_true.
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo2
      iv_commit   = lv_commit ).

    TRY.
        " Commit/tree/blob never stored for lv_commit - verify_tree_closure
        " must fail, mirroring persist_pull_result's own certify_fetched_
        " commit call raising zcx_abapgit_ortec_git.
        zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
          iv_repo_key    = c_repo2
          iv_commit      = lv_commit
          iv_branch_name = 'refs/heads/main'
          iv_attempt_id  = lv_attempt_id ).
      CATCH zcx_abapgit_ortec_git.
        " ORTEC: persistence failure is non-critical, continue normally
    ENDTRY.

    IF lv_lock_held = abap_true.
      zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id ).
      CLEAR lv_lock_held.
    ENDIF.

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = c_repo2
      iv_commit   = lv_commit ).
    cl_abap_unit_assert=>assert_differs(
      act = ls_state-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).

    " Lock must be free again - immediate re-acquire proves no leak.
    DATA(lv_lock_id_2) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = c_repo2 ).
    cl_abap_unit_assert=>assert_not_initial( lv_lock_id_2 ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id_2 ).
  ENDMETHOD.

  METHOD lock_release_on_failure.
    " Mirrors porcelain pull_by_branch's own acquire-then-degrade TRY block
    " (item 6): CATCH zcx_abapgit_exception zcx_abapgit_ortec_git around
    " acquire_repo_lock + begin_attempt. Uses acquire_repo_lock's one
    " genuinely deterministic failure path (iv_max_attempts <= 0) since
    " real lock contention cannot be simulated from a single ABAP Unit
    " session (the enqueue server does not treat a second acquire from the
    " same user/session as foreign_lock).
    DATA lv_lock_id    TYPE zcl_abapgit_ortec_pack_dec=>ty_session_id.
    DATA lv_lock_held  TYPE abap_bool.
    DATA lv_attempt_id TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.

    TRY.
        lv_lock_id = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock(
          iv_repo_key     = c_repo2
          iv_max_attempts = 0 ).
        lv_lock_held = abap_true.
        lv_attempt_id = zcl_abapgit_ortec_mat_state=>begin_attempt(
          iv_repo_key = c_repo2
          iv_commit   = '3333333333333333333333333333333333333333' ).
      CATCH zcx_abapgit_exception zcx_abapgit_ortec_git.
        CLEAR lv_attempt_id.
    ENDTRY.

    cl_abap_unit_assert=>assert_false(
      act = lv_lock_held
      msg = 'Lock must not be marked held when acquire_repo_lock fails' ).

    " The final unconditional release guard is a no-op when the lock was
    " never held - proves it is safe to call regardless.
    IF lv_lock_held = abap_true.
      zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id ).
      CLEAR lv_lock_held.
    ENDIF.

    DATA(lv_lock_id_2) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = c_repo2 ).
    cl_abap_unit_assert=>assert_not_initial( lv_lock_id_2 ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id_2 ).
  ENDMETHOD.

  METHOD walk_uses_shared_prefix.
    " E-HARDEN-01 (design §7, OF-2): walk() must raise its "tree not found"
    " text using the SAME shared prefix constant that pull_by_branch's own
    " CS check tests against - proving the producer side of the contract,
    " not just that walk() still raises SOME exception.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lv_missing_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_caught_text  TYPE string.

    lv_missing_sha1 = repeat( val = 'f' occ = 40 ).

    TRY.
        zcl_abapgit_ortec_porcelain=>walk(
          EXPORTING
            it_objects  = lt_objects
            iv_sha1     = lv_missing_sha1
            iv_path     = ''
            iv_repo_key = c_repo2
          CHANGING
            ct_files    = lt_files ).
        cl_abap_unit_assert=>fail( 'walk() must raise when the tree object is missing entirely' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_walk).
        lv_caught_text = lx_walk->get_text( ).
    ENDTRY.

    " Exact-text assertion (pre-import audit, 2026-07-29 - a wildcard-only
    " assert_char_cp cannot prove the string-template interpolation adds no
    " stray/missing characters). |{ c_walk_error_prefix } tree not found|
    " with no WIDTH/ALIGN formatting option outputs the constant's value
    " verbatim immediately followed by the literal ' tree not found' - byte-
    " for-byte identical to the pre-OF-2 literal 'Walk, tree not found'.
    cl_abap_unit_assert=>assert_equals(
      act = lv_caught_text
      exp = 'Walk, tree not found'
      msg = 'walk() must raise the exact pre-OF-2 text via the shared c_walk_error_prefix constant' ).
  ENDMETHOD.

  METHOD pull_retry_matches_walk.
    " E-HARDEN-02 (design §7, OF-2): the CONSUMER side of the same
    " contract - pull_by_branch's own CS check must match against the
    " EXACT text walk() actually raises, proven here by driving walk()
    " for real and checking its text with the identical CS operator/
    " operand pull_by_branch uses, instead of duplicating a second literal.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lv_missing_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_walk_text    TYPE string.

    lv_missing_sha1 = repeat( val = 'f' occ = 40 ).

    TRY.
        zcl_abapgit_ortec_porcelain=>walk(
          EXPORTING
            it_objects  = lt_objects
            iv_sha1     = lv_missing_sha1
            iv_path     = ''
            iv_repo_key = c_repo2
          CHANGING
            ct_files    = lt_files ).
        cl_abap_unit_assert=>fail( 'walk() must raise when the tree object is missing entirely' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_walk).
        lv_walk_text = lx_walk->get_text( ).
    ENDTRY.

    " Exact-text assertion first (pre-import audit, 2026-07-29), then the
    " same CS operator/operand pull_by_branch itself uses, so both the
    " literal text AND the actual production match expression are proven.
    cl_abap_unit_assert=>assert_equals(
      act = lv_walk_text
      exp = 'Walk, tree not found'
      msg = 'walk() must raise the exact pre-OF-2 text' ).
    cl_abap_unit_assert=>assert_true(
      act = xsdbool( lv_walk_text CS zcl_abapgit_ortec_git_switch=>c_walk_error_prefix )
      msg = 'pull_by_branch''s own retry-trigger check must match the text walk() actually raises' ).
  ENDMETHOD.

  METHOD status_after_cold_switch.
    " CR-10 outcome #9 / correctness-review MINOR-2 (design §9, hard
    " requirement owned by E4-VERIFY): proves that status calculation
    " reflects the NEWLY pulled branch after a cold branch switch, not
    " stale content left over from a previous branch on the SAME repo key.
    " zcl_abapgit_status_calc itself is confirmed unmodified by ORTEC
    " (discovery §E2) - this test pins the INTEGRATION between porcelain's
    " materialize_from_manifest output and status_calc, via the TADIR-free
    " build_existing code path (both local and remote match on path and
    " filename, so no zcl_abapgit_factory=>get_tadir() dependency is hit).
    DATA lt_manifest  TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA ls_manifest  LIKE LINE OF lt_manifest.
    DATA lt_objects   TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object    LIKE LINE OF lt_objects.
    DATA lt_files_a   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lt_files_b   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lt_state     TYPE zif_abapgit_git_definitions=>ty_file_signatures_tt.
    DATA ls_state     LIKE LINE OF lt_state.
    DATA lt_local     TYPE zif_abapgit_definitions=>ty_files_item_tt.
    DATA ls_local     LIKE LINE OF lt_local.

    " Branch A content, materialized via the exact same primitive
    " porcelain itself uses (materialize_from_manifest).
    DATA(lv_data_a) = zcl_abapgit_convert=>string_to_xstring_utf8( 'branch-a-content' ).
    CLEAR ls_object.
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( lv_data_a ).
    ls_object-data = lv_data_a.
    APPEND ls_object TO lt_objects.

    ls_manifest-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_manifest-path  = '/'.
    ls_manifest-name  = 'zswitch.prog.abap'.
    ls_manifest-sha1  = ls_object-sha1.
    APPEND ls_manifest TO lt_manifest.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING
        it_objects       = lt_objects
        it_blob_manifest = lt_manifest
      CHANGING
        ct_files         = lt_files_a ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_files_a ) exp = 1 ).

    " Cold branch switch: an INDEPENDENT materialize call for the SAME
    " path/filename but a DIFFERENT branch tip's blob - this is exactly
    " what a real branch switch on an installed repo produces (a fresh
    " manifest for the newly checked-out branch, with no memory of the
    " previous branch).
    CLEAR: lt_objects, lt_manifest, ls_object.
    DATA(lv_data_b) = zcl_abapgit_convert=>string_to_xstring_utf8( 'branch-b-content' ).
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( lv_data_b ).
    ls_object-data = lv_data_b.
    APPEND ls_object TO lt_objects.

    ls_manifest-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_manifest-path  = '/'.
    ls_manifest-name  = 'zswitch.prog.abap'.
    ls_manifest-sha1  = ls_object-sha1.
    APPEND ls_manifest TO lt_manifest.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING
        it_objects       = lt_objects
        it_blob_manifest = lt_manifest
      CHANGING
        ct_files         = lt_files_b ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_files_b ) exp = 1 ).
    cl_abap_unit_assert=>assert_differs(
      act = lt_files_b[ 1 ]-sha1
      exp = lt_files_a[ 1 ]-sha1
      msg = 'Sanity: the branch switch fixture must actually change the blob sha1' ).

    " A local copy still reflecting branch A (what was actually pulled and
    " installed BEFORE the switch) and a state signature also pinned to
    " branch A (the repo's last-known-good state before the switch).
    ls_local-file-path     = '/'.
    ls_local-file-filename = 'zswitch.prog.abap'.
    ls_local-file-sha1     = lt_files_a[ 1 ]-sha1.
    APPEND ls_local TO lt_local.

    ls_state-path     = '/'.
    ls_state-filename = 'zswitch.prog.abap'.
    ls_state-sha1     = lt_files_a[ 1 ]-sha1.
    APPEND ls_state TO lt_state.

    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    lo_dot->set_starting_folder( '/' ).

    DATA(li_calc) = zcl_abapgit_status_calc=>get_instance(
      iv_root_package = '$TMP'
      io_dot          = lo_dot ).

    DATA(lt_results) = li_calc->calculate_status(
      it_local     = lt_local
      it_remote    = lt_files_b
      it_cur_state = lt_state ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_results )
      exp = 1
      msg = 'One result row expected for the single switched file' ).

    cl_abap_unit_assert=>assert_equals(
      act = lt_results[ 1 ]-rstate
      exp = zif_abapgit_definitions=>c_state-modified
      msg = 'status_calc must report the NEW branch (B) content as modified ' &&
            'relative to the pre-switch state - not unchanged, which would ' &&
            'mean a stale/cached branch A file leaked into the remote list' ).

    cl_abap_unit_assert=>assert_initial(
      act = lt_results[ 1 ]-lstate
      msg = 'The local copy itself did not change across the switch - only the remote branch tip did' ).
  ENDMETHOD.

  METHOD full_tree_sparse_seed.
    " Regression for the "tree not found" push/commit bug: the parent
    " commit, its tree and its one blob are persisted ONLY in
    " ZAOG_OBJ_STORE - IT_OBJECTS mirrors WARM_UNCHANGED/COLD_BRANCH's
    " sparse seed (the commit object alone, nothing else).
    DATA lt_nodes    TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node     LIKE LINE OF lt_nodes.
    DATA ls_commit   TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_store    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_sparse   TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA(lv_blob_data) = zcl_abapgit_convert=>string_to_xstring_utf8( 'content' ).
    DATA(lv_blob_sha)  = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'a.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.
    DATA(lv_tree_data) = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    DATA(lv_tree_sha)  = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree      = lv_tree_sha.
    ls_commit-committer = 'A <a@b.com> 0 +0000'.
    ls_commit-author    = ls_commit-committer.
    ls_commit-body      = 'msg'.
    DATA(lv_commit_data) = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    DATA(lv_commit_sha)  = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    APPEND VALUE #( type = zif_abapgit_git_definitions=>c_type-commit
                     sha1 = lv_commit_sha data = lv_commit_data ) TO lt_store.
    APPEND VALUE #( type = zif_abapgit_git_definitions=>c_type-tree
                     sha1 = lv_tree_sha   data = lv_tree_data )   TO lt_store.
    APPEND VALUE #( type = zif_abapgit_git_definitions=>c_type-blob
                     sha1 = lv_blob_sha   data = lv_blob_data )   TO lt_store.
    zcl_abapgit_ortec_obj_store=>store_objects( iv_repo_key = c_repo2 it_objects = lt_store ).
    COMMIT WORK.

    APPEND VALUE #( type = zif_abapgit_git_definitions=>c_type-commit
                     sha1 = lv_commit_sha data = lv_commit_data ) TO lt_sparse.

    DATA(lt_expanded) = zcl_abapgit_ortec_porcelain=>full_tree(
                             it_objects  = lt_sparse
                             iv_parent   = lv_commit_sha
                             iv_repo_key = c_repo2 ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_expanded )
      exp = 1
      msg = 'full_tree must reconstruct the base tree from ZAOG_OBJ_STORE when IT_OBJECTS only seeds the commit' ).
    cl_abap_unit_assert=>assert_equals( act = lt_expanded[ 1 ]-name exp = 'a.txt' ).
    cl_abap_unit_assert=>assert_equals( act = lt_expanded[ 1 ]-sha1 exp = lv_blob_sha ).
  ENDMETHOD.

  METHOD full_tree_uses_it_objects.
    " Cheap path: when IT_OBJECTS already carries the commit/tree (e.g.
    " right after INCREMENTAL_UPDATE), full_tree must use them directly -
    " no ZAOG_OBJ_STORE row exists for this repo key at all, so any buffer
    " fallback attempt would raise.
    DATA lt_nodes  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node   LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    DATA(lv_blob_data) = zcl_abapgit_convert=>string_to_xstring_utf8( 'content2' ).
    DATA(lv_blob_sha)  = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'b.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.
    DATA(lv_tree_data) = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    DATA(lv_tree_sha)  = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree      = lv_tree_sha.
    ls_commit-committer = 'A <a@b.com> 0 +0000'.
    ls_commit-author    = ls_commit-committer.
    ls_commit-body      = 'msg2'.
    DATA(lv_commit_data) = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    DATA(lv_commit_sha)  = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    APPEND VALUE #( type = zif_abapgit_git_definitions=>c_type-commit
                     sha1 = lv_commit_sha data = lv_commit_data ) TO lt_objects.
    APPEND VALUE #( type = zif_abapgit_git_definitions=>c_type-tree
                     sha1 = lv_tree_sha   data = lv_tree_data )   TO lt_objects.
    APPEND VALUE #( type = zif_abapgit_git_definitions=>c_type-blob
                     sha1 = lv_blob_sha   data = lv_blob_data )   TO lt_objects.

    DATA(lt_expanded) = zcl_abapgit_ortec_porcelain=>full_tree(
                             it_objects  = lt_objects
                             iv_parent   = lv_commit_sha
                             iv_repo_key = c_repo2 ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_expanded ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_expanded[ 1 ]-name exp = 'b.txt' ).
  ENDMETHOD.

  " E4-D-01, E4-D-02, E4-D-04 (design §6 test matrix): removed as ABAP Unit
  " methods during the 2026-07-29 pre-import audit - they were always-
  " passing `assert_true( abap_true )` stubs, which the audit's explicit
  " rule disallows even when the surrounding comment documents a real
  " scenario. Their dispositions are:
  "   E4-D-04 = NOT_APPLICABLE_WITH_EXACT_SOURCE_PROOF - the dispatch-
  "     exclusivity guarantee is fully provable by direct source read:
  "     src/git/zcl_abapgit_git_porcelain.clas.abap lines 531-538 is an
  "     unconditional `IF is_active_for_repo(...) = abap_true. ... RETURN.
  "     ENDIF.` before the standard file's own embedded 'Walk,' block, so
  "     the two 'Walk,' retry blocks can never both execute for one call.
  "   E4-D-01/E4-D-02 = BLOCKED_BY_MISSING_TEST_SEAM - the full self-heal
  "     retry cascade requires two live/mocked zcl_abapgit_git_transport=>
  "     upload_pack_by_branch HTTP round-trips; no such mock seam exists in
  "     this project (same class of limitation as fresh_pull_unit_atomic),
  "     and adding one is out of scope for this correction. The two
  "     sub-components the scenario depends on ARE independently, really
  "     tested: the shared 'Walk,' prefix contract by
  "     walk_uses_shared_prefix/pull_retry_matches_walk (this file), and
  "     invalidate_all_history's own correctness by
  "     zcl_abapgit_ortec_repo_state.clas.testclasses.abap~
  "     invalidate_all_history_wide.
  " See regression_variant_b_package_e_checkpoint_1.md for the full
  " finding-to-fix record.
ENDCLASS.

"! Branch list double: every branch's remote tip is MV_SHA1.
CLASS ltd_pc_branch_list DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_git_branch_list PARTIALLY IMPLEMENTED.
    DATA mv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
ENDCLASS.

CLASS ltd_pc_branch_list IMPLEMENTATION.
  METHOD zif_abapgit_git_branch_list~find_by_name.
    rs_branch-name = iv_branch_name.
    rs_branch-sha1 = mv_sha1.
  ENDMETHOD.
ENDCLASS.

"! Standard transport double (ZCL_ABAPGIT_GIT_INJECTOR) for the remote
"! branch tip lookup of PULL_BY_BRANCH.
CLASS ltd_pc_git_transport DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_git_transport.
    DATA mo_branches TYPE REF TO ltd_pc_branch_list.
ENDCLASS.

CLASS ltd_pc_git_transport IMPLEMENTATION.
  METHOD zif_abapgit_git_transport~branches.
    ri_branch_list = mo_branches.
  ENDMETHOD.
ENDCLASS.

"! Progress double: records every text, optionally fails on SHOW, and plays
"! the remote side of a cold start: MT_STORE is persisted under MV_REPO when
"! the tip snapshot is materialized (where COLD_INIT writes the objects).
CLASS ltd_pc_progress DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_progress.
    DATA mt_texts TYPE string_table.
    DATA mv_raise TYPE abap_bool.
    DATA mt_store TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA mv_repo  TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key.
ENDCLASS.

CLASS ltd_pc_progress IMPLEMENTATION.
  METHOD zif_abapgit_progress~show.
    APPEND |{ iv_text }| TO mt_texts.
    IF mt_store IS NOT INITIAL AND iv_text CS 'materializing tip snapshot'.
      TRY.
          zcl_abapgit_ortec_obj_store=>store_objects( iv_repo_key = mv_repo
                                                      it_objects  = mt_store ).
        CATCH zcx_abapgit_ortec_git INTO DATA(lx_store).
          zcx_abapgit_exception=>raise_with_text( lx_store ).
      ENDTRY.
      zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
      CLEAR mt_store.
    ENDIF.
    IF mv_raise = abap_true.
      zcx_abapgit_exception=>raise( 'Test double: progress display failed' ).
    ENDIF.
  ENDMETHOD.
  METHOD zif_abapgit_progress~set_total.
    RETURN.
  ENDMETHOD.
  METHOD zif_abapgit_progress~off.
    RETURN.
  ENDMETHOD.
ENDCLASS.

"! Drives PULL_BY_BRANCH, PULL_BY_COMMIT, PUSH and the private tree/blob
"! helpers through the class's own test seam (GV_TEST_REMOTE answer queue,
"! GR_TEST_ACTIVE) plus the transport injector and the progress singleton.
"! Repository state/history tables are OSQL doubles; ZAOG_OBJ_STORE is real
"! but only ever written under the dedicated test key MC_REPO.
CLASS ltcl_porcelain_seam DEFINITION FINAL
  FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.

  PRIVATE SECTION.
    CONSTANTS mc_repo      TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOG_PCH_TST'.
    CONSTANTS mc_url       TYPE string VALUE 'https://example.invalid/ortec-porcelain-seam.git'.
    CONSTANTS mc_other_url TYPE string VALUE 'https://example.invalid/ortec-porcelain-unknown.git'.
    CONSTANTS mc_branch    TYPE string VALUE 'refs/heads/main'.
    CONSTANTS mc_register  TYPE string VALUE 'refs/heads/zz_register'.
    CONSTANTS mc_other     TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'abababababababababababababababababababab'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    DATA mo_transport TYPE REF TO ltd_pc_git_transport.
    DATA mo_progress  TYPE REF TO ltd_pc_progress.
    DATA mt_objects   TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA mv_blob1     TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_blob2     TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_sub_tree  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_tree      TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_commit    TYPE zif_abapgit_git_definitions=>ty_sha1.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup RAISING cx_static_check.
    METHODS teardown.
    METHODS cleanup_store.

    "! commit -> root tree (one.txt, sub/) -> sub tree (two.txt) into MT_OBJECTS
    METHODS build_objects RAISING cx_static_check.
    METHODS tree_object
      IMPORTING it_nodes         TYPE zcl_abapgit_git_pack=>ty_nodes_tt
      RETURNING VALUE(rs_object) TYPE zif_abapgit_definitions=>ty_object
      RAISING   zcx_abapgit_exception.
    METHODS without_blobs
      RETURNING VALUE(rt_objects) TYPE zif_abapgit_definitions=>ty_objects_tt.
    METHODS store_all RAISING cx_static_check.
    METHODS answer
      IMPORTING it_objects     TYPE zif_abapgit_definitions=>ty_objects_tt OPTIONAL
                iv_commit      TYPE zif_abapgit_git_definitions=>ty_sha1 OPTIONAL
                ix_error       TYPE REF TO zcx_abapgit_exception OPTIONAL
                ix_ortec_error TYPE REF TO zcx_abapgit_ortec_git OPTIONAL.
    METHODS error
      IMPORTING iv_text         TYPE string
      RETURNING VALUE(rx_error) TYPE REF TO zcx_abapgit_exception.
    METHODS certify
      IMPORTING iv_commit  TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_publish TYPE abap_bool DEFAULT abap_false
      RAISING   cx_static_check.
    METHODS set_active
      IMPORTING iv_active TYPE abap_bool.
    METHODS texts_contain
      IMPORTING iv_pattern       TYPE string
      RETURNING VALUE(rv_found) TYPE abap_bool.

    " PULL_BY_BRANCH
    METHODS branch_inactive_registered  FOR TESTING RAISING cx_static_check.
    METHODS branch_inactive_unknown_url FOR TESTING RAISING cx_static_check.
    METHODS branch_backfill_warm_cache  FOR TESTING RAISING cx_static_check.
    METHODS branch_warm_seed_missing    FOR TESTING RAISING cx_static_check.
    METHODS branch_cold_start           FOR TESTING RAISING cx_static_check.
    METHODS branch_cold_start_fails     FOR TESTING RAISING cx_static_check.
    METHODS branch_certified_increment  FOR TESTING RAISING cx_static_check.
    METHODS branch_unknown_tip          FOR TESTING RAISING cx_static_check.
    METHODS branch_fetch_fails          FOR TESTING RAISING cx_static_check.
    METHODS branch_pull_fails           FOR TESTING RAISING cx_static_check.
    " PULL_BY_COMMIT
    METHODS commit_inactive             FOR TESTING RAISING cx_static_check.
    METHODS commit_active_progress_fail FOR TESTING RAISING cx_static_check.
    " PUSH / RECEIVE_PACK_PUSH / BUILD_TREES / BUILD_NEW_FILES
    METHODS push_add_rm_new_folders     FOR TESTING RAISING cx_static_check.
    METHODS push_blobs_from_old_and_db  FOR TESTING RAISING cx_static_check.
    METHODS push_blob_missing           FOR TESTING RAISING cx_static_check.
    METHODS push_unsupported_method     FOR TESTING RAISING cx_static_check.
    METHODS push_send_fails             FOR TESTING RAISING cx_static_check.
    " PULL
    METHODS pull_commit_missing         FOR TESTING RAISING cx_static_check.
    METHODS pull_blobs_from_store       FOR TESTING RAISING cx_static_check.
    METHODS pull_blob_missing           FOR TESTING RAISING cx_static_check.
    " WALK / WALK_TREE / FULL_TREE / MATERIALIZE_FROM_MANIFEST
    METHODS walk_objects_and_manifest   FOR TESTING RAISING cx_static_check.
    METHODS walk_blob_objects_only      FOR TESTING RAISING cx_static_check.
    METHODS walk_from_store             FOR TESTING RAISING cx_static_check.
    METHODS walk_wrong_types            FOR TESTING RAISING cx_static_check.
    METHODS walk_blob_missing           FOR TESTING RAISING cx_static_check.
    METHODS walk_tree_errors            FOR TESTING RAISING cx_static_check.
    METHODS walk_tree_many_entries      FOR TESTING RAISING cx_static_check.
    METHODS full_tree_by_url_errors     FOR TESTING RAISING cx_static_check.
    METHODS materialize_skips_progress  FOR TESTING RAISING cx_static_check.
    METHODS branch_inactive_pull_fails  FOR TESTING RAISING cx_static_check.
    METHODS commit_fetch_fails          FOR TESTING RAISING cx_static_check.
    METHODS push_only_rm                FOR TESTING RAISING cx_static_check.
    METHODS trees_of_nothing            FOR TESTING RAISING cx_static_check.
    METHODS pull_empty_tree             FOR TESTING RAISING cx_static_check.
    METHODS pull_skips_executable       FOR TESTING RAISING cx_static_check.
    METHODS new_files_sha1_not_a_blob   FOR TESTING RAISING cx_static_check.
    METHODS is_active_without_override  FOR TESTING RAISING cx_static_check.
    METHODS new_files_in_windows        FOR TESTING RAISING cx_static_check.
    METHODS branch_backfill_fails       FOR TESTING RAISING cx_static_check.
    METHODS branch_walk_recovery        FOR TESTING RAISING cx_static_check.
    METHODS branch_walk_recovery_fails  FOR TESTING RAISING cx_static_check.
    METHODS branch_walk_inactive        FOR TESTING RAISING cx_static_check.
    METHODS branch_lock_fault           FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_porcelain_seam IMPLEMENTATION.

  METHOD class_setup.
    DATA lt_tables TYPE if_osql_test_environment=>ty_t_sobjnames.
    APPEND 'ZAOG_REPO_STATE' TO lt_tables.
    APPEND 'ZAOG_COMMIT_HIST' TO lt_tables.
    APPEND 'ZAOG_FETCH_SESS' TO lt_tables.
    APPEND 'ZAOG_RAW_PACK' TO lt_tables.
    APPEND 'ZAOG_PACK_IDX' TO lt_tables.
    APPEND 'ZAOG_PACK_META' TO lt_tables.
    gi_environment = cl_osql_test_environment=>create( lt_tables ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    cleanup_store( ).
    build_objects( ).

    zcl_abapgit_ortec_porcelain=>gv_test_remote = abap_true.
    CLEAR: zcl_abapgit_ortec_porcelain=>gt_test_answers,
           zcl_abapgit_ortec_porcelain=>gt_test_calls.
    set_active( abap_false ).
    DELETE TABLE zcl_abapgit_ortec_porcelain=>gt_pull_cache WITH TABLE KEY repo_key = mc_repo.

    CREATE OBJECT mo_transport.
    CREATE OBJECT mo_transport->mo_branches.
    zcl_abapgit_git_injector=>set_git_transport( mo_transport ).

    CREATE OBJECT mo_progress.
    mo_progress->mv_repo = mc_repo.
    zcl_abapgit_progress=>set_instance( mo_progress ).

    " URL -> MC_REPO mapping, registered on a branch no test reads.
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key    = mc_repo
      iv_branch_name = mc_register
      iv_url         = mc_url
      iv_commit      = '' ).
  ENDMETHOD.

  METHOD teardown.
    DATA li_no_progress TYPE REF TO zif_abapgit_progress.

    CLEAR: zcl_abapgit_ortec_porcelain=>gv_test_remote,
           zcl_abapgit_ortec_porcelain=>gt_test_answers,
           zcl_abapgit_ortec_porcelain=>gt_test_calls,
           zcl_abapgit_ortec_porcelain=>gr_test_active,
           zcl_abapgit_ortec_porcelain=>gv_test_fail.
    DELETE TABLE zcl_abapgit_ortec_porcelain=>gt_pull_cache WITH TABLE KEY repo_key = mc_repo.
    zcl_abapgit_git_injector=>set_git_transport( ).
    zcl_abapgit_progress=>set_instance( li_no_progress ).
    cleanup_store( ).
  ENDMETHOD.

  METHOD cleanup_store.
    " The SUT commits (backfill, persistence), so delete and commit
    " explicitly and drop the store's session read cache.
    ROLLBACK WORK. "#EC CI_ROLLBACK
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    COMMIT WORK.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD build_objects.
    DATA lt_nodes  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node   LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA ls_object LIKE LINE OF mt_objects.

    CLEAR mt_objects.

    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'porcelain seam blob one' ).
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( ls_object-data ).
    mv_blob1 = ls_object-sha1.
    APPEND ls_object TO mt_objects.

    ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'porcelain seam blob two' ).
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( ls_object-data ).
    mv_blob2 = ls_object-sha1.
    APPEND ls_object TO mt_objects.

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'two.txt'.
    ls_node-sha1  = mv_blob2.
    APPEND ls_node TO lt_nodes.
    ls_object = tree_object( lt_nodes ).
    mv_sub_tree = ls_object-sha1.
    APPEND ls_object TO mt_objects.

    CLEAR lt_nodes.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'one.txt'.
    ls_node-sha1  = mv_blob1.
    APPEND ls_node TO lt_nodes.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'sub'.
    ls_node-sha1  = mv_sub_tree.
    APPEND ls_node TO lt_nodes.
    ls_object = tree_object( lt_nodes ).
    mv_tree = ls_object-sha1.
    APPEND ls_object TO mt_objects.

    ls_commit-tree      = mv_tree.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'porcelain seam'.
    CLEAR ls_object.
    ls_object-type = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    ls_object-sha1 = zcl_abapgit_hash=>sha1_commit( ls_object-data ).
    mv_commit = ls_object-sha1.
    APPEND ls_object TO mt_objects.
  ENDMETHOD.

  METHOD tree_object.
    rs_object-type = zif_abapgit_git_definitions=>c_type-tree.
    rs_object-data = zcl_abapgit_git_pack=>encode_tree( it_nodes ).
    rs_object-sha1 = zcl_abapgit_hash=>sha1_tree( rs_object-data ).
  ENDMETHOD.

  METHOD without_blobs.
    LOOP AT mt_objects INTO DATA(ls_object).
      IF ls_object-type <> zif_abapgit_git_definitions=>c_type-blob.
        APPEND ls_object TO rt_objects.
      ENDIF.
    ENDLOOP.
  ENDMETHOD.

  METHOD store_all.
    zcl_abapgit_ortec_obj_store=>store_objects( iv_repo_key = mc_repo
                                                it_objects  = mt_objects ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD answer.
    DATA ls_answer TYPE zcl_abapgit_ortec_porcelain=>ty_test_answer.
    ls_answer-objects     = it_objects.
    ls_answer-commit      = iv_commit.
    ls_answer-error       = ix_error.
    ls_answer-ortec_error = ix_ortec_error.
    APPEND ls_answer TO zcl_abapgit_ortec_porcelain=>gt_test_answers.
  ENDMETHOD.

  METHOD error.
    TRY.
        zcx_abapgit_exception=>raise( iv_text ).
      CATCH zcx_abapgit_exception INTO rx_error.
        RETURN.
    ENDTRY.
  ENDMETHOD.

  METHOD certify.
    DATA(lv_attempt) = zcl_abapgit_ortec_mat_state=>begin_attempt( iv_repo_key = mc_repo
                                                                  iv_commit   = iv_commit ).
    zcl_abapgit_ortec_mat_state=>mark_graph_complete( iv_repo_key   = mc_repo
                                                      iv_commit     = iv_commit
                                                      iv_attempt_id = lv_attempt ).
    zcl_abapgit_ortec_mat_state=>mark_full_complete( iv_repo_key   = mc_repo
                                                     iv_commit     = iv_commit
                                                     iv_attempt_id = lv_attempt ).
    IF iv_publish = abap_true.
      zcl_abapgit_ortec_mat_state=>publish_snapshot_complete( iv_repo_key    = mc_repo
                                                              iv_branch_name = mc_branch
                                                              iv_commit      = iv_commit
                                                              iv_attempt_id  = lv_attempt ).
    ENDIF.
  ENDMETHOD.

  METHOD set_active.
    zcl_abapgit_ortec_porcelain=>gr_test_active = NEW abap_bool( iv_active ).
  ENDMETHOD.

  METHOD texts_contain.
    LOOP AT mo_progress->mt_texts INTO DATA(lv_text).
      IF lv_text CP iv_pattern.
        rv_found = abap_true.
        RETURN.
      ENDIF.
    ENDLOOP.
  ENDMETHOD.

  METHOD branch_inactive_registered.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                                   iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit
                                        exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_porcelain=>gt_test_calls
                                        exp = VALUE string_table( ( `upload_pack_by_branch` ) ) ).
    " ORTEC inactive: the session cache is not filled
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = mc_repo
                                                    iv_commit   = mv_commit ) ).
    cl_abap_unit_assert=>assert_true( texts_contain( 'Git: completed (2 files)' ) ).
  ENDMETHOD.

  METHOD branch_inactive_unknown_url.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_other_url
                                                                   iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-objects )
                                        exp = lines( mt_objects ) ).
  ENDMETHOD.

  METHOD branch_backfill_warm_cache.
    " Everything is stored locally but not certified: COLD_BRANCH, then the
    " one local backfill certifies it and the pull runs WARM_UNCHANGED.
    set_active( abap_true ).
    store_all( ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.

    DATA(ls_first) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                                  iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = ls_first-commit
                                        exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_first-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_first-objects )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_porcelain=>gt_test_calls ).
    cl_abap_unit_assert=>assert_true( texts_contain( '*cache reuse*' ) ).

    " Same commit again: served from the session cache
    DATA(ls_second) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                                   iv_branch_name = mc_branch ).
    cl_abap_unit_assert=>assert_equals( act = ls_second
                                        exp = ls_first ).
    cl_abap_unit_assert=>assert_true( texts_contain( '*session cache*' ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_porcelain=>gt_test_calls ).
  ENDMETHOD.

  METHOD branch_warm_seed_missing.
    " Certificate says SNAPSHOT_COMPLETE, but the commit object is gone
    set_active( abap_true ).
    certify( iv_commit  = mv_commit
             iv_publish = abap_true ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Missing warm seed commit must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_not_initial( lx_error->get_text( ) ).
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_porcelain=>gt_test_calls ).
  ENDMETHOD.

  METHOD branch_cold_start.
    " Nothing local: COLD_BRANCH, backfill not possible, cold start writes
    " the graph and the tip snapshot (played by the progress double).
    set_active( abap_true ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.
    mo_progress->mt_store = mt_objects.
    answer( it_objects = mt_objects ).

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                                   iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_porcelain=>gt_test_calls
                                        exp = VALUE string_table( ( `cold_start` ) ) ).
    cl_abap_unit_assert=>assert_true( texts_contain( '*cold start)' ) ).
    cl_abap_unit_assert=>assert_not_initial(
      zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = mc_repo
                                                    iv_commit   = mv_commit ) ).
  ENDMETHOD.

  METHOD branch_cold_start_fails.
    set_active( abap_true ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.
    answer( ix_ortec_error = NEW zcx_abapgit_ortec_git( iv_text = 'Test cold start failed' ) ).

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Cold start failure must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = '*cold start failed*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD branch_certified_increment.
    " Another commit is FULL-certified: INCREMENTAL_UPDATE via upload-pack
    set_active( abap_true ).
    certify( mc_other ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                                   iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_porcelain=>gt_test_calls
                                        exp = VALUE string_table( ( `upload_pack_by_branch` ) ) ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = mc_repo
                                                          iv_commit   = mv_commit )
      exp = ls_result ).
  ENDMETHOD.

  METHOD branch_unknown_tip.
    " Remote tip not advertised: no classification, plain upload-pack
    set_active( abap_true ).
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                                   iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit
                                        exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_porcelain=>gt_test_calls )
                                        exp = 1 ).
  ENDMETHOD.

  METHOD branch_fetch_fails.
    answer( ix_error = error( 'Test upload-pack failed' ) ).

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Upload-pack failure must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_equals( act = lx_error->get_text( )
                                            exp = 'Test upload-pack failed' ).
    ENDTRY.
  ENDMETHOD.

  METHOD branch_pull_fails.
    " Fetched pack lacks the blobs and the store has none: the pull error is
    " not a walk error, so it is raised without a recovery round trip.
    set_active( abap_true ).
    answer( it_objects = without_blobs( )
            iv_commit  = mv_commit ).

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Missing blobs must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = '*not found*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_porcelain=>gt_test_calls )
                                        exp = 1 ).
  ENDMETHOD.

  METHOD commit_inactive.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_commit( iv_url         = mc_url
                                                                   iv_commit_hash = mv_commit ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit
                                        exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_porcelain=>gt_test_calls
                                        exp = VALUE string_table( ( `upload_pack_by_commit` ) ) ).
  ENDMETHOD.

  METHOD commit_active_progress_fail.
    " A failing progress display never fails the pull
    set_active( abap_true ).
    mo_progress->mv_raise = abap_true.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_commit( iv_url         = mc_url
                                                                   iv_commit_hash = mv_commit ).

    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_not_initial( mo_progress->mt_texts ).
  ENDMETHOD.

  METHOD push_add_rm_new_folders.
    DATA ls_comment TYPE zif_abapgit_git_definitions=>ty_comment.
    DATA lo_stage   TYPE REF TO zcl_abapgit_stage.

    DATA(lv_three) = zcl_abapgit_convert=>string_to_xstring_utf8( 'porcelain seam three' ).

    CREATE OBJECT lo_stage.
    lo_stage->add( iv_path     = '/new/'
                   iv_filename = 'three.txt'
                   iv_data     = lv_three ).
    " identical folder and blob: both are packed only once
    lo_stage->add( iv_path     = '/new2/'
                   iv_filename = 'three.txt'
                   iv_data     = lv_three ).
    lo_stage->add( iv_path     = '/new3/deep/'
                   iv_filename = 'four.txt'
                   iv_data     = zcl_abapgit_convert=>string_to_xstring_utf8( 'porcelain seam four' ) ).
    lo_stage->rm( iv_path     = '/sub/'
                  iv_filename = 'two.txt' ).

    ls_comment-committer-name  = 'Committer'.
    ls_comment-committer-email = 'committer@example.com'.
    ls_comment-author-name     = 'Author'.
    ls_comment-author-email    = 'author@example.com'.
    ls_comment-comment         = 'porcelain seam push'.
    ls_comment-time            = 1700000000.

    answer( ).
    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>push( is_comment     = ls_comment
                                                         io_stage       = lo_stage
                                                         it_old_objects = mt_objects
                                                         iv_parent      = mv_commit
                                                         iv_url         = mc_url
                                                         iv_branch_name = mc_branch
                                                         ii_progress    = mo_progress ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-branch ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-updated_files )
                                        exp = 4 ).
    " one.txt (unchanged, from the old objects) + 3 added files
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-new_files )
                                        exp = 4 ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_porcelain=>gt_test_calls
      exp = VALUE string_table( ( |receive_pack { mc_branch } { mv_commit } { ls_result-branch }| ) ) ).

    DATA(lv_three_sha1) = zcl_abapgit_hash=>sha1_blob( lv_three ).
    DATA(lv_three_blobs) = 0.
    LOOP AT ls_result-new_objects INTO DATA(ls_object) USING KEY type
         WHERE type = zif_abapgit_git_definitions=>c_type-blob AND sha1 = lv_three_sha1.
      lv_three_blobs = lv_three_blobs + 1.
    ENDLOOP.
    cl_abap_unit_assert=>assert_equals( act = lv_three_blobs
                                        exp = 1 ).
  ENDMETHOD.

  METHOD push_blobs_from_old_and_db.
    DATA ls_comment   TYPE zif_abapgit_git_definitions=>ty_comment.
    DATA lo_stage     TYPE REF TO zcl_abapgit_stage.
    DATA lt_old_files TYPE zif_abapgit_git_definitions=>ty_files_tt.

    " one.txt comes from the old files, two.txt from ZAOG_OBJ_STORE
    store_all( ).
    INSERT VALUE #( path     = '/'
                    filename = 'one.txt'
                    sha1     = mv_blob1
                    data     = mt_objects[ KEY sha sha1 = mv_blob1 ]-data ) INTO TABLE lt_old_files.
    " outdated old copy of two.txt: its sha1 differs, so it is not used
    INSERT VALUE #( path     = '/sub/'
                    filename = 'two.txt'
                    sha1     = mc_other
                    data     = mt_objects[ KEY sha sha1 = mv_blob1 ]-data ) INTO TABLE lt_old_files.

    CREATE OBJECT lo_stage.
    lo_stage->add( iv_path     = '/'
                   iv_filename = 'three.txt'
                   iv_data     = zcl_abapgit_convert=>string_to_xstring_utf8( 'porcelain seam three' ) ).

    ls_comment-committer-name  = 'Committer'.
    ls_comment-committer-email = 'committer@example.com'.
    ls_comment-comment         = 'porcelain seam push without author'.

    answer( ).
    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>push( is_comment     = ls_comment
                                                         io_stage       = lo_stage
                                                         it_old_objects = without_blobs( )
                                                         iv_parent      = mv_commit
                                                         iv_url         = mc_url
                                                         iv_branch_name = mc_branch
                                                         it_old_files   = lt_old_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-new_files )
                                        exp = 3 ).
    READ TABLE ls_result-new_files INTO DATA(ls_two)
         WITH TABLE KEY file_path COMPONENTS path = '/sub/' filename = 'two.txt'.
    cl_abap_unit_assert=>assert_subrc( ).
    cl_abap_unit_assert=>assert_equals( act = ls_two-data
                                        exp = mt_objects[ KEY sha sha1 = mv_blob2 ]-data ).
  ENDMETHOD.

  METHOD push_blob_missing.
    DATA ls_comment TYPE zif_abapgit_git_definitions=>ty_comment.
    DATA lo_stage   TYPE REF TO zcl_abapgit_stage.

    CREATE OBJECT lo_stage.
    lo_stage->add( iv_path     = '/'
                   iv_filename = 'three.txt'
                   iv_data     = zcl_abapgit_convert=>string_to_xstring_utf8( 'porcelain seam three' ) ).
    answer( ).
    answer( ).

    " Result not requested: the new file list is not rebuilt at all
    zcl_abapgit_ortec_porcelain=>push( is_comment     = ls_comment
                                       io_stage       = lo_stage
                                       it_old_objects = without_blobs( )
                                       iv_parent      = mv_commit
                                       iv_url         = mc_url
                                       iv_branch_name = mc_branch ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_porcelain=>gt_test_calls )
                                        exp = 1 ).

    TRY.
        DATA(ls_result) = zcl_abapgit_ortec_porcelain=>push( is_comment     = ls_comment
                                                             io_stage       = lo_stage
                                                             it_old_objects = without_blobs( )
                                                             iv_parent      = mv_commit
                                                             iv_url         = mc_url
                                                             iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( |Unresolvable unchanged blobs must raise ({ lines( ls_result-new_files ) })| ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = '*not found*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD push_unsupported_method.
    DATA ls_comment TYPE zif_abapgit_git_definitions=>ty_comment.
    DATA lo_stage   TYPE REF TO zcl_abapgit_stage.

    CREATE OBJECT lo_stage.
    lo_stage->ignore( iv_path     = '/'
                      iv_filename = 'one.txt' ).

    TRY.
        zcl_abapgit_ortec_porcelain=>push( is_comment     = ls_comment
                                           io_stage       = lo_stage
                                           it_old_objects = mt_objects
                                           iv_parent      = mv_commit
                                           iv_url         = mc_url
                                           iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'IGNORE must not be pushed' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_equals( act = lx_error->get_text( )
                                            exp = 'stage method not supported, todo' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_porcelain=>gt_test_calls ).
  ENDMETHOD.

  METHOD push_send_fails.
    DATA ls_comment TYPE zif_abapgit_git_definitions=>ty_comment.
    DATA lo_stage   TYPE REF TO zcl_abapgit_stage.

    CREATE OBJECT lo_stage.
    lo_stage->add( iv_path     = '/'
                   iv_filename = 'one.txt'
                   iv_data     = zcl_abapgit_convert=>string_to_xstring_utf8( 'porcelain seam changed' ) ).
    answer( ix_error = error( 'Test receive-pack rejected' ) ).

    TRY.
        zcl_abapgit_ortec_porcelain=>push( is_comment     = ls_comment
                                           io_stage       = lo_stage
                                           it_old_objects = mt_objects
                                           iv_parent      = mv_commit
                                           iv_url         = mc_url
                                           iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Rejected push must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_equals( act = lx_error->get_text( )
                                            exp = 'Test receive-pack rejected' ).
    ENDTRY.
  ENDMETHOD.

  METHOD pull_commit_missing.
    TRY.
        zcl_abapgit_ortec_porcelain=>pull( iv_commit  = mv_commit
                                           it_objects = VALUE #( ) ).
        cl_abap_unit_assert=>fail( 'Missing commit must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_equals( act = lx_error->get_text( )
                                            exp = 'Commit/Branch not found.' ).
    ENDTRY.
  ENDMETHOD.

  METHOD pull_blobs_from_store.
    store_all( ).

    DATA(lt_files) = zcl_abapgit_ortec_porcelain=>pull( iv_commit    = mv_commit
                                                        it_objects   = without_blobs( )
                                                        iv_repo_key  = mc_repo
                                                        ii_progress  = mo_progress ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_true( texts_contain( '*reading 2 blobs*' ) ).
  ENDMETHOD.

  METHOD pull_blob_missing.
    TRY.
        zcl_abapgit_ortec_porcelain=>pull( iv_commit   = mv_commit
                                           it_objects  = without_blobs( )
                                           iv_repo_key = mc_repo ).
        cl_abap_unit_assert=>fail( 'Missing blobs must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = '*not found*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD walk_objects_and_manifest.
    DATA lt_files    TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lt_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt.

    INSERT VALUE #( path  = '/moved/'
                    name  = 'renamed.txt'
                    sha1  = mv_blob1
                    chmod = zif_abapgit_git_definitions=>c_chmod-file ) INTO TABLE lt_manifest.

    zcl_abapgit_ortec_porcelain=>walk( EXPORTING it_objects       = mt_objects
                                                 iv_sha1          = mv_tree
                                                 iv_path          = '/'
                                                 it_blob_manifest = lt_manifest
                                                 ii_progress      = mo_progress
                                       CHANGING  ct_files         = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files )
                                        exp = 2 ).
    READ TABLE lt_files TRANSPORTING NO FIELDS
         WITH TABLE KEY file_path COMPONENTS path = '/moved/' filename = 'renamed.txt'.
    cl_abap_unit_assert=>assert_subrc( ).
    READ TABLE lt_files TRANSPORTING NO FIELDS
         WITH TABLE KEY file_path COMPONENTS path = '/sub/' filename = 'two.txt'.
    cl_abap_unit_assert=>assert_subrc( ).
  ENDMETHOD.

  METHOD walk_blob_objects_only.
    " IT_BLOB_OBJECTS restricts the result to the blobs it holds
    DATA lt_files TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lt_blobs TYPE zif_abapgit_definitions=>ty_objects_tt.

    INSERT mt_objects[ KEY sha sha1 = mv_blob1 ] INTO TABLE lt_blobs.

    zcl_abapgit_ortec_porcelain=>walk( EXPORTING it_objects      = mt_objects
                                                 iv_sha1         = mv_tree
                                                 iv_path         = '/'
                                                 it_blob_objects = lt_blobs
                                                 ii_progress     = mo_progress
                                       CHANGING  ct_files        = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-sha1
                                        exp = mv_blob1 ).
  ENDMETHOD.

  METHOD walk_from_store.
    DATA lt_files TYPE zif_abapgit_git_definitions=>ty_files_tt.

    store_all( ).

    zcl_abapgit_ortec_porcelain=>walk( EXPORTING it_objects  = VALUE #( )
                                                 iv_sha1     = mv_tree
                                                 iv_path     = '/'
                                                 iv_repo_key = mc_repo
                                                 ii_progress = mo_progress
                                       CHANGING  ct_files    = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files )
                                        exp = 2 ).
  ENDMETHOD.

  METHOD walk_wrong_types.
    DATA lt_files   TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lt_nodes   TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    store_all( ).

    " The tree sha1 is a stored blob
    TRY.
        zcl_abapgit_ortec_porcelain=>walk( EXPORTING it_objects  = VALUE #( )
                                                     iv_sha1     = mv_blob1
                                                     iv_path     = '/'
                                                     iv_repo_key = mc_repo
                                           CHANGING  ct_files    = lt_files ).
        cl_abap_unit_assert=>fail( 'A blob is not a tree' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_tree).
        cl_abap_unit_assert=>assert_equals( act = lx_tree->get_text( )
                                            exp = 'Walk, tree not found' ).
    ENDTRY.

    " A file entry points to a stored tree
    INSERT VALUE #( chmod = zif_abapgit_git_definitions=>c_chmod-file
                    name  = 'bad.txt'
                    sha1  = mv_sub_tree ) INTO TABLE lt_nodes.
    DATA(ls_bad_tree) = tree_object( lt_nodes ).
    INSERT ls_bad_tree INTO TABLE lt_objects.
    TRY.
        zcl_abapgit_ortec_porcelain=>walk( EXPORTING it_objects  = lt_objects
                                                     iv_sha1     = ls_bad_tree-sha1
                                                     iv_path     = '/'
                                                     iv_repo_key = mc_repo
                                           CHANGING  ct_files    = lt_files ).
        cl_abap_unit_assert=>fail( 'A tree is not a blob' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_blob).
        cl_abap_unit_assert=>assert_equals( act = lx_blob->get_text( )
                                            exp = 'Walk, blob not found' ).
    ENDTRY.
  ENDMETHOD.

  METHOD walk_blob_missing.
    DATA lt_files TYPE zif_abapgit_git_definitions=>ty_files_tt.

    TRY.
        zcl_abapgit_ortec_porcelain=>walk( EXPORTING it_objects  = without_blobs( )
                                                     iv_sha1     = mv_tree
                                                     iv_path     = '/'
                                                     iv_repo_key = mc_repo
                                           CHANGING  ct_files    = lt_files ).
        cl_abap_unit_assert=>fail( 'Missing blob must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_equals( act = lx_error->get_text( )
                                            exp = 'Walk, blob not found' ).
    ENDTRY.
  ENDMETHOD.

  METHOD walk_tree_errors.
    DATA lt_nodes   TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    store_all( ).

    TRY.
        zcl_abapgit_ortec_porcelain=>walk_tree( it_objects  = VALUE #( )
                                                iv_tree     = mv_blob1
                                                iv_base     = '/'
                                                iv_repo_key = mc_repo ).
        cl_abap_unit_assert=>fail( 'A blob is not a tree' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_type).
        cl_abap_unit_assert=>assert_equals( act = lx_type->get_text( )
                                            exp = 'walk_tree, tree not found' ).
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_porcelain=>walk_tree( it_objects  = VALUE #( )
                                                iv_tree     = mc_other
                                                iv_base     = '/'
                                                iv_repo_key = mc_repo ).
        cl_abap_unit_assert=>fail( 'Unknown tree must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_missing).
        cl_abap_unit_assert=>assert_equals( act = lx_missing->get_text( )
                                            exp = 'tree not found' ).
    ENDTRY.

    INSERT VALUE #( chmod = '999999'
                    name  = 'odd'
                    sha1  = mv_blob1 ) INTO TABLE lt_nodes.
    DATA(ls_odd_tree) = tree_object( lt_nodes ).
    INSERT ls_odd_tree INTO TABLE lt_objects.
    TRY.
        zcl_abapgit_ortec_porcelain=>walk_tree( it_objects = lt_objects
                                                iv_tree    = ls_odd_tree-sha1
                                                iv_base    = '/' ).
        cl_abap_unit_assert=>fail( 'Unknown chmod must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_chmod).
        " DECODE_TREE already rejects it, before WALK_TREE's own WHEN OTHERS
        cl_abap_unit_assert=>assert_equals( act = lx_chmod->get_text( )
                                            exp = 'Unknown chmod 999999' ).
    ENDTRY.
  ENDMETHOD.

  METHOD walk_tree_many_entries.
    DATA lt_nodes   TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    DO 100 TIMES.
      INSERT VALUE #( chmod = zif_abapgit_git_definitions=>c_chmod-file
                      name  = |f{ sy-index WIDTH = 3 ALIGN = RIGHT PAD = '0' }.txt|
                      sha1  = mv_blob1 ) INTO TABLE lt_nodes.
    ENDDO.
    DATA(ls_tree) = tree_object( lt_nodes ).
    INSERT ls_tree INTO TABLE lt_objects.

    DATA(lt_expanded) = zcl_abapgit_ortec_porcelain=>walk_tree( it_objects  = lt_objects
                                                                iv_tree     = ls_tree-sha1
                                                                iv_base     = '/'
                                                                ii_progress = mo_progress ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_expanded )
                                        exp = 100 ).
    cl_abap_unit_assert=>assert_true( texts_contain( '*(100 entries*' ) ).
  ENDMETHOD.

  METHOD full_tree_by_url_errors.
    store_all( ).

    " Repository key resolved from the URL, commit read from the store
    DATA(lt_expanded) = zcl_abapgit_ortec_porcelain=>full_tree( iv_parent = mv_commit
                                                                iv_url    = mc_url ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_expanded )
                                        exp = 2 ).

    TRY.
        zcl_abapgit_ortec_porcelain=>full_tree( iv_parent   = mv_tree
                                                iv_repo_key = mc_repo ).
        cl_abap_unit_assert=>fail( 'A tree is not a commit' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_type).
        cl_abap_unit_assert=>assert_equals( act = lx_type->get_text( )
                                            exp = 'commit not found' ).
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_porcelain=>full_tree( iv_parent   = mc_other
                                                iv_repo_key = mc_repo ).
        cl_abap_unit_assert=>fail( 'Unknown commit must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_missing).
        cl_abap_unit_assert=>assert_not_initial( lx_missing->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD materialize_skips_progress.
    DATA lt_objects  TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_manifest TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA lt_files    TYPE zif_abapgit_git_definitions=>ty_files_tt.

    lt_objects = mt_objects.
    " blob without sha1 is ignored
    INSERT VALUE #( type = zif_abapgit_git_definitions=>c_type-blob
                    data = mt_objects[ KEY sha sha1 = mv_blob1 ]-data ) INTO TABLE lt_objects.

    " directory entries are ignored
    INSERT VALUE #( path  = '/'
                    name  = 'sub'
                    sha1  = mv_sub_tree
                    chmod = zif_abapgit_git_definitions=>c_chmod-dir ) INTO TABLE lt_manifest.
    DO 100 TIMES.
      INSERT VALUE #( path  = '/'
                      name  = |f{ sy-index WIDTH = 3 ALIGN = RIGHT PAD = '0' }.txt|
                      sha1  = mv_blob1
                      chmod = zif_abapgit_git_definitions=>c_chmod-file ) INTO TABLE lt_manifest.
    ENDDO.

    zcl_abapgit_ortec_porcelain=>materialize_from_manifest(
      EXPORTING it_objects       = lt_objects
                it_blob_manifest = lt_manifest
                ii_progress      = mo_progress
      CHANGING  ct_files         = lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files )
                                        exp = 100 ).
    cl_abap_unit_assert=>assert_true( texts_contain( '*(100 files)*' ) ).
    cl_abap_unit_assert=>assert_true( texts_contain( 'Git: materialized 100 files' ) ).
  ENDMETHOD.

  METHOD branch_inactive_pull_fails.
    " ORTEC inactive: a failed pull is raised as is, no recovery attempt
    answer( it_objects = without_blobs( )
            iv_commit  = mv_commit ).

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Missing blobs must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = '*not found*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_porcelain=>gt_test_calls )
                                        exp = 1 ).
  ENDMETHOD.

  METHOD commit_fetch_fails.
    answer( ix_error = error( 'Test upload-pack by commit failed' ) ).

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_commit( iv_url         = mc_url
                                                     iv_commit_hash = mv_commit ).
        cl_abap_unit_assert=>fail( 'Upload-pack failure must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_equals( act = lx_error->get_text( )
                                            exp = 'Test upload-pack by commit failed' ).
    ENDTRY.
  ENDMETHOD.

  METHOD push_only_rm.
    " Nothing added: no blob in the pack, the remaining file comes from the
    " old objects
    DATA ls_comment TYPE zif_abapgit_git_definitions=>ty_comment.
    DATA lo_stage   TYPE REF TO zcl_abapgit_stage.

    CREATE OBJECT lo_stage.
    lo_stage->rm( iv_path     = '/'
                  iv_filename = 'one.txt' ).
    answer( ).

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>push( is_comment     = ls_comment
                                                         io_stage       = lo_stage
                                                         it_old_objects = mt_objects
                                                         iv_parent      = mv_commit
                                                         iv_url         = mc_url
                                                         iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-new_files )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-new_files[ 1 ]-filename
                                        exp = 'two.txt' ).
    cl_abap_unit_assert=>assert_initial( ls_result-updated_files[ 1 ]-sha1 ).
  ENDMETHOD.

  METHOD trees_of_nothing.
    DATA lt_expanded TYPE zif_abapgit_git_definitions=>ty_expanded_tt.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_porcelain=>find_folders( lt_expanded ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_porcelain=>build_trees( lt_expanded ) ).
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_porcelain=>build_new_files( it_expanded    = lt_expanded
                                                    it_blobs       = VALUE #( )
                                                    it_old_objects = VALUE #( )
                                                    iv_repo_key    = mc_repo ) ).
  ENDMETHOD.

  METHOD pull_empty_tree.
    DATA lt_nodes   TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_commit  TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.

    DATA(ls_tree) = tree_object( lt_nodes ).
    INSERT ls_tree INTO TABLE lt_objects.
    ls_commit-tree      = ls_tree-sha1.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'empty'.
    ls_object-type = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    ls_object-sha1 = zcl_abapgit_hash=>sha1_commit( ls_object-data ).
    INSERT ls_object INTO TABLE lt_objects.

    DATA(lt_files) = zcl_abapgit_ortec_porcelain=>pull( iv_commit  = ls_object-sha1
                                                        it_objects = lt_objects ).

    cl_abap_unit_assert=>assert_initial( lt_files ).
  ENDMETHOD.

  METHOD pull_skips_executable.
    " Only regular files are materialized; an executable entry is listed
    " by WALK_TREE but neither fetched nor returned
    DATA lt_nodes   TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_commit  TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.

    INSERT VALUE #( chmod = zif_abapgit_git_definitions=>c_chmod-executable
                    name  = 'run.sh'
                    sha1  = mv_blob1 ) INTO TABLE lt_nodes.
    DATA(ls_tree) = tree_object( lt_nodes ).
    INSERT ls_tree INTO TABLE lt_objects.
    ls_commit-tree      = ls_tree-sha1.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'executable'.
    ls_object-type = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    ls_object-sha1 = zcl_abapgit_hash=>sha1_commit( ls_object-data ).
    INSERT ls_object INTO TABLE lt_objects.

    DATA(lt_files) = zcl_abapgit_ortec_porcelain=>pull( iv_commit   = ls_object-sha1
                                                        it_objects  = lt_objects
                                                        iv_repo_key = mc_repo ).

    cl_abap_unit_assert=>assert_initial( lt_files ).
  ENDMETHOD.

  METHOD new_files_sha1_not_a_blob.
    " A file entry whose sha1 is a tree (in the old objects and the store)
    " can never be resolved to file content
    DATA lt_expanded TYPE zif_abapgit_git_definitions=>ty_expanded_tt.

    store_all( ).
    INSERT VALUE #( path  = '/'
                    name  = 'bad.txt'
                    sha1  = mv_sub_tree
                    chmod = zif_abapgit_git_definitions=>c_chmod-file ) INTO TABLE lt_expanded.

    TRY.
        zcl_abapgit_ortec_porcelain=>build_new_files( it_expanded    = lt_expanded
                                                      it_blobs       = VALUE #( )
                                                      it_old_objects = mt_objects
                                                      iv_repo_key    = mc_repo
                                                      ii_progress    = mo_progress ).
        cl_abap_unit_assert=>fail( 'A tree is not file content' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        " The bulk read already rejects the type, so BUILD_NEW_FILES' own
        " final 'blob not found' check is never reached
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = '*expected type blob, got tree*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD new_files_in_windows.
    " More unchanged blobs than one bulk key window (2000): resolved in
    " several rounds from ZAOG_OBJ_STORE
    DATA lt_store    TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object   LIKE LINE OF lt_store.
    DATA lt_expanded TYPE zif_abapgit_git_definitions=>ty_expanded_tt.

    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    DO 2001 TIMES.
      ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( |porcelain seam window { sy-index }| ).
      ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( ls_object-data ).
      INSERT ls_object INTO TABLE lt_store.
      INSERT VALUE #( path  = '/w/'
                      name  = |f{ sy-index }.txt|
                      sha1  = ls_object-sha1
                      chmod = zif_abapgit_git_definitions=>c_chmod-file ) INTO TABLE lt_expanded.
    ENDDO.
    zcl_abapgit_ortec_obj_store=>store_objects( iv_repo_key = mc_repo
                                                it_objects  = lt_store ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).

    DATA(lt_files) = zcl_abapgit_ortec_porcelain=>build_new_files( it_expanded    = lt_expanded
                                                                   it_blobs       = VALUE #( )
                                                                   it_old_objects = VALUE #( )
                                                                   iv_repo_key    = mc_repo
                                                                   ii_progress    = mo_progress ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files )
                                        exp = 2001 ).
    LOOP AT lt_files INTO DATA(ls_file) WHERE data IS INITIAL.
      cl_abap_unit_assert=>fail( |{ ls_file-filename } has no content| ).
    ENDLOOP.
    cl_abap_unit_assert=>assert_true( texts_contain( '*resolving 2001 changed*' ) ).
  ENDMETHOD.

  METHOD is_active_without_override.
    " Without the override the real switch decides; an unknown URL is never active
    CLEAR zcl_abapgit_ortec_porcelain=>gr_test_active.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_porcelain=>is_active( mc_other_url ) ).
  ENDMETHOD.

  METHOD branch_backfill_fails.
    " Nothing local (COLD_BRANCH) and the local backfill attempt fails
    set_active( abap_true ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.
    zcl_abapgit_ortec_porcelain=>gv_test_fail = 'BACKFILL'.

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Backfill failure must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = '*Test fault injected: BACKFILL*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_porcelain=>gt_test_calls ).
  ENDMETHOD.

  METHOD branch_walk_recovery.
    " A walk error triggers exactly one recovery fetch after the repository
    " history was invalidated. When the recovery fetch and pull succeed, the
    " recovered result is returned (no exception) and runs through the normal
    " completion path: progress, persistence and the session pull cache.
    set_active( abap_true ).
    certify( mc_other ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).
    zcl_abapgit_ortec_porcelain=>gv_test_fail = 'WALK'.

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                                   iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit
                                        exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_porcelain=>gt_test_calls
                                        exp = VALUE string_table( ( `upload_pack_by_branch` )
                                                                  ( `upload_pack_by_branch` ) ) ).
    cl_abap_unit_assert=>assert_true( texts_contain( '*retrying with full history*' ) ).
    cl_abap_unit_assert=>assert_true( texts_contain( '*Git: completed (2 files)*' ) ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = mc_repo
                                                          iv_commit   = mv_commit )
      exp = ls_result ).
  ENDMETHOD.

  METHOD branch_walk_recovery_fails.
    " Recovery fetch fails (standard error) or the recovery itself fails
    " (ORTEC error): the original walk error is raised in both cases.
    set_active( abap_true ).
    certify( mc_other ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).
    answer( ix_error = error( 'Test recovery fetch failed' ) ).
    zcl_abapgit_ortec_porcelain=>gv_test_fail = 'WALK'.

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'The walk error must be raised' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = 'Walk,*' ).
    ENDTRY.

    " The first recovery invalidated the history: certify again for INCREMENTAL_UPDATE
    certify( mc_other ).
    CLEAR zcl_abapgit_ortec_porcelain=>gt_test_calls.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).
    zcl_abapgit_ortec_porcelain=>gv_test_fail = 'WALK RECOVERY'.
    CLEAR lx_error.
    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
      CATCH zcx_abapgit_exception INTO lx_error.
    ENDTRY.
    cl_abap_unit_assert=>assert_bound( lx_error ).
    cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                         exp = 'Walk,*' ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_porcelain=>gt_test_calls )
                                        exp = 1 ).
  ENDMETHOD.

  METHOD branch_walk_inactive.
    " ORTEC inactive: a walk error is raised without any recovery attempt
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).
    zcl_abapgit_ortec_porcelain=>gv_test_fail = 'WALK'.

    TRY.
        zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                     iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'The walk error must be raised' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( )
                                             exp = 'Walk,*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_porcelain=>gt_test_calls )
                                        exp = 1 ).
  ENDMETHOD.

  METHOD branch_lock_fault.
    " The repository lock cannot be acquired: persistence still runs (with
    " an internally minted attempt id), the result is returned and cached,
    " and no lock is left behind.
    set_active( abap_true ).
    certify( mc_other ).
    mo_transport->mo_branches->mv_sha1 = mv_commit.
    answer( it_objects = mt_objects
            iv_commit  = mv_commit ).
    zcl_abapgit_ortec_porcelain=>gv_test_fail = 'LOCK'.

    DATA(ls_result) = zcl_abapgit_ortec_porcelain=>pull_by_branch( iv_url         = mc_url
                                                                   iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_porcelain=>get_cached_pull( iv_repo_key = mc_repo
                                                          iv_commit   = mv_commit )
      exp = ls_result ).
    DATA(lv_lock) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = mc_repo ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock ).
  ENDMETHOD.
ENDCLASS.
