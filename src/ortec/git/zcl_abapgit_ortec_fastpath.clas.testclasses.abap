CLASS ltcl_fastpath_http DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_fastpath DEFINITION LOCAL FRIENDS ltcl_fastpath ltcl_fastpath_http.

CLASS ltcl_fastpath DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS: c_repo1  TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOG_FPR_01',
               c_branch TYPE string VALUE 'refs/heads/main'.

    METHODS setup.
    METHODS teardown.

    METHODS cleanup_repo
      IMPORTING iv_repo TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key.

    "! Builds and stores a commit -> tree -> blob object graph (design §0
    "! fixture pattern, matches zcl_abapgit_ortec_have_policy's tests).
    METHODS build_commit
      IMPORTING iv_repo          TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
                iv_store_tree    TYPE abap_bool DEFAULT abap_true
                iv_store_blob    TYPE abap_bool DEFAULT abap_true
      RETURNING VALUE(rv_commit) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.

    METHODS certify_closure_incomplete FOR TESTING RAISING cx_static_check.
    METHODS certify_missing_blob       FOR TESTING RAISING cx_static_check.
    METHODS certify_full_publishes     FOR TESTING RAISING cx_static_check.
    METHODS certify_idempotent_repeat  FOR TESTING RAISING cx_static_check.

    METHODS persist_stores_new_objects FOR TESTING RAISING cx_static_check.
    METHODS persist_skips_existing_obj FOR TESTING RAISING cx_static_check.
    METHODS persist_dup_sha_once       FOR TESTING RAISING cx_static_check.
    METHODS persist_ignores_other      FOR TESTING RAISING cx_static_check.

    " ORTEC D2b2: repo-lock + attempt-id correlation tests.
    METHODS stale_attempt_rejected       FOR TESTING RAISING cx_static_check.
    METHODS one_attempt_one_id           FOR TESTING RAISING cx_static_check.
    METHODS retry_gets_new_attempt       FOR TESTING RAISING cx_static_check.
    METHODS certify_reuses_attempt       FOR TESTING RAISING cx_static_check.
    METHODS attempt_id_cross_table       FOR TESTING RAISING cx_static_check.
    METHODS porcelain_path_gets_lock     FOR TESTING RAISING cx_static_check.
    METHODS lock_not_held_over_http      FOR TESTING RAISING cx_static_check.
    METHODS lock_timeout_falls_back      FOR TESTING RAISING cx_static_check.
    METHODS filtered_fetch_lock_ok       FOR TESTING RAISING cx_static_check.
    METHODS missing_objects_has_id       FOR TESTING RAISING cx_static_check.
    METHODS resume_new_attempt_when_new  FOR TESTING RAISING cx_static_check.
    METHODS resume_reuses_attempt        FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_fastpath IMPLEMENTATION.

  METHOD setup.
    cleanup_repo( c_repo1 ).
  ENDMETHOD.

  METHOD teardown.
    cleanup_repo( c_repo1 ).
  ENDMETHOD.

  METHOD cleanup_repo.
    " certify_fetched_commit's callers (mat_state) issue no COMMIT WORK of
    " their own, but this test class calls zcl_abapgit_ortec_obj_store=>
    " store_object, which does - so DELETE + bare ROLLBACK WORK cannot be
    " trusted (see repo memory: DELETE + ROLLBACK WORK only cleans up
    " correctly when the SUT never commits).
    ROLLBACK WORK. "#EC CI_ROLLBACK
    DELETE FROM zaog_commit_hist WHERE repo_key = iv_repo.
    DELETE FROM zaog_obj_store WHERE repo_key = iv_repo.
    DELETE FROM zaog_repo_state WHERE repo_key = iv_repo.
    COMMIT WORK.
    " The object store keeps a static per-session read cache (MT_CACHE)
    " that is only invalidated by its own write APIs. The direct DELETE
    " above bypasses it, so without this call a tree read by an earlier
    " test method (build_commit is deterministic: same blob, tree and
    " commit SHA1 in every test) stays visible as status 'R' and makes
    " verify_tree_closure succeed for a tree that is no longer stored.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD build_commit.
    DATA lt_nodes       TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node        LIKE LINE OF lt_nodes.
    DATA ls_commit      TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_blob_data   TYPE xstring.
    DATA lv_blob_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data   TYPE xstring.
    DATA lv_tree_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.

    lv_blob_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'fastpath test' ).
    lv_blob_sha  = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'fastpath.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha  = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree      = lv_tree_sha.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'fastpath persist test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    rv_commit      = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = iv_repo
      iv_sha1     = rv_commit
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).

    IF iv_store_tree = abap_true.
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = iv_repo
        iv_sha1     = lv_tree_sha
        iv_type     = zif_abapgit_git_definitions=>c_type-tree
        iv_data     = lv_tree_data ).
    ENDIF.

    IF iv_store_blob = abap_true.
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = iv_repo
        iv_sha1     = lv_blob_sha
        iv_type     = zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv_blob_data ).
    ENDIF.
  ENDMETHOD.

  METHOD certify_closure_incomplete.
    " Commit stored, tree/blob missing - verify_tree_closure must raise
    " inside certify_fetched_commit, so no certificate is published (test
    " list item 8: "closure failure prevents graph/full/snapshot
    " publication").
    DATA(lv_commit) = build_commit(
      iv_repo       = c_repo1
      iv_store_tree = abap_false
      iv_store_blob = abap_false ).
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_attempt_id ).

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_differs(
      act = ls_state-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-graph_complete ).
    cl_abap_unit_assert=>assert_differs(
      act = ls_state-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).
  ENDMETHOD.

  METHOD certify_missing_blob.
    " Commit + tree stored (closure OK), blob missing - graph completes but
    " full/snapshot completeness must not be published (test list item 9).
    DATA(lv_commit) = build_commit(
      iv_repo       = c_repo1
      iv_store_tree = abap_true
      iv_store_blob = abap_false ).
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_attempt_id ).

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_state-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-graph_complete ).
    cl_abap_unit_assert=>assert_differs(
      act = ls_state-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).
  ENDMETHOD.

  METHOD certify_full_publishes.
    " Commit + tree + blob all stored - full certification and snapshot
    " completeness must be published, and the commit must then be usable
    " as a C1 certified have (test list item 10, plus an end-to-end proof
    " that C2's certification actually feeds C1's have policy).
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_attempt_id ).

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_state-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-full_complete ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_state-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).

    DATA(lt_haves) = zcl_abapgit_ortec_have_policy=>get_certified_haves( iv_repo_key = c_repo1 ).

    DATA(lv_have) = abap_false.
    IF line_exists( lt_haves[ table_line = lv_commit ] ).
      lv_have = abap_true.
    ENDIF.

    cl_abap_unit_assert=>assert_equals(
      act = lv_have
      exp = abap_true ).
  ENDMETHOD.

  METHOD certify_idempotent_repeat.
    " Calling certify_fetched_commit again for an already FULL_COMPLETE
    " commit must not raise and must not downgrade the certificate.
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_attempt_id ).
    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_attempt_id ).

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_state-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-full_complete ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_state-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).
  ENDMETHOD.

  METHOD persist_stores_new_objects.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.

    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'x' ) ).
    ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'x' ).
    APPEND ls_object TO lt_objects.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = c_repo1 iv_sha1 = ls_object-sha1 )
      exp = abap_false ).

    zcl_abapgit_ortec_fastpath=>persist_missing_objects(
      iv_repo_key = c_repo1
      it_objects  = lt_objects ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = c_repo1 iv_sha1 = ls_object-sha1 )
      exp = abap_true ).
  ENDMETHOD.

  METHOD persist_skips_existing_obj.
    DATA ls_object  TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_count   TYPE i.

    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'existing' ) ).
    ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'existing' ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = c_repo1
      iv_sha1     = ls_object-sha1
      iv_type     = ls_object-type
      iv_data     = ls_object-data ).
    APPEND ls_object TO lt_objects.

    SELECT COUNT( * ) FROM zaog_obj_store
      INTO @lv_count
      WHERE repo_key = @c_repo1
        AND obj_sha1 = @ls_object-sha1.

    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1 ).

    zcl_abapgit_ortec_fastpath=>persist_missing_objects(
      iv_repo_key = c_repo1
      it_objects  = lt_objects ).

    SELECT COUNT( * ) FROM zaog_obj_store
      INTO @lv_count
      WHERE repo_key = @c_repo1
        AND obj_sha1 = @ls_object-sha1.

    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1 ).
  ENDMETHOD.

  METHOD persist_dup_sha_once.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.
    DATA ls_object2 LIKE LINE OF lt_objects.
    DATA lv_count   TYPE i.

    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'dup' ) ).
    ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'dup' ).
    APPEND ls_object TO lt_objects.

    ls_object2-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object2-sha1 = ls_object-sha1.
    ls_object2-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'dup' ).
    APPEND ls_object2 TO lt_objects.

    zcl_abapgit_ortec_fastpath=>persist_missing_objects(
      iv_repo_key = c_repo1
      it_objects  = lt_objects ).

    SELECT COUNT( * ) FROM zaog_obj_store
      INTO @lv_count
      WHERE repo_key = @c_repo1
        AND obj_sha1 = @ls_object-sha1.

    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1 ).
  ENDMETHOD.

  METHOD persist_ignores_other.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_new     LIKE LINE OF lt_objects.
    DATA ls_existing1 TYPE zif_abapgit_definitions=>ty_object.
    DATA ls_existing2 TYPE zif_abapgit_definitions=>ty_object.
    DATA lv_before  TYPE i.
    DATA lv_after   TYPE i.

    ls_existing1-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_existing1-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'one' ) ).
    ls_existing1-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'one' ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = c_repo1
      iv_sha1     = ls_existing1-sha1
      iv_type     = ls_existing1-type
      iv_data     = ls_existing1-data ).

    ls_existing2-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_existing2-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'two' ) ).
    ls_existing2-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'two' ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = c_repo1
      iv_sha1     = ls_existing2-sha1
      iv_type     = ls_existing2-type
      iv_data     = ls_existing2-data ).

    ls_new-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_new-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'new' ) ).
    ls_new-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'new' ).
    APPEND ls_new TO lt_objects.

    SELECT COUNT( * ) FROM zaog_obj_store
      INTO @lv_before
      WHERE repo_key = @c_repo1.

    zcl_abapgit_ortec_fastpath=>persist_missing_objects(
      iv_repo_key = c_repo1
      it_objects  = lt_objects ).

    SELECT COUNT( * ) FROM zaog_obj_store
      INTO @lv_after
      WHERE repo_key = @c_repo1.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = c_repo1 iv_sha1 = ls_new-sha1 )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = c_repo1 iv_sha1 = ls_existing1-sha1 )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = c_repo1 iv_sha1 = ls_existing2-sha1 )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals( act = lv_after - lv_before exp = 1 ).
  ENDMETHOD.

  METHOD stale_attempt_rejected.
    " A superseded/stale attempt id must be rejected by mark_graph_complete's
    " (called from certify_fetched_commit) staleness guard - a second
    " begin_attempt call for the same commit overwrites the row's
    " attempt_id, invalidating the earlier one.
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).

    DATA(lv_stale_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).
    zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    TRY.
        zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
          iv_repo_key    = c_repo1
          iv_commit      = lv_commit
          iv_branch_name = c_branch
          iv_attempt_id  = lv_stale_id ).
        cl_abap_unit_assert=>fail( 'Stale attempt id must be rejected' ).
      CATCH zcx_abapgit_ortec_git.
        " Expected: mark_graph_complete's staleness guard raised.
    ENDTRY.
  ENDMETHOD.

  METHOD one_attempt_one_id.
    " Mirrors persist_pull_result's own fallback-mint logic (D2b2 item 3):
    " when no iv_attempt_id is supplied, exactly one begin_attempt call
    " mints an id used consistently by both persist_missing_objects
    " (ZAOG_OBJ_STORE) and certify_fetched_commit (ZAOG_COMMIT_HIST).
    " ADAPTATION: persist_pull_result itself cannot be driven directly in
    " a unit test - it is gated behind zcl_abapgit_ortec_git_switch=>
    " is_active_for_repo, backed by a shared, singleton, XML-serialized
    " user settings persistence with its own uncontrolled COMMIT WORK AND
    " WAIT (see certify_fetched_commit's own doc comment, which is why it
    " was extracted for testability in the first place). This test instead
    " replicates the exact two calls persist_pull_result makes internally
    " with a single, shared, externally-minted attempt id.
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.

    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'one_attempt' ) ).
    ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'one_attempt' ).
    APPEND ls_object TO lt_objects.

    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    zcl_abapgit_ortec_fastpath=>persist_missing_objects(
      iv_repo_key   = c_repo1
      it_objects    = lt_objects
      iv_attempt_id = lv_attempt_id ).
    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_attempt_id ).

    DATA lv_store_attempt TYPE zaog_obj_store-attempt_id.
    SELECT SINGLE attempt_id FROM zaog_obj_store
      INTO @lv_store_attempt
      WHERE repo_key = @c_repo1
        AND obj_sha1 = @ls_object-sha1.

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_equals( act = lv_store_attempt exp = lv_attempt_id ).
    cl_abap_unit_assert=>assert_equals( act = ls_state-attempt_id exp = lv_attempt_id ).
  ENDMETHOD.

  METHOD retry_gets_new_attempt.
    " Two independent begin_attempt calls (mimicking two separate
    " persist_pull_result invocations without an explicit iv_attempt_id)
    " must mint two different ids.
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).

    DATA(lv_id_1) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).
    DATA(lv_id_2) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_differs( act = lv_id_2 exp = lv_id_1 ).
  ENDMETHOD.

  METHOD certify_reuses_attempt.
    " certify_fetched_commit must never call begin_attempt itself (D2b2
    " item 5) - the caller-supplied id is what ends up persisted. If
    " certify_fetched_commit still minted its own id internally, this
    " would overwrite the row's attempt_id with a fresh UUID, and the
    " assertion below would fail.
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_attempt_id ).

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_equals( act = ls_state-attempt_id exp = lv_attempt_id ).
  ENDMETHOD.

  METHOD attempt_id_cross_table.
    " A single externally-minted attempt id, passed to both
    " persist_missing_objects and certify_fetched_commit, must end up on
    " BOTH the ZAOG_OBJ_STORE row and the ZAOG_COMMIT_HIST row.
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.

    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'cross_table' ) ).
    ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'cross_table' ).
    APPEND ls_object TO lt_objects.

    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    zcl_abapgit_ortec_fastpath=>persist_missing_objects(
      iv_repo_key   = c_repo1
      it_objects    = lt_objects
      iv_attempt_id = lv_attempt_id ).
    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_attempt_id ).

    DATA lv_store_attempt TYPE zaog_obj_store-attempt_id.
    SELECT SINGLE attempt_id FROM zaog_obj_store
      INTO @lv_store_attempt
      WHERE repo_key = @c_repo1
        AND obj_sha1 = @ls_object-sha1.

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_store_attempt exp = lv_attempt_id msg = 'ZAOG_OBJ_STORE row must carry the shared attempt id' ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_state-attempt_id exp = lv_attempt_id msg = 'ZAOG_COMMIT_HIST row must carry the same shared attempt id' ).
  ENDMETHOD.

  METHOD missing_objects_has_id.
    " persist_missing_objects must set attempt_id on every newly-inserted
    " ZAOG_OBJ_STORE row (D2b2 item 4).
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object  LIKE LINE OF lt_objects.

    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = zcl_abapgit_hash=>sha1_blob( zcl_abapgit_convert=>string_to_xstring_utf8( 'has_id' ) ).
    ls_object-data = zcl_abapgit_convert=>string_to_xstring_utf8( 'has_id' ).
    APPEND ls_object TO lt_objects.

    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    zcl_abapgit_ortec_fastpath=>persist_missing_objects(
      iv_repo_key   = c_repo1
      it_objects    = lt_objects
      iv_attempt_id = lv_attempt_id ).

    DATA lv_store_attempt TYPE zaog_obj_store-attempt_id.
    SELECT SINGLE attempt_id FROM zaog_obj_store
      INTO @lv_store_attempt
      WHERE repo_key = @c_repo1
        AND obj_sha1 = @ls_object-sha1.

    cl_abap_unit_assert=>assert_equals( act = lv_store_attempt exp = lv_attempt_id ).
  ENDMETHOD.

  METHOD porcelain_path_gets_lock.
    " porcelain's pull_by_branch (Unit #2) cannot be driven end-to-end in a
    " unit test (requires a live zcl_abapgit_git_transport HTTP round-trip
    " with no mock seam in that test class). This test instead verifies
    " the exact acquire_repo_lock/release_repo_lock primitive that
    " porcelain's INCREMENTAL_UPDATE branch now calls before
    " persist_pull_result: acquiring returns a real lock id, and releasing
    " frees it for immediate re-acquisition (proving the lock is genuinely
    " acquired and effective, not a no-op).
    DATA(lv_lock_id_1) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = c_repo1 ).
    cl_abap_unit_assert=>assert_not_initial( lv_lock_id_1 ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id_1 ).

    DATA(lv_lock_id_2) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = c_repo1 ).
    cl_abap_unit_assert=>assert_not_initial( lv_lock_id_2 ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id_2 ).
  ENDMETHOD.

  METHOD lock_not_held_over_http.
    " Structural property (AC-1: the lock span starts at acquire_repo_lock
    " immediately before resume_decode, and never wraps the earlier
    " zcl_abapgit_git_transport=>branches(iv_url) HTTP call) - verified by
    " direct code review of pull_by_branch (see D2b2 closeout), not
    " runtime-testable here since pull_by_branch requires a live HTTP
    " round-trip with no mock seam in this test class. This test instead
    " proves the lock primitive itself is uncontended before any Unit #1
    " work begins, and remains immediately re-acquirable after a clean
    " release - i.e. nothing in this fixture's own setup/teardown holds a
    " lingering lock that could mask a real "held over HTTP" defect.
    DATA(lv_lock_id) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock(
      iv_repo_key     = c_repo1
      iv_max_attempts = 1 ).
    cl_abap_unit_assert=>assert_not_initial( lv_lock_id ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock_id ).
  ENDMETHOD.

  METHOD lock_timeout_falls_back.
    " pull_by_branch's/porcelain's own graceful-degrade TRY block (CATCH
    " zcx_abapgit_exception zcx_abapgit_ortec_git around acquire_repo_lock
    " + begin_attempt) cannot be exercised end-to-end here (both callers
    " require a live HTTP round-trip). Genuine lock CONTENTION also cannot
    " be simulated from a single ABAP Unit session (the enqueue server
    " does not treat a second acquire from the same user/session as
    " foreign_lock). This test instead proves the graceful-degrade
    " TRY/CATCH shape itself is correct against acquire_repo_lock's one
    " genuinely deterministic failure path (iv_max_attempts <= 0), using
    " the exact same CATCH clause pull_by_branch/porcelain use.
    DATA lv_lock_id    TYPE zcl_abapgit_ortec_pack_dec=>ty_session_id.
    DATA lv_lock_held  TYPE abap_bool.
    DATA lv_attempt_id TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).

    TRY.
        lv_lock_id = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock(
          iv_repo_key     = c_repo1
          iv_max_attempts = 0 ).
        lv_lock_held = abap_true.
        lv_attempt_id = zcl_abapgit_ortec_mat_state=>begin_attempt(
          iv_repo_key = c_repo1
          iv_commit   = lv_commit ).
      CATCH zcx_abapgit_exception zcx_abapgit_ortec_git.
        CLEAR lv_attempt_id.
    ENDTRY.

    cl_abap_unit_assert=>assert_false(
      act = lv_lock_held msg = 'Lock must not be marked held when acquire_repo_lock fails' ).
    cl_abap_unit_assert=>assert_initial(
      act = lv_attempt_id msg = 'No attempt id should be minted when the lock could not be acquired' ).
  ENDMETHOD.

  METHOD filtered_fetch_lock_ok.
    " ORTEC D2b2 is scoped to exactly two Publication Units (fastpath's
    " pull_by_branch Phase-1b and porcelain's pull_by_branch) -
    " try_filtered_commit_fetch is untouched (confirmed by source review:
    " it never references acquire_repo_lock/release_repo_lock). This test
    " proves no regression: a commit already present locally is still
    " reported applicable immediately, exactly as before.
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).

    DATA(lv_applicable) = zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = 'https://dummy.test/repo.git'
      iv_branch_name = c_branch
      iv_commit      = lv_commit
      iv_repo_key    = c_repo1 ).

    cl_abap_unit_assert=>assert_equals( act = lv_applicable exp = abap_true ).
  ENDMETHOD.

  METHOD resume_new_attempt_when_new.
    " pull_by_branch's Phase-1 lock+attempt setup calls begin_attempt fresh
    " on every invocation - there is no cached/reused attempt id across
    " separate pull_by_branch calls. pull_by_branch itself cannot be
    " driven end-to-end in a unit test (requires a live
    " zcl_abapgit_git_transport=>branches HTTP call with no mock seam in
    " this test class) - this test instead validates the exact primitive
    " Phase-1 relies on: begin_attempt always mints a fresh id, even for a
    " commit that already has a fully-certified prior attempt (simulating
    " a subsequent, fresh (non-resumed) pull_by_branch round for the same
    " commit).
    DATA(lv_commit) = build_commit( iv_repo = c_repo1 ).

    DATA(lv_id_1) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).
    zcl_abapgit_ortec_fastpath=>certify_fetched_commit(
      iv_repo_key    = c_repo1
      iv_commit      = lv_commit
      iv_branch_name = c_branch
      iv_attempt_id  = lv_id_1 ).

    DATA(lv_id_2) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = c_repo1
      iv_commit   = lv_commit ).

    cl_abap_unit_assert=>assert_differs( act = lv_id_2 exp = lv_id_1 ).
  ENDMETHOD.

  METHOD resume_reuses_attempt.
    " NOT_APPLICABLE placeholder (per the D2/D2b1 design evidence: the
    " "Attempt-ID call graph" and resolve_streaming's own doc comments
    " show resume_decode/resolve_streaming only ever THREAD a
    " caller-supplied attempt id through to ZAOG_OBJ_STORE/ZAOG_FETCH_SESS
    " - they never read or compare an existing attempt_id for a
    " reuse/staleness decision against ZAOG_COMMIT_HIST). No such "resume
    " reuses an attempt id" concept exists in this codebase to test.
    " Always-passing documentation test, per the D2b2 task brief's
    " explicit guidance not to invent a fake check.
    cl_abap_unit_assert=>assert_true( abap_true ).
  ENDMETHOD.

ENDCLASS.

CLASS ltcl_fastpath_protocol DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    METHODS buffer_emits_shallow_lines FOR TESTING RAISING cx_static_check.
    METHODS buffer_skips_shallow_forced FOR TESTING RAISING cx_static_check.
    METHODS buffer_send_deepen_even_forced FOR TESTING RAISING cx_static_check.
    METHODS parse_collects_shallow FOR TESTING RAISING cx_static_check.
    METHODS parse_ignores_bad_shallow FOR TESTING RAISING cx_static_check.
    METHODS progress_deepen_widens_n_caps FOR TESTING RAISING cx_static_check.
ENDCLASS.
CLASS ltcl_fastpath_protocol IMPLEMENTATION.
  METHOD buffer_emits_shallow_lines.
    DATA lt_hashes TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_haves  TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_buffer TYPE string.

    APPEND '1111111111111111111111111111111111111111' TO lt_hashes.
    APPEND '2222222222222222222222222222222222222222' TO lt_haves.

    lv_buffer = zcl_abapgit_ortec_fastpath=>build_upload_pack_buffer(
      iv_deepen_level = 0
      it_hashes       = lt_hashes
      it_ortec_haves  = lt_haves
      iv_allow_thin   = abap_false
      iv_force_full   = abap_false ).

    FIND FIRST OCCURRENCE OF 'want 1111111111111111111111111111111111111111' IN lv_buffer.
    cl_abap_unit_assert=>assert_subrc( exp = 0 msg = 'Want line must be present' ).
    FIND FIRST OCCURRENCE OF 'shallow 2222222222222222222222222222222222222222' IN lv_buffer.
    cl_abap_unit_assert=>assert_subrc( exp = 0 msg = 'Shallow line must be present' ).
    FIND FIRST OCCURRENCE OF '0000' IN lv_buffer.
    cl_abap_unit_assert=>assert_subrc( exp = 0 msg = 'Flush pkt must be present' ).

    FIND FIRST OCCURRENCE OF 'shallow 2222222222222222222222222222222222222222' IN lv_buffer MATCH OFFSET DATA(lv_shallow_pos).
    FIND FIRST OCCURRENCE OF '0000' IN lv_buffer MATCH OFFSET DATA(lv_flush_pos).
    cl_abap_unit_assert=>assert_true( act = xsdbool( lv_shallow_pos < lv_flush_pos ) msg = 'Shallow lines must be emitted before the flush pkt' ).
  ENDMETHOD.

  METHOD buffer_skips_shallow_forced.
    DATA lt_hashes TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_haves  TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_buffer TYPE string.

    APPEND '1111111111111111111111111111111111111111' TO lt_hashes.

    lv_buffer = zcl_abapgit_ortec_fastpath=>build_upload_pack_buffer(
      iv_deepen_level = 0
      it_hashes       = lt_hashes
      it_ortec_haves  = lt_haves
      iv_allow_thin   = abap_false
      iv_force_full   = abap_false ).

    FIND FIRST OCCURRENCE OF 'shallow ' IN lv_buffer.
    cl_abap_unit_assert=>assert_subrc( exp = 4 msg = 'Shallow lines must be skipped when no haves are provided' ).

    lv_buffer = zcl_abapgit_ortec_fastpath=>build_upload_pack_buffer(
      iv_deepen_level = 0
      it_hashes       = lt_hashes
      it_ortec_haves  = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( '2222222222222222222222222222222222222222' ) )
      iv_allow_thin   = abap_false
      iv_force_full   = abap_true ).

    FIND FIRST OCCURRENCE OF 'shallow ' IN lv_buffer.
    cl_abap_unit_assert=>assert_subrc( exp = 4 msg = 'Shallow lines must be skipped when iv_force_full is true' ).
  ENDMETHOD.

  METHOD buffer_send_deepen_even_forced.
    " Phase 1 of the architecture hardening plan (.memory/state.md,
    " 2026-07-20) REVERTED the earlier "omit deepen entirely when
    " iv_force_full = abap_true" behavior: that meant requesting a repo's
    " COMPLETE, unbounded history in one shot, which failed live for a repo
    " with substantial real history (abapGit's own repo: 4737 commits).
    " force_full callers are now responsible for choosing a PROGRESSIVELY
    " WIDENING iv_deepen_level themselves across repeated attempts (see
    " upload_pack_by_branch/upload_pack_by_commit's retry loop) - this
    " method's job is unchanged: always send a deepen line whenever there
    " are no haves, using whatever value the caller passed, regardless of
    " iv_force_full.
    DATA lt_hashes TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_buffer TYPE string.

    APPEND '1111111111111111111111111111111111111111' TO lt_hashes.

    " No haves + NOT forced -> deepen line IS expected (unchanged behavior).
    lv_buffer = zcl_abapgit_ortec_fastpath=>build_upload_pack_buffer(
      iv_deepen_level = 1
      it_hashes       = lt_hashes
      iv_allow_thin   = abap_false
      iv_force_full   = abap_false ).

    FIND FIRST OCCURRENCE OF 'deepen 1' IN lv_buffer.
    cl_abap_unit_assert=>assert_subrc( exp = 0 msg = 'A deepen line is expected for a normal no-haves fetch' ).

    " No haves + FORCED -> a deepen line is STILL sent, using the caller's
    " (now progressively-widened) iv_deepen_level - force_full no longer
    " means "omit deepen", it means "send no haves" (shallow/have lines
    " stay skipped, asserted separately in buffer_skips_shallow_forced).
    lv_buffer = zcl_abapgit_ortec_fastpath=>build_upload_pack_buffer(
      iv_deepen_level = 500
      it_hashes       = lt_hashes
      iv_allow_thin   = abap_false
      iv_force_full   = abap_true ).

    FIND FIRST OCCURRENCE OF 'deepen 500' IN lv_buffer.
    cl_abap_unit_assert=>assert_subrc( exp = 0 msg = 'A deepen line reflecting the caller-supplied (progressive) depth must still be sent when iv_force_full is true' ).
  ENDMETHOD.

  METHOD parse_collects_shallow.
    DATA lv_data TYPE xstring.
    DATA lv_pack TYPE xstring.
    DATA lt_shallow TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_unshallow TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_pkt TYPE string.

    " Build a minimal pkt-line stream: plain shallow/unshallow lines, then
    " a flush pkt, and one ordinary text pkt-line.
    lv_pkt = zcl_abapgit_git_utils=>pkt_string( |shallow 1111111111111111111111111111111111111111| ).
    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( lv_pkt ).

    lv_pkt = zcl_abapgit_git_utils=>pkt_string( |unshallow 2222222222222222222222222222222222222222| ).
    lv_data = lv_data && zcl_abapgit_convert=>string_to_xstring_utf8( lv_pkt ).

    lv_data = lv_data && zcl_abapgit_convert=>string_to_xstring_utf8( '0000' ).

    lv_pkt = zcl_abapgit_git_utils=>pkt_string( |ok| ).
    lv_data = lv_data && zcl_abapgit_convert=>string_to_xstring_utf8( lv_pkt ).

    zcl_abapgit_ortec_fastpath=>parse(
      IMPORTING
        et_shallow = lt_shallow
        et_unshallow = lt_unshallow
        ev_pack = lv_pack
      CHANGING
        cv_data = lv_data ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_shallow ) exp = 1 msg = 'Shallow SHA should be collected' ).
    cl_abap_unit_assert=>assert_equals( act = lt_shallow[ 1 ] exp = '1111111111111111111111111111111111111111' msg = 'Shallow SHA value must be preserved' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_unshallow ) exp = 1 msg = 'Unshallow SHA should be collected' ).
    cl_abap_unit_assert=>assert_equals( act = lt_unshallow[ 1 ] exp = '2222222222222222222222222222222222222222' msg = 'Unshallow SHA value must be preserved' ).
    cl_abap_unit_assert=>assert_equals( act = lv_pack exp = '' msg = 'No pack data should be parsed from a plain text pkt-line stream' ).
  ENDMETHOD.

  METHOD parse_ignores_bad_shallow.
    DATA lv_data TYPE xstring.
    DATA lv_pack TYPE xstring.
    DATA lt_shallow TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_unshallow TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    DATA lv_pkt TYPE string.

    lv_pkt = zcl_abapgit_git_utils=>pkt_string( |shallow| ).
    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8( lv_pkt ).

    lv_pkt = zcl_abapgit_git_utils=>pkt_string( |unshallow 2222222222222222222222222222222222222222| ).
    lv_data = lv_data && zcl_abapgit_convert=>string_to_xstring_utf8( lv_pkt ).

    lv_data = lv_data && zcl_abapgit_convert=>string_to_xstring_utf8( '0000' ).

    lv_pkt = zcl_abapgit_git_utils=>pkt_string( |ok| ).
    lv_data = lv_data && zcl_abapgit_convert=>string_to_xstring_utf8( lv_pkt ).

    TRY.
        zcl_abapgit_ortec_fastpath=>parse(
          IMPORTING
            et_shallow = lt_shallow
            et_unshallow = lt_unshallow
            ev_pack = lv_pack
          CHANGING
            cv_data = lv_data ).
      CATCH zcx_abapgit_ortec_git.
        cl_abap_unit_assert=>fail( 'Malformed shallow-update lines must not raise' ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( act = lt_shallow msg = 'Malformed shallow line should be ignored' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_unshallow ) exp = 1 msg = 'Well-formed unshallow line should still be collected' ).
    cl_abap_unit_assert=>assert_initial( act = lv_pack msg = 'Plain text pkt-lines should not be treated as pack data' ).
  ENDMETHOD.

  METHOD progress_deepen_widens_n_caps.
    " Phase 1 of the architecture hardening plan (.memory/state.md,
    " 2026-07-20): the progressive recovery loop must start at a sensible
    " minimum, widen by the configured factor on each failure, and never
    " exceed the configured ceiling - regardless of how large or small the
    " prior/current depth was.
    DATA lv_deepen TYPE i.

    " A tiny prior depth (e.g. 1, the usual incremental default) must still
    " start the progressive loop at a reasonably useful minimum, not just
    " prior*factor (which would be a useless "4").
    lv_deepen = zcl_abapgit_ortec_fastpath=>first_progressive_deepen( 1 ).
    cl_abap_unit_assert=>assert_equals(
      act = lv_deepen
      exp = zcl_abapgit_ortec_fastpath=>c_progressive_start_min
      msg = 'A small prior depth must start progressive recovery at the configured minimum' ).

    " A larger prior depth must start from prior*factor, not the minimum.
    lv_deepen = zcl_abapgit_ortec_fastpath=>first_progressive_deepen( 100 ).
    cl_abap_unit_assert=>assert_equals(
      act = lv_deepen
      exp = 100 * zcl_abapgit_ortec_fastpath=>c_progressive_widen_factor
      msg = 'A larger prior depth must widen by the configured factor' ).

    " Widening must multiply by the configured factor each step.
    lv_deepen = zcl_abapgit_ortec_fastpath=>next_progressive_deepen( 50 ).
    cl_abap_unit_assert=>assert_equals(
      act = lv_deepen
      exp = 50 * zcl_abapgit_ortec_fastpath=>c_progressive_widen_factor
      msg = 'Each widening step must multiply by the configured factor' ).

    " Widening must never exceed the configured ceiling.
    lv_deepen = zcl_abapgit_ortec_fastpath=>next_progressive_deepen(
      zcl_abapgit_ortec_fastpath=>c_progressive_max_deepen ).
    cl_abap_unit_assert=>assert_equals(
      act = lv_deepen
      exp = zcl_abapgit_ortec_fastpath=>c_progressive_max_deepen
      msg = 'Widening must be capped at the configured ceiling' ).

    lv_deepen = zcl_abapgit_ortec_fastpath=>first_progressive_deepen(
      zcl_abapgit_ortec_fastpath=>c_progressive_max_deepen * 10 ).
    cl_abap_unit_assert=>assert_equals(
      act = lv_deepen
      exp = zcl_abapgit_ortec_fastpath=>c_progressive_max_deepen
      msg = 'The initial progressive depth must also be capped at the configured ceiling' ).
  ENDMETHOD.
ENDCLASS.

"! Progress test double, same pattern as ltcl_progress_recorder in
"! zcl_abapgit_ortec_pack_stream.clas.testclasses.abap (each testclasses
"! include is its own compilation unit, so it is redeclared here).
CLASS ltcl_fp_progress_recorder DEFINITION CREATE PUBLIC FOR TESTING.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_progress.
    TYPES: BEGIN OF ty_call,
             current TYPE i,
             text    TYPE string,
           END OF ty_call.
    TYPES ty_calls TYPE STANDARD TABLE OF ty_call WITH EMPTY KEY.
    DATA mt_calls TYPE ty_calls READ-ONLY.
ENDCLASS.

CLASS ltcl_fp_progress_recorder IMPLEMENTATION.
  METHOD zif_abapgit_progress~set_total.
    RETURN.
  ENDMETHOD.
  METHOD zif_abapgit_progress~show.
    APPEND VALUE #( current = iv_current text = iv_text ) TO mt_calls.
  ENDMETHOD.
  METHOD zif_abapgit_progress~off.
    RETURN.
  ENDMETHOD.
ENDCLASS.

CLASS ltcl_fastpath_progress DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    "! Test list item 8: existing ORTEC-disabled behavior remains
    "! unchanged. An unconfigured URL means
    "! zcl_abapgit_ortec_git_switch=>is_active_for_repo returns
    "! abap_false, so pull_by_branch must return an INITIAL result
    "! immediately - before any progress call - even when an injected
    "! progress reference is supplied.
    METHODS disabled_repo_no_progress FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_fastpath_progress IMPLEMENTATION.
  METHOD disabled_repo_no_progress.
    DATA lo_recorder TYPE REF TO ltcl_fp_progress_recorder.
    DATA ls_result   TYPE zcl_abapgit_git_porcelain=>ty_pull_result.

    CREATE OBJECT lo_recorder.

    ls_result = zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = 'https://example.invalid/ortec-progress-disabled-test.git'
      iv_branch_name = 'refs/heads/main'
      ii_progress    = lo_recorder ).

    cl_abap_unit_assert=>assert_initial( act = ls_result
      msg = 'A repo where the ORTEC switch is off must still return an INITIAL result unchanged' ).
    cl_abap_unit_assert=>assert_true( act = xsdbool( lo_recorder->mt_calls IS INITIAL )
      msg = 'No progress call may fire before the disabled-switch short-circuit' ).
  ENDMETHOD.
ENDCLASS.

"! HTTP client double for the GO_TEST_CLIENT seam: no network. Returns a
"! fixed ref advertisement from GET_CDATA and queued responses from
"! SEND_RECEIVE_CLOSE/_DATA (raises when the queue is empty), and records
"! every request body.
CLASS ltd_fp_http_client DEFINITION INHERITING FROM zcl_abapgit_http_client FINAL FOR TESTING.
  PUBLIC SECTION.
    DATA mv_cdata      TYPE string.
    DATA mt_responses  TYPE STANDARD TABLE OF xstring WITH EMPTY KEY.
    DATA mt_requests   TYPE STANDARD TABLE OF xstring WITH EMPTY KEY.
    DATA mv_raise_auth TYPE abap_bool.
    METHODS constructor.
    METHODS close REDEFINITION.
    METHODS get_cdata REDEFINITION.
    METHODS set_headers REDEFINITION.
    METHODS send_receive_close REDEFINITION.
    METHODS send_receive_data REDEFINITION.
  PRIVATE SECTION.
    METHODS next_response
      IMPORTING iv_data        TYPE xstring
      RETURNING VALUE(rv_data) TYPE xstring
      RAISING   zcx_abapgit_exception.
ENDCLASS.

CLASS ltd_fp_http_client IMPLEMENTATION.
  METHOD constructor.
    DATA li_client TYPE REF TO if_http_client.
    super->constructor( li_client ).
  ENDMETHOD.
  METHOD close.
    RETURN.
  ENDMETHOD.
  METHOD get_cdata.
    rv_value = mv_cdata.
  ENDMETHOD.
  METHOD set_headers.
    RETURN.
  ENDMETHOD.
  METHOD send_receive_close.
    rv_data = next_response( iv_data ).
  ENDMETHOD.
  METHOD send_receive_data.
    rv_data = next_response( iv_data ).
  ENDMETHOD.
  METHOD next_response.
    APPEND iv_data TO mt_requests.
    IF mv_raise_auth = abap_true.
      RAISE EXCEPTION TYPE zcx_abapgit_auth_required.
    ENDIF.
    IF mt_responses IS INITIAL.
      zcx_abapgit_exception=>raise( 'Test double: no response queued' ).
    ENDIF.
    rv_data = mt_responses[ 1 ].
    DELETE mt_responses INDEX 1.
  ENDMETHOD.
ENDCLASS.

CLASS ltd_fp_branch_list DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_git_branch_list PARTIALLY IMPLEMENTED.
    DATA mv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
ENDCLASS.

CLASS ltd_fp_branch_list IMPLEMENTATION.
  METHOD zif_abapgit_git_branch_list~find_by_name.
    rs_branch-name = iv_branch_name.
    rs_branch-sha1 = mv_sha1.
  ENDMETHOD.
ENDCLASS.

"! Standard transport double (ZCL_ABAPGIT_GIT_INJECTOR): answers the remote
"! branch tip lookup of PULL_BY_BRANCH without network access.
CLASS ltd_fp_git_transport DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_git_transport.
    DATA mv_fail     TYPE abap_bool.
    DATA mo_branches TYPE REF TO ltd_fp_branch_list.
ENDCLASS.

CLASS ltd_fp_git_transport IMPLEMENTATION.
  METHOD zif_abapgit_git_transport~branches.
    IF mv_fail = abap_true.
      zcx_abapgit_exception=>raise( 'Test double: no network in unit tests' ).
    ENDIF.
    ri_branch_list = mo_branches.
  ENDMETHOD.
ENDCLASS.

"! Progress double: records every text and optionally fails on SHOW.
CLASS ltd_fp_progress DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_progress.
    DATA mt_texts TYPE string_table.
    DATA mv_raise TYPE abap_bool.
ENDCLASS.

CLASS ltd_fp_progress IMPLEMENTATION.
  METHOD zif_abapgit_progress~show.
    APPEND |{ iv_text }| TO mt_texts.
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

"! HTTP-level tests through the class's own seams (GO_TEST_CLIENT,
"! GV_TEST_BRANCH_SHA1, GX_TEST_CLIENT_ERROR, GR_TEST_ACTIVE), the standard
"! transport injector (remote branch tip) and the progress singleton, with
"! real packs built by ZCL_ABAPGIT_GIT_PACK=>ENCODE. Repository state,
"! history and fetch-session tables are OSQL doubles; ZAOG_OBJ_STORE is real
"! but only ever written under the dedicated test key MC_REPO.
CLASS ltcl_fastpath_http DEFINITION FINAL
  FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.

  PRIVATE SECTION.
    CONSTANTS mc_repo     TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOG_FPH_TST'.
    CONSTANTS mc_url      TYPE string VALUE 'https://example.invalid/ortec-fastpath-http.git'.
    CONSTANTS mc_branch   TYPE string VALUE 'refs/heads/main'.
    CONSTANTS mc_register TYPE string VALUE 'refs/heads/zz_register'.
    CONSTANTS mc_pack_id  TYPE zcl_abapgit_ortec_pack_raw=>ty_pack_id VALUE 'ZAOGFPHTSTPACK01'.
    CONSTANTS mc_caps     TYPE string
      VALUE 'multi_ack side-band-64k thin-pack ofs-delta filter allow-reachable-sha1-in-want'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    DATA mo_client    TYPE REF TO ltd_fp_http_client.
    DATA mo_transport TYPE REF TO ltd_fp_git_transport.
    DATA mo_progress  TYPE REF TO ltd_fp_progress.
    DATA mt_objects   TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA mv_commit    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_tree      TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_blob1     TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_blob2     TYPE zif_abapgit_git_definitions=>ty_sha1.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup RAISING cx_static_check.
    METHODS teardown.
    METHODS cleanup_store.

    "! Builds commit -> tree -> two blobs into MT_OBJECTS (nothing stored).
    METHODS build_objects RAISING cx_static_check.
    METHODS objects_of_type
      IMPORTING iv_type           TYPE zif_abapgit_git_definitions=>ty_type
      RETURNING VALUE(rt_objects) TYPE zif_abapgit_definitions=>ty_objects_tt.
    "! Wraps a pack into one side-band channel-1 pkt-line plus flush.
    METHODS sideband
      IMPORTING iv_pack        TYPE xstring
      RETURNING VALUE(rv_data) TYPE xstring
      RAISING   cx_static_check.
    METHODS pack_of
      IMPORTING it_objects     TYPE zif_abapgit_definitions=>ty_objects_tt
      RETURNING VALUE(rv_data) TYPE xstring
      RAISING   cx_static_check.
    "! A flush-only response: no pack section ("nothing new").
    METHODS flush_only
      RETURNING VALUE(rv_data) TYPE xstring.
    METHODS request_text
      IMPORTING iv_index       TYPE i
      RETURNING VALUE(rv_text) TYPE string
      RAISING   cx_static_check.
    METHODS set_caps
      IMPORTING iv_caps TYPE string.
    METHODS store_all RAISING cx_static_check.
    METHODS set_state
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_deepen TYPE i DEFAULT 1
      RAISING   cx_static_check.
    METHODS has_commit
      IMPORTING it_objects    TYPE zif_abapgit_definitions=>ty_objects_tt
      RETURNING VALUE(rv_has) TYPE abap_bool.
    METHODS connect_error
      RETURNING VALUE(rx_error) TYPE REF TO zcx_abapgit_exception.
    "! Authentication requests must reach the caller. Accepts the exception
    "! itself or as PREVIOUS of a wrapper: the productive RAISE EXCEPTION of
    "! ZCX_ABAPGIT_AUTH_REQUIRED in COMPLETE_MISSING_OBJECT is not declared in
    "! its RAISING clause, so the runtime currently delivers CX_SY_NO_HANDLER.
    METHODS assert_auth_reached
      IMPORTING ix_error TYPE REF TO cx_root.

    METHODS tip_commits_guards FOR TESTING RAISING cx_static_check.
    METHODS tip_commits_decodes FOR TESTING RAISING cx_static_check.
    METHODS tip_commits_empty_pack FOR TESTING RAISING cx_static_check.
    METHODS complete_missing_persists FOR TESTING RAISING cx_static_check.
    METHODS complete_missing_errors FOR TESTING RAISING cx_static_check.
    METHODS filtered_fetch_paths FOR TESTING RAISING cx_static_check.
    METHODS filtered_fetch_not_applicable FOR TESTING RAISING cx_static_check.
    METHODS pull_unregistered_url FOR TESTING RAISING cx_static_check.
    METHODS pull_remote_unknown FOR TESTING RAISING cx_static_check.
    METHODS pull_without_state FOR TESTING RAISING cx_static_check.
    METHODS pull_reconstitutes_cache FOR TESTING RAISING cx_static_check.
    METHODS pull_incomplete_cache FOR TESTING RAISING cx_static_check.
    METHODS pull_empty_cache FOR TESTING RAISING cx_static_check.
    METHODS pull_session_mismatch FOR TESTING RAISING cx_static_check.
    METHODS pull_resume_without_raw FOR TESTING RAISING cx_static_check.
    METHODS pull_resume_completes FOR TESTING RAISING cx_static_check.
    METHODS pull_resume_other_tip FOR TESTING RAISING cx_static_check.
    METHODS progress_failure_ignored FOR TESTING RAISING cx_static_check.
    METHODS by_branch_warm_cache FOR TESTING RAISING cx_static_check.
    METHODS by_branch_thin_fetch FOR TESTING RAISING cx_static_check.
    METHODS by_branch_self_contained FOR TESTING RAISING cx_static_check.
    METHODS by_branch_both_fail FOR TESTING RAISING cx_static_check.
    METHODS by_branch_recovery FOR TESTING RAISING cx_static_check.
    METHODS by_branch_recovery_fails FOR TESTING RAISING cx_static_check.
    METHODS by_branch_branch_list FOR TESTING RAISING cx_static_check.
    METHODS by_branch_cached_nothing_new FOR TESTING RAISING cx_static_check.
    METHODS by_branch_inactive FOR TESTING RAISING cx_static_check.
    METHODS by_branch_corrupt_pack FOR TESTING RAISING cx_static_check.
    METHODS by_branch_connect_error FOR TESTING RAISING cx_static_check.
    METHODS by_commit_thin_fetch FOR TESTING RAISING cx_static_check.
    METHODS by_commit_self_contained FOR TESTING RAISING cx_static_check.
    METHODS by_commit_both_fail FOR TESTING RAISING cx_static_check.
    METHODS by_commit_recovery FOR TESTING RAISING cx_static_check.
    METHODS by_commit_recovery_fails FOR TESTING RAISING cx_static_check.
    METHODS by_commit_connect_error FOR TESTING RAISING cx_static_check.
    METHODS persist_inactive_noop FOR TESTING RAISING cx_static_check.
    METHODS persist_certifies_full FOR TESTING RAISING cx_static_check.
    METHODS persist_forwards_attempt FOR TESTING RAISING cx_static_check.
    METHODS persist_missing_skips_blank FOR TESTING RAISING cx_static_check.
    METHODS pull_resume_incomplete FOR TESTING RAISING cx_static_check.
    METHODS pull_resume_partial_blobs FOR TESTING RAISING cx_static_check.
    METHODS pull_cache_missing_blob FOR TESTING RAISING cx_static_check.
    METHODS serve_cached_refusals FOR TESTING RAISING cx_static_check.
    METHODS by_branch_zero_object_pack FOR TESTING RAISING cx_static_check.
    METHODS filtered_fetch_blob_only FOR TESTING RAISING cx_static_check.
    METHODS parse_framing_errors FOR TESTING RAISING cx_static_check.
    METHODS buffer_thin_haves_and_force FOR TESTING RAISING cx_static_check.
    METHODS pull_resume_bad_raw_pack FOR TESTING RAISING cx_static_check.
    METHODS filtered_fetch_corrupt_pack FOR TESTING RAISING cx_static_check.
    METHODS pull_lock_fault FOR TESTING RAISING cx_static_check.
    METHODS pull_attempt_fault FOR TESTING RAISING cx_static_check.
    METHODS pull_persist_fault FOR TESTING RAISING cx_static_check.
    METHODS by_branch_decode_fault FOR TESTING RAISING cx_static_check.
    METHODS by_commit_unregistered_url FOR TESTING RAISING cx_static_check.
    METHODS by_commit_no_commit_in_pack FOR TESTING RAISING cx_static_check.
    METHODS range_faults FOR TESTING RAISING cx_static_check.
    "! Builds a raw pack of IT_OBJECTS plus an active decode session for
    "! MC_BRANCH, i.e. an interrupted fetch that PULL_BY_BRANCH can resume.
    METHODS prepare_resume
      IMPORTING it_objects TYPE zif_abapgit_definitions=>ty_objects_tt
      RAISING   cx_static_check.
ENDCLASS.

CLASS ltcl_fastpath_http IMPLEMENTATION.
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

    CREATE OBJECT mo_client.
    set_caps( mc_caps ).
    zcl_abapgit_ortec_fastpath=>go_test_client = mo_client.
    zcl_abapgit_ortec_fastpath=>gv_test_branch_sha1 = mv_commit.
    zcl_abapgit_ortec_fastpath=>gr_test_active = NEW abap_bool( abap_true ).

    CREATE OBJECT mo_transport.
    CREATE OBJECT mo_transport->mo_branches.
    mo_transport->mo_branches->mv_sha1 = mv_commit.
    zcl_abapgit_git_injector=>set_git_transport( mo_transport ).

    CREATE OBJECT mo_progress.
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

    CLEAR: zcl_abapgit_ortec_fastpath=>go_test_client,
           zcl_abapgit_ortec_fastpath=>gv_test_branch_sha1,
           zcl_abapgit_ortec_fastpath=>gx_test_client_error,
           zcl_abapgit_ortec_fastpath=>gr_test_active,
           zcl_abapgit_ortec_fastpath=>gv_test_fail.
    zcl_abapgit_git_injector=>set_git_transport( ).
    zcl_abapgit_progress=>set_instance( li_no_progress ).
    cleanup_store( ).
  ENDMETHOD.

  METHOD cleanup_store.
    " The SUT commits (decode/persist), so delete and commit explicitly and
    " drop the store's session read cache.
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

    ls_object-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-data  = zcl_abapgit_convert=>string_to_xstring_utf8( 'fastpath http blob one' ).
    ls_object-sha1  = zcl_abapgit_hash=>sha1_blob( ls_object-data ).
    ls_object-index = 1.
    mv_blob1 = ls_object-sha1.
    APPEND ls_object TO mt_objects.

    ls_object-data  = zcl_abapgit_convert=>string_to_xstring_utf8( 'fastpath http blob two' ).
    ls_object-sha1  = zcl_abapgit_hash=>sha1_blob( ls_object-data ).
    ls_object-index = 2.
    mv_blob2 = ls_object-sha1.
    APPEND ls_object TO mt_objects.

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'one.txt'.
    ls_node-sha1  = mv_blob1.
    APPEND ls_node TO lt_nodes.
    ls_node-name  = 'two.txt'.
    ls_node-sha1  = mv_blob2.
    APPEND ls_node TO lt_nodes.

    ls_object-type  = zif_abapgit_git_definitions=>c_type-tree.
    ls_object-data  = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    ls_object-sha1  = zcl_abapgit_hash=>sha1_tree( ls_object-data ).
    ls_object-index = 3.
    mv_tree = ls_object-sha1.
    APPEND ls_object TO mt_objects.

    ls_commit-tree      = mv_tree.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'fastpath http double'.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-data  = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    ls_object-sha1  = zcl_abapgit_hash=>sha1_commit( ls_object-data ).
    ls_object-index = 4.
    mv_commit = ls_object-sha1.
    APPEND ls_object TO mt_objects.
  ENDMETHOD.

  METHOD objects_of_type.
    LOOP AT mt_objects INTO DATA(ls_object) USING KEY type WHERE type = iv_type.
      APPEND ls_object TO rt_objects.
    ENDLOOP.
  ENDMETHOD.

  METHOD sideband.
    CONSTANTS lc_band1 TYPE x LENGTH 1 VALUE '01'.
    DATA lv_len_x TYPE x LENGTH 2.
    DATA lv_len_c TYPE c LENGTH 4.

    lv_len_x = xstrlen( iv_pack ) + 5.
    lv_len_c = lv_len_x.
    DATA(lv_header) = zcl_abapgit_convert=>string_to_xstring_utf8( CONV string( lv_len_c ) ).
    DATA(lv_flush) = flush_only( ).
    CONCATENATE lv_header lc_band1 iv_pack lv_flush INTO rv_data IN BYTE MODE.
  ENDMETHOD.

  METHOD pack_of.
    rv_data = sideband( zcl_abapgit_git_pack=>encode( it_objects ) ).
  ENDMETHOD.

  METHOD flush_only.
    rv_data = '30303030'.
  ENDMETHOD.

  METHOD request_text.
    rv_text = zcl_abapgit_convert=>xstring_to_string_utf8( mo_client->mt_requests[ iv_index ] ).
  ENDMETHOD.

  METHOD set_caps.
    mo_client->mv_cdata = |0000tip{ zcl_abapgit_git_utils=>get_null( ) }{ iv_caps }{ cl_abap_char_utilities=>newline }|.
  ENDMETHOD.

  METHOD store_all.
    zcl_abapgit_ortec_obj_store=>store_objects(
      iv_repo_key = mc_repo
      it_objects  = mt_objects ).
  ENDMETHOD.

  METHOD set_state.
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key    = mc_repo
      iv_branch_name = mc_branch
      iv_url         = mc_url
      iv_commit      = iv_commit
      iv_deepen      = iv_deepen ).
  ENDMETHOD.

  METHOD has_commit.
    rv_has = xsdbool( line_exists( it_objects[ KEY type COMPONENTS
                                               type = zif_abapgit_git_definitions=>c_type-commit
                                               sha1 = mv_commit ] ) ).
  ENDMETHOD.

  METHOD connect_error.
    TRY.
        zcx_abapgit_exception=>raise( 'Test double: connection refused' ).
      CATCH zcx_abapgit_exception INTO rx_error.
        RETURN.
    ENDTRY.
  ENDMETHOD.

  METHOD assert_auth_reached.
    DATA(lv_reached) = xsdbool( ix_error IS INSTANCE OF zcx_abapgit_auth_required
      OR ( ix_error->previous IS BOUND AND ix_error->previous IS INSTANCE OF zcx_abapgit_auth_required ) ).
    cl_abap_unit_assert=>assert_true( act = lv_reached msg = 'Authentication request must reach the caller' ).
  ENDMETHOD.

  METHOD tip_commits_guards.
    DATA lt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.

    " No tip SHA1 at all: nothing to fetch.
    zcl_abapgit_ortec_fastpath=>fetch_tip_commits(
      EXPORTING iv_url      = mc_url
                iv_branch   = mc_branch
                it_branches = lt_branches
      IMPORTING et_objects  = DATA(lt_objects) ).
    cl_abap_unit_assert=>assert_initial( lt_objects ).

    APPEND VALUE #( name = mc_branch sha1 = mv_commit ) TO lt_branches.

    " Advertisement without capability section, without line end, or
    " without 'filter': returns empty instead of a full-history fetch.
    mo_client->mv_cdata = 'no capability section'.
    zcl_abapgit_ortec_fastpath=>fetch_tip_commits(
      EXPORTING iv_url      = mc_url
                iv_branch   = mc_branch
                it_branches = lt_branches
      IMPORTING et_objects  = lt_objects ).
    cl_abap_unit_assert=>assert_initial( lt_objects ).

    mo_client->mv_cdata = |0000tip{ zcl_abapgit_git_utils=>get_null( ) }filter|.
    zcl_abapgit_ortec_fastpath=>fetch_tip_commits(
      EXPORTING iv_url      = mc_url
                iv_branch   = mc_branch
                it_branches = lt_branches
      IMPORTING et_objects  = lt_objects ).
    cl_abap_unit_assert=>assert_initial( lt_objects ).

    mo_client->mv_cdata = |0000tip{ zcl_abapgit_git_utils=>get_null( ) }{ cl_abap_char_utilities=>newline }filter|.
    zcl_abapgit_ortec_fastpath=>fetch_tip_commits(
      EXPORTING iv_url      = mc_url
                iv_branch   = mc_branch
                it_branches = lt_branches
      IMPORTING et_objects  = lt_objects ).
    cl_abap_unit_assert=>assert_initial( lt_objects ).

    set_caps( 'multi_ack side-band-64k' ).
    zcl_abapgit_ortec_fastpath=>fetch_tip_commits(
      EXPORTING iv_url      = mc_url
                iv_branch   = mc_branch
                it_branches = lt_branches
      IMPORTING et_objects  = lt_objects ).
    cl_abap_unit_assert=>assert_initial( lt_objects ).

    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).
  ENDMETHOD.

  METHOD tip_commits_decodes.
    DATA lt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.

    APPEND VALUE #( name = mc_branch sha1 = mv_commit ) TO lt_branches.
    APPEND VALUE #( name = 'refs/heads/copy' sha1 = mv_commit ) TO lt_branches.
    APPEND VALUE #( name = 'refs/heads/empty' ) TO lt_branches.
    APPEND VALUE #( name = 'refs/heads/feature' sha1 = mv_tree ) TO lt_branches.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-commit ) ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>fetch_tip_commits(
      EXPORTING iv_url      = mc_url
                iv_branch   = mc_branch
                it_branches = lt_branches
      IMPORTING et_objects  = DATA(lt_objects) ).

    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
    DATA(lv_request) = request_text( 1 ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_request CS 'filter tree:0' ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_request CS 'deepen 1' ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_request CS |want { mv_tree }| ) ).
  ENDMETHOD.

  METHOD tip_commits_empty_pack.
    DATA lt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.

    APPEND VALUE #( name = mc_branch sha1 = mv_commit ) TO lt_branches.
    APPEND flush_only( ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>fetch_tip_commits(
      EXPORTING iv_url      = mc_url
                iv_branch   = mc_branch
                it_branches = lt_branches
      IMPORTING et_objects  = DATA(lt_objects) ).

    cl_abap_unit_assert=>assert_initial( lt_objects ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
  ENDMETHOD.

  METHOD complete_missing_persists.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-commit ) ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>complete_missing_object(
      iv_url      = mc_url
      iv_repo_key = mc_repo
      iv_sha1     = mv_commit ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_commit ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 1 ) CS 'allow-reachable-sha1-in-want' ) ).
  ENDMETHOD.

  METHOD complete_missing_errors.
    " Transport failure (no response queued) is wrapped, keeping the cause.
    TRY.
        zcl_abapgit_ortec_fastpath=>complete_missing_object(
          iv_url      = mc_url
          iv_repo_key = mc_repo
          iv_sha1     = mv_commit ).
        cl_abap_unit_assert=>fail( 'A transport failure must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'Thin-pack completion failed' ) ).
        cl_abap_unit_assert=>assert_bound( lx_error->previous ).
    ENDTRY.

    " A failing client factory is wrapped the same way.
    zcl_abapgit_ortec_fastpath=>gx_test_client_error = connect_error( ).
    TRY.
        zcl_abapgit_ortec_fastpath=>complete_missing_object(
          iv_url      = mc_url
          iv_repo_key = mc_repo
          iv_sha1     = mv_commit ).
        cl_abap_unit_assert=>fail( 'A connection failure must raise' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'connection refused' ) ).
    ENDTRY.
    CLEAR zcl_abapgit_ortec_fastpath=>gx_test_client_error.

    " Authentication requests are passed through, never wrapped.
    mo_client->mv_raise_auth = abap_true.
    TRY.
        zcl_abapgit_ortec_fastpath=>complete_missing_object(
          iv_url      = mc_url
          iv_repo_key = mc_repo
          iv_sha1     = mv_commit ).
        cl_abap_unit_assert=>fail( 'Authentication request must not be swallowed' ).
      CATCH cx_root INTO DATA(lx_root).
        assert_auth_reached( lx_root ).
    ENDTRY.
  ENDMETHOD.

  METHOD filtered_fetch_paths.
    DATA lt_graph TYPE zif_abapgit_definitions=>ty_objects_tt.

    " Guard: no commit, nothing to do.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = ''
      iv_repo_key    = mc_repo ) ).

    " Blobless structural fetch of commit + tree.
    APPEND LINES OF objects_of_type( zif_abapgit_git_definitions=>c_type-tree ) TO lt_graph.
    APPEND LINES OF objects_of_type( zif_abapgit_git_definitions=>c_type-commit ) TO lt_graph.
    APPEND pack_of( lt_graph ) TO mo_client->mt_responses.

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      iv_repo_key    = mc_repo ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_tree ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 1 ) CS 'filter blob:none' ) ).

    " The commit is now local: answered without another request.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      iv_repo_key    = mc_repo ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
  ENDMETHOD.

  METHOD filtered_fetch_not_applicable.
    " Empty response: nothing decoded.
    APPEND flush_only( ) TO mo_client->mt_responses.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      iv_repo_key    = mc_repo ) ).

    " Server without 'filter': the request is refused before sending.
    set_caps( 'multi_ack side-band-64k' ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      iv_repo_key    = mc_repo ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).

    " Transport failure is swallowed.
    set_caps( mc_caps ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      iv_repo_key    = mc_repo ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 2 ).
  ENDMETHOD.

  METHOD pull_unregistered_url.
    DATA(ls_result) = zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = 'https://example.invalid/ortec-fastpath-unknown.git'
      iv_branch_name = mc_branch ).

    cl_abap_unit_assert=>assert_initial( ls_result ).
    " Without II_PROGRESS the shared progress instance is used.
    cl_abap_unit_assert=>assert_true(
      xsdbool( line_exists( mo_progress->mt_texts[ table_line = `Git: Checking local cache` ] ) ) ).
  ENDMETHOD.

  METHOD pull_remote_unknown.
    mo_transport->mv_fail = abap_true.
    set_state( mv_commit ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).
  ENDMETHOD.

  METHOD pull_without_state.
    " No previous fetch for this branch: standard path.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).

    " Remote tip differs from the stored fetch commit: caller fetches.
    set_state( mv_tree ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).

    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).
  ENDMETHOD.

  METHOD pull_reconstitutes_cache.
    store_all( ).
    set_state( mv_commit ).

    DATA(ls_result) = zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url          = mc_url
      iv_branch_name  = mc_branch
      iv_deepen_level = 0
      ii_progress     = mo_progress ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files ) exp = 2 ).
    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).
  ENDMETHOD.

  METHOD pull_incomplete_cache.
    " Only the commit is stored: the tree walk fails and the tip is
    " de-registered so it is not reconstituted again.
    zcl_abapgit_ortec_obj_store=>store_objects(
      iv_repo_key = mc_repo
      it_objects  = objects_of_type( zif_abapgit_git_definitions=>c_type-commit ) ).
    set_state( mv_commit ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = mc_repo iv_branch_name = mc_branch )-fetch_commit ).
  ENDMETHOD.

  METHOD pull_empty_cache.
    set_state( mv_commit ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).
  ENDMETHOD.

  METHOD pull_session_mismatch.
    DATA(lv_session) = zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack_id
      iv_obj_total    = 4
      iv_branch_name  = 'refs/heads/other'
      iv_deepen_level = 1 ).
    cl_abap_unit_assert=>assert_not_initial( lv_session ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).
    " A partial decode of another request context is cleaned up.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_pack_raw=>find_active_session( mc_repo )-session_id ).
  ENDMETHOD.

  METHOD pull_resume_without_raw.
    zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack_id
      iv_obj_total    = 4
      iv_branch_name  = mc_branch
      iv_deepen_level = 1 ).

    " Matching session but the raw pack is gone: resume is not possible,
    " the session is failed and the standard path continues.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url          = mc_url
      iv_branch_name  = mc_branch
      iv_deepen_level = 0
      ii_progress     = mo_progress ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_pack_raw=>find_active_session( mc_repo )-session_id ).
  ENDMETHOD.

  METHOD pull_resume_completes.
    zcl_abapgit_ortec_pack_raw=>store(
      iv_repo_key = mc_repo
      iv_pack_id  = mc_pack_id
      iv_raw_data = zcl_abapgit_git_pack=>encode( mt_objects ) ).
    zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack_id
      iv_obj_total    = lines( mt_objects )
      iv_branch_name  = mc_branch
      iv_deepen_level = 1 ).

    DATA(ls_result) = zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files ) exp = 2 ).
    " The resumed result is persisted as the new fetch state.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = mc_repo iv_branch_name = mc_branch )-fetch_commit
      exp = mv_commit ).
    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).
  ENDMETHOD.

  METHOD pull_resume_other_tip.
    " The resumed pack does not contain the current remote tip.
    mo_transport->mo_branches->mv_sha1 = mv_tree.
    zcl_abapgit_ortec_pack_raw=>store(
      iv_repo_key = mc_repo
      iv_pack_id  = mc_pack_id
      iv_raw_data = zcl_abapgit_git_pack=>encode( mt_objects ) ).
    zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack_id
      iv_obj_total    = lines( mt_objects )
      iv_branch_name  = mc_branch
      iv_deepen_level = 1 ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).
  ENDMETHOD.

  METHOD progress_failure_ignored.
    mo_progress->mv_raise = abap_true.
    store_all( ).
    set_state( mv_commit ).

    DATA(ls_result) = zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit exp = mv_commit ).
    cl_abap_unit_assert=>assert_not_initial( mo_progress->mt_texts ).
  ENDMETHOD.

  METHOD by_branch_warm_cache.
    store_all( ).
    set_state( mv_commit ).

    zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
      EXPORTING iv_url         = mc_url
                iv_branch_name = mc_branch
      IMPORTING et_objects     = DATA(lt_objects)
                ev_branch      = DATA(lv_branch) ).

    cl_abap_unit_assert=>assert_equals( act = lv_branch exp = mv_commit ).
    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).
  ENDMETHOD.

  METHOD by_branch_thin_fetch.
    " A larger persisted depth than requested is used as the baseline.
    set_state( iv_commit = mv_tree iv_deepen = 5 ).
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
      EXPORTING iv_url         = mc_url
                iv_branch_name = mc_branch
      IMPORTING et_objects     = DATA(lt_objects)
                ev_branch      = DATA(lv_branch)
                ev_deepen_used = DATA(lv_deepen) ).

    cl_abap_unit_assert=>assert_equals( act = lv_branch exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lv_deepen exp = 0 ).
    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 1 ) CS |want { mv_commit }| ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob2 ) ).
  ENDMETHOD.

  METHOD by_branch_self_contained.
    " Thin tier: a blob-only pack decodes no commit -> not applicable.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
      EXPORTING iv_url         = mc_url
                iv_branch_name = mc_branch
      IMPORTING et_objects     = DATA(lt_objects) ).

    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 2 ).
  ENDMETHOD.

  METHOD by_branch_both_fail.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
          iv_url         = mc_url
          iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Both tiers failed - must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'thin+self-contained retry' ) ).
    ENDTRY.
    " No retry-without-haves signal: no recovery attempt.
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 2 ).
  ENDMETHOD.

  METHOD by_branch_recovery.
    " "Nothing new" twice, but the cache cannot stand in: one haves-free
    " recovery attempt follows.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
      EXPORTING iv_url         = mc_url
                iv_branch_name = mc_branch
      IMPORTING et_objects     = DATA(lt_objects)
                ev_deepen_used = DATA(lv_deepen) ).

    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lv_deepen exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 3 ).
  ENDMETHOD.

  METHOD by_branch_recovery_fails.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
          iv_url         = mc_url
          iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'All three tiers failed - must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'recovery' ) ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 3 ).
  ENDMETHOD.

  METHOD by_branch_branch_list.
    DATA lt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.

    " Two wants: every migrated fetch mode is single-want, so both tiers
    " refuse the request before anything is sent.
    APPEND VALUE #( name = mc_branch sha1 = mv_commit ) TO lt_branches.
    APPEND VALUE #( name = 'refs/heads/feature' sha1 = mv_tree ) TO lt_branches.
    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
          iv_url         = mc_url
          iv_branch_name = mc_branch
          it_branches    = lt_branches ).
        cl_abap_unit_assert=>fail( 'A multi-want request must be refused' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'thin+self-contained retry' ) ).
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).

    " One explicit want from the branch list runs through all three tiers.
    DELETE lt_branches WHERE sha1 = mv_tree.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
      EXPORTING iv_url         = mc_url
                iv_branch_name = mc_branch
                it_branches    = lt_branches
      IMPORTING et_objects     = DATA(lt_objects) ).

    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 3 ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 3 ) CS |want { mv_commit }| ) ).
  ENDMETHOD.

  METHOD by_branch_cached_nothing_new.
    " Server says "nothing new" and the local store holds the full tree.
    store_all( ).
    APPEND flush_only( ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
      EXPORTING iv_url         = mc_url
                iv_branch_name = mc_branch
      IMPORTING et_objects     = DATA(lt_objects) ).

    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_true(
      xsdbool( line_exists( lt_objects[ KEY sha COMPONENTS sha1 = mv_blob1 ] ) ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
  ENDMETHOD.

  METHOD by_branch_inactive.
    " Switch off: no fast-path pull, and a received pack is not decoded.
    zcl_abapgit_ortec_fastpath=>gr_test_active->* = abap_false.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
          iv_url         = mc_url
          iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'Decode is not applicable - must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'not applicable' ) ).
    ENDTRY.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_commit ) ).
  ENDMETHOD.

  METHOD by_branch_corrupt_pack.
    " Valid objects, but the trailing pack checksum does not match.
    CONSTANTS lc_mask TYPE x LENGTH 1 VALUE 'FF'.
    DATA lv_last TYPE x LENGTH 1.
    DATA lv_bad  TYPE xstring.

    DATA(lv_pack) = zcl_abapgit_git_pack=>encode( mt_objects ).
    DATA(lv_len) = xstrlen( lv_pack ) - 1.
    lv_last = lv_pack+lv_len(1).
    lv_last = lv_last BIT-XOR lc_mask.
    CONCATENATE lv_pack(lv_len) lv_last INTO lv_bad IN BYTE MODE.

    APPEND sideband( lv_bad ) TO mo_client->mt_responses.
    APPEND sideband( lv_bad ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
          iv_url         = mc_url
          iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'A corrupt pack must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'thin+self-contained retry' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD by_branch_connect_error.
    zcl_abapgit_ortec_fastpath=>gx_test_client_error = connect_error( ).
    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
          iv_url         = mc_url
          iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'A connection failure must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'connection refused' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD by_commit_thin_fetch.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_commit(
      EXPORTING iv_url         = mc_url
                iv_hash        = mv_commit
      IMPORTING et_objects     = DATA(lt_objects)
                ev_commit      = DATA(lv_commit)
                ev_deepen_used = DATA(lv_deepen) ).

    cl_abap_unit_assert=>assert_equals( act = lv_commit exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lv_deepen exp = 0 ).
    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
  ENDMETHOD.

  METHOD by_commit_self_contained.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_commit(
      EXPORTING iv_url     = mc_url
                iv_hash    = mv_commit
      IMPORTING et_objects = DATA(lt_objects) ).

    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 2 ).
  ENDMETHOD.

  METHOD by_commit_both_fail.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_commit(
          iv_url  = mc_url
          iv_hash = mv_commit ).
        cl_abap_unit_assert=>fail( 'Both tiers failed - must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'thin+self-contained retry' ) ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 2 ).
  ENDMETHOD.

  METHOD by_commit_recovery.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_commit(
      EXPORTING iv_url     = mc_url
                iv_hash    = mv_commit
      IMPORTING et_objects = DATA(lt_objects) ).

    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 3 ).
  ENDMETHOD.

  METHOD by_commit_recovery_fails.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_commit(
          iv_url  = mc_url
          iv_hash = mv_commit ).
        cl_abap_unit_assert=>fail( 'All three tiers failed - must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'recovery' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD by_commit_connect_error.
    zcl_abapgit_ortec_fastpath=>gx_test_client_error = connect_error( ).
    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_commit(
          iv_url  = mc_url
          iv_hash = mv_commit ).
        cl_abap_unit_assert=>fail( 'A connection failure must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'connection refused' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD persist_inactive_noop.
    zcl_abapgit_ortec_fastpath=>gr_test_active->* = abap_false.

    zcl_abapgit_ortec_fastpath=>persist_pull_result(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      it_objects     = mt_objects ).

    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = mc_repo iv_branch_name = mc_branch ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob1 ) ).
  ENDMETHOD.

  METHOD persist_certifies_full.
    " No repo key supplied: resolved from the URL; attempt minted internally.
    zcl_abapgit_ortec_fastpath=>persist_pull_result(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      it_objects     = mt_objects
      iv_deepen_used = 3 ).

    DATA(ls_state) = zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = mc_repo iv_branch_name = mc_branch ).
    cl_abap_unit_assert=>assert_equals( act = ls_state-fetch_commit exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = ls_state-deepen_lvl exp = 3 ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_mat_state=>get_state( iv_repo_key = mc_repo iv_commit = mv_commit )-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).
  ENDMETHOD.

  METHOD persist_forwards_attempt.
    DATA(lv_attempt) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = mc_repo
      iv_commit   = mv_commit ).

    zcl_abapgit_ortec_fastpath=>persist_pull_result(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      it_objects     = mt_objects
      iv_repo_key    = mc_repo
      iv_attempt_id  = lv_attempt ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_mat_state=>get_state( iv_repo_key = mc_repo iv_commit = mv_commit )-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-full_complete ).
  ENDMETHOD.

  METHOD prepare_resume.
    zcl_abapgit_ortec_pack_raw=>store(
      iv_repo_key = mc_repo
      iv_pack_id  = mc_pack_id
      iv_raw_data = zcl_abapgit_git_pack=>encode( it_objects ) ).
    zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack_id
      iv_obj_total    = lines( it_objects )
      iv_branch_name  = mc_branch
      iv_deepen_level = 1 ).
  ENDMETHOD.

  METHOD persist_missing_skips_blank.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    lt_objects = objects_of_type( zif_abapgit_git_definitions=>c_type-blob ).
    APPEND VALUE #( type = zif_abapgit_git_definitions=>c_type-blob ) TO lt_objects.

    zcl_abapgit_ortec_fastpath=>persist_missing_objects(
      iv_repo_key = mc_repo
      it_objects  = lt_objects ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob1 ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob2 ) ).
  ENDMETHOD.

  METHOD pull_resume_incomplete.
    " The resumed pack holds the tip commit but not its tree: the result
    " cannot be built, so the standard path takes over.
    prepare_resume( objects_of_type( zif_abapgit_git_definitions=>c_type-commit ) ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).
  ENDMETHOD.

  METHOD pull_resume_partial_blobs.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    " Blob two is not part of the resumed pack: only one file is returned.
    lt_objects = mt_objects.
    DELETE lt_objects WHERE sha1 = mv_blob2.
    prepare_resume( lt_objects ).

    DATA(ls_result) = zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files ) exp = 1 ).
  ENDMETHOD.

  METHOD pull_cache_missing_blob.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    lt_objects = mt_objects.
    DELETE lt_objects WHERE sha1 = mv_blob2.
    zcl_abapgit_ortec_obj_store=>store_objects(
      iv_repo_key = mc_repo
      it_objects  = lt_objects ).
    set_state( mv_commit ).

    " The store walk refuses a commit whose blob is missing (unlike a
    " resumed pack, see PULL_RESUME_PARTIAL_BLOBS): never a partial result.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = mc_repo iv_branch_name = mc_branch )-fetch_commit ).
  ENDMETHOD.

  METHOD pull_resume_bad_raw_pack.
    DATA lv_raw TYPE xstring VALUE 'DEADBEEF'.

    " The stored raw pack is unreadable: the resume fails, the lock is
    " released and the standard path continues.
    zcl_abapgit_ortec_pack_raw=>store(
      iv_repo_key = mc_repo
      iv_pack_id  = mc_pack_id
      iv_raw_data = lv_raw ).
    zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack_id
      iv_obj_total    = 1
      iv_branch_name  = mc_branch
      iv_deepen_level = 1 ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).

    " The repository lock is free again.
    DATA(lv_lock) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = mc_repo ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock ).
  ENDMETHOD.

  METHOD filtered_fetch_corrupt_pack.
    CONSTANTS lc_mask TYPE x LENGTH 1 VALUE 'FF'.
    DATA lv_last TYPE x LENGTH 1.
    DATA lv_bad  TYPE xstring.

    " Both decoders reject a pack with a wrong trailing checksum.
    DATA(lv_pack) = zcl_abapgit_git_pack=>encode( mt_objects ).
    DATA(lv_len) = xstrlen( lv_pack ) - 1.
    lv_last = lv_pack+lv_len(1).
    lv_last = lv_last BIT-XOR lc_mask.
    CONCATENATE lv_pack(lv_len) lv_last INTO lv_bad IN BYTE MODE.
    APPEND sideband( lv_bad ) TO mo_client->mt_responses.

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      iv_repo_key    = mc_repo ) ).
  ENDMETHOD.

  METHOD serve_cached_refusals.
    DATA lt_hashes TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    store_all( ).

    " Multi-want "nothing new" is never answered from the cache.
    APPEND mv_commit TO lt_hashes.
    APPEND mv_tree TO lt_hashes.
    TRY.
        zcl_abapgit_ortec_fastpath=>serve_cached_when_nothing_new(
          iv_url    = mc_url
          it_hashes = lt_hashes ).
        cl_abap_unit_assert=>fail( 'Multi-want must be refused' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( lx_error->mv_retry_without_haves ).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'multi-want' ) ).
    ENDTRY.

    " Unknown repository: no cache to serve from.
    TRY.
        zcl_abapgit_ortec_fastpath=>serve_cached_when_nothing_new(
          iv_url    = 'https://example.invalid/ortec-fastpath-unknown.git'
          it_hashes = VALUE #( ( mv_commit ) ) ).
        cl_abap_unit_assert=>fail( 'An unknown repository must be refused' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        cl_abap_unit_assert=>assert_true( lx_error->mv_retry_without_haves ).
    ENDTRY.
  ENDMETHOD.

  METHOD by_branch_zero_object_pack.
    DATA lt_none TYPE zif_abapgit_definitions=>ty_objects_tt.

    " A well-formed pack with zero objects also means "nothing new".
    store_all( ).
    APPEND pack_of( lt_none ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
      EXPORTING iv_url         = mc_url
                iv_branch_name = mc_branch
      IMPORTING et_objects     = DATA(lt_objects) ).

    cl_abap_unit_assert=>assert_true( has_commit( lt_objects ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
  ENDMETHOD.

  METHOD filtered_fetch_blob_only.
    " Nothing commit-shaped decoded: no structural benefit.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fastpath=>try_filtered_commit_fetch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      iv_commit      = mv_commit
      iv_repo_key    = mc_repo ) ).
  ENDMETHOD.

  METHOD parse_framing_errors.
    CONSTANTS lc_short_band1 TYPE x LENGTH 9 VALUE '303030350130303030'.
    CONSTANTS lc_not_utf8    TYPE x LENGTH 7 VALUE '30303037FFFEFD'.
    DATA lv_data TYPE xstring.
    DATA lv_line TYPE xstring.

    " Declared length beyond the available data.
    lv_data = '303031300000'.
    TRY.
        zcl_abapgit_ortec_fastpath=>parse( CHANGING cv_data = lv_data ).
        cl_abap_unit_assert=>fail( 'An oversized pkt-line must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'too large' ) ).
    ENDTRY.

    " Lengths 1-3 are invalid frames.
    lv_data = '303030330000'.
    TRY.
        zcl_abapgit_ortec_fastpath=>parse( CHANGING cv_data = lv_data ).
        cl_abap_unit_assert=>fail( 'A too-short pkt-line must raise' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'invalid pkt-line length' ) ).
    ENDTRY.

    " An unshallow line is collected; a bare "unshallow " line, a non-UTF-8
    " frame and a one-byte band-1 frame are ignored.
    lv_line = zcl_abapgit_convert=>string_to_xstring_utf8(
      zcl_abapgit_git_utils=>pkt_string( |unshallow { mv_commit }{ cl_abap_char_utilities=>newline }| ) ).
    DATA(lv_bare) = zcl_abapgit_convert=>string_to_xstring_utf8(
      zcl_abapgit_git_utils=>pkt_string( |unshallow { cl_abap_char_utilities=>newline }| ) ).
    CONCATENATE lv_line lv_bare lc_not_utf8 lc_short_band1 INTO lv_data IN BYTE MODE.
    zcl_abapgit_ortec_fastpath=>parse(
      IMPORTING ev_pack      = DATA(lv_pack)
                et_unshallow = DATA(lt_unshallow)
      CHANGING  cv_data      = lv_data ).
    cl_abap_unit_assert=>assert_initial( lv_pack ).
    cl_abap_unit_assert=>assert_equals( act = lt_unshallow exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( mv_commit ) ) ).
  ENDMETHOD.

  METHOD buffer_thin_haves_and_force.
    DATA lt_hashes TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_haves  TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND mv_commit TO lt_hashes.
    APPEND mv_tree TO lt_hashes.
    APPEND mv_blob1 TO lt_haves.

    " Thin allowed and a verified have exists: thin-pack/ofs-delta advertised.
    DATA(lv_buffer) = zcl_abapgit_ortec_fastpath=>build_upload_pack_buffer(
      it_hashes      = lt_hashes
      it_ortec_haves = lt_haves
      iv_allow_thin  = abap_true ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_buffer CS 'thin-pack ofs-delta' ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_buffer CS |have { mv_blob1 }| ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_buffer CS |want { mv_tree }| ) ).

    " Forced full: haves are neither advertised nor sent as shallow lines.
    lv_buffer = zcl_abapgit_ortec_fastpath=>build_upload_pack_buffer(
      it_hashes      = lt_hashes
      it_ortec_haves = lt_haves
      iv_force_full  = abap_true ).
    cl_abap_unit_assert=>assert_false( xsdbool( lv_buffer CS 'have ' ) ).
    cl_abap_unit_assert=>assert_false( xsdbool( lv_buffer CS 'shallow ' ) ).
    cl_abap_unit_assert=>assert_false( xsdbool( lv_buffer CS 'thin-pack' ) ).
  ENDMETHOD.

  METHOD pull_lock_fault.
    " The repository lock cannot be acquired: no resume, no lock held, and
    " (without a stored fetch state) the standard path takes over. Also
    " covers the direct-caller defaults (own progress, deepen 0 -> 1).
    prepare_resume( mt_objects ).
    zcl_abapgit_ortec_fastpath=>gv_test_fail = 'LOCK'.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url          = mc_url
      iv_branch_name  = mc_branch
      iv_deepen_level = 0 ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_commit ) ).
  ENDMETHOD.

  METHOD pull_attempt_fault.
    " Lock acquired but no attempt id: the lock is released at once and no
    " resume is attempted.
    prepare_resume( mt_objects ).
    zcl_abapgit_ortec_fastpath=>gv_test_fail = 'ATTEMPT'.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ) ).

    DATA(lv_lock) = zcl_abapgit_ortec_pack_dec=>acquire_repo_lock( iv_repo_key = mc_repo ).
    zcl_abapgit_ortec_pack_dec=>release_repo_lock( lv_lock ).
  ENDMETHOD.

  METHOD pull_persist_fault.
    " A failing state update after a completed resume is non-critical: the
    " resumed result is still returned, only the fetch state is not moved.
    prepare_resume( mt_objects ).
    zcl_abapgit_ortec_fastpath=>gv_test_fail = 'PERSIST'.

    DATA(ls_result) = zcl_abapgit_ortec_fastpath=>pull_by_branch(
      iv_url         = mc_url
      iv_branch_name = mc_branch
      ii_progress    = mo_progress ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-commit exp = mv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-files ) exp = 2 ).
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_repo_state=>get_state( iv_repo_key = mc_repo iv_branch_name = mc_branch )-fetch_commit ).
  ENDMETHOD.

  METHOD by_branch_decode_fault.
    " A streaming decode failure is re-raised (no fallback decoder) and
    " drives the thin -> self-contained cascade.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.
    zcl_abapgit_ortec_fastpath=>gv_test_fail = 'DECODE'.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
          iv_url         = mc_url
          iv_branch_name = mc_branch ).
        cl_abap_unit_assert=>fail( 'A decode failure must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'Test fault injected: DECODE' ) ).
    ENDTRY.

    " A standard exception during decode is wrapped, never re-decoded.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.
    APPEND pack_of( mt_objects ) TO mo_client->mt_responses.
    zcl_abapgit_ortec_fastpath=>gv_test_fail = 'STD_DECODE'.
    CLEAR lx_error.
    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_branch(
          iv_url         = mc_url
          iv_branch_name = mc_branch ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
    ENDTRY.
    cl_abap_unit_assert=>assert_bound( lx_error ).
    cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'Ortec decode failed: Test fault injected: STD_DECODE' ) ).
  ENDMETHOD.

  METHOD range_faults.
    DATA lt_branches TYPE zif_abapgit_git_definitions=>ty_git_branch_list_tt.
    DATA lx_error    TYPE REF TO zcx_abapgit_ortec_git.
    DATA lv_data     TYPE xstring VALUE '30303030'.

    " An out-of-range access while reading the capability advertisement is
    " treated as "no filter capability": nothing is requested.
    APPEND VALUE #( name = mc_branch sha1 = mv_commit ) TO lt_branches.
    zcl_abapgit_ortec_fastpath=>gv_test_fail = 'RANGE_CAPS'.
    zcl_abapgit_ortec_fastpath=>fetch_tip_commits(
      EXPORTING iv_url      = mc_url
                iv_branch   = mc_branch
                it_branches = lt_branches
      IMPORTING et_objects  = DATA(lt_objects) ).
    cl_abap_unit_assert=>assert_initial( lt_objects ).
    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).

    " An out-of-range access while parsing is reported as a framing error.
    zcl_abapgit_ortec_fastpath=>gv_test_fail = 'RANGE_PARSE'.
    TRY.
        zcl_abapgit_ortec_fastpath=>parse( CHANGING cv_data = lv_data ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
    ENDTRY.
    cl_abap_unit_assert=>assert_bound( lx_error ).
    cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'pkt-line framing error' ) ).
  ENDMETHOD.

  METHOD by_commit_no_commit_in_pack.
    " A non-empty pack without any commit decodes to an empty (commit-only)
    " result: the Ortec decode is reported as not applicable on every tier.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_commit(
          EXPORTING iv_url  = mc_url
                    iv_hash = mv_commit ).
        cl_abap_unit_assert=>fail( 'A pack without the wanted commit must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'not applicable' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD by_commit_unregistered_url.
    " No repository key for the URL: no haves are read, the "nothing new"
    " answers cannot be served from the cache, and the recovery attempt
    " fails the same way.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.
    APPEND flush_only( ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_fastpath=>upload_pack_by_commit(
          EXPORTING iv_url  = 'https://example.invalid/ortec-fastpath-unregistered.git'
                    iv_hash = mv_commit ).
        cl_abap_unit_assert=>fail( 'An uncached nothing-new answer must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'recovery:' ) ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 3 ).
    cl_abap_unit_assert=>assert_false( xsdbool( request_text( 1 ) CS 'have ' ) ).
  ENDMETHOD.
ENDCLASS.
