CLASS ltcl_cold_http DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_cold_init DEFINITION LOCAL FRIENDS ltcl_cold_init.
CLASS zcl_abapgit_ortec_cold_init DEFINITION LOCAL FRIENDS ltcl_cold_finalize.
CLASS zcl_abapgit_ortec_cold_init DEFINITION LOCAL FRIENDS ltcl_cold_http.

CLASS ltcl_cold_init DEFINITION FINAL
  FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.

  PRIVATE SECTION.
    CONSTANTS c_tip     TYPE zif_abapgit_git_definitions=>ty_sha1     VALUE 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'.
    CONSTANTS mc_repo   TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOG_CI_TEST'.
    CONSTANTS mc_branch TYPE string                                   VALUE 'refs/heads/main'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.

    METHODS setup.
    METHODS teardown.

    METHODS empty_repo_key_raises        FOR TESTING RAISING cx_static_check.
    METHODS empty_tip_commit_raises      FOR TESTING RAISING cx_static_check.
    METHODS graph_response_ceiling_value FOR TESTING RAISING cx_static_check.

    " B3 mandatory tests (12, 25): end-to-end, no HTTP double available -
    " both rely on the all-present shortcut making HTTP genuinely
    " unreachable code for these fixtures (a real HTTP attempt against the
    " bogus URL used here would raise and fail the test).
    METHODS all_present_needs_no_http    FOR TESTING RAISING cx_static_check.
    METHODS snapshot_idempotent          FOR TESTING RAISING cx_static_check.

    " B3 mandatory tests (13, 14): pure, HTTP-free chunking.
    METHODS chunk_missing_dedups         FOR TESTING RAISING cx_static_check.
    METHODS chunk_missing_batch_limit    FOR TESTING RAISING cx_static_check.

    " B3 mandatory tests (15, 16): pure, HTTP-free oversize decision.
    METHODS oversize_action_byte_limit   FOR TESTING RAISING cx_static_check.
    METHODS oversize_action_repeatable   FOR TESTING RAISING cx_static_check.

    " B3 mandatory tests (20, 21, 22, 23): bounded, HTTP-free per-batch
    " verification against DB fixtures simulating decode_streaming output.
    METHODS verify_batch_missing_raises  FOR TESTING RAISING cx_static_check.
    METHODS verify_batch_extra_ignored   FOR TESTING RAISING cx_static_check.
    METHODS verify_batch_wrong_type      FOR TESTING RAISING cx_static_check.
    METHODS verify_batch_absent_content  FOR TESTING RAISING cx_static_check.

    " B3 mandatory test (24): pure publication gate.
    METHODS may_publish_false_missing    FOR TESTING RAISING cx_static_check.

    METHODS build_tip_fixture
      EXPORTING ev_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1
                ev_blob_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.

    METHODS adaptive_initial_size      FOR TESTING RAISING cx_static_check.
    METHODS adaptive_growth_capped     FOR TESTING RAISING cx_static_check.
    METHODS adaptive_split_halves      FOR TESTING RAISING cx_static_check.
    METHODS adaptive_minimum_enforced  FOR TESTING RAISING cx_static_check.
    METHODS adaptive_maximum_enforced  FOR TESTING RAISING cx_static_check.
    METHODS adaptive_zero_bytes_stable FOR TESTING RAISING cx_static_check.
    METHODS take_batch_respects_limit  FOR TESTING RAISING cx_static_check.
    METHODS deduplicate_keeps_order    FOR TESTING RAISING cx_static_check.

    " Variant B D2 TIME_OUT incident fix - MATERIALIZE_MISSING_BATCHES is
    " the new public entry point shared with
    " zcl_abapgit_ortec_missing_obj=>ensure_available. Its non-empty branch
    " needs a live HTTP round-trip (no mock seam exists in this test
    " infrastructure, same limitation as ALL_PRESENT_NEEDS_NO_HTTP above);
    " only the empty-after-dedup short-circuit (no HTTP call at all) is
    " independently testable here. Row/byte bounding, oversize splitting,
    " and adaptive sizing for the loop this method now runs are already
    " covered by TAKE_BATCH_RESPECTS_LIMIT, OVERSIZE_ACTION_BYTE_LIMIT/
    " OVERSIZE_ACTION_REPEATABLE (solo-oversized-object case),
    " ADAPTIVE_*, and DEDUPLICATE_KEEPS_ORDER - MATERIALIZE_MISSING_BATCHES
    " is a thin orchestration of exactly these already-tested primitives
    " (see .memory/logs/variant_b_d2_timeout_fix_design.md §13).
    METHODS materialize_missing_empty  FOR TESTING RAISING cx_static_check.
    METHODS supplied_blob_set_skips_walk FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_cold_init IMPLEMENTATION.
  METHOD class_setup.
    " Every git cache table the SUT touches (object store, materialization
    " state, pack decode) plus ZABAPGIT is an ABAP SQL test double, so the
    " COMMIT WORK issued by MATERIALIZE_TIP_SNAPSHOT never reaches live rows.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' ) ( 'ZAOG_REPO_STATE' ) ( 'ZAOG_COMMIT_HIST' ) ( 'ZAOG_OBJ_INDEX' )
      ( 'ZAOG_OBJ_COVER' ) ( 'ZAOG_OBJ_PIDX' ) ( 'ZAOG_PACK_IDX' ) ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_PACK_META' ) ( 'ZAOG_FETCH_SESS' ) ( 'ZABAPGIT' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD build_tip_fixture.
    DATA lt_nodes       TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lv_blob_data   TYPE xstring.
    DATA ls_node        LIKE LINE OF lt_nodes.
    DATA lv_tree_data   TYPE xstring.
    DATA lv_tree_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA ls_commit      TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_commit_data TYPE xstring.

    TRY.
        lv_blob_data = '48656C6C6F'.
        ev_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

        ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
        ls_node-name  = 'hello.txt'.
        ls_node-sha1  = ev_blob_sha.
        APPEND ls_node TO lt_nodes.

        lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
        lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

        ls_commit-tree      = lv_tree_sha.
        ls_commit-author    = 'Test <test@example.com> 0 +0000'.
        ls_commit-committer = 'Test <test@example.com> 0 +0000'.
        ls_commit-body      = 'materialize fixture'.
        lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
        ev_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

        zcl_abapgit_ortec_obj_store=>store_object(
            iv_repo_key = mc_repo
            iv_sha1     = ev_commit_sha
            iv_type     = zif_abapgit_git_definitions=>c_type-commit
            iv_data     = lv_commit_data ).
        zcl_abapgit_ortec_obj_store=>store_object(
            iv_repo_key = mc_repo
            iv_sha1     = lv_tree_sha
            iv_type     = zif_abapgit_git_definitions=>c_type-tree
            iv_data     = lv_tree_data ).
        zcl_abapgit_ortec_obj_store=>store_object(
            iv_repo_key = mc_repo
            iv_sha1     = ev_blob_sha
            iv_type     = zif_abapgit_git_definitions=>c_type-blob
            iv_data     = lv_blob_data ).

      CATCH zcx_abapgit_exception INTO DATA(lox_git_error).
        cl_abap_unit_assert=>fail( |Fixture build failed: { lox_git_error->get_text( ) }| ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lox_ortec_error).
        cl_abap_unit_assert=>fail( |Fixture build failed: { lox_ortec_error->get_text( ) }| ).
    ENDTRY.
  ENDMETHOD.

  METHOD empty_repo_key_raises.
    " Both guard clauses run BEFORE any HTTP call is made - this codebase
    " has no HTTP client injection point (zcl_abapgit_ortec_fastpath's
    " own upload_pack_by_commit/upload_pack_by_branch are, for the same
    " reason, likewise only unit tested up to build_request/parse in
    " isolation, never end to end) - so only the pre-HTTP guard clauses of
    " acquire_blobless_graph are directly unit-testable here.
    TRY.
        zcl_abapgit_ortec_cold_init=>acquire_blobless_graph(
            iv_url        = 'https://example.com/x.git'
            iv_repo_key   = ''
            iv_tip_commit = c_tip ).
        cl_abap_unit_assert=>fail( 'Empty repo key must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.

  METHOD empty_tip_commit_raises.
    TRY.
        zcl_abapgit_ortec_cold_init=>acquire_blobless_graph(
            iv_url        = 'https://example.com/x.git'
            iv_repo_key   = 'ZAOG_TEST_01'
            iv_tip_commit = '' ).
        cl_abap_unit_assert=>fail( 'Empty tip commit must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.

  METHOD graph_response_ceiling_value.
    " Pins INV-B-12 (.memory/logs/variant_b_package_b_design.md §10): the
    " memory-risk gate ceiling for a single blobless-graph HTTP response.
    cl_abap_unit_assert=>assert_equals(
        exp = 209715200
        act = zcl_abapgit_ortec_cold_init=>c_max_graph_response_bytes
        msg = '200 MiB memory-risk ceiling must not silently drift' ).
  ENDMETHOD.

  METHOD all_present_needs_no_http.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    " TODO: variable is assigned but never used (ABAP cleaner)
    DATA lv_blob_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_attempt_id TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.
    DATA ls_state      TYPE zcl_abapgit_ortec_mat_state=>ty_state.

    build_tip_fixture(
      IMPORTING
        ev_commit_sha = lv_commit_sha
        ev_blob_sha   = lv_blob_sha ).

    lv_attempt_id = zcl_abapgit_ortec_mat_state=>begin_attempt(
                        iv_repo_key = mc_repo
                        iv_commit   = lv_commit_sha ).
    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
        iv_repo_key   = mc_repo
        iv_commit     = lv_commit_sha
        iv_attempt_id = lv_attempt_id ).

    " A garbage, unresolvable URL - if materialize_tip_snapshot attempted
    " any HTTP call at all, this would raise and fail the test.
    zcl_abapgit_ortec_cold_init=>materialize_tip_snapshot(
        iv_url         = 'https://example.invalid/x.git'
        iv_repo_key    = mc_repo
        iv_branch_name = mc_branch
        iv_tip_commit  = lv_commit_sha ).

    ls_state = zcl_abapgit_ortec_mat_state=>get_state(
                   iv_repo_key = mc_repo
                   iv_commit   = lv_commit_sha ).
    cl_abap_unit_assert=>assert_equals(
        exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete
        act = ls_state-snap_state
        msg = 'All-present tip publishes SNAPSHOT_COMPLETE with zero HTTP calls' ).
  ENDMETHOD.

  METHOD snapshot_idempotent.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    " TODO: variable is assigned but never used (ABAP cleaner)
    DATA lv_blob_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_attempt_id TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.
    DATA ls_state      TYPE zcl_abapgit_ortec_mat_state=>ty_state.

    build_tip_fixture(
      IMPORTING
        ev_commit_sha = lv_commit_sha
        ev_blob_sha   = lv_blob_sha ).

    lv_attempt_id = zcl_abapgit_ortec_mat_state=>begin_attempt(
                        iv_repo_key = mc_repo
                        iv_commit   = lv_commit_sha ).
    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
        iv_repo_key   = mc_repo
        iv_commit     = lv_commit_sha
        iv_attempt_id = lv_attempt_id ).

    " Two consecutive calls, both against an all-present tip - the second
    " call generates its own fresh BEGIN_ATTEMPT internally and must
    " succeed identically, never erroring on "stale attempt" against
    " itself.
    zcl_abapgit_ortec_cold_init=>materialize_tip_snapshot(
        iv_url         = 'https://example.invalid/x.git'
        iv_repo_key    = mc_repo
        iv_branch_name = mc_branch
        iv_tip_commit  = lv_commit_sha ).
    zcl_abapgit_ortec_cold_init=>materialize_tip_snapshot(
        iv_url         = 'https://example.invalid/x.git'
        iv_repo_key    = mc_repo
        iv_branch_name = mc_branch
        iv_tip_commit  = lv_commit_sha ).

    ls_state = zcl_abapgit_ortec_mat_state=>get_state(
                   iv_repo_key = mc_repo
                   iv_commit   = lv_commit_sha ).
    cl_abap_unit_assert=>assert_equals(
        exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete
        act = ls_state-snap_state
        msg = 'A second materialize call against an already-complete snapshot is idempotent' ).
  ENDMETHOD.

  METHOD chunk_missing_dedups.
    DATA lt_missing TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_batches TYPE zcl_abapgit_ortec_cold_init=>ty_sha1_batch_tt.

    APPEND 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' TO lt_missing.
    APPEND 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' TO lt_missing.
    APPEND 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' TO lt_missing.

    lt_batches = zcl_abapgit_ortec_cold_init=>chunk_missing_sha1s( lt_missing ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_batches ) ).
    cl_abap_unit_assert=>assert_equals(
        exp = 2
        act = lines( lt_batches[ 1 ] )
        msg = 'A duplicated SHA1 is chunked once' ).
  ENDMETHOD.

  METHOD chunk_missing_batch_limit.
    DATA lv_index   TYPE i.
    DATA lv_sha1    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_missing TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_batches TYPE zcl_abapgit_ortec_cold_init=>ty_sha1_batch_tt.

    DO 1001 TIMES.
      lv_index = sy-index.
      lv_sha1 = |{ lv_index WIDTH = 40 ALIGN = RIGHT PAD = '0' }|.
      APPEND lv_sha1 TO lt_missing.
    ENDDO.

    lt_batches = zcl_abapgit_ortec_cold_init=>chunk_missing_sha1s( lt_missing ).

    cl_abap_unit_assert=>assert_equals(
        exp = 2
        act = lines( lt_batches )
        msg = '101 unique SHA1s split into a full 100-batch plus a 1-entry remainder' ).
    cl_abap_unit_assert=>assert_equals(
        exp = zcl_abapgit_ortec_fetch_req=>c_materialize_batch_max
        act = lines( lt_batches[ 1 ] ) ).
    cl_abap_unit_assert=>assert_equals(
        exp = 1
        act = lines( lt_batches[ 2 ] ) ).
  ENDMETHOD.

  METHOD oversize_action_byte_limit.
    DATA lv_action TYPE zcl_abapgit_ortec_cold_init=>ty_oversize_action.

    lv_action = zcl_abapgit_ortec_cold_init=>decide_oversize_action(
                    iv_response_bytes = zcl_abapgit_ortec_cold_init=>c_max_batch_response_bytes
                    iv_batch_size     = 2
                    iv_splits_used    = 0 ).
    cl_abap_unit_assert=>assert_equals(
        exp = zcl_abapgit_ortec_cold_init=>cs_oversize_action-none
        act = lv_action
        msg = 'A response exactly at the ceiling is accepted' ).

    lv_action = zcl_abapgit_ortec_cold_init=>decide_oversize_action(
                    iv_response_bytes = zcl_abapgit_ortec_cold_init=>c_max_batch_response_bytes + 1
                    iv_batch_size     = 2
                    iv_splits_used    = 0 ).
    cl_abap_unit_assert=>assert_equals(
        exp = zcl_abapgit_ortec_cold_init=>cs_oversize_action-split
        act = lv_action
        msg = 'An oversized response with a splittable batch is split' ).

    lv_action = zcl_abapgit_ortec_cold_init=>decide_oversize_action(
                    iv_response_bytes = zcl_abapgit_ortec_cold_init=>c_max_batch_response_bytes + 1
                    iv_batch_size     = 1
                    iv_splits_used    = 0 ).
    cl_abap_unit_assert=>assert_equals(
        exp = zcl_abapgit_ortec_cold_init=>cs_oversize_action-raise
        act = lv_action
        msg = 'An oversized single-SHA1 batch cannot be split further' ).

    lv_action = zcl_abapgit_ortec_cold_init=>decide_oversize_action(
                    iv_response_bytes = zcl_abapgit_ortec_cold_init=>c_max_batch_response_bytes + 1
                    iv_batch_size     = 2
                    iv_splits_used    = zcl_abapgit_ortec_cold_init=>c_max_oversize_splits ).
    cl_abap_unit_assert=>assert_equals(
        exp = zcl_abapgit_ortec_cold_init=>cs_oversize_action-raise
        act = lv_action
        msg = 'An exhausted split budget cannot be split further' ).
  ENDMETHOD.

  METHOD oversize_action_repeatable.
    DATA lv_first  TYPE zcl_abapgit_ortec_cold_init=>ty_oversize_action.
    DATA lv_second TYPE zcl_abapgit_ortec_cold_init=>ty_oversize_action.

    lv_first = zcl_abapgit_ortec_cold_init=>decide_oversize_action(
                   iv_response_bytes = zcl_abapgit_ortec_cold_init=>c_max_batch_response_bytes + 1
                   iv_batch_size     = 4
                   iv_splits_used    = 1 ).
    lv_second = zcl_abapgit_ortec_cold_init=>decide_oversize_action(
                    iv_response_bytes = zcl_abapgit_ortec_cold_init=>c_max_batch_response_bytes + 1
                    iv_batch_size     = 4
                    iv_splits_used    = 1 ).

    cl_abap_unit_assert=>assert_equals(
        exp = lv_second
        act = lv_first
        msg = 'Identical inputs deterministically produce the identical decision' ).
  ENDMETHOD.

  METHOD verify_batch_missing_raises.
    DATA lt_batch TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND 'cccccccccccccccccccccccccccccccccccccccc' TO lt_batch.

    TRY.
        zcl_abapgit_ortec_cold_init=>verify_batch_objects(
            iv_repo_key = mc_repo
            it_batch    = lt_batch ).
        cl_abap_unit_assert=>fail( 'A requested SHA1 never persisted must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.

  METHOD verify_batch_extra_ignored.
    DATA lv_blob_data  TYPE xstring.
    DATA lv_blob_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_extra_data TYPE xstring.
    DATA lv_extra_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_batch      TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lv_blob_data = '48656C6C6F'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).
    lv_extra_data = '576F726C64'.
    lv_extra_sha = zcl_abapgit_hash=>sha1_blob( lv_extra_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = lv_blob_sha
        iv_type     = zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv_blob_data ).
    " Extra, unrequested object - must not affect verification of the
    " actually-requested batch (design §5 policy: harmless/ignored).
    zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = lv_extra_sha
        iv_type     = zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv_extra_data ).

    APPEND lv_blob_sha TO lt_batch.

    zcl_abapgit_ortec_cold_init=>verify_batch_objects(
        iv_repo_key = mc_repo
        it_batch    = lt_batch ).
  ENDMETHOD.

  METHOD verify_batch_wrong_type.
    DATA lv_data  TYPE xstring.
    DATA lv_sha1  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_batch TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lv_data = '48656C6C6F'.
    lv_sha1 = zcl_abapgit_hash=>sha1_blob( lv_data ).

    " Stored under the correct content-derived SHA1 but as the wrong type -
    " a defensive DB-integrity guard, since a genuine type/content mismatch
    " under the SAME SHA1 would otherwise require a real hash collision.
    zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = lv_sha1
        iv_type     = zif_abapgit_git_definitions=>c_type-tree
        iv_data     = lv_data ).

    APPEND lv_sha1 TO lt_batch.

    TRY.
        zcl_abapgit_ortec_cold_init=>verify_batch_objects(
            iv_repo_key = mc_repo
            it_batch    = lt_batch ).
        cl_abap_unit_assert=>fail( 'A wrong-type stored object must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.

  METHOD verify_batch_absent_content.
    " "SHA-invalid returned content" and "missing requested object"
    " collapse to the identical mechanism here: Git's content-addressed
    " SHA1 means content that does not match the requested SHA1 simply
    " never appears under that key after decode - both are proven by the
    " same GET_OBJECTS-not-found raise as verify_batch_missing_raises.

    DATA lt_batch TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND 'dddddddddddddddddddddddddddddddddddddddd' TO lt_batch.

    TRY.
        zcl_abapgit_ortec_cold_init=>verify_batch_objects(
            iv_repo_key = mc_repo
            it_batch    = lt_batch ).
        cl_abap_unit_assert=>fail( 'Content that never produces the wanted SHA1 must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.

  METHOD may_publish_false_missing.
    DATA lt_still_missing TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee' TO lt_still_missing.

    DATA(lv_yes) = zcl_abapgit_ortec_cold_init=>may_publish_snapshot( lt_still_missing ).

    cl_abap_unit_assert=>assert_false(
        act = lv_yes
        msg = 'A non-empty still-missing set must never gate publication' ).
  ENDMETHOD.

  METHOD supplied_blob_set_skips_walk.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_attempt_id TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.
    DATA lt_blob_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA ls_state TYPE zcl_abapgit_ortec_mat_state=>ty_state.

    build_tip_fixture(
      IMPORTING
        ev_commit_sha = lv_commit_sha
        ev_blob_sha   = lv_blob_sha ).

    lv_attempt_id = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      iv_attempt_id = lv_attempt_id ).

    APPEND lv_blob_sha TO lt_blob_sha1s.

    " Remove the tree after the verified list has conceptually been produced.
    " The call can only succeed if MATERIALIZE_TIP_SNAPSHOT uses the supplied
    " list and does not perform a second commit/tree traversal. The DELETE
    " and COMMIT WORK only reach the ZAOG_OBJ_STORE test double.
    DELETE FROM zaog_obj_store
      WHERE repo_key = mc_repo
        AND obj_type = zif_abapgit_git_definitions=>c_type-tree.
    COMMIT WORK.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).

    zcl_abapgit_ortec_cold_init=>materialize_tip_snapshot(
      iv_url            = 'https://example.invalid/x.git'
      iv_repo_key       = mc_repo
      iv_branch_name    = mc_branch
      iv_tip_commit     = lv_commit_sha
      it_tip_blob_sha1s = lt_blob_sha1s ).

    ls_state = zcl_abapgit_ortec_mat_state=>get_state(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_state-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete
      msg = 'Supplied verified blob set avoids a duplicate tree walk' ).
  ENDMETHOD.

  METHOD adaptive_initial_size.

    DATA(lv_next) =
      zcl_abapgit_ortec_cold_init=>calculate_next_batch_size(
        iv_current_rows   = 500
        iv_response_bytes = 16777216
        iv_split_used     = abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_next
      exp = 500 ).

  ENDMETHOD.


  METHOD adaptive_growth_capped.

    DATA(lv_next) =
      zcl_abapgit_ortec_cold_init=>calculate_next_batch_size(
        iv_current_rows   = 100
        iv_response_bytes = 1048576
        iv_split_used     = abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_next
      exp = 200
      msg = 'One successful batch may at most double the row target' ).

  ENDMETHOD.


  METHOD adaptive_split_halves.

    DATA(lv_next) =
      zcl_abapgit_ortec_cold_init=>calculate_next_batch_size(
        iv_current_rows   = 500
        iv_response_bytes = 0
        iv_split_used     = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_next
      exp = 250 ).

  ENDMETHOD.


  METHOD adaptive_minimum_enforced.

    DATA(lv_next) =
      zcl_abapgit_ortec_cold_init=>calculate_next_batch_size(
        iv_current_rows   = 50
        iv_response_bytes = 25000000
        iv_split_used     = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_next
      exp = 50 ).

  ENDMETHOD.


  METHOD adaptive_maximum_enforced.

    DATA(lv_next) =
      zcl_abapgit_ortec_cold_init=>calculate_next_batch_size(
        iv_current_rows   = 1000
        iv_response_bytes = 1048576
        iv_split_used     = abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_next
      exp = 1000 ).

  ENDMETHOD.


  METHOD adaptive_zero_bytes_stable.

    DATA(lv_next) =
      zcl_abapgit_ortec_cold_init=>calculate_next_batch_size(
        iv_current_rows   = 500
        iv_response_bytes = 0
        iv_split_used     = abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_next
      exp = 500 ).

  ENDMETHOD.


  METHOD take_batch_respects_limit.

    DATA lt_sha1s TYPE
      zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_batch TYPE
      zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_next_index TYPE i.

    APPEND '1111111111111111111111111111111111111111' TO lt_sha1s.
    APPEND '2222222222222222222222222222222222222222' TO lt_sha1s.
    APPEND '3333333333333333333333333333333333333333' TO lt_sha1s.

    zcl_abapgit_ortec_cold_init=>take_next_batch(
      EXPORTING
        it_sha1s       = lt_sha1s
        iv_start_index = 1
        iv_max_rows    = 2
      IMPORTING
        et_batch       = lt_batch
        ev_next_index  = lv_next_index ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_batch )
      exp = 2 ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_next_index
      exp = 3 ).

  ENDMETHOD.


  METHOD deduplicate_keeps_order.

    DATA lt_sha1s TYPE
      zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND '1111111111111111111111111111111111111111' TO lt_sha1s.
    APPEND '2222222222222222222222222222222222222222' TO lt_sha1s.
    APPEND '1111111111111111111111111111111111111111' TO lt_sha1s.

    DATA(lt_unique) =
      zcl_abapgit_ortec_cold_init=>deduplicate_sha1s( lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_unique )
      exp = 2 ).

    cl_abap_unit_assert=>assert_equals(
      act = lt_unique[ 1 ]
      exp = '1111111111111111111111111111111111111111' ).

    cl_abap_unit_assert=>assert_equals(
      act = lt_unique[ 2 ]
      exp = '2222222222222222222222222222222222222222' ).

  ENDMETHOD.

  METHOD materialize_missing_empty.
    " An empty (or all-blank) SHA1 set must return without any HTTP call -
    " a real fetch attempt against this bogus URL would raise and fail the
    " test, so a clean RETURN here proves the empty-set short-circuit runs
    " before INIT_MATERIALIZE_CLIENT.
    DATA lt_empty TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    zcl_abapgit_ortec_cold_init=>materialize_missing_batches(
      iv_url      = 'https://unit.example.invalid/materialize-empty.git'
      iv_repo_key = mc_repo
      it_sha1s    = lt_empty ).
  ENDMETHOD.

ENDCLASS.

CLASS ltcl_cold_finalize DEFINITION
  FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT
  FINAL.

  PRIVATE SECTION.

    CONSTANTS c_repo TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key
      VALUE 'ZAOGT_COLDF1'.

    CONSTANTS c_branch TYPE string
      VALUE 'refs/heads/unit-cold-final'.

    CONSTANTS c_url TYPE string
      VALUE 'https://unit.example.com/cold-final.git'.

    CONSTANTS c_commit TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '1234567890abcdef1234567890abcdef12345678'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.

    METHODS setup.

    METHODS finalize_writes_full_state
      FOR TESTING
      RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_cold_finalize IMPLEMENTATION.

  METHOD class_setup.
    " FINALIZE_SNAPSHOT commits; the state tables are test doubles, so the
    " COMMIT WORK only reaches the doubles and the test reads them back.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_COMMIT_HIST' ) ( 'ZAOG_REPO_STATE' ) ( 'ZAOG_OBJ_STORE' ) ( 'ZABAPGIT' ) ) ).
  ENDMETHOD.


  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.


  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.


  METHOD finalize_writes_full_state.

    DATA(lv_attempt) =
      zcl_abapgit_ortec_mat_state=>begin_attempt(
        iv_repo_key = c_repo
        iv_commit   = c_commit ).

    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
      iv_repo_key   = c_repo
      iv_commit     = c_commit
      iv_attempt_id = lv_attempt ).

    zcl_abapgit_ortec_cold_init=>finalize_snapshot(
      iv_url         = c_url
      iv_repo_key    = c_repo
      iv_branch_name = c_branch
      iv_tip_commit  = c_commit
      iv_attempt_id  = lv_attempt ).

    SELECT SINGLE *
      FROM zaog_commit_hist
      INTO @DATA(ls_hist)
      WHERE repo_key    = @c_repo
        AND commit_sha1 = @c_commit.

    cl_abap_unit_assert=>assert_equals(
      act = sy-subrc
      exp = 0 ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_hist-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-full_complete ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_hist-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_hist-branch_name
      exp = c_branch ).

    cl_abap_unit_assert=>assert_not_initial(
      act = ls_hist-fetched_at ).

    SELECT SINGLE *
      FROM zaog_repo_state
      INTO @DATA(ls_repo)
      WHERE repo_key    = @c_repo
        AND branch_name = @c_branch.

    cl_abap_unit_assert=>assert_equals(
      act = sy-subrc
      exp = 0 ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_repo-remote_url
      exp = c_url ).

    DATA(lv_expected_hash) =
      zcl_abapgit_hash=>sha1_string( c_url ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_repo-url_hash
      exp = lv_expected_hash ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_repo-curr_commit
      exp = c_commit ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_repo-fetch_commit
      exp = c_commit ).

    cl_abap_unit_assert=>assert_not_initial(
      act = ls_repo-fetch_ts ).

    cl_abap_unit_assert=>assert_initial(
      act = ls_repo-is_shallow ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_repo-deepen_lvl
      exp = 0 ).

    cl_abap_unit_assert=>assert_equals(
      act = ls_repo-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).

  ENDMETHOD.

ENDCLASS.

"! HTTP client double: no network. Returns a fixed ref advertisement from
"! GET_CDATA and queued responses from SEND_RECEIVE_CLOSE/_DATA (raises
"! when the queue is empty), and records every request body.
CLASS ltd_http_client DEFINITION INHERITING FROM zcl_abapgit_http_client FINAL FOR TESTING.
  PUBLIC SECTION.
    DATA mv_cdata       TYPE string.
    DATA mt_responses   TYPE STANDARD TABLE OF xstring WITH EMPTY KEY.
    DATA mt_requests    TYPE STANDARD TABLE OF xstring WITH EMPTY KEY.
    DATA mv_close_count TYPE i.
    DATA mv_raise_auth  TYPE abap_bool.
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

CLASS ltd_http_client IMPLEMENTATION.
  METHOD constructor.
    DATA li_client TYPE REF TO if_http_client.
    super->constructor( li_client ).
  ENDMETHOD.
  METHOD close.
    mv_close_count = mv_close_count + 1.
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

"! HTTP-level tests via the CREATE_CLIENT seam (GO_TEST_CLIENT): exercise
"! ACQUIRE_BLOBLESS_GRAPH, MATERIALIZE_MISSING_BATCHES/MATERIALIZE_BATCH
"! (incl. oversize split) and MATERIALIZE_TIP_SNAPSHOT end to end with real
"! packs built by ZCL_ABAPGIT_GIT_PACK=>ENCODE, without any network call.
CLASS ltcl_cold_http DEFINITION FINAL
  FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.

  PRIVATE SECTION.
    CONSTANTS mc_repo   TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOG_CIH_TST'.
    CONSTANTS mc_url    TYPE string VALUE 'https://example.invalid/ortec-cold-http.git'.
    CONSTANTS mc_branch TYPE string VALUE 'refs/heads/main'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    DATA mo_client TYPE REF TO ltd_http_client.
    DATA mt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA mv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_tree   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_blob1  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_blob2  TYPE zif_abapgit_git_definitions=>ty_sha1.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup RAISING cx_static_check.
    METHODS teardown.
    METHODS cleanup_store.

    "! Builds commit -> tree -> two blobs into MT_OBJECTS (nothing stored).
    METHODS build_objects RAISING cx_static_check.
    METHODS objects_of_type
      IMPORTING iv_type           TYPE zif_abapgit_git_definitions=>ty_type
                iv_sha1           TYPE zif_abapgit_git_definitions=>ty_sha1 OPTIONAL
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
    METHODS flush_only
      RETURNING VALUE(rv_data) TYPE xstring.
    METHODS request_text
      IMPORTING iv_index       TYPE i
      RETURNING VALUE(rv_text) TYPE string
      RAISING   cx_static_check.

    METHODS graph_persists_and_certifies FOR TESTING RAISING cx_static_check.
    METHODS graph_without_pack_raises FOR TESTING RAISING cx_static_check.
    METHODS graph_http_error_wrapped FOR TESTING RAISING cx_static_check.
    METHODS graph_auth_passes_through FOR TESTING RAISING cx_static_check.
    METHODS batches_fetch_missing_blobs FOR TESTING RAISING cx_static_check.
    METHODS batches_oversize_split FOR TESTING RAISING cx_static_check.
    METHODS batches_single_oversize_raises FOR TESTING RAISING cx_static_check.
    METHODS batches_connect_error_raises FOR TESTING RAISING cx_static_check.
    METHODS batches_connect_auth FOR TESTING RAISING cx_static_check.
    METHODS graph_connect_error_wrapped FOR TESTING RAISING cx_static_check.
    METHODS pure_helper_edges FOR TESTING RAISING cx_static_check.
    "! Authentication requests must reach the caller. Accepts the
    "! exception itself or as PREVIOUS of a wrapper: the productive
    "! RAISE EXCEPTION of ZCX_ABAPGIT_AUTH_REQUIRED is not declared in the
    "! RAISING clauses, so the runtime currently delivers CX_SY_NO_HANDLER.
    METHODS assert_auth_reached
      IMPORTING ix_error TYPE REF TO cx_root.
    METHODS connect_error
      RETURNING VALUE(rx_error) TYPE REF TO zcx_abapgit_exception.
    METHODS batch_guards FOR TESTING RAISING cx_static_check.
    METHODS batch_without_pack_raises FOR TESTING RAISING cx_static_check.
    METHODS batch_auth_passes_through FOR TESTING RAISING cx_static_check.
    METHODS split_single_entry FOR TESTING RAISING cx_static_check.
    METHODS snapshot_fetches_and_publishes FOR TESTING RAISING cx_static_check.
    METHODS snapshot_guards FOR TESTING RAISING cx_static_check.
    "! A blobless response above the memory-risk ceiling raises before
    "! anything is decoded or certified.
    METHODS graph_response_over_ceiling FOR TESTING RAISING cx_static_check.
    "! The adaptive size never exceeds the serializer's hard want maximum,
    "! even if the adaptive row maximum were configured above it.
    METHODS next_size_capped_by_want_max FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_cold_http IMPLEMENTATION.
  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_OBJ_STORE' ) ( 'ZAOG_REPO_STATE' ) ( 'ZAOG_COMMIT_HIST' ) ( 'ZAOG_OBJ_INDEX' )
      ( 'ZAOG_OBJ_COVER' ) ( 'ZAOG_OBJ_PIDX' ) ( 'ZAOG_PACK_IDX' ) ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_PACK_META' ) ( 'ZAOG_FETCH_SESS' ) ( 'ZABAPGIT' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    cleanup_store( ).
    CREATE OBJECT mo_client.
    mo_client->mv_cdata = |0000tip{ zcl_abapgit_git_utils=>get_null( ) }multi_ack side-band-64k filter | &&
                          |allow-reachable-sha1-in-want{ cl_abap_char_utilities=>newline }|.
    zcl_abapgit_ortec_cold_init=>go_test_client = mo_client.
    build_objects( ).
  ENDMETHOD.

  METHOD teardown.
    CLEAR zcl_abapgit_ortec_cold_init=>go_test_client.
    CLEAR zcl_abapgit_ortec_cold_init=>gx_test_client_error.
    zcl_abapgit_ortec_cold_init=>gv_max_graph_response_bytes = zcl_abapgit_ortec_cold_init=>c_max_graph_response_bytes.
    zcl_abapgit_ortec_cold_init=>gv_batch_rows_max = zcl_abapgit_ortec_cold_init=>c_batch_rows_max.
    cleanup_store( ).
  ENDMETHOD.

  METHOD graph_response_over_ceiling.
    APPEND sideband( pack_of( mt_objects ) ) TO mo_client->mt_responses.
    zcl_abapgit_ortec_cold_init=>gv_max_graph_response_bytes = 10.

    TRY.
        zcl_abapgit_ortec_cold_init=>acquire_blobless_graph(
          iv_url        = mc_url
          iv_repo_key   = mc_repo
          iv_tip_commit = mv_commit ).
        cl_abap_unit_assert=>fail( 'An oversized response must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'memory-risk' ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo
                                                                           iv_sha1     = mv_commit ) ).
    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state( iv_repo_key = mc_repo iv_commit = mv_commit ).
    cl_abap_unit_assert=>assert_differs(
      act = ls_state-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-graph_complete ).
  ENDMETHOD.

  METHOD next_size_capped_by_want_max.
    zcl_abapgit_ortec_cold_init=>gv_batch_rows_max = zcl_abapgit_ortec_fetch_req=>c_materialize_batch_max * 4.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_cold_init=>calculate_next_batch_size(
              iv_current_rows   = zcl_abapgit_ortec_fetch_req=>c_materialize_batch_max
              iv_response_bytes = 1000
              iv_split_used     = abap_false )
      exp = zcl_abapgit_ortec_fetch_req=>c_materialize_batch_max ).
  ENDMETHOD.

  METHOD assert_auth_reached.
    " The request must arrive unchanged (declared in RAISING), not wrapped
    " into CX_SY_NO_HANDLER or ZCX_ABAPGIT_ORTEC_GIT
    DATA(lv_reached) = xsdbool( ix_error IS INSTANCE OF zcx_abapgit_auth_required ).
    cl_abap_unit_assert=>assert_true( act = lv_reached msg = 'Authentication request must reach the caller' ).
  ENDMETHOD.

  METHOD connect_error.
    TRY.
        zcx_abapgit_exception=>raise( 'Test double: connection refused' ).
      CATCH zcx_abapgit_exception INTO rx_error.
        RETURN.
    ENDTRY.
  ENDMETHOD.

  METHOD batches_connect_error_raises.
    zcl_abapgit_ortec_cold_init=>gx_test_client_error = connect_error( ).
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_missing_batches(
          iv_url      = mc_url
          iv_repo_key = mc_repo
          it_sha1s    = VALUE #( ( mv_blob1 ) ) ).
        cl_abap_unit_assert=>fail( 'A connection failure must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'client initialization failed' ) ).
        cl_abap_unit_assert=>assert_bound( lx_error->previous ).
    ENDTRY.
    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).
    cl_abap_unit_assert=>assert_equals( act = mo_client->mv_close_count exp = 0 ).
  ENDMETHOD.

  METHOD batches_connect_auth.
    zcl_abapgit_ortec_cold_init=>gx_test_client_error = NEW zcx_abapgit_auth_required( ).
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_missing_batches(
          iv_url      = mc_url
          iv_repo_key = mc_repo
          it_sha1s    = VALUE #( ( mv_blob1 ) ) ).
        cl_abap_unit_assert=>fail( 'Authentication request must not be swallowed' ).
      CATCH cx_root INTO DATA(lx_error).
        assert_auth_reached( lx_error ).
    ENDTRY.

    " Authentication requested by a batch POST: the open client is closed
    CLEAR zcl_abapgit_ortec_cold_init=>gx_test_client_error.
    mo_client->mv_raise_auth = abap_true.
    CLEAR lx_error.
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_missing_batches(
          iv_url      = mc_url
          iv_repo_key = mc_repo
          it_sha1s    = VALUE #( ( mv_blob1 ) ) ).
      CATCH cx_root INTO lx_error.
        assert_auth_reached( lx_error ).
    ENDTRY.
    cl_abap_unit_assert=>assert_bound( lx_error ).
    cl_abap_unit_assert=>assert_equals( act = mo_client->mv_close_count exp = 1 ).
  ENDMETHOD.

  METHOD graph_connect_error_wrapped.
    zcl_abapgit_ortec_cold_init=>gx_test_client_error = connect_error( ).
    TRY.
        zcl_abapgit_ortec_cold_init=>acquire_blobless_graph(
          iv_url        = mc_url
          iv_repo_key   = mc_repo
          iv_tip_commit = mv_commit ).
        cl_abap_unit_assert=>fail( 'A connection failure must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'connection refused' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD pure_helper_edges.
    " take_next_batch: start index below 1 is clamped, initial rows skipped.
    zcl_abapgit_ortec_cold_init=>take_next_batch(
      EXPORTING it_sha1s       = VALUE #( ( mv_blob1 ) ( '' ) ( mv_blob2 ) )
                iv_start_index = 0
                iv_max_rows    = 5
      IMPORTING et_batch       = DATA(lt_batch)
                ev_next_index  = DATA(lv_next) ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_batch
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( mv_blob1 ) ( mv_blob2 ) ) ).
    cl_abap_unit_assert=>assert_equals( act = lv_next exp = 4 ).

    " split_batch_in_half of an empty batch yields two empty halves.
    zcl_abapgit_ortec_cold_init=>split_batch_in_half(
      EXPORTING it_batch       = VALUE #( )
      IMPORTING et_first_half  = DATA(lt_first)
                et_second_half = DATA(lt_second) ).
    cl_abap_unit_assert=>assert_initial( lt_first ).
    cl_abap_unit_assert=>assert_initial( lt_second ).

    " verify_batch_objects of an empty batch is a no-op.
    zcl_abapgit_ortec_cold_init=>verify_batch_objects( iv_repo_key = mc_repo it_batch = VALUE #( ) ).

    " calculate_next_batch_size: non-positive current size restarts at the initial size.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_cold_init=>calculate_next_batch_size(
              iv_current_rows = 0 iv_response_bytes = 10 iv_split_used = abap_false )
      exp = zcl_abapgit_ortec_cold_init=>c_batch_rows_initial ).
  ENDMETHOD.

  METHOD cleanup_store.
    " The git cache tables are test doubles (emptied in SETUP); only the
    " store's session read cache has to be dropped.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD build_objects.
    DATA lt_nodes  TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node   LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA ls_object LIKE LINE OF mt_objects.

    CLEAR mt_objects.

    ls_object-type  = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-data  = zcl_abapgit_convert=>string_to_xstring_utf8( 'cold http blob one' ).
    ls_object-sha1  = zcl_abapgit_hash=>sha1_blob( ls_object-data ).
    ls_object-index = 1.
    mv_blob1 = ls_object-sha1.
    APPEND ls_object TO mt_objects.

    ls_object-data  = zcl_abapgit_convert=>string_to_xstring_utf8( 'cold http blob two' ).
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
    ls_commit-body      = 'cold init http double'.
    ls_object-type  = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-data  = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    ls_object-sha1  = zcl_abapgit_hash=>sha1_commit( ls_object-data ).
    ls_object-index = 4.
    mv_commit = ls_object-sha1.
    APPEND ls_object TO mt_objects.
  ENDMETHOD.

  METHOD objects_of_type.
    LOOP AT mt_objects INTO DATA(ls_object) WHERE type = iv_type.
      IF iv_sha1 IS INITIAL OR iv_sha1 = ls_object-sha1.
        APPEND ls_object TO rt_objects.
      ENDIF.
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

  METHOD graph_persists_and_certifies.
    DATA lt_graph TYPE zif_abapgit_definitions=>ty_objects_tt.

    APPEND LINES OF objects_of_type( zif_abapgit_git_definitions=>c_type-tree ) TO lt_graph.
    APPEND LINES OF objects_of_type( zif_abapgit_git_definitions=>c_type-commit ) TO lt_graph.
    APPEND pack_of( lt_graph ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_cold_init=>acquire_blobless_graph(
      EXPORTING
        iv_url            = mc_url
        iv_repo_key       = mc_repo
        iv_tip_commit     = mv_commit
      IMPORTING
        et_tip_blob_sha1s = DATA(lt_blobs) ).

    SORT lt_blobs.
    DATA(lt_expected) = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( mv_blob1 ) ( mv_blob2 ) ).
    SORT lt_expected.
    cl_abap_unit_assert=>assert_equals( act = lt_blobs exp = lt_expected ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_tree ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob1 ) ).

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state( iv_repo_key = mc_repo iv_commit = mv_commit ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_state-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-graph_complete ).

    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 1 ) CS 'filter blob:none' ) ).
  ENDMETHOD.

  METHOD graph_without_pack_raises.
    APPEND flush_only( ) TO mo_client->mt_responses.

    TRY.
        zcl_abapgit_ortec_cold_init=>acquire_blobless_graph(
          iv_url        = mc_url
          iv_repo_key   = mc_repo
          iv_tip_commit = mv_commit ).
        cl_abap_unit_assert=>fail( 'An empty response must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'returned no pack data' ) ).
    ENDTRY.

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state( iv_repo_key = mc_repo iv_commit = mv_commit ).
    cl_abap_unit_assert=>assert_differs(
      act = ls_state-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-graph_complete ).
  ENDMETHOD.

  METHOD graph_http_error_wrapped.
    " No response queued: the transport error is wrapped, keeping the cause.
    TRY.
        zcl_abapgit_ortec_cold_init=>acquire_blobless_graph(
          iv_url        = mc_url
          iv_repo_key   = mc_repo
          iv_tip_commit = mv_commit ).
        cl_abap_unit_assert=>fail( 'A transport error must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'Cold-init blobless fetch' ) ).
        cl_abap_unit_assert=>assert_bound( lx_error->previous ).
    ENDTRY.
  ENDMETHOD.

  METHOD graph_auth_passes_through.
    mo_client->mv_raise_auth = abap_true.
    TRY.
        zcl_abapgit_ortec_cold_init=>acquire_blobless_graph(
          iv_url        = mc_url
          iv_repo_key   = mc_repo
          iv_tip_commit = mv_commit ).
        cl_abap_unit_assert=>fail( 'Authentication request must pass through' ).
      CATCH cx_root INTO DATA(lx_error).
        assert_auth_reached( lx_error ).
    ENDTRY.
  ENDMETHOD.

  METHOD batches_fetch_missing_blobs.
    APPEND pack_of( objects_of_type( zif_abapgit_git_definitions=>c_type-blob ) ) TO mo_client->mt_responses.

    zcl_abapgit_ortec_cold_init=>materialize_missing_batches(
      iv_url      = mc_url
      iv_repo_key = mc_repo
      it_sha1s    = VALUE #( ( mv_blob1 ) ( mv_blob2 ) ( mv_blob1 ) ) ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob1 ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob2 ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = mo_client->mv_close_count exp = 1 ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 1 ) CS 'allow-reachable-sha1-in-want' ) ).
  ENDMETHOD.

  METHOD batches_oversize_split.
    " First response exceeds the per-batch byte ceiling: the two-want batch
    " is halved and each half is requested separately on the same client.
    DATA lv_big TYPE xstring VALUE '00'.

    WHILE xstrlen( lv_big ) <= zcl_abapgit_ortec_cold_init=>c_max_batch_response_bytes.
      CONCATENATE lv_big lv_big INTO lv_big IN BYTE MODE.
    ENDWHILE.
    APPEND lv_big TO mo_client->mt_responses.
    CLEAR lv_big.
    APPEND pack_of( objects_of_type( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_sha1 = mv_blob1 ) )
      TO mo_client->mt_responses.
    APPEND pack_of( objects_of_type( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_sha1 = mv_blob2 ) )
      TO mo_client->mt_responses.

    zcl_abapgit_ortec_cold_init=>materialize_missing_batches(
      iv_url      = mc_url
      iv_repo_key = mc_repo
      it_sha1s    = VALUE #( ( mv_blob1 ) ( mv_blob2 ) ) ).

    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 3 ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 2 ) CS |want { mv_blob1 }| ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 3 ) CS |want { mv_blob2 }| ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob1 ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = mv_blob2 ) ).
    cl_abap_unit_assert=>assert_equals( act = mo_client->mv_close_count exp = 1 ).
  ENDMETHOD.

  METHOD batches_single_oversize_raises.
    DATA lv_big TYPE xstring VALUE '00'.

    WHILE xstrlen( lv_big ) <= zcl_abapgit_ortec_cold_init=>c_max_batch_response_bytes.
      CONCATENATE lv_big lv_big INTO lv_big IN BYTE MODE.
    ENDWHILE.
    APPEND lv_big TO mo_client->mt_responses.
    CLEAR lv_big.

    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_missing_batches(
          iv_url      = mc_url
          iv_repo_key = mc_repo
          it_sha1s    = VALUE #( ( mv_blob1 ) ) ).
        cl_abap_unit_assert=>fail( 'A single oversized want cannot be split and must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'cannot be split further' ) ).
    ENDTRY.

    " The operation-owned client is closed on failure as well.
    cl_abap_unit_assert=>assert_equals( act = mo_client->mv_close_count exp = 1 ).
  ENDMETHOD.

  METHOD batch_guards.
    DATA lt_too_many TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lo_no_client TYPE REF TO zcl_abapgit_http_client.
    DATA lv_raised TYPE i.

    DO zcl_abapgit_ortec_fetch_req=>c_materialize_batch_max + 1 TIMES.
      APPEND mv_blob1 TO lt_too_many.
    ENDDO.

    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_batch(
          iv_url = mc_url iv_repo_key = mc_repo it_batch = VALUE #( )
          iv_server_caps = mo_client->mv_cdata io_client = mo_client ).
      CATCH zcx_abapgit_ortec_git.
        lv_raised = lv_raised + 1.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_batch(
          iv_url = mc_url iv_repo_key = mc_repo it_batch = lt_too_many
          iv_server_caps = mo_client->mv_cdata io_client = mo_client ).
      CATCH zcx_abapgit_ortec_git.
        lv_raised = lv_raised + 1.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_batch(
          iv_url = mc_url iv_repo_key = mc_repo it_batch = VALUE #( ( mv_blob1 ) )
          iv_server_caps = mo_client->mv_cdata io_client = lo_no_client ).
      CATCH zcx_abapgit_ortec_git.
        lv_raised = lv_raised + 1.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( act = lv_raised exp = 3 ).
    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).
  ENDMETHOD.

  METHOD batch_without_pack_raises.
    APPEND flush_only( ) TO mo_client->mt_responses.
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_batch(
          iv_url = mc_url iv_repo_key = mc_repo it_batch = VALUE #( ( mv_blob1 ) )
          iv_server_caps = mo_client->mv_cdata io_client = mo_client ).
        cl_abap_unit_assert=>fail( 'An empty batch response must raise' ).
      CATCH zcx_abapgit_ortec_git INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true( xsdbool( lx_error->get_text( ) CS 'returned no pack data' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD batch_auth_passes_through.
    mo_client->mv_raise_auth = abap_true.
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_batch(
          iv_url = mc_url iv_repo_key = mc_repo it_batch = VALUE #( ( mv_blob1 ) )
          iv_server_caps = mo_client->mv_cdata io_client = mo_client ).
        cl_abap_unit_assert=>fail( 'Authentication request must pass through' ).
      CATCH cx_root INTO DATA(lx_error).
        assert_auth_reached( lx_error ).
    ENDTRY.
  ENDMETHOD.

  METHOD split_single_entry.
    zcl_abapgit_ortec_cold_init=>split_batch_in_half(
      EXPORTING it_batch       = VALUE #( ( mv_blob1 ) )
      IMPORTING et_first_half  = DATA(lt_first)
                et_second_half = DATA(lt_second) ).
    cl_abap_unit_assert=>assert_equals( act = lt_first exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( mv_blob1 ) ) ).
    cl_abap_unit_assert=>assert_initial( lt_second ).
  ENDMETHOD.

  METHOD snapshot_fetches_and_publishes.
    " Commit + tree + blob one are stored locally; blob two is missing and
    " must be fetched through the double before the snapshot is published.
    LOOP AT mt_objects INTO DATA(ls_object) WHERE sha1 <> mv_blob2.
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = ls_object-sha1
        iv_type     = ls_object-type
        iv_data     = ls_object-data ).
    ENDLOOP.
    " Documented precondition: the tip is already GRAPH_COMPLETE.
    DATA(lv_attempt) = zcl_abapgit_ortec_mat_state=>begin_attempt( iv_repo_key = mc_repo iv_commit = mv_commit ).
    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
      iv_repo_key = mc_repo iv_commit = mv_commit iv_attempt_id = lv_attempt ).
    COMMIT WORK.
    APPEND pack_of( objects_of_type( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_sha1 = mv_blob2 ) )
      TO mo_client->mt_responses.

    zcl_abapgit_ortec_cold_init=>materialize_tip_snapshot(
      iv_url         = mc_url
      iv_repo_key    = mc_repo
      iv_branch_name = mc_branch
      iv_tip_commit  = mv_commit ).

    cl_abap_unit_assert=>assert_equals( act = lines( mo_client->mt_requests ) exp = 1 ).
    cl_abap_unit_assert=>assert_true( xsdbool( request_text( 1 ) CS |want { mv_blob2 }| ) ).
    cl_abap_unit_assert=>assert_false( xsdbool( request_text( 1 ) CS |want { mv_blob1 }| ) ).

    DATA(ls_state) = zcl_abapgit_ortec_mat_state=>get_state( iv_repo_key = mc_repo iv_commit = mv_commit ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_state-hist_level
      exp = zcl_abapgit_ortec_mat_state=>cs_hist_level-full_complete ).
    cl_abap_unit_assert=>assert_equals(
      act = ls_state-snap_state
      exp = zcl_abapgit_ortec_mat_state=>cs_snap_state-complete ).
  ENDMETHOD.

  METHOD snapshot_guards.
    DATA lv_raised TYPE i.

    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_tip_snapshot(
          iv_url = mc_url iv_repo_key = '' iv_branch_name = mc_branch iv_tip_commit = mv_commit ).
      CATCH zcx_abapgit_ortec_git.
        lv_raised = lv_raised + 1.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_tip_snapshot(
          iv_url = mc_url iv_repo_key = mc_repo iv_branch_name = '' iv_tip_commit = mv_commit ).
      CATCH zcx_abapgit_ortec_git.
        lv_raised = lv_raised + 1.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_cold_init=>materialize_tip_snapshot(
          iv_url = mc_url iv_repo_key = mc_repo iv_branch_name = mc_branch iv_tip_commit = '' ).
      CATCH zcx_abapgit_ortec_git.
        lv_raised = lv_raised + 1.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( act = lv_raised exp = 3 ).
    cl_abap_unit_assert=>assert_initial( mo_client->mt_requests ).
  ENDMETHOD.
ENDCLASS.
