CLASS ltcl_obj_index_cov DEFINITION DEFERRED.
CLASS ltcl_obj_index_r2 DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_obj_index DEFINITION LOCAL FRIENDS ltcl_obj_index ltcl_obj_index_cov ltcl_obj_index_r2.

CLASS ltcl_obj_index DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_OBJIDX'.
    "! ABAP SQL test doubles: all ZAOG reads and writes go to the doubles, never to the live DB
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS marker_required_for_ready FOR TESTING RAISING cx_static_check.

    " Package E E1-TEST (design doc §1, INV-E1-T-1/2): CONFIRMED_CURRENT
    " regression coverage - no defect found, these pin the existing correct
    " behavior of the commit-scoped index and its readiness marker.
    METHODS build_commit
      IMPORTING
                iv_filename          TYPE string
                iv_content           TYPE xstring
      RETURNING VALUE(rv_commit_sha) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   zcx_abapgit_exception
                zcx_abapgit_ortec_git.

    METHODS index_no_cross_commit_leak FOR TESTING RAISING cx_static_check.
    METHODS ready_rejects_other_commit FOR TESTING RAISING cx_static_check.
    METHODS ready_accepts_exact_commit FOR TESTING RAISING cx_static_check.
    METHODS index_chunk_boundary_ok    FOR TESTING RAISING cx_static_check.

    " E1-PERF-A (design doc §2, run-brief test matrix; revised to the
    " 30000-row batch size). build_bulk_commit is a dedicated fixture
    " helper (kept separate from build_commit/index_chunk_boundary_ok to
    " avoid touching already-validated checkpoint-1 test code).
    "
    " KNOWN, DOCUMENTED LOCAL COVERAGE LIMITATION: the active chunk
    " boundary is now 30000 rows. Building 30000+ complete Git objects in
    " an ABAP Unit DURATION SHORT test is not appropriate (excessive
    " runtime cost for no correctness benefit over the proven chunking
    " ALGORITHM). The named constant is PRIVATE with no LOCAL FRIENDS
    " declared, so it is also not legally pinnable from these tests
    " without a scope-exceeding production change. Local tests below
    " therefore prove bulk multi-row correctness on the single
    " final-flush path (below the active boundary) plus the unchanged
    " zero-row path; the actual in-loop multi-chunk flush behavior AT
    " 30000 rows is verified only via the owner's live IT8 SAT/SQL
    " measurement (ACTUAL_MODIFY_PACKAGE_COUNT), not locally.
    METHODS build_bulk_commit
      IMPORTING
        iv_file_count TYPE i
      EXPORTING
        ev_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1
        et_filter     TYPE zif_abapgit_definitions=>ty_tadir_tt
      RAISING
        zcx_abapgit_exception
        zcx_abapgit_ortec_git.

    METHODS index_bulk_rows_preserved FOR TESTING RAISING cx_static_check.
    METHODS index_empty_no_match      FOR TESTING RAISING cx_static_check.

    " AR-1-01/AR-2-01 (design doc §3.0/§3.0b/§9 Slice 1b/1d): positive-row
    " and readiness-marker context isolation regression coverage.
    METHODS ready_rejects_other_context   FOR TESTING RAISING cx_static_check.
    METHODS select_rows_ignores_other_ctx FOR TESTING RAISING cx_static_check.
    METHODS blank_legacy_ctx_never_ready FOR TESTING RAISING cx_static_check.
    METHODS partial_rows_context_disjoint     FOR TESTING RAISING cx_static_check.
    METHODS partial_rows_chunk_boundary FOR TESTING RAISING cx_static_check.

    " OBJ-PERF-IMPL-B (design doc §11 step 3 sub-steps 1-2, Slice 2):
    " ensure_filtered_coverage warm-fast-path/fallback regression coverage.
    METHODS warm_coverage_skips_rewalk FOR TESTING RAISING cx_static_check.
    METHODS cov_rebuild_when_incomplete FOR TESTING RAISING cx_static_check.

    " OBJ-PERF-IMPL-C (design doc §11 step 4, §4.1, §5, §13 W4/W5/W6/W8,
    " Slice 3): walk_filtered/invalidate_commit_index/backoff/current-remote
    " regression coverage. LOCAL FRIENDS above grants access to these two
    " PRIVATE class methods for direct testing.
    METHODS walk_writes_requested_objs FOR TESTING RAISING cx_static_check.
    METHODS walk_never_sets_ready_mark FOR TESTING RAISING cx_static_check.
    METHODS walk_is_idempotent_on_overlap FOR TESTING RAISING cx_static_check.
    METHODS walk_uses_context_hash_key FOR TESTING RAISING cx_static_check.
    METHODS walk_keeps_context_rows FOR TESTING RAISING cx_static_check.
    METHODS purge_removes_all_index_tables FOR TESTING RAISING cx_static_check.
    METHODS missing_tree_writes_m_row FOR TESTING RAISING cx_static_check.
    METHODS repeat_backoff_skips_walk FOR TESTING RAISING cx_static_check.
    METHODS repeat_backoff_retries_walk FOR TESTING RAISING cx_static_check.
    METHODS remote_missing_current_remote FOR TESTING RAISING cx_static_check.
    METHODS remote_missing_default_remote FOR TESTING RAISING cx_static_check.
    METHODS select_rows_chunk_boundary FOR TESTING RAISING cx_static_check.

    METHODS build_commit_two_objects
      RETURNING VALUE(rv_commit_sha) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   zcx_abapgit_exception
                zcx_abapgit_ortec_git.
ENDCLASS.
CLASS ltcl_obj_index IMPLEMENTATION.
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
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.
  METHOD marker_required_for_ready.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_src_tree_data TYPE xstring.
    DATA lv_src_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_root_tree_data TYPE xstring.
    DATA lv_root_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lo_dot TYPE REF TO zcl_abapgit_dot_abapgit.
    DATA lv_context TYPE zif_abapgit_git_definitions=>ty_sha1.

    " Build a minimal commit -> /src/ tree -> zprogram.prog.abap blob graph,
    " matching the exact filename/path convention already proven by
    " zcl_abapgit_filename_logic's own unit tests (PROG/ZPROGRAM at /src/).
    lv_blob_data = '48656C6C6F'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'zprogram.prog.abap'.
    ls_node-sha1  = lv_blob_sha.
    CLEAR lt_nodes.
    APPEND ls_node TO lt_nodes.
    lv_src_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_src_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_src_tree_data ).

    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'src'.
    ls_node-sha1  = lv_src_tree_sha.
    CLEAR lt_nodes.
    APPEND ls_node TO lt_nodes.
    lv_root_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_root_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_root_tree_data ).

    ls_commit-tree = lv_root_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_commit_sha
      iv_type = zif_abapgit_git_definitions=>c_type-commit iv_data = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_root_tree_sha
      iv_type = zif_abapgit_git_definitions=>c_type-tree iv_data = lv_root_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_src_tree_sha
      iv_type = zif_abapgit_git_definitions=>c_type-tree iv_data = lv_src_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_blob_sha
      iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = lv_blob_data ).

    lo_dot = zcl_abapgit_dot_abapgit=>build_default( ).
    lv_context = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    " First build: proves the index is built correctly and (per the fix) the
    " completion marker is written even though rows were found - previously
    " the marker was only written when the walk found ZERO relevant rows.
    " Slice 3 routes get_files_for_filter through the cheaper walk_filtered
    " path for an uncovered filter, so rebuild_index (LOCAL FRIENDS-
    " accessible) is called directly to exercise its own, unchanged
    " COMPLETE-mode marker invariant.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_context ).

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>select_rows_for_filter(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = 1
      msg = 'The filtered PROG/ZPROGRAM file must be resolved' ).
    cl_abap_unit_assert=>assert_equals( act = lt_rows[ 1 ]-file_path exp = '/src/'
      msg = 'File must be resolved from the freshly-built index' ).

    SELECT SINGLE path_hash FROM zaog_obj_index INTO @DATA(lv_marker_hash)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha
        AND obj_type = '$IDX' AND obj_name = '__READY__' AND idx_status = 'R'.
    cl_abap_unit_assert=>assert_true(
      act = xsdbool( lv_marker_hash IS NOT INITIAL )
      msg = 'The completion marker must be written even when rows were found' ).

    " Simulate an index left behind by a rebuild interrupted AFTER this row
    " was written but BEFORE the completion marker: drop the marker and
    " corrupt the row's path so a stale reuse becomes observable.
    UPDATE zaog_obj_index SET file_path = '/WRONG/'
      WHERE repo_key = mc_repo AND commit_sha1 = lv_commit_sha
        AND obj_type = 'PROG' AND obj_name = 'ZPROGRAM'.
    DELETE FROM zaog_obj_index
      WHERE repo_key = mc_repo AND commit_sha1 = lv_commit_sha
        AND obj_type = '$IDX' AND obj_name = '__READY__'.

    zcl_abapgit_ortec_obj_index=>ensure_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_context ).

    DATA(lt_rows_2) = zcl_abapgit_ortec_obj_index=>select_rows_for_filter(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows_2 ) exp = 1
      msg = 'The filtered file must still be resolved after self-heal' ).
    cl_abap_unit_assert=>assert_equals( act = lt_rows_2[ 1 ]-file_path exp = '/src/'
      msg = 'STRICT mode must detect the missing marker and rebuild from ' &&
            'the real stored objects instead of trusting the stale row' ).
  ENDMETHOD.

  METHOD build_commit.
    " Shared fixture builder for E1-TEST: commit -> /src/ tree -> single
    " zprogram.prog.abap blob (PROG/ZPROGRAM naming convention), matching
    " marker_required_for_ready's own proven graph shape.
    DATA lt_nodes           TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node            LIKE LINE OF lt_nodes.
    DATA ls_commit          TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_blob_sha        TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_src_tree_data   TYPE xstring.
    DATA lv_src_tree_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_root_tree_data  TYPE xstring.
    DATA lv_root_tree_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data     TYPE xstring.

    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( iv_content ).

    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = iv_filename.
    ls_node-sha1  = lv_blob_sha.
    CLEAR lt_nodes.
    APPEND ls_node TO lt_nodes.
    lv_src_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_src_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_src_tree_data ).

    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'src'.
    ls_node-sha1  = lv_src_tree_sha.
    CLEAR lt_nodes.
    APPEND ls_node TO lt_nodes.
    lv_root_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_root_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_root_tree_data ).

    ls_commit-tree = lv_root_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    " Vary the commit body by content sha1 so two commits with the same
    " tree shape but different blob content never collide on commit sha1.
    ls_commit-body = |test { lv_blob_sha }|.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    rv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = rv_commit_sha
      iv_type = zif_abapgit_git_definitions=>c_type-commit iv_data = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_root_tree_sha
      iv_type = zif_abapgit_git_definitions=>c_type-tree iv_data = lv_root_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_src_tree_sha
      iv_type = zif_abapgit_git_definitions=>c_type-tree iv_data = lv_src_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_blob_sha
      iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = iv_content ).
  ENDMETHOD.

  METHOD index_no_cross_commit_leak.
    " E1-T-01 (design §1, INV-E1-T-1): rebuild_index's composite key already
    " includes commit_sha1 by design - this proves the RUNTIME behavior
    " actually respects it: building the index for a SECOND, different
    " commit under the SAME repo key must not corrupt or leak into the
    " FIRST commit's already-built index.
    DATA(lv_commit_1) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lv_commit_2) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '576F726C64' ).

    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lo_filter) = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) ) ).

    DATA(lt_files_1) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_1
      ii_obj_filter = lo_filter
      io_dot        = lo_dot
      iv_devclass   = '$PACK' ).
    DATA(lt_files_2) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_2
      ii_obj_filter = lo_filter
      io_dot        = lo_dot
      iv_devclass   = '$PACK' ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files_1 ) exp = 1
      msg = 'Commit 1 must resolve its own file' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_files_2 ) exp = 1
      msg = 'Commit 2 must resolve its own file' ).
    cl_abap_unit_assert=>assert_differs(
      act = lt_files_2[ 1 ]-sha1
      exp = lt_files_1[ 1 ]-sha1
      msg = 'The second commit''s index must resolve its OWN blob sha1, not the first commit''s' ).

    " Re-querying the FIRST commit again after the second commit's index
    " was built must still return the first commit's own (unchanged)
    " content - no cross-commit corruption of the persistent index rows.
    DATA(lt_files_1_again) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_1
      ii_obj_filter = lo_filter
      io_dot        = lo_dot
      iv_devclass   = '$PACK' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_files_1_again ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_files_1_again[ 1 ]-sha1
      exp = lt_files_1[ 1 ]-sha1
      msg = 'Commit 1''s content must be unaffected by commit 2''s later index build' ).

    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_1
        AND obj_type = 'PROG' AND obj_name = 'ZPROGRAM'.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1
      msg = 'Building the index for a second commit must not duplicate or ' &&
            'corrupt the first commit''s own index rows' ).
  ENDMETHOD.

  METHOD ready_rejects_other_commit.
    " E1-T-02 (design §1, INV-E1-T-2): is_index_ready must not report ready
    " for a commit that was never indexed, even when its repo_key's OTHER
    " commit is fully built and ready.
    DATA(lv_commit_1) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_ctx_ready_1) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    " Slice 3 routes an uncovered get_files_for_filter request through
    " walk_filtered instead of a COMPLETE-mode rebuild - call rebuild_index
    " directly so the "sanity" baseline below is genuinely COMPLETE-ready.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_1 io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_ctx_ready_1 ).

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_1 iv_context_hash = lv_ctx_ready_1 )
      msg = 'Sanity: the built commit must be ready' ).

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo
        iv_commit   = '9999999999999999999999999999999999999999'
        iv_context_hash = lv_ctx_ready_1 )
      msg = 'is_index_ready must not report ready for a commit that was ' &&
            'never indexed, even though its repo_key''s OTHER commit is ' &&
            'fully built' ).
  ENDMETHOD.

  METHOD ready_accepts_exact_commit.
    " E1-T-03 (design §1, INV-E1-T-2): after building TWO different commits'
    " indices under the same repo key, is_index_ready for EACH exact commit
    " must independently return true (proving exactness, not merely "the
    " only one built is ready").
    DATA(lv_commit_1) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lv_commit_2) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '576F726C64' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_ctx_ready_2) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    " Slice 3 routes an uncovered get_files_for_filter request through
    " walk_filtered instead of a COMPLETE-mode rebuild - call rebuild_index
    " directly so both commits are genuinely COMPLETE-ready below.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_1 io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_ctx_ready_2 ).
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_2 io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_ctx_ready_2 ).

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_1 iv_context_hash = lv_ctx_ready_2 )
      msg = 'Commit 1''s own exact index must be reported ready' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_2 iv_context_hash = lv_ctx_ready_2 )
      msg = 'Commit 2''s own exact index must ALSO be reported ready, independently of commit 1' ).
  ENDMETHOD.

  METHOD index_chunk_boundary_ok.
    " E1-T-04 (design §1, §10 outcome-preservation row "E1 correctness"):
    " rebuild_index's bulk MODIFY chunks at a named constant
    " (c_index_write_chunk_size, currently 30000 after the E1-PERF-A
    " revision). This fixture deliberately does NOT hardcode that literal
    " anywhere, so it stays valid across future E1-PERF batch-size
    " changes. NOTE: at the current 30000-row batch size this fixture's
    " 1200 rows no longer cross the active in-loop chunk boundary (it now
    " only exercises the single final-flush path) - it is retained as
    " generic multi-row/marker regression coverage, not as boundary
    " coverage; see index_bulk_rows_preserved's comment for why the
    " active boundary is not locally crossable.
    CONSTANTS lc_file_count TYPE i VALUE 1200.

    DATA lt_nodes          TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node           LIKE LINE OF lt_nodes.
    DATA lt_objects        TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object         LIKE LINE OF lt_objects.
    DATA lt_filter         TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA ls_filter         LIKE LINE OF lt_filter.
    DATA ls_commit         TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_src_tree_data  TYPE xstring.
    DATA lv_src_tree_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_root_tree_data TYPE xstring.
    DATA lv_root_tree_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data    TYPE xstring.
    DATA lv_commit_sha     TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_name           TYPE string.
    DATA lv_obj_name       TYPE string.
    DATA lv_blob_data      TYPE xstring.
    DATA lv_blob_sha       TYPE zif_abapgit_git_definitions=>ty_sha1.

    DO lc_file_count TIMES.
      lv_name     = |zprogram{ sy-index WIDTH = 4 ALIGN = RIGHT PAD = '0' }|.
      lv_obj_name = |ZPROGRAM{ sy-index WIDTH = 4 ALIGN = RIGHT PAD = '0' }|.
      lv_blob_data = zcl_abapgit_convert=>string_to_xstring_utf8( |content { sy-index }| ).
      lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

      CLEAR ls_object.
      ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
      ls_object-sha1 = lv_blob_sha.
      ls_object-data = lv_blob_data.
      APPEND ls_object TO lt_objects.

      CLEAR ls_node.
      ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
      ls_node-name  = |{ lv_name }.prog.abap|.
      ls_node-sha1  = lv_blob_sha.
      APPEND ls_node TO lt_nodes.

      CLEAR ls_filter.
      ls_filter-object   = 'PROG'.
      ls_filter-obj_name = lv_obj_name.
      APPEND ls_filter TO lt_filter.
    ENDDO.

    lv_src_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_src_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_src_tree_data ).

    CLEAR lt_nodes.
    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'src'.
    ls_node-sha1  = lv_src_tree_sha.
    APPEND ls_node TO lt_nodes.
    lv_root_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_root_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_root_tree_data ).

    ls_commit-tree = lv_root_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'chunk boundary test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    CLEAR ls_object.
    ls_object-type = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-sha1 = lv_commit_sha.
    ls_object-data = lv_commit_data.
    APPEND ls_object TO lt_objects.

    ls_object-type = zif_abapgit_git_definitions=>c_type-tree.
    ls_object-sha1 = lv_root_tree_sha.
    ls_object-data = lv_root_tree_data.
    APPEND ls_object TO lt_objects.

    ls_object-sha1 = lv_src_tree_sha.
    ls_object-data = lv_src_tree_data.
    APPEND ls_object TO lt_objects.

    " Bulk-store all 1200 blobs + tree/commit objects in one call, per the
    " project's own documented per-row-DB-loop performance lesson (never
    " loop store_object for a large fixture).
    zcl_abapgit_ortec_obj_store=>store_objects( iv_repo_key = mc_repo it_objects = lt_objects ).

    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    " Slice 3 routes get_files_for_filter through walk_filtered for an
    " uncovered filter - call rebuild_index directly to exercise its own
    " bulk-chunked write + unconditional marker invariant.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_context ).

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>select_rows_for_filter(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      it_filter       = lt_filter
      iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_rows )
      exp = lc_file_count
      msg = 'All files must be indexed across the chunk boundary, not just the first chunk' ).

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha
        iv_context_hash = lv_context )
      msg = 'Completion marker must be written after a multi-chunk rebuild' ).
  ENDMETHOD.

  METHOD build_bulk_commit.
    " Shared fixture for E1-PERF-A boundary tests: iv_file_count files under
    " /src/, each independently PROG/ZBULKnnnnnn-mapped, bulk-stored in one
    " store_objects call (never a per-row DB loop), per the project's own
    " documented per-row-DB-loop performance lesson.
    DATA lt_nodes          TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node           LIKE LINE OF lt_nodes.
    DATA lt_objects        TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object         LIKE LINE OF lt_objects.
    DATA ls_filter         LIKE LINE OF et_filter.
    DATA ls_commit         TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_src_tree_data  TYPE xstring.
    DATA lv_src_tree_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_root_tree_data TYPE xstring.
    DATA lv_root_tree_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data    TYPE xstring.
    DATA lv_name           TYPE string.
    DATA lv_obj_name       TYPE string.
    DATA lv_blob_data      TYPE xstring.
    DATA lv_blob_sha       TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_index          TYPE i.

    CLEAR et_filter.
    CLEAR lt_nodes.
    CLEAR lt_objects.

    DO iv_file_count TIMES.
      lv_index    = sy-index.
      lv_name     = |zbulk{ lv_index WIDTH = 6 ALIGN = RIGHT PAD = '0' }|.
      lv_obj_name = |ZBULK{ lv_index WIDTH = 6 ALIGN = RIGHT PAD = '0' }|.
      lv_blob_data = zcl_abapgit_convert=>string_to_xstring_utf8( |content { lv_index }| ).
      lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

      CLEAR ls_object.
      ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
      ls_object-sha1 = lv_blob_sha.
      ls_object-data = lv_blob_data.
      APPEND ls_object TO lt_objects.

      CLEAR ls_node.
      ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
      ls_node-name  = |{ lv_name }.prog.abap|.
      ls_node-sha1  = lv_blob_sha.
      APPEND ls_node TO lt_nodes.

      CLEAR ls_filter.
      ls_filter-object   = 'PROG'.
      ls_filter-obj_name = lv_obj_name.
      APPEND ls_filter TO et_filter.
    ENDDO.

    lv_src_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_src_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_src_tree_data ).

    CLEAR lt_nodes.
    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'src'.
    ls_node-sha1  = lv_src_tree_sha.
    APPEND ls_node TO lt_nodes.
    lv_root_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_root_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_root_tree_data ).

    ls_commit-tree = lv_root_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = |bulk { iv_file_count }|.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    ev_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    CLEAR ls_object.
    ls_object-type = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-sha1 = ev_commit_sha.
    ls_object-data = lv_commit_data.
    APPEND ls_object TO lt_objects.

    ls_object-type = zif_abapgit_git_definitions=>c_type-tree.
    ls_object-sha1 = lv_root_tree_sha.
    ls_object-data = lv_root_tree_data.
    APPEND ls_object TO lt_objects.

    ls_object-sha1 = lv_src_tree_sha.
    ls_object-data = lv_src_tree_data.
    APPEND ls_object TO lt_objects.

    zcl_abapgit_ortec_obj_store=>store_objects( iv_repo_key = mc_repo it_objects = lt_objects ).
  ENDMETHOD.

  METHOD index_bulk_rows_preserved.
    " E1-PERF-A (revised to 30000): proves bulk multi-row correctness on
    " the single final-flush path (5000 rows, well below the active
    " 30000-row in-loop chunk boundary - see the class-local coverage
    " limitation comment above build_bulk_commit for why the boundary
    " itself is not locally crossable). All rows must survive, the
    " completion marker must be written, and no row may be duplicated or
    " dropped.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_filter TYPE zif_abapgit_definitions=>ty_tadir_tt.

    build_bulk_commit(
      EXPORTING iv_file_count = 5000
      IMPORTING ev_commit_sha = lv_commit_sha et_filter = lt_filter ).

    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    " Slice 3 routes get_files_for_filter through walk_filtered for an
    " uncovered filter - call rebuild_index directly to exercise its own
    " bulk-chunked write + unconditional marker invariant at 5000 rows.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_context ).

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>select_rows_for_filter(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      it_filter       = lt_filter
      iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = 5000
      msg = 'All bulk rows below the active chunk boundary must survive via the final flush' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha
        iv_context_hash = lv_context )
      msg = 'Completion marker must be written when the walk never crosses the in-loop chunk check' ).

    SELECT COUNT(*) FROM zaog_obj_index INTO @DATA(lv_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha AND obj_type = 'PROG'.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 5000
      msg = 'The final flush must not duplicate or drop any bulk row' ).
  ENDMETHOD.

  METHOD index_empty_no_match.
    " E1-PERF-A: the zero-relevant-rows path must remain correct at the
    " active chunk size - lt_rows never reaches the in-loop chunk check nor
    " the final "IF lt_rows IS NOT INITIAL" flush, yet the completion marker
    " must still be written unconditionally (see rebuild_index's own
    " comment on this exact invariant). A filename with no "." segment
    " (e.g. "readme") maps to an empty obj_type via file_to_object, which
    " rebuild_index skips via its own "obj_type IS INITIAL ... CONTINUE"
    " guard - a real, reachable zero-relevant-rows case (rebuild_index has
    " no filter parameter of its own; ALL resolvable objects in the tree
    " are indexed, so this is not merely a filter mismatch).
    DATA lt_nodes          TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node           LIKE LINE OF lt_nodes.
    DATA lt_objects        TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object         LIKE LINE OF lt_objects.
    DATA ls_commit         TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_root_tree_data TYPE xstring.
    DATA lv_root_tree_sha  TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data    TYPE xstring.
    DATA lv_commit_sha     TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_blob_data      TYPE xstring.
    DATA lv_blob_sha       TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_blob_data = zcl_abapgit_convert=>string_to_xstring_utf8( 'not abap' ).
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    CLEAR ls_object.
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-sha1 = lv_blob_sha.
    ls_object-data = lv_blob_data.
    APPEND ls_object TO lt_objects.

    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'readme'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.
    lv_root_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_root_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_root_tree_data ).

    ls_commit-tree = lv_root_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'empty no match'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    CLEAR ls_object.
    ls_object-type = zif_abapgit_git_definitions=>c_type-commit.
    ls_object-sha1 = lv_commit_sha.
    ls_object-data = lv_commit_data.
    APPEND ls_object TO lt_objects.

    ls_object-type = zif_abapgit_git_definitions=>c_type-tree.
    ls_object-sha1 = lv_root_tree_sha.
    ls_object-data = lv_root_tree_data.
    APPEND ls_object TO lt_objects.

    zcl_abapgit_ortec_obj_store=>store_objects( iv_repo_key = mc_repo it_objects = lt_objects ).

    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).

    " Slice 3 routes an uncovered get_files_for_filter request through the
    " cheaper walk_filtered path instead of a COMPLETE-mode rebuild_index,
    " so this scenario no longer exercises rebuild_index indirectly - call
    " it directly (LOCAL FRIENDS-accessible) to verify its own, unchanged
    " unconditional-marker-write invariant.
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      io_dot          = lo_dot
      iv_devclass     = '$PACK'
      iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha
        iv_context_hash = lv_context )
      msg = 'The completion marker must be written even when zero rows were found - ' &&
            'the final flush check must not gate the unconditional marker write' ).
  ENDMETHOD.

  METHOD ready_rejects_other_context.
    " AR-1-01/AR-2-01: a commit indexed under context A must not be
    " reported ready under a different context B - is_index_ready's own
    " marker predicate must bind iv_context_hash, never trust "any row
    " exists" independent of context.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context_a) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).
    DATA(lv_context_b) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = 'ZOTHERPACK' io_dot = lo_dot ).

    " Slice 3 routes an uncovered get_files_for_filter request through
    " walk_filtered instead of a COMPLETE-mode rebuild - call rebuild_index
    " directly so the "sanity" baseline below is genuinely COMPLETE-ready.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_context_a ).

    cl_abap_unit_assert=>assert_differs( act = lv_context_b exp = lv_context_a
      msg = 'Sanity: a different devclass must produce a different context hash' ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_context_a )
      msg = 'Sanity: ready under the context it was actually built with' ).
    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_context_b )
      msg = 'is_index_ready must not report ready for the same commit under a ' &&
            'different resolution context - the marker predicate must bind context_hash' ).
  ENDMETHOD.

  METHOD select_rows_ignores_other_ctx.
    " AR-1-01/AR-2-01: ZAOG_OBJ_INDEX carries CONTEXT_HASH as a non-key
    " column safely ONLY because rebuild_index always purges the whole
    " commit before rewriting under a new context (design doc §3.0
    " closure). This proves that runtime guarantee end-to-end: once a
    " context change forces a rebuild, the OLD context can never again be
    " reported ready (its rows/marker no longer exist), so a caller can
    " never read a stale cross-context row via get_files_for_filter.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lo_filter) = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) ) ).

    DATA(lt_files_a) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      ii_obj_filter = lo_filter
      io_dot        = lo_dot
      iv_devclass   = '$PACK' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_files_a ) exp = 1
      msg = 'Sanity: context A must resolve the file' ).

    DATA(lv_context_a) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    " Force a rebuild under a DIFFERENT context (different devclass) for
    " the SAME commit - is_index_ready(context B) is false, so
    " get_files_for_filter must purge and re-walk under context B.
    DATA(lt_files_b) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      ii_obj_filter = lo_filter
      io_dot        = lo_dot
      iv_devclass   = 'ZOTHERPACK' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_files_b ) exp = 1
      msg = 'Context B must independently resolve the same file after its own rebuild' ).

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_context_a )
      msg = 'After a context-B rebuild purged the whole commit, context A''s own ' &&
            'marker/rows must be gone - a later context-A request must re-walk, ' &&
            'never silently reuse a row left behind by a different context' ).
  ENDMETHOD.

  METHOD blank_legacy_ctx_never_ready.
    " AR-1-01: a pre-migration row written before CONTEXT_HASH existed
    " (simulated here as a blank/initial context_hash) must never satisfy
    " is_index_ready for a real, non-blank context - it must be treated as
    " "legacy, always rebuild", never as an accidental context match.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).

    " Directly seed a legacy-shaped completion marker row (blank context)
    " without going through rebuild_index, simulating data written before
    " this column existed.
    DATA ls_marker TYPE zaog_obj_index.
    CLEAR ls_marker.
    ls_marker-repo_key    = mc_repo.
    ls_marker-commit_sha1 = lv_commit_sha.
    ls_marker-obj_type    = '$IDX'.
    ls_marker-obj_name    = '__READY__'.
    ls_marker-idx_status  = 'R'.
    " ls_marker-context_hash left blank/initial on purpose.
    MODIFY zaog_obj_index FROM ls_marker.

    DATA(lv_real_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_real_context )
      msg = 'A blank/legacy context_hash marker row must never be treated as ready ' &&
            'for a real, non-blank context - it must force a rebuild instead' ).
  ENDMETHOD.

  METHOD partial_rows_context_disjoint.
    " AR-2-01 direct retest: two ZAOG_OBJ_PIDX rows for the identical
    " (repo, commit, obj_type, obj_name, path_hash) but DIFFERENT
    " context_hash must physically coexist as distinct rows (context_hash
    " is a real KEY field on this table) - neither can overwrite the
    " other, and select_partial_rows_for_filter must return exactly the
    " row matching the caller's own context, never the other one.
    CONSTANTS lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE '1111111111111111111111111111111111111111'.
    CONSTANTS lv_context_a TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA'.
    CONSTANTS lv_context_b TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB'.
    CONSTANTS lv_path_hash TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCC'.

    DATA lt_pidx TYPE STANDARD TABLE OF zaog_obj_pidx WITH DEFAULT KEY.
    DATA ls_pidx TYPE zaog_obj_pidx.

    CLEAR ls_pidx.
    ls_pidx-repo_key     = mc_repo.
    ls_pidx-commit_sha1  = lv_commit_sha.
    ls_pidx-obj_type     = 'PROG'.
    ls_pidx-obj_name     = 'ZPROGRAM'.
    ls_pidx-context_hash = lv_context_a.
    ls_pidx-path_hash    = lv_path_hash.
    ls_pidx-file_path    = '/src/'.
    ls_pidx-file_name    = 'zprogram_a.prog.abap'.
    ls_pidx-idx_status   = 'R'.
    APPEND ls_pidx TO lt_pidx.

    ls_pidx-context_hash = lv_context_b.
    ls_pidx-file_name    = 'zprogram_b.prog.abap'.
    APPEND ls_pidx TO lt_pidx.

    MODIFY zaog_obj_pidx FROM TABLE lt_pidx.

    DATA(lt_filter) = VALUE zif_abapgit_definitions=>ty_tadir_tt( ( object = 'PROG' obj_name = 'ZPROGRAM' ) ).

    DATA(lt_rows_a) = zcl_abapgit_ortec_obj_index=>select_partial_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha
      iv_context_hash = lv_context_a it_filter = lt_filter ).
    DATA(lt_rows_b) = zcl_abapgit_ortec_obj_index=>select_partial_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha
      iv_context_hash = lv_context_b it_filter = lt_filter ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows_a ) exp = 1
      msg = 'Context A must see exactly its own row' ).
    cl_abap_unit_assert=>assert_equals( act = lt_rows_a[ 1 ]-file_name exp = 'zprogram_a.prog.abap'
      msg = 'Context A must never see context B''s file' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows_b ) exp = 1
      msg = 'Context B must see exactly its own row' ).
    cl_abap_unit_assert=>assert_equals( act = lt_rows_b[ 1 ]-file_name exp = 'zprogram_b.prog.abap'
      msg = 'Context B must never see context A''s file' ).

    DELETE FROM zaog_obj_pidx WHERE repo_key = mc_repo AND commit_sha1 = lv_commit_sha.
  ENDMETHOD.

  METHOD partial_rows_chunk_boundary.
    " AR-1-04: select_partial_rows_for_filter must chunk it_filter at
    " zcl_abapgit_ortec_obj_cover=>c_filter_chunk_size (5000) - proves no
    " row is lost/duplicated when the caller-supplied filter set crosses
    " that boundary.
    CONSTANTS lc_file_count TYPE i VALUE 5100.
    CONSTANTS lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE '2222222222222222222222222222222222222222'.
    CONSTANTS lv_context TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'DDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDD'.

    DATA lt_pidx TYPE STANDARD TABLE OF zaog_obj_pidx WITH DEFAULT KEY.
    DATA lt_filter TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA ls_pidx TYPE zaog_obj_pidx.
    DATA ls_filter LIKE LINE OF lt_filter.
    DATA lv_index TYPE i.
    DATA lv_obj_name TYPE string.

    DO lc_file_count TIMES.
      lv_index = sy-index.
      lv_obj_name = |ZBULK{ lv_index WIDTH = 6 ALIGN = RIGHT PAD = '0' }|.

      CLEAR ls_pidx.
      ls_pidx-repo_key     = mc_repo.
      ls_pidx-commit_sha1  = lv_commit_sha.
      ls_pidx-obj_type     = 'PROG'.
      ls_pidx-obj_name     = lv_obj_name.
      ls_pidx-context_hash = lv_context.
      ls_pidx-path_hash    = zcl_abapgit_hash=>sha1_string( lv_obj_name ).
      ls_pidx-file_path    = '/src/'.
      ls_pidx-file_name    = |{ lv_obj_name }.prog.abap|.
      ls_pidx-idx_status   = 'R'.
      APPEND ls_pidx TO lt_pidx.

      CLEAR ls_filter.
      ls_filter-object    = 'PROG'.
      ls_filter-obj_name  = lv_obj_name.
      APPEND ls_filter TO lt_filter.
    ENDDO.

    MODIFY zaog_obj_pidx FROM TABLE lt_pidx.

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>select_partial_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha
      iv_context_hash = lv_context it_filter = lt_filter ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = lc_file_count
      msg = 'All rows must be returned across the c_filter_chunk_size boundary, ' &&
            'not just the first chunk' ).

    DELETE FROM zaog_obj_pidx WHERE repo_key = mc_repo AND commit_sha1 = lv_commit_sha.
  ENDMETHOD.

  METHOD warm_coverage_skips_rewalk.
    " Slice 2 (design §11 step 3.4): once coverage is FOUND for every
    " requested object, get_files_for_filter must serve the file straight
    " from ZAOG_OBJ_PIDX without ever touching ZAOG_OBJ_STORE/rebuild_index
    " - proven here by seeding ONLY the coverage/partial-index rows (no
    " commit/tree/blob object is stored at all) and confirming the file is
    " still returned without any exception, which a real tree walk against
    " a nonexistent commit would otherwise raise.
    CONSTANTS lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '3333333333333333333333333333333333333333'.

    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash(
      iv_devclass = '$PACK' io_dot = lo_dot ).

    DATA ls_cover TYPE zaog_obj_cover.
    CLEAR ls_cover.
    ls_cover-repo_key          = mc_repo.
    ls_cover-commit_sha1       = lv_commit_sha.
    ls_cover-obj_type          = 'PROG'.
    ls_cover-obj_name          = 'ZPROGRAM'.
    ls_cover-context_hash      = lv_context.
    ls_cover-resolution_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found.
    MODIFY zaog_obj_cover FROM ls_cover.

    DATA ls_pidx TYPE zaog_obj_pidx.
    CLEAR ls_pidx.
    ls_pidx-repo_key     = mc_repo.
    ls_pidx-commit_sha1  = lv_commit_sha.
    ls_pidx-obj_type     = 'PROG'.
    ls_pidx-obj_name     = 'ZPROGRAM'.
    ls_pidx-context_hash = lv_context.
    ls_pidx-path_hash    = zcl_abapgit_hash=>sha1_string( '/src/zprogram.prog.abap' ).
    ls_pidx-file_path    = '/src/'.
    ls_pidx-file_name    = 'zprogram.prog.abap'.
    ls_pidx-blob_sha1    = zcl_abapgit_hash=>sha1_blob( '48656C6C6F' ).
    ls_pidx-idx_status   = 'R'.
    MODIFY zaog_obj_pidx FROM ls_pidx.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = ls_pidx-blob_sha1
      iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '48656C6C6F' ).

    DATA(lo_filter) = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) ) ).

    DATA(lt_files) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      ii_obj_filter = lo_filter
      io_dot        = lo_dot
      iv_devclass   = '$PACK' ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files ) exp = 1
      msg = 'A FOUND coverage row must serve the file from ZAOG_OBJ_PIDX without a real walk - ' &&
            'no commit/tree object exists in ZAOG_OBJ_STORE, so any attempted rebuild would raise' ).
    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-filename exp = 'zprogram.prog.abap' ).
    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_context )
      msg = 'The warm-via-coverage path must not write a COMPLETE-mode $IDX/__READY__ marker - ' &&
            'FILTERED-mode coverage never becomes COMPLETE-mode readiness' ).

    DELETE FROM zaog_obj_cover WHERE repo_key = mc_repo AND commit_sha1 = lv_commit_sha.
    DELETE FROM zaog_obj_pidx WHERE repo_key = mc_repo AND commit_sha1 = lv_commit_sha.
  ENDMETHOD.

  METHOD cov_rebuild_when_incomplete.
    " Slice 3 supersedes this scenario's original premise (written when
    " walk_filtered did not exist yet): an uncovered filter now correctly
    " resolves via the cheaper walk_filtered path instead of falling
    " through to a COMPLETE-mode rebuild - is_index_ready must stay FALSE,
    " matching the same invariant warm_coverage_skips_rewalk documents.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lo_filter) = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) ) ).

    " No ZAOG_OBJ_COVER row exists for this (repo, commit, object, context) -
    " coverage is incomplete, so the file must still be resolved, now via
    " the FILTERED-mode walk_filtered path.
    DATA(lt_files) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      ii_obj_filter = lo_filter
      io_dot        = lo_dot
      iv_devclass   = '$PACK' ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files ) exp = 1
      msg = 'Incomplete coverage must still resolve the file via walk_filtered' ).

    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).
    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_context )
      msg = 'The FILTERED-mode walk_filtered path must never write the COMPLETE-mode ' &&
            '$IDX/__READY__ marker' ).
  ENDMETHOD.

  METHOD build_commit_two_objects.
    " Shared fixture for Slice 3 tests needing TWO distinct filter-relevant
    " objects in the same tree (zprogram.prog.abap -> PROG/ZPROGRAM,
    " zother.prog.abap -> PROG/ZOTHER), both under /src/.
    DATA lt_nodes           TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node            LIKE LINE OF lt_nodes.
    DATA ls_commit          TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_blob_sha_1      TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_blob_sha_2      TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_src_tree_data   TYPE xstring.
    DATA lv_src_tree_sha    TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_root_tree_data  TYPE xstring.
    DATA lv_root_tree_sha   TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data     TYPE xstring.

    lv_blob_sha_1 = zcl_abapgit_hash=>sha1_blob( '48656C6C6F' ).
    lv_blob_sha_2 = zcl_abapgit_hash=>sha1_blob( '576F726C64' ).

    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'zprogram.prog.abap'.
    ls_node-sha1  = lv_blob_sha_1.
    APPEND ls_node TO lt_nodes.

    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'zother.prog.abap'.
    ls_node-sha1  = lv_blob_sha_2.
    APPEND ls_node TO lt_nodes.

    lv_src_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_src_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_src_tree_data ).

    CLEAR lt_nodes.
    CLEAR ls_node.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'src'.
    ls_node-sha1  = lv_src_tree_sha.
    APPEND ls_node TO lt_nodes.
    lv_root_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_root_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_root_tree_data ).

    ls_commit-tree = lv_root_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'two objects'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    rv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = rv_commit_sha
      iv_type = zif_abapgit_git_definitions=>c_type-commit iv_data = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_root_tree_sha
      iv_type = zif_abapgit_git_definitions=>c_type-tree iv_data = lv_root_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_src_tree_sha
      iv_type = zif_abapgit_git_definitions=>c_type-tree iv_data = lv_src_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_blob_sha_1
      iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '48656C6C6F' ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo iv_sha1 = lv_blob_sha_2
      iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '576F726C64' ).
  ENDMETHOD.

  METHOD walk_writes_requested_objs.
    " design §11 step 4: a tree leaf's row is appended ONLY IF present in
    " it_filter - ZOTHER must never get a ZAOG_OBJ_PIDX row even though it
    " exists in the same tree, when only ZPROGRAM was requested.
    DATA(lv_commit_sha) = build_commit_two_objects( ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      io_dot          = lo_dot
      iv_devclass     = '$PACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context ).

    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_prog_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha AND obj_name = 'ZPROGRAM'.
    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_other_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha AND obj_name = 'ZOTHER'.

    cl_abap_unit_assert=>assert_equals( act = lv_prog_count exp = 1
      msg = 'The requested object must get exactly one ZAOG_OBJ_PIDX row' ).
    cl_abap_unit_assert=>assert_equals( act = lv_other_count exp = 0
      msg = 'A non-requested object present in the same tree must get zero rows - ' &&
            'walk_filtered must bound writes to it_filter, never the full tree' ).
  ENDMETHOD.

  METHOD walk_never_sets_ready_mark.
    " design §12: FILTERED-mode walk_filtered never writes ZAOG_OBJ_INDEX
    " or its $IDX/__READY__ marker - is_index_ready must stay false.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      io_dot          = lo_dot
      iv_devclass     = '$PACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_context )
      msg = 'walk_filtered must never write the COMPLETE-mode $IDX/__READY__ marker' ).

    SELECT SINGLE @abap_true FROM zaog_obj_index INTO @DATA(lv_exists)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha.
    cl_abap_unit_assert=>assert_initial( act = lv_exists
      msg = 'walk_filtered must never write any ZAOG_OBJ_INDEX row at all' ).
  ENDMETHOD.

  METHOD walk_is_idempotent_on_overlap.
    " design §5/§11 step 4: two overlapping-but-different-filter walks
    " under the same context must be idempotent - ZPROGRAM's row must not
    " be duplicated when a second, wider walk includes it again alongside
    " a new object.
    DATA(lv_commit_sha) = build_commit_two_objects( ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      io_dot          = lo_dot
      iv_devclass     = '$PACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context ).

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      io_dot          = lo_dot
      iv_devclass     = '$PACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) ( object = 'PROG' obj_name = 'ZOTHER' ) )
      iv_context_hash = lv_context ).

    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_prog_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha AND obj_name = 'ZPROGRAM'.
    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_other_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha AND obj_name = 'ZOTHER'.

    cl_abap_unit_assert=>assert_equals( act = lv_prog_count exp = 1
      msg = 'A second overlapping walk must not duplicate the first walk''s row (MODIFY upsert)' ).
    cl_abap_unit_assert=>assert_equals( act = lv_other_count exp = 1
      msg = 'The second walk''s new object must still be resolved' ).
  ENDMETHOD.

  METHOD walk_uses_context_hash_key.
    " AR-2-01 direct write-side retest: two walk_filtered calls under
    " DIFFERENT contexts for the SAME object/path must produce two
    " physically distinct ZAOG_OBJ_PIDX rows, never one overwriting the
    " other (context_hash is a real KEY field on this table).
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context_a) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).
    DATA(lv_context_b) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = 'ZOTHERPACK' io_dot = lo_dot ).

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot iv_devclass = '$PACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context_a ).
    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot iv_devclass = 'ZOTHERPACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context_b ).

    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha AND obj_name = 'ZPROGRAM'.

    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 2
      msg = 'Two different contexts must produce two physically distinct ZAOG_OBJ_PIDX rows' ).
  ENDMETHOD.

  METHOD walk_keeps_context_rows.
    " AR-2-01: after a context-B walk, context A's own earlier row must
    " remain fully intact and readable via select_partial_rows_for_filter.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context_a) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).
    DATA(lv_context_b) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = 'ZOTHERPACK' io_dot = lo_dot ).

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot iv_devclass = '$PACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context_a ).
    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot iv_devclass = 'ZOTHERPACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context_b ).

    DATA(lt_rows_a) = zcl_abapgit_ortec_obj_index=>select_partial_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_context_a
      it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) ) ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows_a ) exp = 1
      msg = 'Context A''s row must survive a later context-B walk for the same object' ).
    cl_abap_unit_assert=>assert_equals( act = lt_rows_a[ 1 ]-context_hash exp = lv_context_a ).
  ENDMETHOD.

  METHOD purge_removes_all_index_tables.
    " AR-1-02/AR-2-01 direct retest: invalidate_commit_index must purge
    " ZAOG_OBJ_INDEX, ZAOG_OBJ_COVER, and ZAOG_OBJ_PIDX together, in one
    " call, for a commit - never leaving orphaned coverage/partial rows
    " behind after an index-side purge.
    CONSTANTS lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '4444444444444444444444444444444444444444'.

    DATA ls_index TYPE zaog_obj_index.
    DATA ls_cover TYPE zaog_obj_cover.
    DATA ls_pidx  TYPE zaog_obj_pidx.

    CLEAR ls_index.
    ls_index-repo_key = mc_repo. ls_index-commit_sha1 = lv_commit_sha.
    ls_index-obj_type = 'PROG'. ls_index-obj_name = 'ZPROGRAM'.
    ls_index-path_hash = 'A'. ls_index-idx_status = 'R'.
    MODIFY zaog_obj_index FROM ls_index.

    CLEAR ls_cover.
    ls_cover-repo_key = mc_repo. ls_cover-commit_sha1 = lv_commit_sha.
    ls_cover-obj_type = 'PROG'. ls_cover-obj_name = 'ZPROGRAM'.
    ls_cover-context_hash = 'A'. ls_cover-resolution_status = 'F'.
    MODIFY zaog_obj_cover FROM ls_cover.

    CLEAR ls_pidx.
    ls_pidx-repo_key = mc_repo. ls_pidx-commit_sha1 = lv_commit_sha.
    ls_pidx-obj_type = 'PROG'. ls_pidx-obj_name = 'ZPROGRAM'.
    ls_pidx-context_hash = 'A'. ls_pidx-path_hash = 'A'. ls_pidx-idx_status = 'R'.
    MODIFY zaog_obj_pidx FROM ls_pidx.

    zcl_abapgit_ortec_obj_index=>invalidate_commit_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha ).

    SELECT COUNT(*) FROM zaog_obj_index INTO @DATA(lv_idx_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha.
    SELECT COUNT(*) FROM zaog_obj_cover INTO @DATA(lv_cov_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha.
    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_pidx_count)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha.

    cl_abap_unit_assert=>assert_equals( act = lv_idx_count exp = 0
      msg = 'invalidate_commit_index must purge ZAOG_OBJ_INDEX' ).
    cl_abap_unit_assert=>assert_equals( act = lv_cov_count exp = 0
      msg = 'invalidate_commit_index must purge ZAOG_OBJ_COVER' ).
    cl_abap_unit_assert=>assert_equals( act = lv_pidx_count exp = 0
      msg = 'invalidate_commit_index must purge ZAOG_OBJ_PIDX' ).
  ENDMETHOD.

  METHOD missing_tree_writes_m_row.
    " design §4.1/AR-1-07: a missing commit must cause walk_filtered to
    " raise, and best-effort write one 'M' (unresolved_missing_local_data)
    " coverage row per it_filter entry BEFORE re-raising the original
    " exception unchanged.
    CONSTANTS lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '5555555555555555555555555555555555555555'.

    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).
    DATA lv_raised TYPE abap_bool.

    TRY.
        zcl_abapgit_ortec_obj_index=>walk_filtered(
          iv_repo_key     = mc_repo
          iv_commit       = lv_commit_sha
          io_dot          = lo_dot
          iv_devclass     = '$PACK'
          it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
          iv_context_hash = lv_context ).
      CATCH zcx_abapgit_exception.
        lv_raised = abap_true.
    ENDTRY.

    cl_abap_unit_assert=>assert_true( act = lv_raised
      msg = 'walk_filtered must raise when the commit is missing from ZAOG_OBJ_STORE' ).

    SELECT SINGLE resolution_status FROM zaog_obj_cover INTO @DATA(lv_status)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha
        AND obj_type = 'PROG' AND obj_name = 'ZPROGRAM' AND context_hash = @lv_context.

    cl_abap_unit_assert=>assert_equals(
      act = lv_status exp = zcl_abapgit_ortec_obj_cover=>cs_resolution-unresolved_missing_local_data
      msg = 'A best-effort M row must be written for every requested object before the re-raise' ).
  ENDMETHOD.

  METHOD repeat_backoff_skips_walk.
    " design §4.1/§11 step 3a: a fresh 'M' row must short-circuit
    " ensure_filtered_coverage to an immediate raise, WITHOUT attempting
    " walk_filtered again - proven here by seeding the backoff row against
    " a commit that IS otherwise fully resolvable (so any actual walk
    " attempt would succeed and write a row, which must NOT happen).
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).
    DATA lv_raised TYPE abap_bool.
    DATA lv_now TYPE timestampl.

    GET TIME STAMP FIELD lv_now.

    DATA ls_cover TYPE zaog_obj_cover.
    CLEAR ls_cover.
    ls_cover-repo_key = mc_repo. ls_cover-commit_sha1 = lv_commit_sha.
    ls_cover-obj_type = 'PROG'. ls_cover-obj_name = 'ZPROGRAM'.
    ls_cover-context_hash = lv_context.
    ls_cover-resolution_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-unresolved_missing_local_data.
    ls_cover-resolved_at = lv_now.
    MODIFY zaog_obj_cover FROM ls_cover.

    TRY.
        zcl_abapgit_ortec_obj_index=>ensure_filtered_coverage(
          iv_repo_key     = mc_repo
          iv_commit       = lv_commit_sha
          io_dot          = lo_dot
          iv_devclass     = '$PACK'
          it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
          iv_context_hash = lv_context ).
      CATCH zcx_abapgit_exception.
        lv_raised = abap_true.
    ENDTRY.

    cl_abap_unit_assert=>assert_true( act = lv_raised
      msg = 'A fresh backoff M row must short-circuit to a raise without re-walking' ).

    SELECT SINGLE @abap_true FROM zaog_obj_pidx INTO @DATA(lv_exists)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha AND obj_name = 'ZPROGRAM'.
    cl_abap_unit_assert=>assert_initial( act = lv_exists
      msg = 'No ZAOG_OBJ_PIDX row may exist - the walk that would have succeeded must never run ' &&
            'while the backoff is live' ).
  ENDMETHOD.

  METHOD repeat_backoff_retries_walk.
    " design §4.1: once the backoff window has elapsed, the exact same
    " request must retry a real walk_filtered and succeed.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).
    DATA lv_now TYPE timestampl.
    DATA lv_expired TYPE timestampl.

    GET TIME STAMP FIELD lv_now.
    lv_expired = cl_abap_tstmp=>subtractsecs(
      tstmp = lv_now
      secs  = zcl_abapgit_ortec_obj_cover=>c_missing_data_backoff_seconds + 60 ).

    DATA ls_cover TYPE zaog_obj_cover.
    CLEAR ls_cover.
    ls_cover-repo_key = mc_repo. ls_cover-commit_sha1 = lv_commit_sha.
    ls_cover-obj_type = 'PROG'. ls_cover-obj_name = 'ZPROGRAM'.
    ls_cover-context_hash = lv_context.
    ls_cover-resolution_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-unresolved_missing_local_data.
    ls_cover-resolved_at = lv_expired.
    MODIFY zaog_obj_cover FROM ls_cover.

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>ensure_filtered_coverage(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      io_dot          = lo_dot
      iv_devclass     = '$PACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
      iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = 1
      msg = 'An expired backoff must allow a real retry walk that resolves the file' ).
  ENDMETHOD.

  METHOD remote_missing_current_remote.
    " AR-2-02/§13 W8: a zero-match result may only claim the strong
    " RESOLVED_NOT_PRESENT_REMOTE fact when the graph is have-eligible
    " AND iv_current_remote actually equals iv_commit. A mismatched
    " iv_current_remote must cap the result at RESOLVED_NO_FILES even
    " though the graph is otherwise have-eligible.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    DATA(ls_modify) = VALUE zaog_commit_hist(
      repo_key = mc_repo commit_sha1 = lv_commit_sha
      hist_level = zcl_abapgit_ortec_mat_state=>cs_hist_level-graph_complete ).
    MODIFY zaog_commit_hist FROM @ls_modify.

    " Positive control: matching current-remote DOES yield the strong state.
    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key       = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot iv_devclass = '$PACK'
      it_filter         = VALUE #( ( object = 'PROG' obj_name = 'ZOTHER' ) )
      iv_context_hash   = lv_context
      iv_current_remote = lv_commit_sha ).

    SELECT SINGLE resolution_status FROM zaog_obj_cover INTO @DATA(lv_status_match)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha
        AND obj_type = 'PROG' AND obj_name = 'ZOTHER' AND context_hash = @lv_context.
    cl_abap_unit_assert=>assert_equals(
      act = lv_status_match exp = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_not_present_remote
      msg = 'Graph-complete AND iv_current_remote = iv_commit must yield the strong negative state' ).

    " Negative control: a mismatched current-remote must cap at the weaker state.
    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key       = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot iv_devclass = '$PACK'
      it_filter         = VALUE #( ( object = 'PROG' obj_name = 'ZOTHER' ) )
      iv_context_hash   = lv_context
      iv_current_remote = '6666666666666666666666666666666666666666' ).

    SELECT SINGLE resolution_status FROM zaog_obj_cover INTO @DATA(lv_status_mismatch)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha
        AND obj_type = 'PROG' AND obj_name = 'ZOTHER' AND context_hash = @lv_context.
    cl_abap_unit_assert=>assert_equals(
      act = lv_status_mismatch exp = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_no_files
      msg = 'A mismatched iv_current_remote must cap the result at RESOLVED_NO_FILES, ' &&
            'even though the graph is have-eligible' ).
  ENDMETHOD.

  METHOD remote_missing_default_remote.
    " AR-2-02: an omitted/initial iv_current_remote must also yield
    " RESOLVED_NO_FILES, even when the commit is otherwise graph-have-eligible.
    DATA(lv_commit_sha) = build_commit( iv_filename = 'zprogram.prog.abap' iv_content = '48656C6C6F' ).
    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    DATA(ls_modify) = VALUE zaog_commit_hist(
      repo_key = mc_repo commit_sha1 = lv_commit_sha
      hist_level = zcl_abapgit_ortec_mat_state=>cs_hist_level-graph_complete ).
    MODIFY zaog_commit_hist FROM @ls_modify.

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot iv_devclass = '$PACK'
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZOTHER' ) )
      iv_context_hash = lv_context ).
    " iv_current_remote intentionally omitted - always initial, as on
    " the real pull_filtered call path (AR-2-02).

    SELECT SINGLE resolution_status FROM zaog_obj_cover INTO @DATA(lv_status)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit_sha
        AND obj_type = 'PROG' AND obj_name = 'ZOTHER' AND context_hash = @lv_context.
    cl_abap_unit_assert=>assert_equals(
      act = lv_status exp = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_no_files
      msg = 'An omitted iv_current_remote must cap the result at RESOLVED_NO_FILES regardless ' &&
            'of graph completeness' ).
  ENDMETHOD.

  METHOD select_rows_chunk_boundary.
    " PA-001: select_rows_for_filter must chunk it_filter at
    " zcl_abapgit_ortec_obj_cover=>c_filter_chunk_size (5000), not issue one
    " unbounded FOR ALL ENTRIES - proves no row is lost/duplicated across
    " the chunk boundary on the WARM (is_index_ready = true) COMPLETE-mode
    " read path.
    CONSTANTS lc_file_count TYPE i VALUE 5100.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_filter TYPE zif_abapgit_definitions=>ty_tadir_tt.

    build_bulk_commit(
      EXPORTING iv_file_count = lc_file_count
      IMPORTING ev_commit_sha = lv_commit_sha et_filter = lt_filter ).

    DATA(lo_dot) = zcl_abapgit_dot_abapgit=>build_default( ).
    DATA(lv_context) = zcl_abapgit_ortec_obj_cover=>compute_context_hash( iv_devclass = '$PACK' io_dot = lo_dot ).

    " First call builds the COMPLETE index directly via rebuild_index (Slice
    " 3 would otherwise route an uncovered get_files_for_filter request
    " through the cheaper walk_filtered path) so the second call below
    " exercises select_rows_for_filter's own WARM read path.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit_sha io_dot = lo_dot
      iv_devclass = '$PACK' iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit_sha iv_context_hash = lv_context )
      msg = 'Sanity: the index must be COMPLETE-ready before exercising the warm chunked read' ).

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>select_rows_for_filter(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit_sha
      it_filter       = lt_filter
      iv_context_hash = lv_context ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = lc_file_count
      msg = 'All rows must be returned across the c_filter_chunk_size boundary on the warm ' &&
            'COMPLETE-mode read path, not just the first chunk' ).
  ENDMETHOD.
ENDCLASS.

"! Branch coverage for paths the scenario tests above do not reach: rich
"! trees (executable, unmapped, submodule and overlong entries, a subtree
"! shared by two directories), rebuild/walk failure paths, the DEVC path
"! filter and the stale-row rebuild retry of get_files_for_filter.
"! Runs on ABAP SQL test doubles (cleared before every test). ZABAPGIT is
"! doubled too: the targeted fetch checks the ORTEC repository settings of
"! the unregistered test URL, which must not come from live config rows.
CLASS ltcl_obj_index_cov DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_OIXCOV'.
    CONSTANTS mc_devclass TYPE devclass VALUE '$PACK'.
    CONSTANTS mc_url TYPE string VALUE 'https://zaogt.invalid/oixcov.git'.
    CONSTANTS mc_bogus TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '1111111111111111111111111111111111111111'.

    DATA mo_dot TYPE REF TO zcl_abapgit_dot_abapgit.
    DATA mv_context TYPE zif_abapgit_git_definitions=>ty_sha1.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup RAISING cx_static_check.

    METHODS put
      IMPORTING iv_type        TYPE zif_abapgit_git_definitions=>ty_type
                iv_data        TYPE xstring
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS put_tree
      IMPORTING it_nodes       TYPE zcl_abapgit_git_pack=>ty_nodes_tt
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS put_commit
      IMPORTING iv_tree        TYPE zif_abapgit_git_definitions=>ty_sha1
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS rich_graph
      RETURNING VALUE(rv_commit) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS add_cover
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_type   TYPE tadir-object
                iv_name   TYPE csequence
                iv_status TYPE zaog_obj_cover-resolution_status.
    METHODS add_pidx
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_type   TYPE tadir-object
                iv_name   TYPE csequence
                iv_path   TYPE string
                iv_file   TYPE string
                iv_blob   TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS assert_rebuild_raises
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_msg    TYPE string.
    METHODS assert_walk_raises
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_msg    TYPE string.

    METHODS empty_filters_return_nothing FOR TESTING RAISING cx_static_check.
    METHODS rebuild_rich_graph FOR TESTING RAISING cx_static_check.
    METHODS walk_rich_graph FOR TESTING RAISING cx_static_check.
    METHODS rebuild_errors FOR TESTING RAISING cx_static_check.
    METHODS walk_errors_write_m_rows FOR TESTING RAISING cx_static_check.
    METHODS coverage_terminal_mix FOR TESTING RAISING cx_static_check.
    METHODS coverage_non_terminal_walks FOR TESTING RAISING cx_static_check.
    METHODS files_devc_path_filter FOR TESTING RAISING cx_static_check.
    METHODS files_stale_rows_rebuild FOR TESTING RAISING cx_static_check.
    METHODS build_files_edges FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_obj_index_cov IMPLEMENTATION.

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
      ( 'ZAOG_FETCH_SESS' )
      ( 'ZABAPGIT' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    mo_dot = zcl_abapgit_dot_abapgit=>build_default( ).
    mv_context = zcl_abapgit_ortec_obj_cover=>compute_context_hash(
      iv_devclass = mc_devclass
      io_dot      = mo_dot ).
  ENDMETHOD.

  METHOD put.
    rv_sha1 = zcl_abapgit_hash=>sha1( iv_type = iv_type
                                      iv_data = iv_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = rv_sha1
      iv_type     = iv_type
      iv_data     = iv_data ).
  ENDMETHOD.

  METHOD put_tree.
    rv_sha1 = put( iv_type = zif_abapgit_git_definitions=>c_type-tree
                   iv_data = zcl_abapgit_git_pack=>encode_tree( it_nodes ) ).
  ENDMETHOD.

  METHOD put_commit.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.

    ls_commit-tree      = iv_tree.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'coverage'.
    rv_sha1 = put( iv_type = zif_abapgit_git_definitions=>c_type-commit
                   iv_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ) ).
  ENDMETHOD.

  METHOD rich_graph.
    " /src/ holds: a mapped file, a mapped executable, an unmapped file,
    " the package file, a submodule (ignored), an overlong file name and
    " two directories a/ and b/ that point to the SAME subtree (walked once).
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.

    DATA(lv_blob_1) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                           iv_data = '48656C6C6F' ).
    DATA(lv_blob_2) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                           iv_data = '576F726C64' ).

    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file
                          name  = 'zsub.prog.abap'
                          sha1  = lv_blob_1 ) ).
    DATA(lv_sub) = put_tree( lt_nodes ).

    lt_nodes = VALUE #(
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file       name = 'zprogram.prog.abap' sha1 = lv_blob_1 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-executable name = 'zexec.prog.abap'    sha1 = lv_blob_2 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file       name = 'readme.md'          sha1 = lv_blob_2 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file       name = 'LICENSE'            sha1 = lv_blob_2 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file       name = 'package.devc.xml'   sha1 = lv_blob_2 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-submodule  name = 'lib'                sha1 = mc_bogus )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file
        name  = |z{ repeat( val = 'a' occ = 260 ) }.prog.abap|
        sha1  = lv_blob_2 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-dir        name = 'a'                  sha1 = lv_sub )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-dir        name = 'b'                  sha1 = lv_sub ) ).
    DATA(lv_src) = put_tree( lt_nodes ).

    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-dir
                          name  = 'src'
                          sha1  = lv_src ) ).
    rv_commit = put_commit( put_tree( lt_nodes ) ).
  ENDMETHOD.

  METHOD add_cover.
    DATA ls_cover TYPE zaog_obj_cover.

    ls_cover-repo_key          = mc_repo.
    ls_cover-commit_sha1       = iv_commit.
    ls_cover-obj_type          = iv_type.
    ls_cover-obj_name          = iv_name.
    ls_cover-context_hash      = mv_context.
    ls_cover-resolution_status = iv_status.
    GET TIME STAMP FIELD ls_cover-resolved_at.
    MODIFY zaog_obj_cover FROM ls_cover.
  ENDMETHOD.

  METHOD add_pidx.
    DATA ls_pidx TYPE zaog_obj_pidx.

    ls_pidx-repo_key     = mc_repo.
    ls_pidx-commit_sha1  = iv_commit.
    ls_pidx-obj_type     = iv_type.
    ls_pidx-obj_name     = iv_name.
    ls_pidx-context_hash = mv_context.
    ls_pidx-path_hash    = zcl_abapgit_hash=>sha1_string( |{ iv_path }{ iv_file }| ).
    ls_pidx-file_path    = iv_path.
    ls_pidx-file_name    = iv_file.
    ls_pidx-blob_sha1    = iv_blob.
    ls_pidx-idx_status   = 'R'.
    MODIFY zaog_obj_pidx FROM ls_pidx.
  ENDMETHOD.

  METHOD assert_rebuild_raises.
    TRY.
        zcl_abapgit_ortec_obj_index=>rebuild_index(
          iv_repo_key     = mc_repo
          iv_commit       = iv_commit
          io_dot          = mo_dot
          iv_devclass     = mc_devclass
          iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( |rebuild_index must raise: { iv_msg }| ).
      CATCH zcx_abapgit_exception.
        " expected
    ENDTRY.
    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = iv_commit iv_context_hash = mv_context )
      msg = |No ready marker after a failed rebuild: { iv_msg }| ).
  ENDMETHOD.

  METHOD assert_walk_raises.
    DATA lv_status TYPE zaog_obj_cover-resolution_status.

    TRY.
        zcl_abapgit_ortec_obj_index=>walk_filtered(
          iv_repo_key     = mc_repo
          iv_commit       = iv_commit
          io_dot          = mo_dot
          iv_devclass     = mc_devclass
          it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) )
          iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( |walk_filtered must raise: { iv_msg }| ).
      CATCH zcx_abapgit_exception.
        " expected
    ENDTRY.

    SELECT SINGLE resolution_status FROM zaog_obj_cover INTO @lv_status
      WHERE repo_key = @mc_repo AND commit_sha1 = @iv_commit
        AND obj_type = 'PROG' AND obj_name = 'ZPROGRAM' AND context_hash = @mv_context.
    cl_abap_unit_assert=>assert_equals(
      act = lv_status
      exp = zcl_abapgit_ortec_obj_cover=>cs_resolution-unresolved_missing_local_data
      msg = |A failed walk must record an 'M' coverage row: { iv_msg }| ).
  ENDMETHOD.

  METHOD empty_filters_return_nothing.
    DATA lt_empty TYPE zif_abapgit_definitions=>ty_tadir_tt.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_index=>select_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = mc_bogus it_filter = lt_empty iv_context_hash = mv_context ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_index=>select_partial_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = mc_bogus it_filter = lt_empty iv_context_hash = mv_context ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = mc_bogus
      ii_obj_filter = NEW zcl_abapgit_object_filter_obj( it_filter = lt_empty )
      io_dot        = mo_dot
      iv_devclass   = mc_devclass ) ).
  ENDMETHOD.

  METHOD rebuild_rich_graph.
    DATA(lv_commit) = rich_graph( ).
    DATA(lt_filter) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'PROG' obj_name = 'ZPROGRAM' )
      ( object = 'PROG' obj_name = 'ZEXEC' )
      ( object = 'DEVC' obj_name = mc_devclass ) ).

    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit io_dot = mo_dot
      iv_devclass = mc_devclass iv_context_hash = mv_context ).

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>select_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = lv_commit it_filter = lt_filter iv_context_hash = mv_context ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = 3
      msg = 'File, executable and package file must each produce one index row' ).

    SELECT COUNT(*) FROM zaog_obj_index INTO @DATA(lv_unmapped)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit
        AND ( file_name = 'LICENSE' OR obj_type = 'PROG' AND obj_name LIKE 'ZAAAA%' ).
    cl_abap_unit_assert=>assert_equals( act = lv_unmapped exp = 0
      msg = 'A file without object mapping and an overlong file name must not be indexed' ).

    " A second rebuild of a ready index returns before walking: a row removed
    " after the first build must stay removed.
    DELETE FROM zaog_obj_index
      WHERE repo_key = mc_repo AND commit_sha1 = lv_commit AND obj_type = 'PROG' AND obj_name = 'ZEXEC'.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit io_dot = mo_dot
      iv_devclass = mc_devclass iv_context_hash = mv_context ).
    zcl_abapgit_ortec_obj_index=>ensure_index(
      iv_repo_key = mc_repo iv_commit = lv_commit io_dot = mo_dot
      iv_devclass = mc_devclass iv_context_hash = mv_context ).
    lt_rows = zcl_abapgit_ortec_obj_index=>select_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = lv_commit it_filter = lt_filter iv_context_hash = mv_context ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = 2
      msg = 'rebuild_index must not re-walk an index that is already ready' ).
  ENDMETHOD.

  METHOD walk_rich_graph.
    DATA lv_status TYPE zaog_obj_cover-resolution_status.

    DATA(lv_commit) = rich_graph( ).
    DATA(lt_filter) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'PROG' obj_name = 'ZPROGRAM' )
      ( object = 'PROG' obj_name = 'ZEXEC' )
      ( object = 'PROG' obj_name = |Z{ repeat( val = 'A' occ = 39 ) }| )
      ( object = 'PROG' obj_name = 'ZNONE' ) ).

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key       = mc_repo
      iv_commit         = lv_commit
      io_dot            = mo_dot
      iv_devclass       = mc_devclass
      it_filter         = lt_filter
      iv_context_hash   = mv_context
      iv_current_remote = lv_commit ).

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>select_partial_rows_for_filter(
      iv_repo_key = mc_repo iv_commit = lv_commit iv_context_hash = mv_context it_filter = lt_filter ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = 2
      msg = 'Only the two requested objects present in the tree get partial rows' ).

    SELECT SINGLE resolution_status FROM zaog_obj_cover INTO @lv_status
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit
        AND obj_type = 'PROG' AND obj_name = 'ZNONE' AND context_hash = @mv_context.
    cl_abap_unit_assert=>assert_true(
      act = xsdbool( lv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_no_files
                  OR lv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_not_present_remote )
      msg = 'A requested object absent from the tree gets a terminal no-files fact' ).

    " Once the COMPLETE index is ready, walk_filtered returns without walking.
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit io_dot = mo_dot
      iv_devclass = mc_devclass iv_context_hash = mv_context ).
    DELETE FROM zaog_obj_pidx WHERE repo_key = mc_repo.
    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit
      io_dot          = mo_dot
      iv_devclass     = mc_devclass
      it_filter       = lt_filter
      iv_context_hash = mv_context ).
    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_pidx) WHERE repo_key = @mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_pidx exp = 0
      msg = 'walk_filtered must not walk when the COMPLETE index is ready' ).
  ENDMETHOD.

  METHOD rebuild_errors.
    DATA lv_bad_tree_data TYPE xstring.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.

    assert_rebuild_raises( iv_commit = mc_bogus iv_msg = 'commit not stored' ).

    DATA(lv_blob) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                         iv_data = '48656C6C6F' ).
    assert_rebuild_raises( iv_commit = lv_blob iv_msg = 'commit SHA1 is a blob' ).

    assert_rebuild_raises( iv_commit = put_commit( mc_bogus ) iv_msg = 'root tree not stored' ).

    " "999999 z" + NUL + 20 byte SHA1: decode_tree rejects the unknown mode.
    lv_bad_tree_data = '393939393939207A001111111111111111111111111111111111111111'.
    DATA(lv_bad_tree) = put( iv_type = zif_abapgit_git_definitions=>c_type-tree
                             iv_data = lv_bad_tree_data ).
    assert_rebuild_raises( iv_commit = put_commit( lv_bad_tree ) iv_msg = 'root tree undecodable' ).

    " A directory entry whose tree object is missing is skipped silently
    " only if get_objects tolerates it; it raises, so the rebuild fails.
    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-dir name = 'src' sha1 = mc_bogus ) ).
    assert_rebuild_raises( iv_commit = put_commit( put_tree( lt_nodes ) ) iv_msg = 'subtree not stored' ).
  ENDMETHOD.

  METHOD walk_errors_write_m_rows.
    DATA lv_bad_tree_data TYPE xstring.

    assert_walk_raises( iv_commit = mc_bogus iv_msg = 'commit not stored' ).

    DATA(lv_blob) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                         iv_data = '48656C6C6F' ).
    assert_walk_raises( iv_commit = lv_blob iv_msg = 'commit SHA1 is a blob' ).

    assert_walk_raises( iv_commit = put_commit( mc_bogus ) iv_msg = 'root tree not stored' ).

    lv_bad_tree_data = '393939393939207A001111111111111111111111111111111111111111'.
    DATA(lv_bad_tree) = put( iv_type = zif_abapgit_git_definitions=>c_type-tree
                             iv_data = lv_bad_tree_data ).
    assert_walk_raises( iv_commit = put_commit( lv_bad_tree ) iv_msg = 'root tree undecodable' ).
  ENDMETHOD.

  METHOD coverage_terminal_mix.
    " Every object has a terminal fact: only FOUND objects are read from
    " ZAOG_OBJ_PIDX, no walk happens (no commit is stored at all).
    add_cover( iv_commit = mc_bogus iv_type = 'PROG' iv_name = 'ZFOUND'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_cover( iv_commit = mc_bogus iv_type = 'PROG' iv_name = 'ZGONE'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_not_present_remote ).
    add_cover( iv_commit = mc_bogus iv_type = 'PROG' iv_name = 'ZNOFILE'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_no_files ).
    add_pidx( iv_commit = mc_bogus iv_type = 'PROG' iv_name = 'ZFOUND'
              iv_path = '/src/' iv_file = 'zfound.prog.abap' iv_blob = mc_bogus ).

    DATA(lt_rows) = zcl_abapgit_ortec_obj_index=>ensure_filtered_coverage(
      iv_repo_key     = mc_repo
      iv_commit       = mc_bogus
      io_dot          = mo_dot
      iv_devclass     = mc_devclass
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZFOUND' )
                                 ( object = 'PROG' obj_name = 'ZGONE' )
                                 ( object = 'PROG' obj_name = 'ZNOFILE' ) )
      iv_context_hash = mv_context ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_rows ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_rows[ 1 ]-obj_name exp = 'ZFOUND' ).
  ENDMETHOD.

  METHOD coverage_non_terminal_walks.
    DATA lv_status TYPE zaog_obj_cover-resolution_status.

    " A non-terminal, non-'M' status (ambiguous mapping) counts as
    " uncovered and is not backed off, so a real walk is attempted. The
    " commit is not stored, so the walk fails and records an 'M' row.
    add_cover( iv_commit = mc_bogus iv_type = 'PROG' iv_name = 'ZAMBIG'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-unresolved_ambiguous_mapping ).
    TRY.
        zcl_abapgit_ortec_obj_index=>ensure_filtered_coverage(
          iv_repo_key     = mc_repo
          iv_commit       = mc_bogus
          io_dot          = mo_dot
          iv_devclass     = mc_devclass
          it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZAMBIG' ) )
          iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( 'The walk against a missing commit must raise' ).
      CATCH zcx_abapgit_exception.
        " expected
    ENDTRY.

    SELECT SINGLE resolution_status FROM zaog_obj_cover INTO @lv_status
      WHERE repo_key = @mc_repo AND commit_sha1 = @mc_bogus
        AND obj_type = 'PROG' AND obj_name = 'ZAMBIG' AND context_hash = @mv_context.
    cl_abap_unit_assert=>assert_equals(
      act = lv_status
      exp = zcl_abapgit_ortec_obj_cover=>cs_resolution-unresolved_missing_local_data ).
  ENDMETHOD.

  METHOD files_devc_path_filter.
    " Warm coverage only (no commit stored). The DEVC row at /wrong/ does
    " not match the package path of $PACK (/src/) and is dropped; ZZNOPKG
    " has no package path (mapping raises) and is simply skipped.
    DATA(lv_blob_1) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                           iv_data = '48656C6C6F' ).
    DATA(lv_blob_2) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                           iv_data = '576F726C64' ).

    add_cover( iv_commit = mc_bogus iv_type = 'PROG' iv_name = 'ZPROGRAM'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_cover( iv_commit = mc_bogus iv_type = 'DEVC' iv_name = mc_devclass
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_cover( iv_commit = mc_bogus iv_type = 'DEVC' iv_name = 'ZZNOPKG'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_no_files ).
    add_pidx( iv_commit = mc_bogus iv_type = 'PROG' iv_name = 'ZPROGRAM'
              iv_path = '/src/' iv_file = 'zprogram.prog.abap' iv_blob = lv_blob_1 ).
    add_pidx( iv_commit = mc_bogus iv_type = 'DEVC' iv_name = mc_devclass
              iv_path = '/src/' iv_file = 'package.devc.xml' iv_blob = lv_blob_2 ).
    add_pidx( iv_commit = mc_bogus iv_type = 'DEVC' iv_name = mc_devclass
              iv_path = '/wrong/' iv_file = 'package.devc.xml' iv_blob = lv_blob_2 ).

    DATA(lt_files) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = mc_bogus
      ii_obj_filter = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #(
                        ( object = 'PROG' obj_name = 'ZPROGRAM' )
                        ( object = 'DEVC' obj_name = mc_devclass )
                        ( object = 'DEVC' obj_name = 'ZZNOPKG' ) ) )
      io_dot        = mo_dot
      iv_devclass   = mc_devclass ).

    cl_abap_unit_assert=>assert_table_not_contains(
      line  = VALUE zif_abapgit_git_definitions=>ty_file(
        path = '/wrong/' filename = 'package.devc.xml' sha1 = lv_blob_2 data = '576F726C64' )
      table = lt_files
      msg   = 'A DEVC row outside the package path must be dropped' ).
    cl_abap_unit_assert=>assert_table_contains(
      line  = VALUE zif_abapgit_git_definitions=>ty_file(
        path = '/src/' filename = 'zprogram.prog.abap' sha1 = lv_blob_1 data = '48656C6C6F' )
      table = lt_files ).
  ENDMETHOD.

  METHOD files_stale_rows_rebuild.
    " Partial rows point to a blob that is not stored. build_files_from_rows
    " fails (the targeted fetch is not available for an unregistered URL, no
    " network), so get_files_for_filter purges the commit, rebuilds the
    " COMPLETE index from the stored graph and serves the files from it.
    DATA(lv_commit) = rich_graph( ).

    add_cover( iv_commit = lv_commit iv_type = 'PROG' iv_name = 'ZPROGRAM'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_cover( iv_commit = lv_commit iv_type = 'DEVC' iv_name = mc_devclass
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_pidx( iv_commit = lv_commit iv_type = 'PROG' iv_name = 'ZPROGRAM'
              iv_path = '/src/' iv_file = 'zprogram.prog.abap' iv_blob = mc_bogus ).
    add_pidx( iv_commit = lv_commit iv_type = 'DEVC' iv_name = mc_devclass
              iv_path = '/src/' iv_file = 'package.devc.xml' iv_blob = mc_bogus ).

    DATA(lt_files) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit
      ii_obj_filter = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #(
                        ( object = 'PROG' obj_name = 'ZPROGRAM' )
                        ( object = 'DEVC' obj_name = mc_devclass ) ) )
      io_dot        = mo_dot
      iv_devclass   = mc_devclass
      iv_url        = mc_url ).

    DATA ls_file TYPE zif_abapgit_git_definitions=>ty_file.
    LOOP AT lt_files INTO ls_file WHERE filename = 'zprogram.prog.abap'.
      EXIT.
    ENDLOOP.
    cl_abap_unit_assert=>assert_equals( act = ls_file-filename exp = 'zprogram.prog.abap'
      msg = 'The file must be served after the rebuild' ).
    cl_abap_unit_assert=>assert_equals( act = ls_file-data exp = CONV xstring( '48656C6C6F' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_index=>is_index_ready(
      iv_repo_key = mc_repo iv_commit = lv_commit iv_context_hash = mv_context ) ).
    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_pidx) WHERE repo_key = @mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_pidx exp = 0
      msg = 'The stale partial rows must be purged' ).
  ENDMETHOD.

  METHOD build_files_edges.
    DATA lt_rows TYPE zcl_abapgit_ortec_obj_index=>ty_index_rows_tt.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.

    " Rows without a blob SHA1 produce no files and no store access.
    lt_rows = VALUE #( ( repo_key = mc_repo file_path = '/src/' file_name = 'x.prog.abap' ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_index=>build_files_from_rows(
      iv_repo_key = mc_repo it_rows = lt_rows ) ).

    " A row whose SHA1 is stored as a tree is an index/store inconsistency.
    DATA(lv_blob) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                         iv_data = '48656C6C6F' ).
    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file name = 'a.prog.abap' sha1 = lv_blob ) ).
    DATA(lv_tree) = put_tree( lt_nodes ).
    lt_rows = VALUE #( ( repo_key = mc_repo file_path = '/src/' file_name = 'a.prog.abap' blob_sha1 = lv_tree ) ).
    TRY.
        zcl_abapgit_ortec_obj_index=>build_files_from_rows(
          iv_repo_key = mc_repo
          it_rows     = lt_rows
          iv_url      = mc_url
          iv_commit   = mc_bogus ).
        cl_abap_unit_assert=>fail( 'A non-blob object must be rejected' ).
      CATCH zcx_abapgit_exception.
        " expected
    ENDTRY.
  ENDMETHOD.

ENDCLASS.

"! Round-2 branch coverage: edge-shaped trees (empty tree, directory entry
"! pointing to a blob, unmappable package file, overlong path), commits
"! without a tree or with a malformed header, in-loop write flushes via the
"! chunk-size seams, RELAXED strictness, coverage write failures, empty
"! filters and the DEVC path filter on the rebuild retry path.
"! Runs on ABAP SQL test doubles (cleared before every test).
CLASS ltcl_obj_index_r2 DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_OIXR2'.
    CONSTANTS mc_devclass TYPE devclass VALUE '$PACK'.
    CONSTANTS mc_bogus TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '2222222222222222222222222222222222222222'.

    DATA mo_dot TYPE REF TO zcl_abapgit_dot_abapgit.
    DATA mv_context TYPE zif_abapgit_git_definitions=>ty_sha1.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup RAISING cx_static_check.
    METHODS teardown.
    METHODS reset_seams.

    METHODS put
      IMPORTING iv_type        TYPE zif_abapgit_git_definitions=>ty_type
                iv_data        TYPE xstring
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS put_tree
      IMPORTING it_nodes       TYPE zcl_abapgit_git_pack=>ty_nodes_tt
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS put_commit
      IMPORTING iv_tree        TYPE zif_abapgit_git_definitions=>ty_sha1
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS put_raw_commit
      IMPORTING iv_text        TYPE string
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS simple_graph
      RETURNING VALUE(rv_commit) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS edge_graph
      RETURNING VALUE(rv_commit) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS add_cover
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_type   TYPE tadir-object
                iv_name   TYPE csequence
                iv_status TYPE zaog_obj_cover-resolution_status.
    METHODS add_pidx
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_type   TYPE tadir-object
                iv_name   TYPE csequence
                iv_path   TYPE string
                iv_file   TYPE string
      RAISING   cx_static_check.
    METHODS count_cover
      IMPORTING iv_commit       TYPE zif_abapgit_git_definitions=>ty_sha1
      RETURNING VALUE(rv_count) TYPE i.

    "! RELAXED strictness trusts any ready row of the commit and context
    METHODS relaxed_mode_trusts_any_row FOR TESTING RAISING cx_static_check.
    "! rebuild over edge entries, flushing every row inside the walk loop
    METHODS rebuild_edge_graph_flushes FOR TESTING RAISING cx_static_check.
    "! filtered walk over edge entries, flushing every row inside the walk loop
    METHODS walk_edge_graph_flushes FOR TESTING RAISING cx_static_check.
    "! a commit without a tree line is rejected by both walks
    METHODS commit_without_tree_raises FOR TESTING RAISING cx_static_check.
    "! a malformed commit header raises a non-abapGit exception that both
    "! walks convert into zcx_abapgit_exception
    METHODS malformed_commit_converted FOR TESTING RAISING cx_static_check.
    "! coverage write failures never fail a walk nor replace its exception
    METHODS walk_cov_write_failures FOR TESTING RAISING cx_static_check.
    METHODS walk_empty_filter FOR TESTING RAISING cx_static_check.
    METHODS coverage_empty_filter FOR TESTING RAISING cx_static_check.
    "! only RESOLVED_NO_FILES facts: no rows, no files, no store access
    METHODS files_no_rows_after_coverage FOR TESTING RAISING cx_static_check.
    "! stale rows force the rebuild retry; a subpackage DEVC row outside the
    "! requested package path is dropped there as well
    METHODS files_rebuild_drops_subpackage FOR TESTING RAISING cx_static_check.
    "! stale rows force the rebuild retry; DEVC filter without any DEVC row
    METHODS files_rebuild_no_devc_rows FOR TESTING RAISING cx_static_check.
    "! stale rows force the rebuild retry; no DEVC filter at all
    METHODS files_rebuild_without_devc FOR TESTING RAISING cx_static_check.
    "! a ready COMPLETE index serves the files without consulting coverage
    METHODS files_from_ready_index FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_obj_index_r2 IMPLEMENTATION.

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
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    mo_dot = zcl_abapgit_dot_abapgit=>build_default( ).
    mv_context = zcl_abapgit_ortec_obj_cover=>compute_context_hash(
      iv_devclass = mc_devclass
      io_dot      = mo_dot ).
  ENDMETHOD.

  METHOD teardown.
    reset_seams( ).
  ENDMETHOD.

  METHOD reset_seams.
    zcl_abapgit_ortec_obj_index=>gv_strictness_mode = zcl_abapgit_ortec_git_switch=>cs_absent_strictness-mode.
    zcl_abapgit_ortec_obj_index=>gv_index_write_chunk_size = zcl_abapgit_ortec_obj_index=>c_index_write_chunk_size.
    zcl_abapgit_ortec_obj_index=>gv_filter_chunk_size = zcl_abapgit_ortec_obj_cover=>c_filter_chunk_size.
    zcl_abapgit_ortec_obj_index=>gv_test_fail_cov_write = abap_false.
  ENDMETHOD.

  METHOD put.
    rv_sha1 = zcl_abapgit_hash=>sha1( iv_type = iv_type
                                      iv_data = iv_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = rv_sha1
      iv_type     = iv_type
      iv_data     = iv_data ).
  ENDMETHOD.

  METHOD put_tree.
    rv_sha1 = put( iv_type = zif_abapgit_git_definitions=>c_type-tree
                   iv_data = zcl_abapgit_git_pack=>encode_tree( it_nodes ) ).
  ENDMETHOD.

  METHOD put_commit.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.

    ls_commit-tree      = iv_tree.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'round 2'.
    rv_sha1 = put( iv_type = zif_abapgit_git_definitions=>c_type-commit
                   iv_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ) ).
  ENDMETHOD.

  METHOD put_raw_commit.
    rv_sha1 = put( iv_type = zif_abapgit_git_definitions=>c_type-commit
                   iv_data = zcl_abapgit_convert=>string_to_xstring_utf8( iv_text ) ).
  ENDMETHOD.

  METHOD simple_graph.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.

    DATA(lv_blob) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                         iv_data = '48656C6C6F' ).
    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file
                          name  = 'zprog.prog.abap'
                          sha1  = lv_blob ) ).
    DATA(lv_src) = put_tree( lt_nodes ).
    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-dir
                          name  = 'src'
                          sha1  = lv_src ) ).
    rv_commit = put_commit( put_tree( lt_nodes ) ).
  ENDMETHOD.

  METHOD edge_graph.
    " /src/ holds two mapped files, a package file with an unexpected name
    " (file_to_object raises), an empty subtree and a subtree whose only
    " entry is a directory pointing to a blob (no tree data at the next
    " level). A sibling of /src/ with a 260 character name holds a mapped
    " file whose path exceeds 255 characters.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lt_empty TYPE zcl_abapgit_git_pack=>ty_nodes_tt.

    DATA(lv_blob_1) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                           iv_data = '48656C6C6F' ).
    DATA(lv_blob_2) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                           iv_data = '576F726C64' ).

    DATA(lv_empty) = put_tree( lt_empty ).

    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-dir name = 'x' sha1 = lv_blob_1 ) ).
    DATA(lv_deep) = put_tree( lt_nodes ).

    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file name = 'zlong.prog.abap' sha1 = lv_blob_1 ) ).
    DATA(lv_long) = put_tree( lt_nodes ).

    lt_nodes = VALUE #(
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file name = 'other.devc.xml'   sha1 = lv_blob_2 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-dir  name = 'deep'             sha1 = lv_deep )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-dir  name = 'empty'            sha1 = lv_empty )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file name = 'zprog.prog.abap'  sha1 = lv_blob_1 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file name = 'zprog2.prog.abap' sha1 = lv_blob_2 ) ).
    DATA(lv_src) = put_tree( lt_nodes ).

    lt_nodes = VALUE #(
      ( chmod = zif_abapgit_git_definitions=>c_chmod-dir name = repeat( val = 'l' occ = 260 ) sha1 = lv_long )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-dir name = 'src' sha1 = lv_src ) ).
    rv_commit = put_commit( put_tree( lt_nodes ) ).
  ENDMETHOD.

  METHOD add_cover.
    DATA ls_cover TYPE zaog_obj_cover.

    ls_cover-repo_key          = mc_repo.
    ls_cover-commit_sha1       = iv_commit.
    ls_cover-obj_type          = iv_type.
    ls_cover-obj_name          = iv_name.
    ls_cover-context_hash      = mv_context.
    ls_cover-resolution_status = iv_status.
    GET TIME STAMP FIELD ls_cover-resolved_at.
    MODIFY zaog_obj_cover FROM ls_cover.
  ENDMETHOD.

  METHOD add_pidx.
    DATA ls_pidx TYPE zaog_obj_pidx.

    ls_pidx-repo_key     = mc_repo.
    ls_pidx-commit_sha1  = iv_commit.
    ls_pidx-obj_type     = iv_type.
    ls_pidx-obj_name     = iv_name.
    ls_pidx-context_hash = mv_context.
    ls_pidx-path_hash    = zcl_abapgit_hash=>sha1_string( |{ iv_path }{ iv_file }| ).
    ls_pidx-file_path    = iv_path.
    ls_pidx-file_name    = iv_file.
    ls_pidx-blob_sha1    = mc_bogus.
    ls_pidx-idx_status   = 'R'.
    MODIFY zaog_obj_pidx FROM ls_pidx.
  ENDMETHOD.

  METHOD count_cover.
    SELECT COUNT(*) FROM zaog_obj_cover INTO @rv_count
      WHERE repo_key = @mc_repo AND commit_sha1 = @iv_commit.
  ENDMETHOD.

  METHOD relaxed_mode_trusts_any_row.
    DATA ls_row TYPE zaog_obj_index.

    ls_row-repo_key     = mc_repo.
    ls_row-commit_sha1  = mc_bogus.
    ls_row-obj_type     = 'PROG'.
    ls_row-obj_name     = 'ZPROG'.
    ls_row-path_hash    = mc_bogus.
    ls_row-idx_status   = 'R'.
    ls_row-context_hash = mv_context.
    MODIFY zaog_obj_index FROM ls_row.

    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = mc_bogus iv_context_hash = mv_context )
      msg = 'STRICT: a data row without the marker is not ready' ).

    zcl_abapgit_ortec_obj_index=>gv_strictness_mode = zcl_abapgit_ortec_git_switch=>cs_absent_strictness-mode_relaxed.
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = mc_bogus iv_context_hash = mv_context )
      msg = 'RELAXED: any ready row of the commit and context counts' ).
    cl_abap_unit_assert=>assert_false(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = mc_bogus iv_context_hash = '3333333333333333333333333333333333333333' )
      msg = 'RELAXED still binds the context' ).
  ENDMETHOD.

  METHOD rebuild_edge_graph_flushes.
    DATA(lv_commit) = edge_graph( ).
    zcl_abapgit_ortec_obj_index=>gv_index_write_chunk_size = 1.

    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit io_dot = mo_dot
      iv_devclass = mc_devclass iv_context_hash = mv_context ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_index=>is_index_ready(
      iv_repo_key = mc_repo iv_commit = lv_commit iv_context_hash = mv_context ) ).

    SELECT obj_name FROM zaog_obj_index INTO TABLE @DATA(lt_names)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit AND obj_type <> '$IDX'
      ORDER BY obj_name.
    cl_abap_unit_assert=>assert_equals( act = lines( lt_names ) exp = 2
      msg = 'Only the two mapped files with short paths are indexed, each flushed in the loop' ).
    cl_abap_unit_assert=>assert_equals( act = lt_names[ 1 ] exp = 'ZPROG' ).
    cl_abap_unit_assert=>assert_equals( act = lt_names[ 2 ] exp = 'ZPROG2' ).
  ENDMETHOD.

  METHOD walk_edge_graph_flushes.
    DATA(lv_commit) = edge_graph( ).
    zcl_abapgit_ortec_obj_index=>gv_filter_chunk_size = 1.

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit
      io_dot          = mo_dot
      iv_devclass     = mc_devclass
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROG' )
                                 ( object = 'PROG' obj_name = 'ZPROG2' )
                                 ( object = 'PROG' obj_name = 'ZLONG' ) )
      iv_context_hash = mv_context ).

    SELECT obj_name FROM zaog_obj_pidx INTO TABLE @DATA(lt_names)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit
      ORDER BY obj_name.
    cl_abap_unit_assert=>assert_equals( act = lines( lt_names ) exp = 2
      msg = 'The overlong path is skipped; both short-path rows are flushed in the loop' ).
    cl_abap_unit_assert=>assert_equals( act = lt_names[ 1 ] exp = 'ZPROG' ).
    cl_abap_unit_assert=>assert_equals( act = lt_names[ 2 ] exp = 'ZPROG2' ).
    cl_abap_unit_assert=>assert_equals( act = count_cover( lv_commit ) exp = 3
      msg = 'Every requested object gets a coverage fact' ).
  ENDMETHOD.

  METHOD commit_without_tree_raises.
    DATA(lv_commit) = put_raw_commit(
      |author Test <test@example.com> 0 +0000{ cl_abap_char_utilities=>newline }| &&
      |committer Test <test@example.com> 0 +0000{ cl_abap_char_utilities=>newline }| &&
      |{ cl_abap_char_utilities=>newline }no tree| ).

    TRY.
        zcl_abapgit_ortec_obj_index=>rebuild_index(
          iv_repo_key = mc_repo iv_commit = lv_commit io_dot = mo_dot
          iv_devclass = mc_devclass iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( 'rebuild_index must reject a commit without tree' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_obj_index=>walk_filtered(
          iv_repo_key     = mc_repo
          iv_commit       = lv_commit
          io_dot          = mo_dot
          iv_devclass     = mc_devclass
          it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROG' ) )
          iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( 'walk_filtered must reject a commit without tree' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = count_cover( lv_commit ) exp = 1
      msg = 'The failed walk records one M row' ).
  ENDMETHOD.

  METHOD malformed_commit_converted.
    " "tree" without a SHA1: decode_commit reads beyond the line end and
    " raises CX_SY_RANGE_OUT_OF_BOUNDS, which the CATCH cx_root branches convert.
    DATA(lv_commit) = put_raw_commit(
      |tree{ cl_abap_char_utilities=>newline }| &&
      |committer Test <test@example.com> 0 +0000{ cl_abap_char_utilities=>newline }| ).

    TRY.
        zcl_abapgit_ortec_obj_index=>rebuild_index(
          iv_repo_key = mc_repo iv_commit = lv_commit io_dot = mo_dot
          iv_devclass = mc_devclass iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( 'rebuild_index must convert the runtime error' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_obj_index=>walk_filtered(
          iv_repo_key     = mc_repo
          iv_commit       = lv_commit
          io_dot          = mo_dot
          iv_devclass     = mc_devclass
          it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROG' ) )
          iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( 'walk_filtered must convert the runtime error' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = count_cover( lv_commit ) exp = 0
      msg = 'An unexpected error is not recorded as missing local data' ).
  ENDMETHOD.

  METHOD walk_cov_write_failures.
    DATA(lv_commit) = simple_graph( ).
    zcl_abapgit_ortec_obj_index=>gv_test_fail_cov_write = abap_true.

    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit
      io_dot          = mo_dot
      iv_devclass     = mc_devclass
      it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROG' ) )
      iv_context_hash = mv_context ).

    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_pidx)
      WHERE repo_key = @mc_repo AND commit_sha1 = @lv_commit.
    cl_abap_unit_assert=>assert_equals( act = lv_pidx exp = 1
      msg = 'The walk result is kept although the coverage write failed' ).
    cl_abap_unit_assert=>assert_equals( act = count_cover( lv_commit ) exp = 0 ).

    TRY.
        zcl_abapgit_ortec_obj_index=>walk_filtered(
          iv_repo_key     = mc_repo
          iv_commit       = mc_bogus
          io_dot          = mo_dot
          iv_devclass     = mc_devclass
          it_filter       = VALUE #( ( object = 'PROG' obj_name = 'ZPROG' ) )
          iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( 'The original walk error must still be raised' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*' && mc_bogus && '*' ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = count_cover( mc_bogus ) exp = 0
      msg = 'A failing M row write is swallowed' ).
  ENDMETHOD.

  METHOD walk_empty_filter.
    DATA lt_empty TYPE zif_abapgit_definitions=>ty_tadir_tt.

    DATA(lv_commit) = simple_graph( ).
    zcl_abapgit_ortec_obj_index=>walk_filtered(
      iv_repo_key     = mc_repo
      iv_commit       = lv_commit
      io_dot          = mo_dot
      iv_devclass     = mc_devclass
      it_filter       = lt_empty
      iv_context_hash = mv_context ).
    SELECT COUNT(*) FROM zaog_obj_pidx INTO @DATA(lv_pidx) WHERE repo_key = @mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_pidx exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = count_cover( lv_commit ) exp = 0 ).

    TRY.
        zcl_abapgit_ortec_obj_index=>walk_filtered(
          iv_repo_key     = mc_repo
          iv_commit       = mc_bogus
          io_dot          = mo_dot
          iv_devclass     = mc_devclass
          it_filter       = lt_empty
          iv_context_hash = mv_context ).
        cl_abap_unit_assert=>fail( 'A missing commit must raise even without filter' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( act = count_cover( mc_bogus ) exp = 0 ).
  ENDMETHOD.

  METHOD coverage_empty_filter.
    DATA lt_empty TYPE zif_abapgit_definitions=>ty_tadir_tt.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_index=>ensure_filtered_coverage(
      iv_repo_key     = mc_repo
      iv_commit       = mc_bogus
      io_dot          = mo_dot
      iv_devclass     = mc_devclass
      it_filter       = lt_empty
      iv_context_hash = mv_context ) ).
  ENDMETHOD.

  METHOD files_no_rows_after_coverage.
    add_cover( iv_commit = mc_bogus iv_type = 'PROG' iv_name = 'ZNONE'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_no_files ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = mc_bogus
      ii_obj_filter = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZNONE' ) ) )
      io_dot        = mo_dot
      iv_devclass   = mc_devclass ) ).
  ENDMETHOD.

  METHOD files_rebuild_drops_subpackage.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lv_sub_pkg TYPE devclass.

    lv_sub_pkg = |{ mc_devclass }_A|.

    DATA(lv_blob_1) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                           iv_data = '48656C6C6F' ).
    DATA(lv_blob_2) = put( iv_type = zif_abapgit_git_definitions=>c_type-blob
                           iv_data = '576F726C64' ).
    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-file name = 'package.devc.xml' sha1 = lv_blob_2 ) ).
    DATA(lv_sub) = put_tree( lt_nodes ).
    lt_nodes = VALUE #(
      ( chmod = zif_abapgit_git_definitions=>c_chmod-dir  name = 'a'                sha1 = lv_sub )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file name = 'package.devc.xml' sha1 = lv_blob_2 )
      ( chmod = zif_abapgit_git_definitions=>c_chmod-file name = 'zprog.prog.abap'  sha1 = lv_blob_1 ) ).
    DATA(lv_src) = put_tree( lt_nodes ).
    lt_nodes = VALUE #( ( chmod = zif_abapgit_git_definitions=>c_chmod-dir name = 'src' sha1 = lv_src ) ).
    DATA(lv_commit) = put_commit( put_tree( lt_nodes ) ).

    " Warm coverage whose partial rows point to a blob that is not stored.
    add_cover( iv_commit = lv_commit iv_type = 'PROG' iv_name = 'ZPROG'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_cover( iv_commit = lv_commit iv_type = 'DEVC' iv_name = mc_devclass
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_cover( iv_commit = lv_commit iv_type = 'DEVC' iv_name = lv_sub_pkg
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_pidx( iv_commit = lv_commit iv_type = 'PROG' iv_name = 'ZPROG'
              iv_path = '/src/' iv_file = 'zprog.prog.abap' ).
    add_pidx( iv_commit = lv_commit iv_type = 'DEVC' iv_name = mc_devclass
              iv_path = '/src/' iv_file = 'package.devc.xml' ).

    DATA(lt_files) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit
      ii_obj_filter = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #(
                        ( object = 'PROG' obj_name = 'ZPROG' )
                        ( object = 'DEVC' obj_name = mc_devclass )
                        ( object = 'DEVC' obj_name = lv_sub_pkg ) ) )
      io_dot        = mo_dot
      iv_devclass   = mc_devclass ).

    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit iv_context_hash = mv_context )
      msg = 'The stale rows must have forced a COMPLETE rebuild' ).
    cl_abap_unit_assert=>assert_table_contains(
      line  = VALUE zif_abapgit_git_definitions=>ty_file(
        path = '/src/' filename = 'zprog.prog.abap' sha1 = lv_blob_1 data = '48656C6C6F' )
      table = lt_files ).
    cl_abap_unit_assert=>assert_table_not_contains(
      line  = VALUE zif_abapgit_git_definitions=>ty_file(
        path = '/src/a/' filename = 'package.devc.xml' sha1 = lv_blob_2 data = '576F726C64' )
      table = lt_files
      msg   = 'A subpackage DEVC row outside the requested package path must be dropped' ).
  ENDMETHOD.

  METHOD files_rebuild_no_devc_rows.
    DATA(lv_commit) = simple_graph( ).

    add_cover( iv_commit = lv_commit iv_type = 'PROG' iv_name = 'ZPROG'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_cover( iv_commit = lv_commit iv_type = 'DEVC' iv_name = mc_devclass
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-resolved_no_files ).
    add_pidx( iv_commit = lv_commit iv_type = 'PROG' iv_name = 'ZPROG'
              iv_path = '/src/' iv_file = 'zprog.prog.abap' ).

    DATA(lt_files) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit
      ii_obj_filter = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #(
                        ( object = 'PROG' obj_name = 'ZPROG' )
                        ( object = 'DEVC' obj_name = mc_devclass ) ) )
      io_dot        = mo_dot
      iv_devclass   = mc_devclass ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files ) exp = 1
      msg = 'The graph has no package file; only the program is served after the rebuild' ).
    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-filename exp = 'zprog.prog.abap' ).
  ENDMETHOD.

  METHOD files_rebuild_without_devc.
    DATA(lv_commit) = simple_graph( ).

    add_cover( iv_commit = lv_commit iv_type = 'PROG' iv_name = 'ZPROG'
               iv_status = zcl_abapgit_ortec_obj_cover=>cs_resolution-found ).
    add_pidx( iv_commit = lv_commit iv_type = 'PROG' iv_name = 'ZPROG'
              iv_path = '/src/' iv_file = 'zprog.prog.abap' ).

    DATA(lt_files) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit
      ii_obj_filter = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZPROG' ) ) )
      io_dot        = mo_dot
      iv_devclass   = mc_devclass ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-data exp = CONV xstring( '48656C6C6F' ) ).
    cl_abap_unit_assert=>assert_true(
      act = zcl_abapgit_ortec_obj_index=>is_index_ready(
        iv_repo_key = mc_repo iv_commit = lv_commit iv_context_hash = mv_context ) ).
  ENDMETHOD.

  METHOD files_from_ready_index.
    DATA(lv_commit) = simple_graph( ).
    zcl_abapgit_ortec_obj_index=>rebuild_index(
      iv_repo_key = mc_repo iv_commit = lv_commit io_dot = mo_dot
      iv_devclass = mc_devclass iv_context_hash = mv_context ).

    DATA(lt_files) = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit
      ii_obj_filter = NEW zcl_abapgit_object_filter_obj( it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZPROG' ) ) )
      io_dot        = mo_dot
      iv_devclass   = mc_devclass ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_files ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_files[ 1 ]-filename exp = 'zprog.prog.abap' ).
    cl_abap_unit_assert=>assert_equals( act = count_cover( lv_commit ) exp = 0
      msg = 'The warm COMPLETE path neither walks nor writes coverage' ).
  ENDMETHOD.

ENDCLASS.
