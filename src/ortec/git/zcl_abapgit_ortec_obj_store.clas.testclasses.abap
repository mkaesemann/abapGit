CLASS ltcl_obj_store_cov DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_obj_store DEFINITION LOCAL FRIENDS ltcl_obj_store ltcl_obj_store_cov.
CLASS ltcl_obj_store DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOG_TEST_01'.
    METHODS setup. METHODS teardown.
    METHODS store_and_get FOR TESTING RAISING cx_static_check.
    METHODS bulk_fetch_dedups_input FOR TESTING RAISING cx_static_check.
    METHODS bulk_fetch_uses_pkg_size FOR TESTING RAISING cx_static_check.
    METHODS bulk_fetch_empty_no_sql FOR TESTING RAISING cx_static_check.
    METHODS bulk_fetch_preserves_where FOR TESTING RAISING cx_static_check.
    METHODS bulk_fetch_large_n_small_k FOR TESTING RAISING cx_static_check.
    METHODS bulk_fetch_no_per_key_sql FOR TESTING RAISING cx_static_check.
    METHODS not_found FOR TESTING RAISING cx_static_check.
    METHODS get_objects_bulk FOR TESTING RAISING cx_static_check.
    METHODS get_objects_missing FOR TESTING RAISING cx_static_check.
    METHODS available_ignores_missing FOR TESTING RAISING cx_static_check.
    METHODS available_deduplicates FOR TESTING RAISING cx_static_check.
    METHODS reachable_objects_graph FOR TESTING RAISING cx_static_check.
    METHODS reachable_objects_missing_tree FOR TESTING RAISING cx_static_check.
    METHODS reachable_ignores_extra_ready FOR TESTING RAISING cx_static_check.
    METHODS reachable_sha1s_graph FOR TESTING RAISING cx_static_check.
    METHODS reachable_sha1s_missing_blob FOR TESTING RAISING cx_static_check.
    METHODS verify_closure_ok FOR TESTING RAISING cx_static_check.
    METHODS verify_closure_missing_tree FOR TESTING RAISING cx_static_check.
    METHODS verify_closure_missing_blob_ok FOR TESTING RAISING cx_static_check.
    METHODS missing_sha1s_none FOR TESTING RAISING cx_static_check.
    METHODS missing_sha1s_some FOR TESTING RAISING cx_static_check.
    METHODS object_state_constants FOR TESTING RAISING cx_static_check.
    METHODS active_repo_key_fallback FOR TESTING RAISING cx_static_check.
ENDCLASS.
CLASS ltcl_obj_store IMPLEMENTATION.
  METHOD setup.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls = 0.
  ENDMETHOD.
  METHOD teardown.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    ROLLBACK WORK.  "#EC CI_ROLLBACK
    " mv_cache_repo_key is CLASS-DATA (session-global) - reset it so a
    " set_active_repo_key( mc_repo ) call in one test cannot leak into an
    " unrelated test that relies on a blank/uninitialized active repo.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls = 0.
  ENDMETHOD.
  METHOD bulk_fetch_dedups_input.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_data TYPE xstring VALUE '415641494C41424C45'.
    CONSTANTS lc_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '4444444444444444444444444444444444444444'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lc_sha1
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_data ).

    APPEND lc_sha1 TO lt_sha1s.
    APPEND lc_sha1 TO lt_sha1s.
    APPEND lc_sha1 TO lt_sha1s.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_objects(
      iv_repo_key   = mc_repo
      it_sha1s      = lt_sha1s
      iv_bulk_fetch = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 1
      msg = 'Duplicate input SHA1s must be deduplicated' ).
  ENDMETHOD.
  METHOD bulk_fetch_uses_pkg_size.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_data TYPE xstring VALUE '41'.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_i TYPE i.
    CONSTANTS lc_count TYPE i VALUE 1500.

    " 1500 > c_select_package_size (1000): must reproduce the bounded-
    " package class of the DBSQL_STMNT_TOO_LARGE incident (40,891 entries)
    " without requiring millions of real objects.
    DO lc_count TIMES.
      lv_i = sy-index.
      lv_sha1 = |{ lv_i WIDTH = 40 ALIGN = RIGHT PAD = '0' }|.
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = lv_sha1
        iv_type     = zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv_data ).
      APPEND lv_sha1 TO lt_sha1s.
    ENDDO.

    " Force a genuine cache miss for every SHA1 (as in the live incident,
    " where the session cache was cold for the target repo/commit).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).

    lt_objects = zcl_abapgit_ortec_obj_store=>get_objects(
      iv_repo_key   = mc_repo
      it_sha1s      = lt_sha1s
      iv_bulk_fetch = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = lc_count
      msg = 'Complete result set must be preserved across package boundaries' ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls
      exp = 2
      msg = '1500 entries at package size 1000 must use exactly 2 bounded SQL packages' ).
  ENDMETHOD.
  METHOD bulk_fetch_empty_no_sql.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_objects(
      iv_repo_key   = mc_repo
      it_sha1s      = lt_sha1s
      iv_bulk_fetch = abap_true ).

    cl_abap_unit_assert=>assert_initial( lt_objects ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls
      exp = 0
      msg = 'Empty input must execute zero SQL' ).
  ENDMETHOD.
  METHOD bulk_fetch_preserves_where.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_data TYPE xstring VALUE '41'.
    CONSTANTS lc_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '5555555555555555555555555555555555555555'.

    " A staged ('D'-status) row with a matching SHA1 must remain invisible -
    " read_object_rows is hard-coded to status = 'R' and chunking must not
    " change that predicate.
    INSERT zaog_obj_store FROM @( VALUE #(
      repo_key = mc_repo
      obj_sha1 = lc_sha1
      obj_type = zif_abapgit_git_definitions=>c_type-blob
      status   = 'D'
      obj_data = lv_data ) ).
    COMMIT WORK.

    APPEND lc_sha1 TO lt_sha1s.

    TRY.
        lt_objects = zcl_abapgit_ortec_obj_store=>get_objects(
          iv_repo_key   = mc_repo
          it_sha1s      = lt_sha1s
          iv_bulk_fetch = abap_true ).
        cl_abap_unit_assert=>fail( 'Staged (D-status) row must not be visible' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.
  METHOD bulk_fetch_large_n_small_k.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_data TYPE xstring VALUE '415641494C41424C45'.
    CONSTANTS lc_other_repo TYPE c LENGTH 12 VALUE 'ZAOG_TEST_02'.
    CONSTANTS lc_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '6666666666666666666666666666666666666666'.
    DATA lv_other_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_i TYPE i.

    " Simulate a large repository N under an UNRELATED repo_key.
    DO 50 TIMES.
      lv_i = sy-index.
      lv_other_sha1 = |{ lv_i WIDTH = 40 ALIGN = RIGHT PAD = '0' }|.
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = lc_other_repo
        iv_sha1     = lv_other_sha1
        iv_type     = zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv_data ).
    ENDDO.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lc_sha1
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_data ).

    APPEND lc_sha1 TO lt_sha1s.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_objects(
      iv_repo_key   = mc_repo
      it_sha1s      = lt_sha1s
      iv_bulk_fetch = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 1
      msg = 'A small K request must be unaffected by an unrelated large N' ).

    DELETE FROM zaog_obj_store WHERE repo_key = lc_other_repo.
    COMMIT WORK.  "#EC CI_ROLLBACK
  ENDMETHOD.
  METHOD bulk_fetch_no_per_key_sql.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_data TYPE xstring VALUE '41'.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_i TYPE i.
    CONSTANTS lc_count TYPE i VALUE 250.

    DO lc_count TIMES.
      lv_i = sy-index.
      lv_sha1 = |{ lv_i WIDTH = 40 ALIGN = RIGHT PAD = '0' }|.
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = lv_sha1
        iv_type     = zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv_data ).
      APPEND lv_sha1 TO lt_sha1s.
    ENDDO.

    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).

    lt_objects = zcl_abapgit_ortec_obj_store=>get_objects(
      iv_repo_key   = mc_repo
      it_sha1s      = lt_sha1s
      iv_bulk_fetch = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls
      exp = 1
      msg = 'A 250-entry set below package size must use exactly one SQL call, never per-key SQL' ).
  ENDMETHOD.
  METHOD store_and_get.
    DATA lv TYPE xstring. DATA ls TYPE zif_abapgit_definitions=>ty_object. lv = '48656C6C6F'.
    zcl_abapgit_ortec_obj_store=>store_object( iv_repo_key = mc_repo iv_sha1 = 'aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d' iv_type = 'blob' iv_data = lv ).
    ls = zcl_abapgit_ortec_obj_store=>get_object( iv_repo_key = mc_repo iv_sha1 = 'aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d' ).
    cl_abap_unit_assert=>assert_equals( act = ls-sha1 exp = 'aaf4c61ddcc5e8a2dabede0f3b482cd9aea9434d' ).
  ENDMETHOD.
  METHOD not_found.
    TRY. zcl_abapgit_ortec_obj_store=>get_object( iv_repo_key = mc_repo iv_sha1 = 'ffffffffffffffffffffffffffffffffffffffff' ). cl_abap_unit_assert=>fail( ). CATCH zcx_abapgit_ortec_git. ENDTRY.
  ENDMETHOD.
  METHOD get_objects_bulk.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_first TYPE xstring.
    DATA lv_second TYPE xstring.

    lv_first = '31'.
    lv_second = '32'.
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = '1111111111111111111111111111111111111111'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_first ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = '2222222222222222222222222222222222222222'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_second ).

    APPEND '1111111111111111111111111111111111111111' TO lt_sha1s.
    APPEND '2222222222222222222222222222222222222222' TO lt_sha1s.
    APPEND '1111111111111111111111111111111111111111' TO lt_sha1s.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_objects(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 2
      msg = 'Duplicate SHA input is read once' ).
    READ TABLE lt_objects TRANSPORTING NO FIELDS
         WITH KEY type COMPONENTS type = zif_abapgit_git_definitions=>c_type-blob
                                  sha1 = '2222222222222222222222222222222222222222'.
    cl_abap_unit_assert=>assert_subrc( msg = 'Second blob was read' ).
  ENDMETHOD.
  METHOD get_objects_missing.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND 'ffffffffffffffffffffffffffffffffffffffff' TO lt_sha1s.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_objects(
          iv_repo_key = mc_repo
          it_sha1s    = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'Missing bulk object must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.
  METHOD available_ignores_missing.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_data TYPE xstring VALUE '415641494C41424C45'.
    CONSTANTS lc_present TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '3333333333333333333333333333333333333333'.
    CONSTANTS lc_missing TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE 'FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lc_present
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_data ).

    APPEND lc_present TO lt_sha1s.
    APPEND lc_missing TO lt_sha1s.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_available_objects(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 1
      msg = 'Missing candidates are ignored rather than raised' ).

    cl_abap_unit_assert=>assert_equals(
      act = lt_objects[ 1 ]-sha1
      exp = lc_present ).
  ENDMETHOD.

  METHOD available_deduplicates.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_data TYPE xstring VALUE '4445445550'.
    CONSTANTS lc_present TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '4444444444444444444444444444444444444444'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lc_present
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_data ).

    APPEND lc_present TO lt_sha1s.
    APPEND lc_present TO lt_sha1s.
    APPEND lc_present TO lt_sha1s.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_available_objects(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 1
      msg = 'Duplicate candidate SHA1 values are returned once' ).
  ENDMETHOD.

  METHOD reachable_objects_graph.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_expanded TYPE zif_abapgit_git_definitions=>ty_expanded_tt.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_blob_data = '48656C6C6F'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'hello.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree = lv_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    lt_objects = zcl_abapgit_ortec_obj_store=>get_reachable_objects(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 3
      msg = 'Commit tree and blob are reachable' ).

    lt_expanded = zcl_abapgit_git_objects=>full_tree(
      it_objects = lt_objects
      iv_parent  = lv_commit_sha ).
    READ TABLE lt_expanded TRANSPORTING NO FIELDS WITH KEY path_name COMPONENTS path = '/' name = 'hello.txt'.
    cl_abap_unit_assert=>assert_subrc( msg = 'Reconstituted objects are full_tree-safe' ).
  ENDMETHOD.
  METHOD reachable_objects_missing_tree.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    ls_commit-tree = '3333333333333333333333333333333333333333'.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'missing tree'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).

    TRY.
        zcl_abapgit_ortec_obj_store=>get_reachable_objects(
          iv_repo_key = mc_repo
          iv_commit   = lv_commit_sha ).
        cl_abap_unit_assert=>fail( 'Missing reachable tree must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.
  METHOD reachable_ignores_extra_ready.
    " INCIDENT variant_b_d2_it8_system_no_roll_timeout regression: before the
    " fix, get_reachable_objects called populate_cache(), which issued one
    " unbounded SELECT * FROM zaog_obj_store WHERE repo_key = iv_repo_key AND
    " status = 'R' - loading every READY row (including full blob payloads)
    " ever stored for the repository, not just this commit's reachable set.
    " This asserts the fix: with many unrelated READY rows already present
    " for the same repo_key (simulating several other branches already
    " buffered), get_reachable_objects still returns exactly the commit's
    " own reachable set, proving the per-level get_objects walk alone -
    " never a full-repo preload - drives the result.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_extra_data TYPE xstring.
    DATA lv_extra_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_idx TYPE i.
    DATA lv_idx_c TYPE c LENGTH 4.

    lv_blob_data = '48656C6C6F'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'hello.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree = lv_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'reachable_ignores_extra_ready'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    " Simulate several other already-buffered branches: many unrelated READY
    " blob rows for the SAME repo_key, none of them reachable from the
    " commit above.
    DO 50 TIMES.
      lv_idx = sy-index.
      lv_idx_c = lv_idx.
      lv_extra_data = lv_blob_data && lv_idx_c.
      lv_extra_sha = zcl_abapgit_hash=>sha1_blob( lv_extra_data ).
      zcl_abapgit_ortec_obj_store=>store_object(
        iv_repo_key = mc_repo
        iv_sha1     = lv_extra_sha
        iv_type     = zif_abapgit_git_definitions=>c_type-blob
        iv_data     = lv_extra_data ).
    ENDDO.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_reachable_objects(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_objects )
      exp = 3
      msg = 'get_reachable_objects must return exactly the reachable set, ' &&
            'never the whole repo object store' ).
  ENDMETHOD.
  METHOD reachable_sha1s_graph.
    " get_reachable_sha1s must return the exact same commit+tree+blob SHA1
    " set as get_reachable_objects, without ever reading blob DATA - this
    " test only verifies the identity set is correct (that blob content is
    " never touched is verified by construction: this method contains no
    " get_objects call for blob SHA1s at all, only get_present_sha1s).
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_blob_data = '48656C6C6F'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'hello.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree = lv_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    lt_sha1s = zcl_abapgit_ortec_obj_store=>get_reachable_sha1s(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_sha1s )
      exp = 3
      msg = 'Commit, tree and blob SHA1s are all reachable' ).
    READ TABLE lt_sha1s TRANSPORTING NO FIELDS WITH KEY table_line = lv_commit_sha.
    cl_abap_unit_assert=>assert_subrc( msg = 'Commit SHA1 present' ).
    READ TABLE lt_sha1s TRANSPORTING NO FIELDS WITH KEY table_line = lv_tree_sha.
    cl_abap_unit_assert=>assert_subrc( msg = 'Tree SHA1 present' ).
    READ TABLE lt_sha1s TRANSPORTING NO FIELDS WITH KEY table_line = lv_blob_sha.
    cl_abap_unit_assert=>assert_subrc( msg = 'Blob SHA1 present (proven via existence check, not content read)' ).
  ENDMETHOD.
  METHOD reachable_sha1s_missing_blob.
    " Regression for the SYSTEM_NO_ROLL memory fix: get_reachable_sha1s
    " proves blob presence via get_present_sha1s (SHA1-only) instead of
    " get_objects (which would fetch and require full blob DATA) - this
    " test pins that a genuinely missing blob is still correctly detected
    " and raises, exactly like get_reachable_objects would.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    " Blob deliberately never stored - only referenced by the tree.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'missing.txt'.
    ls_node-sha1  = '5555555555555555555555555555555555555555'.
    APPEND ls_node TO lt_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree = lv_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'missing blob'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).

    TRY.
        zcl_abapgit_ortec_obj_store=>get_reachable_sha1s(
          iv_repo_key = mc_repo
          iv_commit   = lv_commit_sha ).
        cl_abap_unit_assert=>fail( 'Missing reachable blob must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.
  METHOD verify_closure_ok.
    " Package B design §6: verify_tree_closure must succeed for a fully
    " present commit+tree closure regardless of whether the referenced
    " blob is stored - it is deliberately blob-blind.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'hello.txt'.
    ls_node-sha1  = '48656C6C6F48656C6C6F48656C6C6F48656C6C6F'.
    APPEND ls_node TO lt_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree = lv_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'closure ok'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).

    " Blob deliberately never stored - must not matter.
    zcl_abapgit_ortec_obj_store=>verify_tree_closure(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).
  ENDMETHOD.
  METHOD verify_closure_missing_tree.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    ls_commit-tree = '7777777777777777777777777777777777777777'.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'closure missing tree'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).

    TRY.
        zcl_abapgit_ortec_obj_store=>verify_tree_closure(
          iv_repo_key = mc_repo
          iv_commit   = lv_commit_sha ).
        cl_abap_unit_assert=>fail( 'Missing reachable tree must raise' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.
  ENDMETHOD.
  METHOD verify_closure_missing_blob_ok.
    " Regression pin: unlike get_reachable_sha1s, a missing blob referenced
    " by an otherwise-complete tree must NOT raise - this is the entire
    " point of verify_tree_closure existing separately (Package B design
    " §6): filtered/blobless historical blobs are promised, not corrupt.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'missing.txt'.
    ls_node-sha1  = '8888888888888888888888888888888888888888'.
    APPEND ls_node TO lt_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree = lv_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'closure missing blob ok'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).

    zcl_abapgit_ortec_obj_store=>verify_tree_closure(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).
  ENDMETHOD.
  METHOD missing_sha1s_none.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_missing TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv TYPE xstring.
    lv = '31'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = '4444444444444444444444444444444444444444'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv ).

    APPEND '4444444444444444444444444444444444444444' TO lt_sha1s.

    lt_missing = zcl_abapgit_ortec_obj_store=>get_missing_sha1s(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_initial(
      act = lt_missing
      msg = 'A fully-stored SHA1 must not be reported missing' ).
  ENDMETHOD.
  METHOD missing_sha1s_some.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_missing TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv TYPE xstring.
    lv = '31'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = '5555555555555555555555555555555555555555'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv ).

    APPEND '5555555555555555555555555555555555555555' TO lt_sha1s.
    APPEND '6666666666666666666666666666666666666666' TO lt_sha1s.

    lt_missing = zcl_abapgit_ortec_obj_store=>get_missing_sha1s(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_missing )
      exp = 1
      msg = 'Only the non-stored SHA1 should be reported missing' ).
    READ TABLE lt_missing WITH KEY table_line = '6666666666666666666666666666666666666666'
      TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( msg = 'The specific missing SHA1 must be in the result' ).
  ENDMETHOD.
  METHOD object_state_constants.
    " The boolean found/not-found model is deliberately abolished (target
    " design section 2): every object/path resolution must land on exactly
    " one of six explicit states. This locks the six string values so a
    " future typo/rename cannot silently change what callers compare
    " against.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>cs_object_state-loaded
      exp = 'LOADED' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>cs_object_state-indexed_needs_load
      exp = 'INDEXED_NEEDS_LOAD' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>cs_object_state-not_buffered
      exp = 'NOT_BUFFERED' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>cs_object_state-unknown_needs_fetch
      exp = 'UNKNOWN_NEEDS_FETCH' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>cs_object_state-confirmed_absent
      exp = 'CONFIRMED_ABSENT' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>cs_object_state-corrupt_or_incomplete
      exp = 'CORRUPT_OR_INCOMPLETE' ).
  ENDMETHOD.
  METHOD active_repo_key_fallback.
    " Regression coverage for the ES6 branch-switch incident: zcl_abapgit_git_
    " delta's delta-base fallback calls get_object with a blank iv_repo_key,
    " relying entirely on set_active_repo_key having been called first with
    " the correct repo (there is no repo context in that call chain's own
    " signature). Verify both halves: blank/wrong active key must fail, and
    " the correct one, once set, must resolve.
    DATA lv TYPE xstring.
    DATA ls TYPE zif_abapgit_definitions=>ty_object.
    lv = '48656C6C6F'.
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = '7777777777777777777777777777777777777777'
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv ).

    " No active repo key set (fresh/invalidated cache) - blank iv_repo_key
    " must fail rather than silently guessing.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_object(
          iv_sha1 = '7777777777777777777777777777777777777777' ).
        cl_abap_unit_assert=>fail( 'Blank repo_key must not resolve without an active key' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.

    " A stale, unrelated active key must not leak into this lookup either.
    zcl_abapgit_ortec_obj_store=>set_active_repo_key( 'OTHER_REPO01' ).
    TRY.
        zcl_abapgit_ortec_obj_store=>get_object(
          iv_sha1 = '7777777777777777777777777777777777777777' ).
        cl_abap_unit_assert=>fail( 'A stale, unrelated active repo_key must not resolve this object' ).
      CATCH zcx_abapgit_ortec_git.
    ENDTRY.

    " Once explicitly set to the correct repo, the blank-iv_repo_key fallback
    " must resolve reliably.
    zcl_abapgit_ortec_obj_store=>set_active_repo_key( mc_repo ).
    ls = zcl_abapgit_ortec_obj_store=>get_object(
      iv_sha1 = '7777777777777777777777777777777777777777' ).
    cl_abap_unit_assert=>assert_equals(
      act = ls-sha1
      exp = '7777777777777777777777777777777777777777'
      msg = 'Blank iv_repo_key must resolve via the explicitly set active repo key' ).
  ENDMETHOD.
ENDCLASS.

CLASS ltcl_completeness_gate DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_CMPLT1'.
    METHODS setup. METHODS teardown.
    METHODS has_dangling_delta_base_none  FOR TESTING RAISING cx_static_check.
    METHODS has_dangling_delta_base_found FOR TESTING RAISING cx_static_check.
    "! Slice 2C: is_commit_complete now delegates entirely to
    "! zcl_abapgit_ortec_mat_state=>is_graph_have_eligible (Slice 1's O(1)
    "! certified-graph read) instead of walking zaog_obj_store. A commit is
    "! only have-eligible once explicitly certified via
    "! begin_attempt->mark_graph_complete (or ->mark_full_complete) -
    "! object-store presence alone is no longer sufficient, by design (no
    "! auto-backfill, Slice 1's own guarantee).
    METHODS complete_false_missing_object FOR TESTING RAISING cx_static_check.
    METHODS complete_true_when_ready FOR TESTING RAISING cx_static_check.
    "! Regression: completeness must NOT require the stage-filter index
    "! (zcl_abapgit_ortec_obj_index) to have ever been built for this
    "! commit - that index is only built by a filtered Stage/Diff
    "! resolution, so gating "have" eligibility on it meant a commit
    "! reached via a plain pull/branch-switch could never be offered as a
    "! have even when fully fetched, silently disabling incremental fetch
    "! for every branch that was never filter-staged.
    METHODS complete_true_without_index FOR TESTING RAISING cx_static_check.
    "! A commit with no zaog_commit_hist row at all (never certified) must
    "! be reported not-eligible, even when every reachable object is
    "! physically present in zaog_obj_store - proves the delegation to
    "! is_graph_have_eligible actually gates on certification, not on
    "! object presence.
    METHODS complete_false_uncertified FOR TESTING RAISING cx_static_check.
    "! hist_level = FULL_COMPLETE must also be reported have-eligible (not
    "! just GRAPH_COMPLETE).
    METHODS complete_true_full_complete FOR TESTING RAISING cx_static_check.
ENDCLASS.
CLASS ltcl_completeness_gate IMPLEMENTATION.
  METHOD setup.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    DELETE FROM zaog_obj_index WHERE repo_key = mc_repo.
    DELETE FROM zaog_pack_idx WHERE repo_key = mc_repo.
    DELETE FROM zaog_commit_hist WHERE repo_key = mc_repo.
  ENDMETHOD.
  METHOD teardown.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    DELETE FROM zaog_obj_index WHERE repo_key = mc_repo.
    DELETE FROM zaog_pack_idx WHERE repo_key = mc_repo.
    DELETE FROM zaog_commit_hist WHERE repo_key = mc_repo.
    ROLLBACK WORK.
  ENDMETHOD.

  METHOD has_dangling_delta_base_none.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_dangling TYPE abap_bool.

    lv_blob_data = '48656C6C6F'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'hello.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.

    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree = lv_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    APPEND lv_commit_sha TO lt_sha1s.
    APPEND lv_tree_sha TO lt_sha1s.
    APPEND lv_blob_sha TO lt_sha1s.

    lv_dangling = zcl_abapgit_ortec_obj_store=>has_dangling_delta_base(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_dangling
      exp = abap_false
      msg = 'Objects without delta-base references must not be dangling' ).
  ENDMETHOD.

  METHOD has_dangling_delta_base_found.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_dangling TYPE abap_bool.
    DATA lt_entries TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries.
    DATA ls_entry TYPE zcl_abapgit_ortec_pack_index=>ty_index_entry.

    lv_blob_data = '31'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    ls_entry-obj_index = 1.
    ls_entry-obj_sha1 = lv_blob_sha.
    ls_entry-obj_type = zif_abapgit_git_definitions=>c_type-blob.
    ls_entry-dec_status = 'D'.
    ls_entry-delta_base = 'ffffffffffffffffffffffffffffffffffffffff'.
    APPEND ls_entry TO lt_entries.

    zcl_abapgit_ortec_pack_index=>store_entries(
      iv_repo_key = mc_repo
      iv_pack_id  = 'CMPLTTESTPACK000000000000000000'
      it_entries  = lt_entries ).

    APPEND lv_blob_sha TO lt_sha1s.

    lv_dangling = zcl_abapgit_ortec_obj_store=>has_dangling_delta_base(
      iv_repo_key = mc_repo
      it_sha1s    = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_dangling
      exp = abap_true
      msg = 'Missing recorded delta base must be detected as dangling' ).
  ENDMETHOD.

  METHOD complete_false_missing_object.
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
    DATA lv_complete TYPE abap_bool.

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
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_root_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_root_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_src_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_src_tree_data ).
    " Deliberately do NOT store the blob, and deliberately never certify
    " this commit via zcl_abapgit_ortec_mat_state (Slice 2C: is_commit_complete
    " no longer walks zaog_obj_store at all - it delegates to
    " is_graph_have_eligible, which requires an explicit certification row).

    lv_complete = zcl_abapgit_ortec_mat_state=>is_graph_have_eligible(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_complete
      exp = abap_false
      msg = 'An uncertified commit must not be considered complete' ).
  ENDMETHOD.

  METHOD complete_false_uncertified.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_blob_data TYPE xstring.
    DATA lv_blob_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit_data TYPE xstring.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_complete TYPE abap_bool.

    lv_blob_data = '48656C6C6F'.
    lv_blob_sha = zcl_abapgit_hash=>sha1_blob( lv_blob_data ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'hello.txt'.
    ls_node-sha1  = lv_blob_sha.
    APPEND ls_node TO lt_nodes.
    lv_tree_data = zcl_abapgit_git_pack=>encode_tree( lt_nodes ).
    lv_tree_sha = zcl_abapgit_hash=>sha1_tree( lv_tree_data ).

    ls_commit-tree = lv_tree_sha.
    ls_commit-author = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body = 'test'.
    lv_commit_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    lv_commit_sha = zcl_abapgit_hash=>sha1_commit( lv_commit_data ).

    " Every reachable object is fully present - but this commit is
    " deliberately NEVER certified (no begin_attempt/mark_graph_complete
    " call, so zaog_commit_hist has zero rows for it). Proves
    " is_commit_complete now gates on certification, not object presence.
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    lv_complete = zcl_abapgit_ortec_mat_state=>is_graph_have_eligible(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_complete
      exp = abap_false
      msg = 'A fully-present-but-never-certified commit must not be have-eligible ' &&
            '(no auto-backfill from object presence, Slice 1 guarantee)' ).
  ENDMETHOD.

  METHOD complete_true_full_complete.
    DATA lv_commit_sha TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_attempt_id TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.
    DATA lv_complete TYPE abap_bool.

    lv_commit_sha = '3333333333333333333333333333333333333333'.

    lv_attempt_id = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).
    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      iv_attempt_id = lv_attempt_id ).
    zcl_abapgit_ortec_mat_state=>mark_full_complete(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      iv_attempt_id = lv_attempt_id ).

    lv_complete = zcl_abapgit_ortec_mat_state=>is_graph_have_eligible(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_complete
      exp = abap_true
      msg = 'A FULL_COMPLETE commit must be have-eligible, not just GRAPH_COMPLETE' ).
  ENDMETHOD.

  METHOD complete_true_without_index.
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
    DATA lv_complete TYPE abap_bool.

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
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_root_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_root_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_src_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_src_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    " Deliberately never call zcl_abapgit_ortec_obj_index=>get_files_for_filter
    " for this commit - the stage-filter index is never built, exactly like
    " a plain pull/branch-switch that never went through filtered Stage/Diff.
    " Certify the commit's graph via Slice 1's mat_state API - this is what
    " now governs have-eligibility (Slice 2C), not object-store presence or
    " the stage-filter index.
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).
    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      iv_attempt_id = lv_attempt_id ).

    lv_complete = zcl_abapgit_ortec_mat_state=>is_graph_have_eligible(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_complete
      exp = abap_true
      msg = 'A certified (GRAPH_COMPLETE) commit must be eligible as a have even when its ' &&
            'stage-filter index was never built (e.g. reached via a plain pull)' ).
  ENDMETHOD.

  METHOD complete_true_when_ready.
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
    DATA lo_filter TYPE REF TO zcl_abapgit_object_filter_obj.
    DATA lt_files TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA lv_complete TYPE abap_bool.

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
      iv_repo_key = mc_repo
      iv_sha1     = lv_commit_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_commit_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_root_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_root_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_src_tree_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-tree
      iv_data     = lv_src_tree_data ).
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = lv_blob_sha
      iv_type     = zif_abapgit_git_definitions=>c_type-blob
      iv_data     = lv_blob_data ).

    lo_dot = zcl_abapgit_dot_abapgit=>build_default( ).
    lo_filter = NEW #( it_filter = VALUE #( ( object = 'PROG' obj_name = 'ZPROGRAM' ) ) ).

    lt_files = zcl_abapgit_ortec_obj_index=>get_files_for_filter(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      ii_obj_filter = lo_filter
      io_dot        = lo_dot
      iv_devclass   = '$PACK' ).

    cl_abap_unit_assert=>assert_equals(
      act = lines( lt_files )
      exp = 1
      msg = 'Filtered index build must resolve one matching file' ).

    " Certify the commit's graph via Slice 1's mat_state API - Slice 2C:
    " is_commit_complete no longer infers completeness from index/object-
    " store state, it delegates entirely to is_graph_have_eligible.
    DATA(lv_attempt_id) = zcl_abapgit_ortec_mat_state=>begin_attempt(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).
    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
      iv_repo_key   = mc_repo
      iv_commit     = lv_commit_sha
      iv_attempt_id = lv_attempt_id ).

    lv_complete = zcl_abapgit_ortec_mat_state=>is_graph_have_eligible(
      iv_repo_key = mc_repo
      iv_commit   = lv_commit_sha ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_complete
      exp = abap_true
      msg = 'Index-ready AND certified commit must pass' ).
  ENDMETHOD.
ENDCLASS.

"! Coverage for the remaining object-store paths: bulk store, full-repo cache,
"! staged delta reads, walker error branches, chunk boundaries and cache bounds.
CLASS ltcl_obj_store_cov DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key VALUE 'ZAOGT_OSCOV'.
    CONSTANTS mc_bulk TYPE i VALUE 1000.
    METHODS setup.
    METHODS teardown.
    METHODS cleanup.
    METHODS store
      IMPORTING iv_type        TYPE zif_abapgit_git_definitions=>ty_type
                iv_data        TYPE xstring
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS store_tree
      IMPORTING it_nodes       TYPE zcl_abapgit_git_pack=>ty_nodes_tt
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    METHODS store_commit
      IMPORTING iv_tree        TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_parent      TYPE zif_abapgit_git_definitions=>ty_sha1 OPTIONAL
                iv_parent2     TYPE zif_abapgit_git_definitions=>ty_sha1 OPTIONAL
      RETURNING VALUE(rv_sha1) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.
    "! Inserts mc_bulk rows with the given status and returns their SHA1s
    METHODS insert_bulk
      IMPORTING iv_status       TYPE zaog_obj_store-status
                iv_prefix       TYPE string
      RETURNING VALUE(rt_sha1s) TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    "! Every walker must raise for the given commit
    METHODS assert_walkers_raise
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
                iv_msg    TYPE string.

    METHODS store_objects_bulk FOR TESTING RAISING cx_static_check.
    METHODS exists_and_known_commits FOR TESTING RAISING cx_static_check.
    "! get_all_objects preloads the full repo once and reuses it until a store resets the flag
    METHODS all_objects_full_cache FOR TESTING RAISING cx_static_check.
    METHODS clear_repo_removes_rows FOR TESTING RAISING cx_static_check.
    METHODS commit_parents FOR TESTING RAISING cx_static_check.
    METHODS commit_parents_not_utf8 FOR TESTING RAISING cx_static_check.
    "! 'D' rows are visible to get_staged_delta_objects only, from DB and from cache
    METHODS staged_delta_objects FOR TESTING RAISING cx_static_check.
    METHODS staged_delta_chunked FOR TESTING RAISING cx_static_check.
    METHODS staged_delta_errors FOR TESTING RAISING cx_static_check.
    "! submodule, executable, symlink, shared sub-tree and duplicate blobs in one graph
    METHODS walkers_rich_graph FOR TESTING RAISING cx_static_check.
    METHODS walkers_commit_wrong_type FOR TESTING RAISING cx_static_check.
    METHODS walkers_commit_undecodable FOR TESTING RAISING cx_static_check.
    METHODS walkers_tree_not_tree FOR TESTING RAISING cx_static_check.
    METHODS walkers_tree_undecodable FOR TESTING RAISING cx_static_check.
    METHODS reachable_blob_not_blob FOR TESTING RAISING cx_static_check.
    METHODS ready_blobs_ok_and_chunked FOR TESTING RAISING cx_static_check.
    METHODS ready_blobs_wrong_type FOR TESTING RAISING cx_static_check.
    METHODS ready_blobs_missing FOR TESTING RAISING cx_static_check.
    METHODS ready_blobs_no_key_or_input FOR TESTING RAISING cx_static_check.
    METHODS present_and_missing_chunked FOR TESTING RAISING cx_static_check.
    METHODS present_and_missing_trivial FOR TESTING RAISING cx_static_check.
    METHODS dangling_chunked_all_present FOR TESTING RAISING cx_static_check.
    METHODS dangling_trivial_input FOR TESTING RAISING cx_static_check.
    METHODS available_chunked_and_cached FOR TESTING RAISING cx_static_check.
    METHODS reads_require_repo_key FOR TESTING RAISING cx_static_check.
    "! the session cache is evicted when it would exceed its byte bound
    METHODS cache_put_evicts_at_limit FOR TESTING RAISING cx_static_check.
    "! a commit that is not valid UTF-8 makes decode_commit raise in every walker
    METHODS walkers_commit_not_utf8 FOR TESTING RAISING cx_static_check.
    "! a commit whose root tree is empty: no nodes, no blobs
    METHODS walkers_empty_root_tree FOR TESTING RAISING cx_static_check.
    "! get_object with a blank SHA1 finds nothing (get_objects ignores blank keys)
    METHODS get_object_blank_sha1 FOR TESTING RAISING cx_static_check.
    "! a full package of objects without any delta base, then one with a base
    METHODS dangling_chunk_without_bases FOR TESTING RAISING cx_static_check.
    "! a full package of delta bases, none of them stored
    METHODS dangling_chunk_bases_missing FOR TESTING RAISING cx_static_check.
    "! a single object without pack index row has no delta base
    METHODS dangling_single_without_base FOR TESTING RAISING cx_static_check.
    "! full packages of SHA1s that are not stored at all
    METHODS unknown_full_packages FOR TESTING RAISING cx_static_check.
    "! get_all_objects on a repository without rows
    METHODS all_objects_empty_repo FOR TESTING RAISING cx_static_check.
    "! a failed MODIFY in store_object is reported as ORTEC git exception
    METHODS store_object_failure FOR TESTING RAISING cx_static_check.
    "! empty or blank-only input to get_available_objects reads nothing
    METHODS available_empty_input FOR TESTING RAISING cx_static_check.
    "! a stored commit without any data has no header and no parents
    METHODS commit_parents_empty_data FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_obj_store_cov IMPLEMENTATION.

  METHOD setup.
    cleanup( ).
  ENDMETHOD.

  METHOD teardown.
    ROLLBACK WORK. "#EC CI_ROLLBACK
    cleanup( ).
  ENDMETHOD.

  METHOD cleanup.
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    DELETE FROM zaog_pack_idx WHERE repo_key = mc_repo.
    COMMIT WORK.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls = 0.
    zcl_abapgit_ortec_obj_store=>gv_test_fail_store = abap_false.
  ENDMETHOD.

  METHOD store.
    CASE iv_type.
      WHEN zif_abapgit_git_definitions=>c_type-tree.
        rv_sha1 = zcl_abapgit_hash=>sha1_tree( iv_data ).
      WHEN zif_abapgit_git_definitions=>c_type-commit.
        rv_sha1 = zcl_abapgit_hash=>sha1_commit( iv_data ).
      WHEN OTHERS.
        rv_sha1 = zcl_abapgit_hash=>sha1_blob( iv_data ).
    ENDCASE.
    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mc_repo
      iv_sha1     = rv_sha1
      iv_type     = iv_type
      iv_data     = iv_data ).
  ENDMETHOD.

  METHOD store_tree.
    rv_sha1 = store( iv_type = zif_abapgit_git_definitions=>c_type-tree
                     iv_data = zcl_abapgit_git_pack=>encode_tree( it_nodes ) ).
  ENDMETHOD.

  METHOD store_commit.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.

    ls_commit-tree      = iv_tree.
    ls_commit-parent    = iv_parent.
    ls_commit-parent2   = iv_parent2.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = 'coverage'.
    rv_sha1 = store( iv_type = zif_abapgit_git_definitions=>c_type-commit
                     iv_data = zcl_abapgit_git_pack=>encode_commit( ls_commit ) ).
  ENDMETHOD.

  METHOD insert_bulk.
    DATA lt_rows TYPE STANDARD TABLE OF zaog_obj_store WITH DEFAULT KEY.
    DATA ls_row TYPE zaog_obj_store.
    DATA lv_i TYPE i.

    DO mc_bulk TIMES.
      lv_i = sy-index.
      CLEAR ls_row.
      ls_row-repo_key = mc_repo.
      ls_row-obj_sha1 = |{ iv_prefix }{ lv_i WIDTH = 39 ALIGN = RIGHT PAD = '0' }|.
      ls_row-obj_type = zif_abapgit_git_definitions=>c_type-blob.
      ls_row-obj_data = '41'.
      ls_row-obj_size = 1.
      ls_row-status   = iv_status.
      APPEND ls_row TO lt_rows.
      APPEND ls_row-obj_sha1 TO rt_sha1s.
    ENDDO.
    INSERT zaog_obj_store FROM TABLE lt_rows.
  ENDMETHOD.

  METHOD assert_walkers_raise.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_reachable_objects( iv_repo_key = mc_repo iv_commit = iv_commit ).
        cl_abap_unit_assert=>fail( |get_reachable_objects: { iv_msg }| ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_reachable_sha1s( iv_repo_key = mc_repo iv_commit = iv_commit ).
        cl_abap_unit_assert=>fail( |get_reachable_sha1s: { iv_msg }| ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_obj_store=>verify_tree_closure( iv_repo_key = mc_repo iv_commit = iv_commit ).
        cl_abap_unit_assert=>fail( |verify_tree_closure: { iv_msg }| ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_tip_blob_sha1s( iv_repo_key = mc_repo iv_commit = iv_commit ).
        cl_abap_unit_assert=>fail( |get_tip_blob_sha1s: { iv_msg }| ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD store_objects_bulk.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_object TYPE zif_abapgit_definitions=>ty_object.
    DATA lt_empty TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA ls_row TYPE zaog_obj_store.
    DATA lv_count TYPE i.

    ls_object-sha1 = 'a100000000000000000000000000000000000001'.
    ls_object-type = zif_abapgit_git_definitions=>c_type-blob.
    ls_object-data = '414243'.
    APPEND ls_object TO lt_objects.
    ls_object-sha1 = 'a100000000000000000000000000000000000002'.
    ls_object-data = '44'.
    APPEND ls_object TO lt_objects.

    zcl_abapgit_ortec_obj_store=>store_objects(
      iv_repo_key = mc_repo
      it_objects  = lt_objects
      iv_pack_id  = 'PACKX'
      iv_status   = 'D' ).

    SELECT SINGLE * FROM zaog_obj_store INTO ls_row
      WHERE repo_key = mc_repo AND obj_sha1 = 'a100000000000000000000000000000000000001'.
    cl_abap_unit_assert=>assert_subrc( ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-status exp = 'D' ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-pack_id exp = 'PACKX' ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-obj_size exp = 3 ).

    zcl_abapgit_ortec_obj_store=>store_objects( iv_repo_key = mc_repo it_objects = lt_empty ).
    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 2 msg = 'empty store is a no-op' ).
  ENDMETHOD.

  METHOD exists_and_known_commits.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lv_tree TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_commits TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lv_tree = store_tree( lt_nodes ).
    lv_commit = store_commit( lv_tree ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>exists( iv_repo_key = mc_repo iv_sha1 = lv_commit ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>exists(
      iv_repo_key = mc_repo
      iv_sha1     = 'ffffffffffffffffffffffffffffffffffffffff' ) ).

    lt_commits = zcl_abapgit_ortec_obj_store=>get_known_commits( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_commits ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_commits[ 1 ] exp = lv_commit ).
  ENDMETHOD.

  METHOD all_objects_full_cache.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '01' ).
    store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '02' ).
    INSERT zaog_obj_store FROM @( VALUE #(
      repo_key = mc_repo
      obj_sha1 = 'd000000000000000000000000000000000000001'
      obj_type = zif_abapgit_git_definitions=>c_type-blob
      status   = 'D'
      obj_data = '03' ) ).

    lt_objects = zcl_abapgit_ortec_obj_store=>get_all_objects( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 2 msg = 'only READY rows' ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>is_cache_valid( mc_repo ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>is_cache_valid( 'ZAOGT_OTHER' ) ).

    " second call is served from the full cache without SQL
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    lt_objects = zcl_abapgit_ortec_obj_store=>get_all_objects( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 2 msg = 'served from cache' ).

    " a store resets the full-cache flag
    store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '04' ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>is_cache_valid( mc_repo ) ).
    lt_objects = zcl_abapgit_ortec_obj_store=>get_all_objects( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1 msg = 'reloaded from DB' ).

    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_obj_store=>is_cache_valid( space ) ).
  ENDMETHOD.

  METHOD clear_repo_removes_rows.
    DATA lv_count TYPE i.

    store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '01' ).
    zcl_abapgit_ortec_obj_store=>clear_repo( mc_repo ).
    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 ).
  ENDMETHOD.

  METHOD commit_parents.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lv_tree TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_parents TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_data TYPE xstring.

    lv_tree = store_tree( lt_nodes ).
    lv_commit = store_commit(
      iv_tree    = lv_tree
      iv_parent  = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'
      iv_parent2 = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' ).

    " merge commit: both parents in header order
    lt_parents = zcl_abapgit_ortec_obj_store=>get_commit_parents( iv_repo_key = mc_repo iv_sha1 = lv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_parents ) exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lt_parents[ 1 ] exp = 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' ).
    cl_abap_unit_assert=>assert_equals( act = lt_parents[ 2 ] exp = 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb' ).

    " root commit
    lv_commit = store_commit( lv_tree ).
    lt_parents = zcl_abapgit_ortec_obj_store=>get_commit_parents( iv_repo_key = mc_repo iv_sha1 = lv_commit ).
    cl_abap_unit_assert=>assert_initial( lt_parents ).

    " a short 'parent' line is ignored and nothing after the header is parsed
    lv_data = zcl_abapgit_convert=>string_to_xstring_utf8(
      |tree { lv_tree }\nparent short\n\nparent cccccccccccccccccccccccccccccccccccccccc\n| ).
    INSERT zaog_obj_store FROM @( VALUE #(
      repo_key = mc_repo
      obj_sha1 = 'c000000000000000000000000000000000000001'
      obj_type = zif_abapgit_git_definitions=>c_type-commit
      status   = 'R'
      obj_data = lv_data ) ).
    lt_parents = zcl_abapgit_ortec_obj_store=>get_commit_parents(
      iv_repo_key = mc_repo
      iv_sha1     = 'c000000000000000000000000000000000000001' ).
    cl_abap_unit_assert=>assert_initial( lt_parents ).

    " unknown commit
    lt_parents = zcl_abapgit_ortec_obj_store=>get_commit_parents(
      iv_repo_key = mc_repo
      iv_sha1     = 'ffffffffffffffffffffffffffffffffffffffff' ).
    cl_abap_unit_assert=>assert_initial( lt_parents ).
  ENDMETHOD.

  METHOD commit_parents_not_utf8.
    DATA lt_parents TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    INSERT zaog_obj_store FROM @( VALUE #(
      repo_key = mc_repo
      obj_sha1 = 'c000000000000000000000000000000000000002'
      obj_type = zif_abapgit_git_definitions=>c_type-commit
      status   = 'R'
      obj_data = 'C328FF80' ) ).
    lt_parents = zcl_abapgit_ortec_obj_store=>get_commit_parents(
      iv_repo_key = mc_repo
      iv_sha1     = 'c000000000000000000000000000000000000002' ).
    cl_abap_unit_assert=>assert_initial( lt_parents ).
  ENDMETHOD.

  METHOD staged_delta_objects.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lv_ready TYPE zif_abapgit_git_definitions=>ty_sha1.

    INSERT zaog_obj_store FROM @( VALUE #(
      repo_key = mc_repo
      obj_sha1 = 'd000000000000000000000000000000000000001'
      obj_type = zif_abapgit_git_definitions=>c_type-blob
      status   = 'D'
      obj_data = '0D' ) ).
    lv_ready = store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '0E' ).

    APPEND 'd000000000000000000000000000000000000001' TO lt_sha1s.
    APPEND lv_ready TO lt_sha1s.
    APPEND lv_ready TO lt_sha1s.
    APPEND INITIAL LINE TO lt_sha1s.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_staged_delta_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 2 ).

    " second call: both rows are now cache hits (also the 'D' one)
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    lt_objects = zcl_abapgit_ortec_obj_store=>get_staged_delta_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 2 msg = 'served from cache' ).

    " but the 'D' row stays invisible for the READY-only reader
    CLEAR lt_sha1s.
    APPEND 'd000000000000000000000000000000000000001' TO lt_sha1s.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'D row must not be visible to get_objects' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD staged_delta_chunked.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    lt_sha1s = insert_bulk( iv_status = 'D' iv_prefix = 'd' ).
    APPEND store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '0F' ) TO lt_sha1s.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).

    lt_objects = zcl_abapgit_ortec_obj_store=>get_staged_delta_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = mc_bulk + 1 ).
  ENDMETHOD.

  METHOD staged_delta_errors.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    lt_objects = zcl_abapgit_ortec_obj_store=>get_staged_delta_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    cl_abap_unit_assert=>assert_initial( lt_objects ).

    APPEND 'ffffffffffffffffffffffffffffffffffffffff' TO lt_sha1s.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_staged_delta_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'missing staged object must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_obj_store=>get_staged_delta_objects( iv_repo_key = space it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'blank repo key must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD walkers_rich_graph.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA lv_blob1 TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_blob2 TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_sub TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_root TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lv_blob1 = store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '424C4F4231' ).
    lv_blob2 = store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '424C4F4232' ).

    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'g.txt'.
    ls_node-sha1  = lv_blob2.
    APPEND ls_node TO lt_nodes.
    lv_sub = store_tree( lt_nodes ).

    CLEAR lt_nodes.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'a.txt'.
    ls_node-sha1  = lv_blob1.
    APPEND ls_node TO lt_nodes.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-executable.
    ls_node-name  = 'b.sh'.
    ls_node-sha1  = lv_blob2.
    APPEND ls_node TO lt_nodes.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-symbolic_link.
    ls_node-name  = 'c.lnk'.
    ls_node-sha1  = lv_blob1.
    APPEND ls_node TO lt_nodes.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-submodule.
    ls_node-name  = 'd'.
    ls_node-sha1  = 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee'.
    APPEND ls_node TO lt_nodes.
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-dir.
    ls_node-name  = 'e'.
    ls_node-sha1  = lv_sub.
    APPEND ls_node TO lt_nodes.
    ls_node-name  = 'f'.
    APPEND ls_node TO lt_nodes.
    lv_root = store_tree( lt_nodes ).
    lv_commit = store_commit( lv_root ).

    lt_objects = zcl_abapgit_ortec_obj_store=>get_reachable_objects( iv_repo_key = mc_repo iv_commit = lv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 5 msg = 'commit, 2 trees, 2 blobs' ).

    lt_sha1s = zcl_abapgit_ortec_obj_store=>get_reachable_sha1s( iv_repo_key = mc_repo iv_commit = lv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_sha1s ) exp = 5 ).

    lt_sha1s = zcl_abapgit_ortec_obj_store=>get_tip_blob_sha1s( iv_repo_key = mc_repo iv_commit = lv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_sha1s ) exp = 2 msg = 'deduplicated tip blobs' ).
    READ TABLE lt_sha1s WITH KEY table_line = lv_blob1 TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( ).
    READ TABLE lt_sha1s WITH KEY table_line = lv_blob2 TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( ).

    zcl_abapgit_ortec_obj_store=>verify_tree_closure( iv_repo_key = mc_repo iv_commit = lv_commit ).
  ENDMETHOD.

  METHOD walkers_commit_wrong_type.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_sha1 = store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '4E4F54' ).
    assert_walkers_raise( iv_commit = lv_sha1 iv_msg = 'a blob is not a commit' ).
  ENDMETHOD.

  METHOD walkers_commit_undecodable.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.

    " no tree line: decode_commit rejects it
    lv_sha1 = store(
      iv_type = zif_abapgit_git_definitions=>c_type-commit
      iv_data = zcl_abapgit_convert=>string_to_xstring_utf8( |author a\ncommitter c\n\nbody| ) ).
    assert_walkers_raise( iv_commit = lv_sha1 iv_msg = 'undecodable commit' ).
  ENDMETHOD.

  METHOD walkers_tree_not_tree.
    DATA lv_blob TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_blob = store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '54' ).
    lv_commit = store_commit( lv_blob ).
    assert_walkers_raise( iv_commit = lv_commit iv_msg = 'commit tree points to a blob' ).
  ENDMETHOD.

  METHOD walkers_tree_undecodable.
    DATA lv_tree_data TYPE xstring.
    DATA lv_tree TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_null TYPE x LENGTH 1 VALUE '00'.
    DATA lv_raw_sha TYPE x LENGTH 20 VALUE '0102030405060708090A0B0C0D0E0F1011121314'.

    " unknown chmod 123456 makes decode_tree raise
    lv_tree_data = zcl_abapgit_convert=>string_to_xstring_utf8( |123456 bad| ).
    CONCATENATE lv_tree_data lv_null lv_raw_sha INTO lv_tree_data IN BYTE MODE.
    lv_tree = store( iv_type = zif_abapgit_git_definitions=>c_type-tree iv_data = lv_tree_data ).
    lv_commit = store_commit( lv_tree ).
    assert_walkers_raise( iv_commit = lv_commit iv_msg = 'undecodable tree' ).
  ENDMETHOD.

  METHOD reachable_blob_not_blob.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA ls_node LIKE LINE OF lt_nodes.
    DATA lt_empty TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lv_inner TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_root TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.

    " a 'file' entry pointing at a tree object
    lv_inner = store_tree( lt_empty ).
    ls_node-chmod = zif_abapgit_git_definitions=>c_chmod-file.
    ls_node-name  = 'x.txt'.
    ls_node-sha1  = lv_inner.
    APPEND ls_node TO lt_nodes.
    lv_root = store_tree( lt_nodes ).
    lv_commit = store_commit( lv_root ).

    TRY.
        zcl_abapgit_ortec_obj_store=>get_reachable_objects( iv_repo_key = mc_repo iv_commit = lv_commit ).
        cl_abap_unit_assert=>fail( 'file entry pointing at a tree must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD ready_blobs_ok_and_chunked.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lt_sha1s = insert_bulk( iv_status = 'R' iv_prefix = 'b' ).
    APPEND store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '10' ) TO lt_sha1s.
    APPEND INITIAL LINE TO lt_sha1s.

    zcl_abapgit_ortec_obj_store=>verify_ready_blobs( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
  ENDMETHOD.

  METHOD ready_blobs_wrong_type.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_nodes TYPE zcl_abapgit_git_pack=>ty_nodes_tt.

    lt_sha1s = insert_bulk( iv_status = 'R' iv_prefix = 'b' ).
    " the tree lands in the second (remainder) package; a chunk-sized tree set would hit the first
    APPEND store_tree( lt_nodes ) TO lt_sha1s.
    TRY.
        zcl_abapgit_ortec_obj_store=>verify_ready_blobs( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'a READY tree is not a blob' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.

    " wrong type inside a full first package
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
    lt_sha1s = insert_bulk( iv_status = 'R' iv_prefix = 'b' ).
    UPDATE zaog_obj_store SET obj_type = 'tree' WHERE repo_key = mc_repo.
    TRY.
        zcl_abapgit_ortec_obj_store=>verify_ready_blobs( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'READY trees in a full package are not blobs' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD ready_blobs_missing.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND 'ffffffffffffffffffffffffffffffffffffffff' TO lt_sha1s.
    TRY.
        zcl_abapgit_ortec_obj_store=>verify_ready_blobs( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'missing blob must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD ready_blobs_no_key_or_input.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    zcl_abapgit_ortec_obj_store=>verify_ready_blobs( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    TRY.
        zcl_abapgit_ortec_obj_store=>verify_ready_blobs( iv_repo_key = space it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'blank repo key must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD present_and_missing_chunked.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_missing TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lt_sha1s = insert_bulk( iv_status = 'R' iv_prefix = 'b' ).
    APPEND 'ffffffffffffffffffffffffffffffffffffffff' TO lt_sha1s.

    lt_missing = zcl_abapgit_ortec_obj_store=>get_missing_sha1s( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_missing ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_missing[ 1 ] exp = 'ffffffffffffffffffffffffffffffffffffffff' ).
  ENDMETHOD.

  METHOD present_and_missing_trivial.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND 'ffffffffffffffffffffffffffffffffffffffff' TO lt_sha1s.
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_obj_store=>get_missing_sha1s( iv_repo_key = space it_sha1s = lt_sha1s ) ).
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_obj_store=>get_present_sha1s( iv_repo_key = space it_sha1s = lt_sha1s ) ).

    CLEAR lt_sha1s.
    APPEND INITIAL LINE TO lt_sha1s.
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_obj_store=>get_missing_sha1s( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_obj_store=>get_present_sha1s( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).
  ENDMETHOD.

  METHOD dangling_chunked_all_present.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_idx TYPE STANDARD TABLE OF zaog_pack_idx WITH DEFAULT KEY.
    DATA ls_idx TYPE zaog_pack_idx.
    DATA lv_sha1 LIKE LINE OF lt_sha1s.

    " every object is recorded as a delta on a (present) base: two full packages in both steps
    lt_sha1s = insert_bulk( iv_status = 'R' iv_prefix = 'b' ).
    LOOP AT lt_sha1s INTO lv_sha1.
      CLEAR ls_idx.
      ls_idx-repo_key   = mc_repo.
      ls_idx-pack_id    = 'PACKCOV'.
      ls_idx-obj_index  = sy-tabix.
      ls_idx-obj_sha1   = lv_sha1.
      ls_idx-delta_base = lv_sha1.
      ls_idx-dec_status = 'D'.
      APPEND ls_idx TO lt_idx.
    ENDLOOP.
    INSERT zaog_pack_idx FROM TABLE lt_idx.

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).

    " remove one base: now dangling
    DELETE FROM zaog_obj_store WHERE repo_key = mc_repo AND obj_sha1 = lv_sha1.
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).
  ENDMETHOD.

  METHOD dangling_trivial_input.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).
    APPEND 'ffffffffffffffffffffffffffffffffffffffff' TO lt_sha1s.
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = space it_sha1s = lt_sha1s ) ).

    " blank SHA1s only: nothing to look up
    CLEAR lt_sha1s.
    APPEND INITIAL LINE TO lt_sha1s.
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).

    " the row reader issues no SQL for an empty package
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_store=>read_object_rows(
      iv_repo_key = mc_repo
      it_sha1s    = VALUE #( ) ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls exp = 0 ).
  ENDMETHOD.

  METHOD available_chunked_and_cached.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    lt_sha1s = insert_bulk( iv_status = 'R' iv_prefix = 'b' ).
    APPEND store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '11' ) TO lt_sha1s.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).

    lt_objects = zcl_abapgit_ortec_obj_store=>get_available_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = mc_bulk + 1 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls exp = 2 ).

    " second call is answered from the warm cache without SQL
    zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls = 0.
    lt_objects = zcl_abapgit_ortec_obj_store=>get_available_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = mc_bulk + 1 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls exp = 0 ).

    " get_objects also uses cache hits
    lt_objects = zcl_abapgit_ortec_obj_store=>get_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = mc_bulk + 1 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls exp = 0 ).
  ENDMETHOD.

  METHOD reads_require_repo_key.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND 'ffffffffffffffffffffffffffffffffffffffff' TO lt_sha1s.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_objects( iv_repo_key = space it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'get_objects: blank repo key must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_available_objects( iv_repo_key = space it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'get_available_objects: blank repo key must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD cache_put_evicts_at_limit.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.

    APPEND store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '0102' ) TO lt_sha1s.
    zcl_abapgit_ortec_obj_store=>get_all_objects( mc_repo ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>is_cache_valid( mc_repo ) ).

    " pretend the cache is full: the next put evicts everything first
    zcl_abapgit_ortec_obj_store=>gv_cache_bytes = zcl_abapgit_ortec_obj_store=>c_max_cache_bytes.
    lt_objects = zcl_abapgit_ortec_obj_store=>get_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>gv_cache_bytes exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_obj_store=>mt_cache ) exp = 1 ).
    cl_abap_unit_assert=>assert_false( act = zcl_abapgit_ortec_obj_store=>is_cache_valid( mc_repo )
                                       msg = 'evicted cache is no longer the full repo' ).
  ENDMETHOD.

  METHOD walkers_commit_not_utf8.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_sha1 = store( iv_type = zif_abapgit_git_definitions=>c_type-commit iv_data = 'C328FF80' ).
    assert_walkers_raise( iv_commit = lv_sha1 iv_msg = 'commit is not valid UTF-8' ).
  ENDMETHOD.

  METHOD walkers_empty_root_tree.
    DATA lt_empty TYPE zcl_abapgit_git_pack=>ty_nodes_tt.
    DATA lv_tree TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA lt_objects TYPE zif_abapgit_definitions=>ty_objects_tt.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    lv_tree = store_tree( lt_empty ).
    lv_commit = store_commit( lv_tree ).

    lt_objects = zcl_abapgit_ortec_obj_store=>get_reachable_objects( iv_repo_key = mc_repo iv_commit = lv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects ) exp = 2 msg = 'commit and empty tree' ).

    lt_sha1s = zcl_abapgit_ortec_obj_store=>get_reachable_sha1s( iv_repo_key = mc_repo iv_commit = lv_commit ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_sha1s ) exp = 2 ).

    lt_sha1s = zcl_abapgit_ortec_obj_store=>get_tip_blob_sha1s( iv_repo_key = mc_repo iv_commit = lv_commit ).
    cl_abap_unit_assert=>assert_initial( lt_sha1s ).

    zcl_abapgit_ortec_obj_store=>verify_tree_closure( iv_repo_key = mc_repo iv_commit = lv_commit ).
  ENDMETHOD.

  METHOD get_object_blank_sha1.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_object( iv_repo_key = mc_repo iv_sha1 = space ).
        cl_abap_unit_assert=>fail( 'a blank SHA1 is never found' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD dangling_chunk_without_bases.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA ls_idx TYPE zaog_pack_idx.

    " first package: 1000 READY objects without pack index rows (no bases)
    lt_sha1s = insert_bulk( iv_status = 'R' iv_prefix = 'b' ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).

    " remainder: one delta object whose base is not stored
    ls_idx-repo_key   = mc_repo.
    ls_idx-pack_id    = 'PACKCOV'.
    ls_idx-obj_index  = 1.
    ls_idx-obj_sha1   = 'c000000000000000000000000000000000000009'.
    ls_idx-delta_base = 'ffffffffffffffffffffffffffffffffffffffff'.
    ls_idx-dec_status = 'D'.
    INSERT zaog_pack_idx FROM ls_idx.
    APPEND ls_idx-obj_sha1 TO lt_sha1s.
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).
  ENDMETHOD.

  METHOD dangling_chunk_bases_missing.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_idx TYPE STANDARD TABLE OF zaog_pack_idx WITH DEFAULT KEY.
    DATA ls_idx TYPE zaog_pack_idx.
    DATA lv_sha1 LIKE LINE OF lt_sha1s.
    DATA lv_i TYPE i.

    " 1000 objects, each a delta on its own base that is not stored: the
    " full second-step package reads no rows at all
    lt_sha1s = insert_bulk( iv_status = 'R' iv_prefix = 'b' ).
    LOOP AT lt_sha1s INTO lv_sha1.
      lv_i = sy-tabix.
      CLEAR ls_idx.
      ls_idx-repo_key   = mc_repo.
      ls_idx-pack_id    = 'PACKCOV'.
      ls_idx-obj_index  = lv_i.
      ls_idx-obj_sha1   = lv_sha1.
      ls_idx-delta_base = |e{ lv_i WIDTH = 39 ALIGN = RIGHT PAD = '0' }|.
      ls_idx-dec_status = 'D'.
      APPEND ls_idx TO lt_idx.
    ENDLOOP.
    INSERT zaog_pack_idx FROM TABLE lt_idx.

    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).
  ENDMETHOD.

  METHOD dangling_single_without_base.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.

    APPEND store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '12' ) TO lt_sha1s.
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_obj_store=>has_dangling_delta_base( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).
  ENDMETHOD.

  METHOD unknown_full_packages.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lv_i TYPE i.

    DO mc_bulk TIMES.
      lv_i = sy-index.
      APPEND |f{ lv_i WIDTH = 39 ALIGN = RIGHT PAD = '0' }| TO lt_sha1s.
    ENDDO.

    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_obj_store=>get_available_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) ).
    cl_abap_unit_assert=>assert_equals(
      act = lines( zcl_abapgit_ortec_obj_store=>get_missing_sha1s( iv_repo_key = mc_repo it_sha1s = lt_sha1s ) )
      exp = mc_bulk ).
    TRY.
        zcl_abapgit_ortec_obj_store=>verify_ready_blobs( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'unknown blobs must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_staged_delta_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'unknown staged objects must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
    TRY.
        zcl_abapgit_ortec_obj_store=>get_objects( iv_repo_key = mc_repo it_sha1s = lt_sha1s ).
        cl_abap_unit_assert=>fail( 'unknown objects must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD all_objects_empty_repo.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_store=>get_all_objects( mc_repo ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_obj_store=>is_cache_valid( mc_repo ) ).
  ENDMETHOD.

  METHOD store_object_failure.
    zcl_abapgit_ortec_obj_store=>gv_test_fail_store = abap_true.
    TRY.
        store( iv_type = zif_abapgit_git_definitions=>c_type-blob iv_data = '13' ).
        zcl_abapgit_ortec_obj_store=>gv_test_fail_store = abap_false.
        cl_abap_unit_assert=>fail( 'a failed MODIFY must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
    zcl_abapgit_ortec_obj_store=>gv_test_fail_store = abap_false.
  ENDMETHOD.

  METHOD available_empty_input.
    DATA lt_sha1s TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA ls_entry TYPE zcl_abapgit_ortec_obj_store=>ty_cache_entry.

    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_obj_store=>get_available_objects( iv_repo_key = mc_repo
                                                          it_sha1s    = lt_sha1s ) ).
    APPEND INITIAL LINE TO lt_sha1s.
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_obj_store=>get_available_objects( iv_repo_key = mc_repo
                                                          it_sha1s    = lt_sha1s ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls
                                        exp = 0 ).

    " a cached staged ('D') entry is not ready: it must go to the DB read
    ls_entry-repo_key = mc_repo.
    ls_entry-obj_sha1 = 'd000000000000000000000000000000000000004'.
    ls_entry-status   = 'D'.
    INSERT ls_entry INTO TABLE zcl_abapgit_ortec_obj_store=>mt_cache.
    CLEAR lt_sha1s.
    APPEND ls_entry-obj_sha1 TO lt_sha1s.
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_obj_store=>get_available_objects( iv_repo_key = mc_repo
                                                          it_sha1s    = lt_sha1s ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_obj_store=>gv_read_object_rows_calls
                                        exp = 1 ).
  ENDMETHOD.

  METHOD commit_parents_empty_data.
    DATA ls_row TYPE zaog_obj_store.

    ls_row-repo_key = mc_repo.
    ls_row-obj_sha1 = 'c000000000000000000000000000000000000003'.
    ls_row-obj_type = zif_abapgit_git_definitions=>c_type-commit.
    ls_row-status   = 'R'.
    INSERT zaog_obj_store FROM ls_row.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_obj_store=>get_commit_parents(
      iv_repo_key = mc_repo
      iv_sha1     = ls_row-obj_sha1 ) ).
  ENDMETHOD.

ENDCLASS.
