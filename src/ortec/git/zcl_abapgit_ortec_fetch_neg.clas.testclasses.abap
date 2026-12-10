CLASS ltcl_fetch_neg DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_fetch_neg DEFINITION LOCAL FRIENDS ltcl_fetch_neg.

CLASS ltcl_fetch_neg DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_url TYPE string VALUE 'https://test-neg.example.com/repo.git'.
    CONSTANTS mc_branch TYPE string VALUE 'refs/heads/main'.
    DATA mv_key TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key.
    METHODS setup. METHODS teardown.
    METHODS cleanup.

    "! Registers mc_url in ZAOG_REPO_STATE so get_repo_key_for_url resolves it.
    METHODS register_url
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.

    "! Stores a real, decodable commit object (optionally with parents).
    METHODS store_commit
      IMPORTING iv_body          TYPE string
                iv_parent        TYPE zif_abapgit_git_definitions=>ty_sha1 OPTIONAL
                iv_parent2       TYPE zif_abapgit_git_definitions=>ty_sha1 OPTIONAL
      RETURNING VALUE(rv_commit) TYPE zif_abapgit_git_definitions=>ty_sha1
      RAISING   cx_static_check.

    METHODS add_hist
      IMPORTING iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1.

    METHODS no_state_no_haves FOR TESTING RAISING cx_static_check.
    METHODS want_excluded     FOR TESTING RAISING cx_static_check.
    METHODS ancestors_appended FOR TESTING RAISING cx_static_check.
    METHODS candidates_capped_at_100 FOR TESTING RAISING cx_static_check.
    METHODS walk_respects_limits FOR TESTING RAISING cx_static_check.
    METHODS walk_follows_parents FOR TESTING RAISING cx_static_check.
    METHODS walk_default_codepage FOR TESTING RAISING cx_static_check.
    METHODS walk_skips_undecodable FOR TESTING RAISING cx_static_check.
    METHODS verified_only_certified FOR TESTING RAISING cx_static_check.
    METHODS verified_empty_without_state FOR TESTING RAISING cx_static_check.
    METHODS complete_initial_inputs FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_fetch_neg IMPLEMENTATION.
  METHOD setup.
    " Decode commits as UTF-8 so the parent walk logic can be exercised;
    " the production default ('4110') is pinned by walk_default_codepage.
    zcl_abapgit_ortec_fetch_neg=>gv_commit_codepage = 'UTF-8'.
    mv_key = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( mc_url ).
    cleanup( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_fetch_neg=>gv_commit_codepage = '4110'.
    cleanup( ).
  ENDMETHOD.

  METHOD cleanup.
    " The SUT never commits, but store_object/mat_state helpers used by
    " the fixtures are followed by explicit COMMIT WORK, so delete + commit.
    ROLLBACK WORK. "#EC CI_ROLLBACK
    IF mv_key IS NOT INITIAL.
      zcl_abapgit_ortec_repo_state=>clear_state( mv_key ).
      DELETE FROM zaog_obj_store WHERE repo_key = mv_key.
      DELETE FROM zaog_commit_hist WHERE repo_key = mv_key.
    ENDIF.
    COMMIT WORK.
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD register_url.
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key    = mv_key
      iv_branch_name = mc_branch
      iv_url         = mc_url
      iv_commit      = iv_commit ).
    COMMIT WORK.
  ENDMETHOD.

  METHOD store_commit.
    DATA ls_commit TYPE zcl_abapgit_git_pack=>ty_commit.
    DATA lv_data   TYPE xstring.

    ls_commit-tree      = '4b825dc642cb6eb9a060e54bf8d69288fbee4904'.
    ls_commit-parent    = iv_parent.
    ls_commit-parent2   = iv_parent2.
    ls_commit-author    = 'Test <test@example.com> 0 +0000'.
    ls_commit-committer = 'Test <test@example.com> 0 +0000'.
    ls_commit-body      = iv_body.
    lv_data   = zcl_abapgit_git_pack=>encode_commit( ls_commit ).
    rv_commit = zcl_abapgit_hash=>sha1_commit( lv_data ).

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mv_key
      iv_sha1     = rv_commit
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = lv_data ).
    COMMIT WORK.
  ENDMETHOD.

  METHOD add_hist.
    DATA ls_row TYPE zaog_commit_hist.
    ls_row-repo_key    = mv_key.
    ls_row-commit_sha1 = iv_commit.
    ls_row-branch_name = mc_branch.
    GET TIME STAMP FIELD ls_row-fetched_at.
    MODIFY zaog_commit_hist FROM ls_row.
  ENDMETHOD.

  METHOD no_state_no_haves.
    DATA lt_wants TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    DATA lt_haves TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    APPEND 'aaaa000000000000000000000000000000000001' TO lt_wants.
    TRY. lt_haves = zcl_abapgit_ortec_fetch_neg=>get_have_commits( iv_url = mc_url it_want_hashes = lt_wants ). CATCH zcx_abapgit_ortec_git. ENDTRY.
    cl_abap_unit_assert=>assert_initial( act = lt_haves msg = 'No state = no haves' ).
  ENDMETHOD.

  METHOD want_excluded.
    TRY.
        zcl_abapgit_ortec_repo_state=>update_after_fetch( iv_repo_key = mv_key iv_branch_name = 'refs/heads/main'
          iv_url = mc_url iv_commit = 'eeee000000000000000000000000000000000003' ).
        zcl_abapgit_ortec_obj_store=>store_object( iv_repo_key = mv_key iv_sha1 = 'eeee000000000000000000000000000000000003' iv_type = 'commit' iv_data = 'CC' ).
      CATCH zcx_abapgit_ortec_git. RETURN.
    ENDTRY. COMMIT WORK.
    DATA lt_wants TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    APPEND 'eeee000000000000000000000000000000000003' TO lt_wants.
    DATA lt_haves TYPE zif_abapgit_git_definitions=>ty_sha1_tt.
    TRY. lt_haves = zcl_abapgit_ortec_fetch_neg=>get_have_commits( iv_url = mc_url it_want_hashes = lt_wants ). CATCH zcx_abapgit_ortec_git. RETURN. ENDTRY.
    READ TABLE lt_haves WITH KEY table_line = 'eeee000000000000000000000000000000000003' TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 msg = 'Want SHA excluded from haves' ).
  ENDMETHOD.

  METHOD ancestors_appended.
    " Merge commit C4 (parents C3 and C1), C3 -> C2 -> C1. C4 is the only
    " direct candidate (repo state fetch_commit) and must come first; the
    " BFS follows both parent lines and adds C1..C3 exactly once each.
    DATA(lv_c1) = store_commit( 'c1' ).
    DATA(lv_c2) = store_commit( iv_body = 'c2' iv_parent = lv_c1 ).
    DATA(lv_c3) = store_commit( iv_body = 'c3' iv_parent = lv_c2 ).
    DATA(lv_c4) = store_commit( iv_body = 'c4' iv_parent = lv_c3 iv_parent2 = lv_c1 ).
    register_url( lv_c4 ).

    DATA(lt_haves) = zcl_abapgit_ortec_fetch_neg=>get_have_commits(
      iv_url         = mc_url
      it_want_hashes = VALUE #( ( 'ffff000000000000000000000000000000000009' ) ) ).

    cl_abap_unit_assert=>assert_equals( act = lt_haves[ 1 ] exp = lv_c4 ).
    LOOP AT lt_haves INTO DATA(lv_have) FROM 2.
      cl_abap_unit_assert=>assert_true( xsdbool( lv_have = lv_c1 OR lv_have = lv_c2 OR lv_have = lv_c3 ) ).
    ENDLOOP.
    DATA(lt_unique) = lt_haves.
    SORT lt_unique.
    DELETE ADJACENT DUPLICATES FROM lt_unique.
    cl_abap_unit_assert=>assert_equals( act = lines( lt_unique ) exp = lines( lt_haves ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_haves ) exp = 4 ).

    " An ancestor that is itself wanted is removed again after the walk.
    lt_haves = zcl_abapgit_ortec_fetch_neg=>get_have_commits(
      iv_url         = mc_url
      it_want_hashes = VALUE #( ( lv_c2 ) ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_haves ) exp = 3 ).
    cl_abap_unit_assert=>assert_false( xsdbool( line_exists( lt_haves[ table_line = lv_c2 ] ) ) ).
  ENDMETHOD.

  METHOD walk_follows_parents.
    DATA(lv_c1) = store_commit( 'p1' ).
    DATA(lv_c2) = store_commit( iv_body = 'p2' iv_parent = lv_c1 ).
    DATA(lv_c3) = store_commit( iv_body = 'p3' iv_parent = lv_c2 ).

    DATA(lt_all) = zcl_abapgit_ortec_fetch_neg=>collect_ancestor_haves(
      iv_repo_key = mv_key
      it_seeds    = VALUE #( ( lv_c3 ) ) ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_all
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( lv_c3 ) ( lv_c2 ) ( lv_c1 ) ) ).

    DATA(lt_two) = zcl_abapgit_ortec_fetch_neg=>collect_ancestor_haves(
      iv_repo_key  = mv_key
      it_seeds     = VALUE #( ( lv_c3 ) )
      iv_max_depth = 2 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_two
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( lv_c3 ) ( lv_c2 ) ) ).
  ENDMETHOD.

  METHOD walk_default_codepage.
    " Pins today's production behaviour: with the default codepage '4110'
    " cl_abap_codepage=>convert_from rejects the codepage, so seeds are kept
    " but never expanded to their parents (known defect, reported separately).
    DATA(lv_c1) = store_commit( 'd1' ).
    DATA(lv_c2) = store_commit( iv_body = 'd2' iv_parent = lv_c1 ).

    zcl_abapgit_ortec_fetch_neg=>gv_commit_codepage = '4110'.
    DATA(lt_all) = zcl_abapgit_ortec_fetch_neg=>collect_ancestor_haves(
      iv_repo_key = mv_key
      it_seeds    = VALUE #( ( lv_c2 ) ) ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_all
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( lv_c2 ) ) ).
  ENDMETHOD.

  METHOD candidates_capped_at_100.
    " 120 history rows: the candidate list is capped at 100 before the
    " (here empty, no commit objects stored) ancestor walk.
    DATA lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.

    register_url( 'ffff000000000000000000000000000000000001' ).
    DO 120 TIMES.
      lv_sha1 = |{ sy-index WIDTH = 40 ALIGN = RIGHT PAD = '0' }|.
      add_hist( lv_sha1 ).
    ENDDO.
    COMMIT WORK.

    DATA(lt_haves) = zcl_abapgit_ortec_fetch_neg=>get_have_commits(
      iv_url         = mc_url
      it_want_hashes = VALUE #( ) ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_haves ) exp = 100 ).
  ENDMETHOD.

  METHOD walk_respects_limits.
    DATA(lv_c1) = store_commit( 'l1' ).
    DATA(lv_c2) = store_commit( iv_body = 'l2' iv_parent = lv_c1 ).
    DATA(lv_c3) = store_commit( iv_body = 'l3' iv_parent = lv_c2 ).

    " Depth 1: only the seed level is visited.
    DATA(lt_depth) = zcl_abapgit_ortec_fetch_neg=>collect_ancestor_haves(
      iv_repo_key  = mv_key
      it_seeds     = VALUE #( ( lv_c3 ) )
      iv_max_depth = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lt_depth exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( lv_c3 ) ) ).

    " Result cap 2 hit inside the seed loop (two seeds, duplicate ignored).
    DATA(lt_capped) = zcl_abapgit_ortec_fetch_neg=>collect_ancestor_haves(
      iv_repo_key    = mv_key
      it_seeds       = VALUE #( ( lv_c3 ) ( lv_c3 ) ( lv_c2 ) ( lv_c1 ) )
      iv_max_results = 2 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_capped
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( lv_c3 ) ( lv_c2 ) ) ).

    " Parent already visited as a seed is not queued again.
    DATA(lt_all) = zcl_abapgit_ortec_fetch_neg=>collect_ancestor_haves(
      iv_repo_key = mv_key
      it_seeds    = VALUE #( ( lv_c2 ) ( lv_c1 ) ( lv_c3 ) ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_all ) exp = 3 ).
  ENDMETHOD.

  METHOD walk_skips_undecodable.
    " A stored "commit" whose payload is not valid UTF-8 and a seed that
    " is not stored at all are both kept as haves, but not expanded.
    DATA lv_bad TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'baad000000000000000000000000000000000001'.

    zcl_abapgit_ortec_obj_store=>store_object(
      iv_repo_key = mv_key
      iv_sha1     = lv_bad
      iv_type     = zif_abapgit_git_definitions=>c_type-commit
      iv_data     = 'FFFEFDC328' ).
    COMMIT WORK.

    DATA(lt_result) = zcl_abapgit_ortec_fetch_neg=>collect_ancestor_haves(
      iv_repo_key = mv_key
      it_seeds    = VALUE #( ( lv_bad ) ( 'aaaa00000000000000000000000000000000000f' ) ) ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_result ) exp = 2 ).
  ENDMETHOD.

  METHOD verified_only_certified.
    DATA(lv_c1) = store_commit( 'v1' ).
    DATA(lv_c2) = store_commit( iv_body = 'v2' iv_parent = lv_c1 ).
    register_url( lv_c2 ).

    DATA(lv_attempt) = zcl_abapgit_ortec_mat_state=>begin_attempt( iv_repo_key = mv_key iv_commit = lv_c1 ).
    zcl_abapgit_ortec_mat_state=>mark_graph_complete(
      iv_repo_key = mv_key iv_commit = lv_c1 iv_attempt_id = lv_attempt ).
    COMMIT WORK.

    DATA(lt_haves) = zcl_abapgit_ortec_fetch_neg=>get_verified_have_commits(
      iv_url         = mc_url
      it_want_hashes = VALUE #( ( 'ffff000000000000000000000000000000000009' ) ) ).

    cl_abap_unit_assert=>assert_equals(
      act = lt_haves
      exp = VALUE zif_abapgit_git_definitions=>ty_sha1_tt( ( lv_c1 ) ) ).
  ENDMETHOD.

  METHOD verified_empty_without_state.
    DATA(lt_haves) = zcl_abapgit_ortec_fetch_neg=>get_verified_have_commits(
      iv_url         = mc_url
      it_want_hashes = VALUE #( ) ).
    cl_abap_unit_assert=>assert_initial( lt_haves ).
  ENDMETHOD.

  METHOD complete_initial_inputs.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fetch_neg=>is_commit_complete(
      iv_repo_key = '' iv_commit = 'aaaa000000000000000000000000000000000001' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fetch_neg=>is_commit_complete(
      iv_repo_key = mv_key iv_commit = '' ) ).
  ENDMETHOD.
ENDCLASS.
