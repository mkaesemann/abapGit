"! Object filter double. An empty filter makes the ORTEC index lookup
"! return immediately (no DB, no network), so a fast-path result is an
"! empty table while every fallback returns the remote double's marker file.
CLASS ltd_obj_filter DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_object_filter.
ENDCLASS.

CLASS ltd_obj_filter IMPLEMENTATION.
  METHOD zif_abapgit_object_filter~get_filter.
    CLEAR rt_filter.
  ENDMETHOD.
ENDCLASS.


CLASS ltd_branch_list DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_git_branch_list PARTIALLY IMPLEMENTED.
    DATA mv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.
ENDCLASS.

CLASS ltd_branch_list IMPLEMENTATION.
  METHOD zif_abapgit_git_branch_list~find_by_name.
    rs_branch-name = iv_branch_name.
    rs_branch-sha1 = mv_sha1.
  ENDMETHOD.
ENDCLASS.


CLASS ltd_git_transport DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_git_transport.
    DATA mv_fail TYPE abap_bool.
    DATA mo_branches TYPE REF TO ltd_branch_list.
ENDCLASS.

CLASS ltd_git_transport IMPLEMENTATION.
  METHOD zif_abapgit_git_transport~branches.
    IF mv_fail = abap_true.
      zcx_abapgit_exception=>raise( 'no network in unit tests' ).
    ENDIF.
    ri_branch_list = mo_branches.
  ENDMETHOD.
ENDCLASS.


"! Offline repository double: not castable to zif_abapgit_repo_online.
CLASS ltd_repo_offline DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo PARTIALLY IMPLEMENTED.
    DATA mv_remote_calls TYPE i.
ENDCLASS.

CLASS ltd_repo_offline IMPLEMENTATION.
  METHOD zif_abapgit_repo~get_files_remote.
    mv_remote_calls = mv_remote_calls + 1.
    APPEND INITIAL LINE TO rt_files ASSIGNING FIELD-SYMBOL(<ls_file>).
    <ls_file>-filename = 'offline.txt'.
  ENDMETHOD.
ENDCLASS.


CLASS ltd_repo_online DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo_online PARTIALLY IMPLEMENTED.
    DATA mv_url TYPE string.
    DATA mv_branch TYPE string.
    DATA mv_selected_commit TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_fail_selected_commit TYPE abap_bool.
    DATA mv_current_remote TYPE zif_abapgit_git_definitions=>ty_sha1.
    DATA mv_remote_calls TYPE i.
    DATA mv_current_remote_calls TYPE i.
ENDCLASS.

CLASS ltd_repo_online IMPLEMENTATION.
  METHOD zif_abapgit_repo_online~get_url.
    rv_url = mv_url.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_selected_branch.
    rv_name = mv_branch.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_selected_commit.
    IF mv_fail_selected_commit = abap_true.
      zcx_abapgit_exception=>raise( 'selected commit not readable' ).
    ENDIF.
    rv_selected_commit = mv_selected_commit.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_current_remote.
    mv_current_remote_calls = mv_current_remote_calls + 1.
    IF mv_current_remote IS INITIAL.
      zcx_abapgit_exception=>raise( 'current remote unknown' ).
    ENDIF.
    rv_sha1 = mv_current_remote.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_files_remote.
    mv_remote_calls = mv_remote_calls + 1.
    APPEND INITIAL LINE TO rt_files ASSIGNING FIELD-SYMBOL(<ls_file>).
    <ls_file>-filename = 'fallback.txt'.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_dot_abapgit.
    ro_dot_abapgit = zcl_abapgit_dot_abapgit=>build_default( ).
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_package.
    rv_package = '$ZAOG_TEST_FW'.
  ENDMETHOD.
ENDCLASS.


"! get_remote_files_for_stage/_for_diff and pull_filtered. Uses its own
"! test URL/repo key on ABAP SQL test doubles of the ZAOG tables (cleared
"! before every test, the live tables are never touched) and an injected
"! git transport, so no HTTP is done.
CLASS ltcl_filter_walk DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS:
      c_url       TYPE string VALUE 'https://test-ortec-filter-walk.example.com/repo.git',
      c_url_other TYPE string VALUE 'https://test-ortec-filter-walk-unknown.example.com/repo.git',
      c_branch    TYPE string VALUE 'refs/heads/main',
      c_commit_a  TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'fa11000000000000000000000000000000000001',
      c_commit_b  TYPE zif_abapgit_git_definitions=>ty_sha1 VALUE 'fa11000000000000000000000000000000000002'.

    DATA mv_repo_key TYPE zcl_abapgit_ortec_obj_store=>ty_repo_key.
    DATA mo_repo TYPE REF TO ltd_repo_online.
    DATA mo_transport TYPE REF TO ltd_git_transport.
    DATA mi_filter TYPE REF TO zif_abapgit_object_filter.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS:
      class_setup,
      class_teardown.

    METHODS:
      setup,
      teardown,
      register_state
        IMPORTING iv_branch TYPE string
                  iv_commit TYPE zif_abapgit_git_definitions=>ty_sha1
        RAISING   zcx_abapgit_ortec_git,
      assert_fast_path
        IMPORTING it_files TYPE zif_abapgit_git_definitions=>ty_files_tt,
      assert_fallback
        IMPORTING it_files TYPE zif_abapgit_git_definitions=>ty_files_tt,
      offline_repo_falls_back FOR TESTING RAISING cx_static_check,
      unknown_url_falls_back FOR TESTING RAISING cx_static_check,
      selected_commit_fast_path FOR TESTING RAISING cx_static_check,
      selected_commit_error_fallback FOR TESTING RAISING cx_static_check,
      branch_tip_matches_state FOR TESTING RAISING cx_static_check,
      branch_lookup_error_fallback FOR TESTING RAISING cx_static_check,
      branch_moved_commit_in_store FOR TESTING RAISING cx_static_check,
      branch_unknown_on_remote FOR TESTING RAISING cx_static_check,
      diff_delegates_to_stage FOR TESTING RAISING cx_static_check,
      pull_requires_repo_key FOR TESTING RAISING cx_static_check,
      pull_requires_commit FOR TESTING RAISING cx_static_check,
      pull_empty_filter_no_files FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_filter_walk IMPLEMENTATION.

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
    mv_repo_key = zcl_abapgit_ortec_repo_state=>get_or_create_repo_key_for_url( c_url ).

    mo_repo = NEW #( ).
    mo_repo->mv_url = c_url.
    mo_repo->mv_branch = c_branch.

    mo_transport = NEW #( ).
    mo_transport->mo_branches = NEW #( ).
    zcl_abapgit_git_injector=>set_git_transport( mo_transport ).

    mi_filter = NEW ltd_obj_filter( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_git_injector=>set_git_transport( ).
  ENDMETHOD.

  METHOD register_state.
    zcl_abapgit_ortec_repo_state=>update_after_fetch(
      iv_repo_key    = mv_repo_key
      iv_branch_name = iv_branch
      iv_url         = c_url
      iv_commit      = iv_commit ).
    COMMIT WORK.
  ENDMETHOD.

  METHOD assert_fast_path.
    cl_abap_unit_assert=>assert_initial(
      act = it_files
      msg = 'ORTEC index path expected (empty filter -> no files)' ).
    cl_abap_unit_assert=>assert_equals(
      act = mo_repo->mv_remote_calls
      exp = 0
      msg = 'Standard get_files_remote must not be called on the fast path' ).
  ENDMETHOD.

  METHOD assert_fallback.
    cl_abap_unit_assert=>assert_equals(
      act = lines( it_files )
      exp = 1
      msg = 'Fallback result expected' ).
    cl_abap_unit_assert=>assert_equals(
      act = mo_repo->mv_remote_calls
      exp = 1 ).
  ENDMETHOD.

  METHOD offline_repo_falls_back.
    DATA lo_offline TYPE REF TO ltd_repo_offline.
    DATA lt_files TYPE zif_abapgit_git_definitions=>ty_files_tt.

    lo_offline = NEW #( ).
    lt_files = zcl_abapgit_ortec_filter_walk=>get_remote_files_for_stage(
      ii_repo_online = lo_offline
      ii_obj_filter  = mi_filter ).

    cl_abap_unit_assert=>assert_equals(
      act = lo_offline->mv_remote_calls
      exp = 1 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_files[ 1 ]-filename
      exp = 'offline.txt' ).
  ENDMETHOD.

  METHOD unknown_url_falls_back.
    mo_repo->mv_url = c_url_other.
    mo_repo->mv_selected_commit = c_commit_a.

    assert_fallback( zcl_abapgit_ortec_filter_walk=>get_remote_files_for_stage(
      ii_repo_online = mo_repo
      ii_obj_filter  = mi_filter ) ).
  ENDMETHOD.

  METHOD selected_commit_fast_path.
    register_state( iv_branch = c_branch
                    iv_commit = c_commit_a ).
    mo_repo->mv_selected_commit = c_commit_b.

    " get_current_remote raises in the double: must be swallowed.
    assert_fast_path( zcl_abapgit_ortec_filter_walk=>get_remote_files_for_stage(
      ii_repo_online = mo_repo
      ii_obj_filter  = mi_filter ) ).
    cl_abap_unit_assert=>assert_equals(
      act = mo_repo->mv_current_remote_calls
      exp = 1 ).
  ENDMETHOD.

  METHOD selected_commit_error_fallback.
    register_state( iv_branch = c_branch
                    iv_commit = c_commit_a ).
    mo_repo->mv_fail_selected_commit = abap_true.

    assert_fallback( zcl_abapgit_ortec_filter_walk=>get_remote_files_for_stage(
      ii_repo_online = mo_repo
      ii_obj_filter  = mi_filter ) ).
  ENDMETHOD.

  METHOD branch_tip_matches_state.
    register_state( iv_branch = c_branch
                    iv_commit = c_commit_a ).
    mo_transport->mo_branches->mv_sha1 = c_commit_a.
    mo_repo->mv_current_remote = c_commit_a.

    assert_fast_path( zcl_abapgit_ortec_filter_walk=>get_remote_files_for_stage(
      ii_repo_online = mo_repo
      ii_obj_filter  = mi_filter ) ).
  ENDMETHOD.

  METHOD branch_lookup_error_fallback.
    register_state( iv_branch = c_branch
                    iv_commit = c_commit_a ).
    mo_transport->mv_fail = abap_true.

    " Unknown remote tip -> no fast path, no filtered fetch attempt.
    assert_fallback( zcl_abapgit_ortec_filter_walk=>get_remote_files_for_stage(
      ii_repo_online = mo_repo
      ii_obj_filter  = mi_filter ) ).
  ENDMETHOD.

  "! Remote tip moved away from the cached fetch_commit, but the new tip
  "! commit is already in the local object store (e.g. via a sibling
  "! branch): the filtered commit fetch is satisfied locally (no HTTP) and
  "! the fast path is used for the new tip.
  METHOD branch_moved_commit_in_store.
    DATA ls_row TYPE zaog_obj_store.

    register_state( iv_branch = c_branch
                    iv_commit = c_commit_a ).
    ls_row-repo_key = mv_repo_key.
    ls_row-obj_sha1 = c_commit_b.
    ls_row-obj_type = 'commit'.
    ls_row-status   = 'R'.
    INSERT zaog_obj_store FROM ls_row.
    COMMIT WORK.
    mo_transport->mo_branches->mv_sha1 = c_commit_b.

    assert_fast_path( zcl_abapgit_ortec_filter_walk=>get_remote_files_for_stage(
      ii_repo_online = mo_repo
      ii_obj_filter  = mi_filter ) ).
  ENDMETHOD.

  METHOD branch_unknown_on_remote.
    " Key exists (other branch), no state for the selected branch and the
    " branch is not on the remote -> standard path.
    register_state( iv_branch = 'refs/heads/other'
                    iv_commit = c_commit_a ).
    CLEAR mo_transport->mo_branches->mv_sha1.

    assert_fallback( zcl_abapgit_ortec_filter_walk=>get_remote_files_for_stage(
      ii_repo_online = mo_repo
      ii_obj_filter  = mi_filter ) ).
  ENDMETHOD.

  METHOD diff_delegates_to_stage.
    mo_repo->mv_url = c_url_other.

    assert_fallback( zcl_abapgit_ortec_filter_walk=>get_remote_files_for_diff(
      ii_repo_online = mo_repo
      ii_obj_filter  = mi_filter ) ).
  ENDMETHOD.

  METHOD pull_requires_repo_key.
    TRY.
        zcl_abapgit_ortec_filter_walk=>pull_filtered(
          iv_commit     = c_commit_a
          it_objects    = VALUE #( )
          ii_obj_filter = mi_filter
          io_dot        = zcl_abapgit_dot_abapgit=>build_default( )
          iv_devclass   = '$ZAOG_TEST_FW' ).
        cl_abap_unit_assert=>fail( 'Missing repo key must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*repository key*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD pull_requires_commit.
    TRY.
        zcl_abapgit_ortec_filter_walk=>pull_filtered(
          iv_commit     = ''
          it_objects    = VALUE #( )
          ii_obj_filter = mi_filter
          io_dot        = zcl_abapgit_dot_abapgit=>build_default( )
          iv_devclass   = '$ZAOG_TEST_FW'
          iv_repo_key   = mv_repo_key ).
        cl_abap_unit_assert=>fail( 'Missing commit must raise' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*commit SHA1*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD pull_empty_filter_no_files.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_filter_walk=>pull_filtered(
      iv_commit     = c_commit_a
      it_objects    = VALUE #( )
      ii_obj_filter = mi_filter
      io_dot        = zcl_abapgit_dot_abapgit=>build_default( )
      iv_devclass   = '$ZAOG_TEST_FW'
      iv_repo_key   = mv_repo_key ) ).
  ENDMETHOD.

ENDCLASS.
