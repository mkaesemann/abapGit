*"* use this source file for your ABAP unit test classes

CLASS ltcl_helpers DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_mcp_service DEFINITION LOCAL FRIENDS ltcl_helpers.

"! Repository with only the methods the service calls before the first remote access
CLASS ltd_repo DEFINITION FINAL FOR TESTING.

  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo PARTIALLY IMPLEMENTED.
    INTERFACES zif_abapgit_repo_online PARTIALLY IMPLEMENTED.

    DATA mv_key TYPE zif_abapgit_persistence=>ty_value.
    DATA mv_name TYPE string.
    DATA mv_package TYPE devclass.
    DATA mv_offline TYPE abap_bool.
    DATA mv_branch TYPE string VALUE `refs/heads/main`.
    DATA mv_commit TYPE string.
    DATA mv_switched_origin TYPE string.
    DATA mo_dot TYPE REF TO zcl_abapgit_dot_abapgit.

    METHODS constructor
      IMPORTING
        !iv_key     TYPE zif_abapgit_persistence=>ty_value
        !iv_name    TYPE string
        !iv_package TYPE devclass
        !iv_offline TYPE abap_bool DEFAULT abap_false.

ENDCLASS.


CLASS ltd_repo IMPLEMENTATION.

  METHOD constructor.
    mv_key     = iv_key.
    mv_name    = iv_name.
    mv_package = iv_package.
    mv_offline = iv_offline.
    mo_dot     = zcl_abapgit_dot_abapgit=>build_default( ).
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_key.
    rv_key = mv_key.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_name.
    rv_name = mv_name.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_package.
    rv_package = mv_package.
  ENDMETHOD.

  METHOD zif_abapgit_repo~is_offline.
    rv_offline = mv_offline.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_dot_abapgit.
    ro_dot_abapgit = mo_dot.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_url.
    rv_url = `https://example.org/test/repo.git`.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_selected_branch.
    rv_name = mv_branch.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_selected_commit.
    rv_selected_commit = mv_commit.
  ENDMETHOD.

  METHOD zif_abapgit_repo_online~get_switched_origin.
    rv_switched_origin = mv_switched_origin.
  ENDMETHOD.

ENDCLASS.


CLASS ltd_repo_srv DEFINITION FINAL FOR TESTING.

  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo_srv PARTIALLY IMPLEMENTED.

    DATA mt_repos TYPE zif_abapgit_repo_srv=>ty_repo_list.

ENDCLASS.


CLASS ltd_repo_srv IMPLEMENTATION.

  METHOD zif_abapgit_repo_srv~get.
    DATA li_repo TYPE REF TO zif_abapgit_repo.

    LOOP AT mt_repos INTO li_repo.
      IF li_repo->get_key( ) = iv_key.
        ri_repo = li_repo.
        RETURN.
      ENDIF.
    ENDLOOP.
    zcx_abapgit_exception=>raise( |Repository { iv_key } not found| ).
  ENDMETHOD.

  METHOD zif_abapgit_repo_srv~list.
    rt_list = mt_repos.
  ENDMETHOD.

ENDCLASS.


"! Private helpers: the change list of the stage page, status and diff rows, context limits
CLASS ltcl_helpers DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    CONSTANTS c_src TYPE string VALUE `/src/`.
    CONSTANTS c_other_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1
      VALUE '1111111111111111111111111111111111111111'.

    DATA mt_local TYPE zif_abapgit_definitions=>ty_files_item_tt.
    DATA mt_remote TYPE zif_abapgit_git_definitions=>ty_files_tt.
    DATA mt_status TYPE zif_abapgit_definitions=>ty_results_tt.
    DATA mo_dot TYPE REF TO zcl_abapgit_dot_abapgit.

    METHODS setup.
    METHODS to_data
      IMPORTING
        !iv_text       TYPE string
      RETURNING
        VALUE(rv_data) TYPE xstring
      RAISING
        zcx_abapgit_exception.
    METHODS add_local
      IMPORTING
        !iv_path     TYPE string
        !iv_filename TYPE string
        !iv_text     TYPE string
        !iv_obj_name TYPE tadir-obj_name OPTIONAL
      RAISING
        zcx_abapgit_exception.
    METHODS add_remote
      IMPORTING
        !iv_path     TYPE string
        !iv_filename TYPE string
        !iv_text     TYPE string
      RAISING
        zcx_abapgit_exception.
    METHODS add_status
      IMPORTING
        !iv_filename TYPE string
        !iv_obj_name TYPE tadir-obj_name
        !iv_lstate   TYPE zif_abapgit_git_definitions=>ty_item_state OPTIONAL
        !iv_rstate   TYPE zif_abapgit_git_definitions=>ty_item_state OPTIONAL.
    METHODS fill_sample
      RAISING
        zcx_abapgit_exception.
    METHODS merge
      IMPORTING
        !is_scope         TYPE zif_abapgit_ortec_mcp=>ty_scope
      RETURNING
        VALUE(rt_changes) TYPE zcl_abapgit_ortec_mcp_service=>ty_changes
      RAISING
        cx_static_check.
    METHODS text_change
      IMPORTING
        !iv_old          TYPE string
        !iv_new          TYPE string
      RETURNING
        VALUE(rs_change) TYPE zcl_abapgit_ortec_mcp_service=>ty_change
      RAISING
        zcx_abapgit_exception.

    METHODS merge_like_stage_page FOR TESTING RAISING cx_static_check.
    METHODS merge_post_filters_objects FOR TESTING RAISING cx_static_check.
    METHODS merge_requested_root_file FOR TESTING RAISING cx_static_check.
    METHODS merge_object_from_filename FOR TESTING RAISING cx_static_check.
    METHODS status_file_index_state FOR TESTING RAISING cx_static_check.
    METHODS diff_file_text FOR TESTING RAISING cx_static_check.
    METHODS diff_file_binary FOR TESTING RAISING cx_static_check.
    METHODS context_is_clamped FOR TESTING.

ENDCLASS.


CLASS ltcl_helpers IMPLEMENTATION.

  METHOD setup.
    mo_dot = zcl_abapgit_dot_abapgit=>build_default( ).
  ENDMETHOD.


  METHOD to_data.
    rv_data = zcl_abapgit_convert=>string_to_xstring_utf8( iv_text ).
  ENDMETHOD.


  METHOD add_local.
    DATA ls_local LIKE LINE OF mt_local.

    ls_local-file-path     = iv_path.
    ls_local-file-filename = iv_filename.
    ls_local-file-data     = to_data( iv_text ).
    ls_local-file-sha1     = zcl_abapgit_hash=>sha1_blob( ls_local-file-data ).
    IF iv_obj_name IS NOT INITIAL.
      ls_local-item-obj_type = 'CLAS'.
      ls_local-item-obj_name = iv_obj_name.
      ls_local-item-devclass = '$TEST'.
    ENDIF.
    APPEND ls_local TO mt_local.
  ENDMETHOD.


  METHOD add_remote.
    DATA ls_remote LIKE LINE OF mt_remote.

    ls_remote-path     = iv_path.
    ls_remote-filename = iv_filename.
    ls_remote-data     = to_data( iv_text ).
    ls_remote-sha1     = zcl_abapgit_hash=>sha1_blob( ls_remote-data ).
    INSERT ls_remote INTO TABLE mt_remote.
  ENDMETHOD.


  METHOD add_status.
    DATA ls_status LIKE LINE OF mt_status.

    ls_status-obj_type = 'CLAS'.
    ls_status-obj_name = iv_obj_name.
    ls_status-path     = c_src.
    ls_status-filename = iv_filename.
    ls_status-package  = '$TEST'.
    ls_status-lstate   = iv_lstate.
    ls_status-rstate   = iv_rstate.
    APPEND ls_status TO mt_status.
  ENDMETHOD.


  METHOD fill_sample.
    " Identical in system and repository: no change
    add_local( iv_path     = c_src
               iv_filename = `zcl_same.clas.abap`
               iv_text     = `same`
               iv_obj_name = 'ZCL_SAME' ).
    add_remote( iv_path     = c_src
                iv_filename = `zcl_same.clas.abap`
                iv_text     = `same` ).
    " Modified in the system
    add_local( iv_path     = c_src
               iv_filename = `zcl_mod.clas.abap`
               iv_text     = `new`
               iv_obj_name = 'ZCL_MOD' ).
    add_remote( iv_path     = c_src
                iv_filename = `zcl_mod.clas.abap`
                iv_text     = `old` ).
    add_status( iv_filename = `zcl_mod.clas.abap`
                iv_obj_name = 'ZCL_MOD'
                iv_lstate   = zif_abapgit_definitions=>c_state-modified ).
    " Added in the system
    add_local( iv_path     = c_src
               iv_filename = `zcl_add.clas.abap`
               iv_text     = `add`
               iv_obj_name = 'ZCL_ADD' ).
    add_status( iv_filename = `zcl_add.clas.abap`
                iv_obj_name = 'ZCL_ADD'
                iv_lstate   = zif_abapgit_definitions=>c_state-added ).
    " Deleted in the system
    add_remote( iv_path     = c_src
                iv_filename = `zcl_del.clas.abap`
                iv_text     = `gone` ).
    add_status( iv_filename = `zcl_del.clas.abap`
                iv_obj_name = 'ZCL_DEL'
                iv_lstate   = zif_abapgit_definitions=>c_state-deleted ).
    " Added in the repository
    add_remote( iv_path     = c_src
                iv_filename = `zcl_new.clas.abap`
                iv_text     = `theirs` ).
    add_status( iv_filename = `zcl_new.clas.abap`
                iv_obj_name = 'ZCL_NEW'
                iv_rstate   = zif_abapgit_definitions=>c_state-added ).
    " Outside the starting folder: ignored
    add_remote( iv_path     = `/`
                iv_filename = `README.md`
                iv_text     = `readme` ).
    " .abapgit.xml differs
    add_local( iv_path     = `/`
               iv_filename = `.abapgit.xml`
               iv_text     = `local dot` ).
    add_remote( iv_path     = `/`
                iv_filename = `.abapgit.xml`
                iv_text     = `remote dot` ).
  ENDMETHOD.


  METHOD merge.
    DATA lo_scope TYPE REF TO zcl_abapgit_ortec_mcp_scope.

    lo_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = is_scope
                                                    iv_package = '$TEST'
                                                    io_dot     = mo_dot ).
    rt_changes = zcl_abapgit_ortec_mcp_service=>merge_changes( it_local   = mt_local
                                                               it_remote  = mt_remote
                                                               it_status  = mt_status
                                                               io_scope   = lo_scope
                                                               io_dot     = mo_dot
                                                               iv_package = '$TEST' ).
  ENDMETHOD.


  METHOD text_change.
    rs_change-path          = c_src.
    rs_change-filename      = `zcl_x.clas.abap`.
    rs_change-obj_type      = 'CLAS'.
    rs_change-obj_name      = 'ZCL_X'.
    rs_change-lstate        = zif_abapgit_definitions=>c_state-modified.
    rs_change-change        = zif_abapgit_ortec_mcp=>c_change-modified.
    rs_change-local_exists  = abap_true.
    rs_change-local_data    = to_data( iv_new ).
    rs_change-local_sha1    = zcl_abapgit_hash=>sha1_blob( rs_change-local_data ).
    rs_change-remote_exists = abap_true.
    rs_change-remote_data   = to_data( iv_old ).
    rs_change-remote_sha1   = zcl_abapgit_hash=>sha1_blob( rs_change-remote_data ).
  ENDMETHOD.


  METHOD merge_like_stage_page.
    DATA lt_changes TYPE zcl_abapgit_ortec_mcp_service=>ty_changes.
    DATA ls_change LIKE LINE OF lt_changes.

    fill_sample( ).

    lt_changes = merge( VALUE #( type            = zif_abapgit_ortec_mcp=>c_scope-all
                                 allow_full_scan = abap_true ) ).

    " Not: the identical file, README.md outside /src/, the repository's .abapgit.xml as a deletion
    cl_abap_unit_assert=>assert_equals( act = lines( lt_changes )
                                        exp = 5 ).

    READ TABLE lt_changes INTO ls_change INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_change-filename
                                        exp = `.abapgit.xml` ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-change
                                        exp = zif_abapgit_ortec_mcp=>c_change-modified ).
    cl_abap_unit_assert=>assert_initial( ls_change-obj_type ).

    READ TABLE lt_changes INTO ls_change INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = ls_change-filename
                                        exp = `zcl_add.clas.abap` ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-change
                                        exp = zif_abapgit_ortec_mcp=>c_change-added ).
    cl_abap_unit_assert=>assert_false( ls_change-remote_exists ).

    READ TABLE lt_changes INTO ls_change INDEX 3.
    cl_abap_unit_assert=>assert_equals( act = ls_change-filename
                                        exp = `zcl_del.clas.abap` ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-change
                                        exp = zif_abapgit_ortec_mcp=>c_change-deleted ).
    cl_abap_unit_assert=>assert_false( ls_change-local_exists ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-remote_data
                                        exp = to_data( `gone` ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-obj_name
                                        exp = 'ZCL_DEL' ).

    " The remote blob of a modified file is kept (the stage logic drops it)
    READ TABLE lt_changes INTO ls_change INDEX 4.
    cl_abap_unit_assert=>assert_equals( act = ls_change-filename
                                        exp = `zcl_mod.clas.abap` ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-change
                                        exp = zif_abapgit_ortec_mcp=>c_change-modified ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-obj_type
                                        exp = 'CLAS' ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-obj_name
                                        exp = 'ZCL_MOD' ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-package
                                        exp = '$TEST' ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-local_data
                                        exp = to_data( `new` ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-remote_data
                                        exp = to_data( `old` ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-remote_sha1
                                        exp = zcl_abapgit_hash=>sha1_blob( to_data( `old` ) ) ).

    READ TABLE lt_changes INTO ls_change INDEX 5.
    cl_abap_unit_assert=>assert_equals( act = ls_change-filename
                                        exp = `zcl_new.clas.abap` ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-change
                                        exp = zif_abapgit_ortec_mcp=>c_change-remote_ahead ).
  ENDMETHOD.


  METHOD merge_post_filters_objects.
    DATA lt_changes TYPE zcl_abapgit_ortec_mcp_service=>ty_changes.
    DATA ls_change LIKE LINE OF lt_changes.

    fill_sample( ).

    lt_changes = merge( VALUE #( type    = zif_abapgit_ortec_mcp=>c_scope-objects
                                 objects = VALUE #( ( type = `clas` name = `zcl_mod` )
                                                    ( type = `CLAS` name = `ZCL_SAME` ) ) ) ).

    " ZCL_SAME is unchanged, ZCL_ADD is not in the scope, .abapgit.xml was not requested
    cl_abap_unit_assert=>assert_equals( act = lines( lt_changes )
                                        exp = 1 ).
    READ TABLE lt_changes INTO ls_change INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_change-filename
                                        exp = `zcl_mod.clas.abap` ).
  ENDMETHOD.


  METHOD merge_requested_root_file.
    DATA lt_changes TYPE zcl_abapgit_ortec_mcp_service=>ty_changes.
    DATA ls_change LIKE LINE OF lt_changes.

    fill_sample( ).

    lt_changes = merge( VALUE #( type  = zif_abapgit_ortec_mcp=>c_scope-files
                                 files = VALUE #( ( path = `/` filename = `.abapgit.xml` ) ) ) ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_changes )
                                        exp = 1 ).
    READ TABLE lt_changes INTO ls_change INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_change-path
                                        exp = `/` ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-filename
                                        exp = `.abapgit.xml` ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-change
                                        exp = zif_abapgit_ortec_mcp=>c_change-modified ).
  ENDMETHOD.


  METHOD merge_object_from_filename.
    DATA lt_changes TYPE zcl_abapgit_ortec_mcp_service=>ty_changes.
    DATA ls_change LIKE LINE OF lt_changes.

    " Repository-only file without a status row
    add_remote( iv_path     = c_src
                iv_filename = `zcl_orphan.clas.abap`
                iv_text     = `orphan` ).

    lt_changes = merge( VALUE #( type            = zif_abapgit_ortec_mcp=>c_scope-all
                                 allow_full_scan = abap_true ) ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_changes )
                                        exp = 1 ).
    READ TABLE lt_changes INTO ls_change INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_change-obj_type
                                        exp = 'CLAS' ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-obj_name
                                        exp = 'ZCL_ORPHAN' ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-item-obj_name
                                        exp = 'ZCL_ORPHAN' ).
    cl_abap_unit_assert=>assert_equals( act = ls_change-change
                                        exp = zif_abapgit_ortec_mcp=>c_change-deleted ).
  ENDMETHOD.


  METHOD status_file_index_state.
    DATA ls_change TYPE zcl_abapgit_ortec_mcp_service=>ty_change.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_service=>ty_entries_by_file.
    DATA ls_entry TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    DATA ls_file TYPE zif_abapgit_ortec_mcp=>ty_status_file.

    " Only the final newline differs
    ls_change = text_change( iv_old = |a\nb|
                             iv_new = |a\nb\n| ).

    ls_file = zcl_abapgit_ortec_mcp_service=>to_status_file( is_change  = ls_change
                                                             it_entries = lt_entries ).
    cl_abap_unit_assert=>assert_equals( act = ls_file-obj_name
                                        exp = `ZCL_X` ).
    cl_abap_unit_assert=>assert_equals( act = ls_file-local_sha1
                                        exp = CONV string( ls_change-local_sha1 ) ).
    cl_abap_unit_assert=>assert_true( ls_file-newline_only ).
    cl_abap_unit_assert=>assert_false( ls_file-index-staged ).

    ls_entry-path       = ls_change-path.
    ls_entry-filename   = ls_change-filename.
    ls_entry-method     = zif_abapgit_ortec_mcp=>c_method-add.
    ls_entry-patched    = abap_true.
    ls_entry-local_sha1 = ls_change-local_sha1.
    INSERT ls_entry INTO TABLE lt_entries.

    ls_file = zcl_abapgit_ortec_mcp_service=>to_status_file( is_change  = ls_change
                                                             it_entries = lt_entries ).
    cl_abap_unit_assert=>assert_true( ls_file-index-staged ).
    cl_abap_unit_assert=>assert_true( ls_file-index-patched ).
    cl_abap_unit_assert=>assert_equals( act = ls_file-index-method
                                        exp = `A` ).
    cl_abap_unit_assert=>assert_false( ls_file-index-outdated ).

    " The system object changed after staging
    ls_change-local_sha1 = c_other_sha1.
    ls_file = zcl_abapgit_ortec_mcp_service=>to_status_file( is_change  = ls_change
                                                             it_entries = lt_entries ).
    cl_abap_unit_assert=>assert_true( ls_file-index-outdated ).
  ENDMETHOD.


  METHOD diff_file_text.
    DATA ls_change TYPE zcl_abapgit_ortec_mcp_service=>ty_change.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_service=>ty_entries_by_file.
    DATA ls_entry TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    DATA ls_file TYPE zif_abapgit_ortec_mcp=>ty_diff_file.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.

    ls_change = text_change( iv_old = |a\nb\nc\n|
                             iv_new = |a\nB\nc\n| ).

    ls_entry-path            = ls_change-path.
    ls_entry-filename        = ls_change-filename.
    ls_entry-method          = zif_abapgit_ortec_mcp=>c_method-add.
    ls_entry-patched         = abap_true.
    ls_entry-selection-hunks = VALUE #( ( 1 ) ).
    ls_entry-local_sha1      = ls_change-local_sha1.
    ls_entry-base_sha1       = ls_change-remote_sha1.
    INSERT ls_entry INTO TABLE lt_entries.

    zcl_abapgit_ortec_mcp_service=>to_diff_file( EXPORTING is_change  = ls_change
                                                           iv_context = 3
                                                           it_entries = lt_entries
                                                 IMPORTING es_file    = ls_file
                                                           eo_diff    = lo_diff ).

    cl_abap_unit_assert=>assert_bound( lo_diff ).
    cl_abap_unit_assert=>assert_false( ls_file-binary ).
    cl_abap_unit_assert=>assert_false( ls_file-omitted ).
    cl_abap_unit_assert=>assert_false( ls_file-newline_only ).
    cl_abap_unit_assert=>assert_true( ls_file-patchable ).
    cl_abap_unit_assert=>assert_equals( act = ls_file-added
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_file-removed
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_file-hunks )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_file-staged_selection
                                        exp = ls_entry-selection ).

    " A selection staged for another version of the file is not shown
    ls_change-local_sha1 = c_other_sha1.
    zcl_abapgit_ortec_mcp_service=>to_diff_file( EXPORTING is_change  = ls_change
                                                           iv_context = 3
                                                           it_entries = lt_entries
                                                 IMPORTING es_file    = ls_file
                                                           eo_diff    = lo_diff ).
    cl_abap_unit_assert=>assert_initial( ls_file-staged_selection ).
  ENDMETHOD.


  METHOD diff_file_binary.
    DATA ls_change TYPE zcl_abapgit_ortec_mcp_service=>ty_change.
    DATA lt_entries TYPE zcl_abapgit_ortec_mcp_service=>ty_entries_by_file.
    DATA ls_file TYPE zif_abapgit_ortec_mcp=>ty_diff_file.
    DATA lo_diff TYPE REF TO zcl_abapgit_ortec_mcp_diff.

    ls_change = text_change( iv_old = `x`
                             iv_new = `y` ).
    ls_change-remote_data = '0001020300FF'.
    ls_change-local_data  = '0001020400FF'.

    zcl_abapgit_ortec_mcp_service=>to_diff_file( EXPORTING is_change  = ls_change
                                                           iv_context = 3
                                                           it_entries = lt_entries
                                                 IMPORTING es_file    = ls_file
                                                           eo_diff    = lo_diff ).

    cl_abap_unit_assert=>assert_not_bound( lo_diff ).
    cl_abap_unit_assert=>assert_true( ls_file-binary ).
    cl_abap_unit_assert=>assert_true( ls_file-omitted ).
    cl_abap_unit_assert=>assert_false( ls_file-patchable ).
    cl_abap_unit_assert=>assert_initial( ls_file-hunks ).
  ENDMETHOD.


  METHOD context_is_clamped.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_service=>clamp_context( -1 )
                                        exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_service=>clamp_context( 0 )
                                        exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_service=>clamp_context( 7 )
                                        exp = 7 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_service=>clamp_context( 1000 )
                                        exp = 1000 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_service=>clamp_context( 1001 )
                                        exp = 1000 ).
  ENDMETHOD.

ENDCLASS.


"! Endpoint 7 on doubles of E070, E07T and E071
CLASS ltcl_transports DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    CLASS-DATA go_environment TYPE REF TO if_osql_test_environment.

    DATA mi_cut TYPE REF TO zif_abapgit_ortec_mcp_service.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    METHODS requests_with_own_tasks FOR TESTING RAISING cx_static_check.
    METHODS released_tasks_on_request FOR TESTING RAISING cx_static_check.
    METHODS unknown_user_has_none FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_transports IMPLEMENTATION.

  METHOD class_setup.
    go_environment = cl_osql_test_environment=>create( VALUE #( ( 'E070' ) ( 'E07T' ) ( 'E071' ) ) ).
  ENDMETHOD.


  METHOD class_teardown.
    go_environment->destroy( ).
  ENDMETHOD.


  METHOD setup.
    DATA lt_e070 TYPE STANDARD TABLE OF e070 WITH DEFAULT KEY.
    DATA lt_e07t TYPE STANDARD TABLE OF e07t WITH DEFAULT KEY.
    DATA lt_e071 TYPE STANDARD TABLE OF e071 WITH DEFAULT KEY.
    DATA lv_other TYPE spras.

    go_environment->clear_doubles( ).
    mi_cut = NEW zcl_abapgit_ortec_mcp_service( ).

    lt_e070 = VALUE #(
      " Own request with an own task and a released task of another user
      ( trkorr = 'ES4K900001' trfunction = 'K' trstatus = 'D' as4user = 'TESTUSER' )
      ( trkorr = 'ES4K900002' trfunction = 'S' trstatus = 'D' as4user = 'TESTUSER' strkorr = 'ES4K900001' )
      ( trkorr = 'ES4K900003' trfunction = 'S' trstatus = 'R' as4user = 'OTHERUSER' strkorr = 'ES4K900001' )
      " Request of another user with a task of the user
      ( trkorr = 'ES4K900010' trfunction = 'W' trstatus = 'L' as4user = 'OTHERUSER' )
      ( trkorr = 'ES4K900011' trfunction = 'S' trstatus = 'D' as4user = 'TESTUSER' strkorr = 'ES4K900010' )
      " Request of another user only
      ( trkorr = 'ES4K900020' trfunction = 'K' trstatus = 'D' as4user = 'OTHERUSER' )
      " Released own request
      ( trkorr = 'ES4K900030' trfunction = 'K' trstatus = 'R' as4user = 'TESTUSER' ) ).
    go_environment->insert_test_data( lt_e070 ).

    lv_other = COND #( WHEN sy-langu = 'E' THEN 'D' ELSE 'E' ).
    lt_e07t = VALUE #( ( trkorr = 'ES4K900001' langu = sy-langu as4text = 'Request one' )
                       ( trkorr = 'ES4K900001' langu = lv_other as4text = 'Other language' )
                       ( trkorr = 'ES4K900002' langu = lv_other as4text = 'Task one' ) ).
    go_environment->insert_test_data( lt_e07t ).

    lt_e071 = VALUE #( pgmid  = 'R3TR'
                       object = 'CLAS'
                       ( trkorr = 'ES4K900001' as4pos = 1 obj_name = 'ZCL_A' )
                       ( trkorr = 'ES4K900001' as4pos = 2 obj_name = 'ZCL_B' )
                       ( trkorr = 'ES4K900002' as4pos = 1 obj_name = 'ZCL_C' )
                       ( trkorr = 'ES4K900002' as4pos = 2 obj_name = 'ZCL_D' )
                       ( trkorr = 'ES4K900002' as4pos = 3 obj_name = 'ZCL_E' ) ).
    go_environment->insert_test_data( lt_e071 ).
  ENDMETHOD.


  METHOD requests_with_own_tasks.
    DATA ls_result TYPE zif_abapgit_ortec_mcp=>ty_transports_response.
    DATA ls_request TYPE zif_abapgit_ortec_mcp=>ty_transport.
    DATA ls_task TYPE zif_abapgit_ortec_mcp=>ty_task.

    ls_result = mi_cut->list_transports( iv_user = ` testuser ` ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-user
                                        exp = `TESTUSER` ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-requests )
                                        exp = 2 ).

    READ TABLE ls_result-requests INTO ls_request INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_request-trkorr
                                        exp = `ES4K900001` ).
    cl_abap_unit_assert=>assert_equals( act = ls_request-owner
                                        exp = `TESTUSER` ).
    cl_abap_unit_assert=>assert_equals( act = ls_request-status
                                        exp = `D` ).
    cl_abap_unit_assert=>assert_equals( act = ls_request-type
                                        exp = `K` ).
    cl_abap_unit_assert=>assert_equals( act = ls_request-text
                                        exp = `Request one` ).
    cl_abap_unit_assert=>assert_equals( act = ls_request-object_count
                                        exp = 2 ).
    " The released task of the other user is hidden
    cl_abap_unit_assert=>assert_equals( act = lines( ls_request-tasks )
                                        exp = 1 ).
    READ TABLE ls_request-tasks INTO ls_task INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_task-trkorr
                                        exp = `ES4K900002` ).
    " Text in another language when there is none in the logon language
    cl_abap_unit_assert=>assert_equals( act = ls_task-text
                                        exp = `Task one` ).
    cl_abap_unit_assert=>assert_equals( act = ls_task-object_count
                                        exp = 3 ).

    READ TABLE ls_result-requests INTO ls_request INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = ls_request-trkorr
                                        exp = `ES4K900010` ).
    cl_abap_unit_assert=>assert_equals( act = ls_request-owner
                                        exp = `OTHERUSER` ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_request-tasks )
                                        exp = 1 ).
    READ TABLE ls_request-tasks INTO ls_task INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_task-trkorr
                                        exp = `ES4K900011` ).
    cl_abap_unit_assert=>assert_initial( ls_task-text ).
    cl_abap_unit_assert=>assert_equals( act = ls_task-object_count
                                        exp = 0 ).
  ENDMETHOD.


  METHOD released_tasks_on_request.
    DATA ls_result TYPE zif_abapgit_ortec_mcp=>ty_transports_response.
    DATA ls_request TYPE zif_abapgit_ortec_mcp=>ty_transport.
    DATA ls_task TYPE zif_abapgit_ortec_mcp=>ty_task.

    ls_result = mi_cut->list_transports( iv_user                   = `TESTUSER`
                                         iv_include_released_tasks = abap_true ).

    READ TABLE ls_result-requests INTO ls_request INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = lines( ls_request-tasks )
                                        exp = 2 ).
    READ TABLE ls_request-tasks INTO ls_task INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = ls_task-trkorr
                                        exp = `ES4K900003` ).
    cl_abap_unit_assert=>assert_equals( act = ls_task-owner
                                        exp = `OTHERUSER` ).
    cl_abap_unit_assert=>assert_equals( act = ls_task-status
                                        exp = `R` ).
  ENDMETHOD.


  METHOD unknown_user_has_none.
    DATA ls_result TYPE zif_abapgit_ortec_mcp=>ty_transports_response.

    ls_result = mi_cut->list_transports( iv_user = `NOBODY` ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-user
                                        exp = `NOBODY` ).
    cl_abap_unit_assert=>assert_initial( ls_result-requests ).

    " Default: the logon user
    ls_result = mi_cut->list_transports( ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-user
                                        exp = CONV string( sy-uname ) ).
  ENDMETHOD.

ENDCLASS.


"! Endpoints on a fake repository service: guards before the first remote access and index-only flows
CLASS ltcl_endpoints DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    CONSTANTS c_key TYPE zif_abapgit_persistence=>ty_value VALUE '000000000042'.
    CONSTANTS c_main TYPE string VALUE `refs/heads/main`.

    CLASS-DATA go_environment TYPE REF TO if_osql_test_environment.

    DATA mi_cut TYPE REF TO zif_abapgit_ortec_mcp_service.
    DATA mo_srv TYPE REF TO ltd_repo_srv.
    DATA mo_repo TYPE REF TO ltd_repo.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    METHODS put_entry
      IMPORTING
        !iv_filename TYPE string
        !iv_obj_name TYPE sobj_name
        !iv_branch   TYPE string DEFAULT c_main
      RAISING
        zcx_abapgit_exception.
    METHODS assert_error
      IMPORTING
        !ix_error  TYPE REF TO zcx_abapgit_ortec_mcp
        !iv_status TYPE i
        !iv_code   TYPE string.

    METHODS invalid_key_is_404 FOR TESTING RAISING cx_static_check.
    METHODS unknown_repo_is_404 FOR TESTING RAISING cx_static_check.
    METHODS offline_repo_is_422 FOR TESTING RAISING cx_static_check.
    METHODS commit_or_tag_is_409 FOR TESTING RAISING cx_static_check.
    METHODS switched_origin_is_409 FOR TESTING RAISING cx_static_check.
    METHODS scope_checked_first FOR TESTING RAISING cx_static_check.
    METHODS remote_needs_credentials FOR TESTING RAISING cx_static_check.
    METHODS bad_from_sha1_is_400 FOR TESTING RAISING cx_static_check.
    METHODS ref_changes_check_input FOR TESTING RAISING cx_static_check.
    METHODS ref_changes_need_origin FOR TESTING RAISING cx_static_check.
    METHODS ref_changes_need_remote FOR TESTING RAISING cx_static_check.
    METHODS empty_patches_is_400 FOR TESTING RAISING cx_static_check.
    METHODS commit_guards FOR TESTING RAISING cx_static_check.
    METHODS unstage_selections FOR TESTING RAISING cx_static_check.
    METHODS index_without_diff FOR TESTING RAISING cx_static_check.
    METHODS repo_fields FOR TESTING RAISING cx_static_check.
    METHODS repo_list_filters FOR TESTING RAISING cx_static_check.
    METHODS info_fields FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_endpoints IMPLEMENTATION.

  METHOD class_setup.
    go_environment = cl_osql_test_environment=>create( VALUE #( ( 'ZAOG_MCP_INDEX' ) ) ).
  ENDMETHOD.


  METHOD class_teardown.
    go_environment->destroy( ).
  ENDMETHOD.


  METHOD setup.
    DATA li_repo TYPE REF TO zif_abapgit_repo.

    go_environment->clear_doubles( ).

    mo_repo = NEW #( iv_key     = c_key
                     iv_name    = `Beta repo`
                     iv_package = 'ZOR_ABAPGIT_TEST' ).
    mo_srv = NEW #( ).
    li_repo = mo_repo.
    APPEND li_repo TO mo_srv->mt_repos.
    zcl_abapgit_repo_srv=>inject_instance( mo_srv ).

    " No git credentials
    mi_cut = NEW zcl_abapgit_ortec_mcp_service( ).
  ENDMETHOD.


  METHOD teardown.
    zcl_abapgit_repo_srv=>inject_instance( ).
  ENDMETHOD.


  METHOD put_entry.
    DATA ls_entry TYPE zcl_abapgit_ortec_mcp_index=>ty_entry.
    DATA lo_index TYPE REF TO zcl_abapgit_ortec_mcp_index.

    ls_entry-path       = `/src/`.
    ls_entry-filename   = iv_filename.
    ls_entry-obj_type   = 'CLAS'.
    ls_entry-obj_name   = iv_obj_name.
    ls_entry-method     = zif_abapgit_ortec_mcp=>c_method-add.
    ls_entry-branch     = iv_branch.
    ls_entry-data       = zcl_abapgit_convert=>string_to_xstring_utf8( iv_filename ).
    ls_entry-data_sha1  = zcl_abapgit_hash=>sha1_blob( ls_entry-data ).
    ls_entry-local_sha1 = ls_entry-data_sha1.

    lo_index = NEW #( c_key ).
    lo_index->put( ls_entry ).
  ENDMETHOD.


  METHOD assert_error.
    cl_abap_unit_assert=>assert_equals( act = ix_error->mv_status
                                        exp = iv_status
                                        msg = ix_error->mv_text ).
    cl_abap_unit_assert=>assert_equals( act = ix_error->mv_code
                                        exp = iv_code
                                        msg = ix_error->mv_text ).
  ENDMETHOD.


  METHOD invalid_key_is_404.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    TRY.
        mi_cut->get_repo( iv_key = `4a` ).
        cl_abap_unit_assert=>fail( `A key with a letter was accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 404
                      iv_code   = `repo_not_found` ).
    ENDTRY.

    TRY.
        mi_cut->get_repo( iv_key = `1234567890123` ).
        cl_abap_unit_assert=>fail( `A key with 13 digits was accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 404
                      iv_code   = `repo_not_found` ).
    ENDTRY.
  ENDMETHOD.


  METHOD unknown_repo_is_404.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    TRY.
        mi_cut->get_repo( iv_key = `7` ).
        cl_abap_unit_assert=>fail( `Unknown repository found` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 404
                      iv_code   = `repo_not_found` ).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->mv_text
                                             exp = '*000000000007*' ).
    ENDTRY.
  ENDMETHOD.


  METHOD offline_repo_is_422.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    mo_repo->mv_offline = abap_true.

    TRY.
        mi_cut->status( iv_key     = `42`
                        is_request = VALUE #( ) ).
        cl_abap_unit_assert=>fail( `Offline repository accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 422
                      iv_code   = `offline_repo` ).
    ENDTRY.
  ENDMETHOD.


  METHOD commit_or_tag_is_409.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    mo_repo->mv_branch = `refs/tags/v1.0.0`.
    TRY.
        mi_cut->stage( iv_key     = `42`
                       is_request = VALUE #( ) ).
        cl_abap_unit_assert=>fail( `Staging on a tag accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `not_on_branch` ).
    ENDTRY.

    mo_repo->mv_branch = c_main.
    mo_repo->mv_commit = `0123456789abcdef0123456789abcdef01234567`.
    TRY.
        mi_cut->commit( iv_key     = `42`
                        is_request = VALUE #( message = `Fix` ) ).
        cl_abap_unit_assert=>fail( `Commit on a selected commit accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `not_on_branch` ).
    ENDTRY.
  ENDMETHOD.


  METHOD switched_origin_is_409.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    mo_repo->mv_switched_origin = `https://example.org/fork/repo.git@refs/pull/1/head`.

    TRY.
        mi_cut->checkout( iv_key     = `42`
                          is_request = VALUE #( branch = `main` ) ).
        cl_abap_unit_assert=>fail( `Checkout with a switched origin accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `switched_origin` ).
    ENDTRY.

    TRY.
        mi_cut->create_branch( iv_key     = `42`
                               is_request = VALUE #( name = `feature` ) ).
        cl_abap_unit_assert=>fail( `Branch creation with a switched origin accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `switched_origin` ).
    ENDTRY.
  ENDMETHOD.


  METHOD scope_checked_first.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA ls_detail TYPE LINE OF zcx_abapgit_ortec_mcp=>ty_details.

    " Without credentials: a scope error must come before the missing credentials
    TRY.
        mi_cut->status( iv_key     = `42`
                        is_request = VALUE #( scope = VALUE #( type = `everything` ) ) ).
        cl_abap_unit_assert=>fail( `Unknown scope type accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
    ENDTRY.

    TRY.
        mi_cut->diff( iv_key     = `42`
                      is_request = VALUE #( scope = VALUE #( type = zif_abapgit_ortec_mcp=>c_scope-all ) ) ).
        cl_abap_unit_assert=>fail( `Full scan without confirmation accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `full_scan_not_allowed` ).
    ENDTRY.

    " Only /.abapgit.xml can be addressed without an object
    TRY.
        mi_cut->stage( iv_key     = `42`
                       is_request = VALUE #( scope = VALUE #(
                                               type  = zif_abapgit_ortec_mcp=>c_scope-files
                                               files = VALUE #( ( path = `/` filename = `.gitignore` ) ) ) ) ).
        cl_abap_unit_assert=>fail( `Root file without object accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
        READ TABLE lx_error->mt_details INTO ls_detail INDEX 1.
        cl_abap_unit_assert=>assert_equals( act = ls_detail-filename
                                            exp = `.gitignore` ).
        cl_abap_unit_assert=>assert_equals( act = ls_detail-reason
                                            exp = `no object` ).
    ENDTRY.
  ENDMETHOD.


  METHOD remote_needs_credentials.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.

    ls_scope = VALUE #( type    = zif_abapgit_ortec_mcp=>c_scope-objects
                        objects = VALUE #( ( type = `CLAS` name = `ZCL_X` ) ) ).

    TRY.
        mi_cut->status( iv_key     = `42`
                        is_request = VALUE #( scope = ls_scope ) ).
        cl_abap_unit_assert=>fail( `Status without credentials` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 401
                      iv_code   = `git_auth_required` ).
    ENDTRY.

    TRY.
        mi_cut->list_branches( iv_key = `42` ).
        cl_abap_unit_assert=>fail( `Branches without credentials` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 401
                      iv_code   = `git_auth_required` ).
    ENDTRY.

    TRY.
        mi_cut->get_repo( iv_key    = `42`
                          iv_remote = abap_true ).
        cl_abap_unit_assert=>fail( `Remote head without credentials` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 401
                      iv_code   = `git_auth_required` ).
    ENDTRY.

    " A user name alone is not enough
    mi_cut = NEW zcl_abapgit_ortec_mcp_service( iv_git_user = `agent` ).
    TRY.
        mi_cut->checkout( iv_key     = `42`
                          is_request = VALUE #( branch = `main` ) ).
        cl_abap_unit_assert=>fail( `Checkout without password` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 401
                      iv_code   = `git_auth_required` ).
    ENDTRY.
  ENDMETHOD.


  METHOD bad_from_sha1_is_400.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    TRY.
        mi_cut->create_branch( iv_key     = `42`
                               is_request = VALUE #( name      = `feature`
                                                     from_sha1 = `xyz` ) ).
        cl_abap_unit_assert=>fail( `Invalid from_sha1 accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
    ENDTRY.
  ENDMETHOD.


  METHOD ref_changes_check_input.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    " Input errors come before the missing git credentials
    TRY.
        mi_cut->delete_branch( iv_key     = `42`
                               is_request = VALUE #( name = `a..b` ) ).
        cl_abap_unit_assert=>fail( `Invalid branch name accepted for delete` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
    ENDTRY.

    TRY.
        mi_cut->rename_branch( iv_key     = `42`
                               is_request = VALUE #( name     = `feature`
                                                     new_name = `refs/heads/feature` ) ).
        cl_abap_unit_assert=>fail( `Rename to the same name accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
    ENDTRY.

    TRY.
        mi_cut->create_tag( iv_key     = `42`
                            is_request = VALUE #( name      = `v1`
                                                  from_sha1 = `xyz` ) ).
        cl_abap_unit_assert=>fail( `Invalid from_sha1 accepted for a tag` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
    ENDTRY.

    TRY.
        mi_cut->delete_tag( iv_key     = `42`
                            is_request = VALUE #( name = `v1^{}` ) ).
        cl_abap_unit_assert=>fail( `Peeled tag name accepted for delete` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
    ENDTRY.
  ENDMETHOD.


  METHOD ref_changes_need_origin.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    mo_repo->mv_switched_origin = `https://example.org/fork/repo.git@refs/pull/1/head`.

    TRY.
        mi_cut->delete_branch( iv_key     = `42`
                               is_request = VALUE #( name = `feature` ) ).
        cl_abap_unit_assert=>fail( `Branch deletion with a switched origin accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `switched_origin` ).
    ENDTRY.

    TRY.
        mi_cut->rename_branch( iv_key     = `42`
                               is_request = VALUE #( name     = `feature`
                                                     new_name = `feature2` ) ).
        cl_abap_unit_assert=>fail( `Branch rename with a switched origin accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `switched_origin` ).
    ENDTRY.

    TRY.
        mi_cut->create_tag( iv_key     = `42`
                            is_request = VALUE #( name = `v1` ) ).
        cl_abap_unit_assert=>fail( `Tag creation with a switched origin accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `switched_origin` ).
    ENDTRY.

    TRY.
        mi_cut->delete_tag( iv_key     = `42`
                            is_request = VALUE #( name = `v1` ) ).
        cl_abap_unit_assert=>fail( `Tag deletion with a switched origin accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `switched_origin` ).
    ENDTRY.
  ENDMETHOD.


  METHOD ref_changes_need_remote.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    TRY.
        mi_cut->list_tags( iv_key = `42` ).
        cl_abap_unit_assert=>fail( `Tags without credentials` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 401
                      iv_code   = `git_auth_required` ).
    ENDTRY.

    TRY.
        mi_cut->delete_branch( iv_key     = `42`
                               is_request = VALUE #( name = `feature` ) ).
        cl_abap_unit_assert=>fail( `Branch deletion without credentials` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 401
                      iv_code   = `git_auth_required` ).
    ENDTRY.

    TRY.
        mi_cut->delete_tag( iv_key     = `42`
                            is_request = VALUE #( name = `v1` ) ).
        cl_abap_unit_assert=>fail( `Tag deletion without credentials` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 401
                      iv_code   = `git_auth_required` ).
    ENDTRY.
  ENDMETHOD.


  METHOD empty_patches_is_400.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    TRY.
        mi_cut->stage_patch( iv_key     = `42`
                             is_request = VALUE #( ) ).
        cl_abap_unit_assert=>fail( `Empty patch list accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
    ENDTRY.
  ENDMETHOD.


  METHOD commit_guards.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA ls_detail TYPE LINE OF zcx_abapgit_ortec_mcp=>ty_details.
    DATA lo_index TYPE REF TO zcl_abapgit_ortec_mcp_index.

    TRY.
        mi_cut->commit( iv_key     = `42`
                        is_request = VALUE #( message = `Fix` ) ).
        cl_abap_unit_assert=>fail( `Commit with an empty index` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `nothing_staged` ).
    ENDTRY.

    put_entry( iv_filename = `zcl_a.clas.abap`
               iv_obj_name = 'ZCL_A'
               iv_branch   = `refs/heads/other` ).
    put_entry( iv_filename = `zcl_b.clas.abap`
               iv_obj_name = 'ZCL_B' ).

    TRY.
        mi_cut->commit( iv_key     = `42`
                        is_request = VALUE #( message = `Fix` ) ).
        cl_abap_unit_assert=>fail( `Commit with entries of another branch` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 409
                      iv_code   = `index_stale` ).
        cl_abap_unit_assert=>assert_equals( act = lines( lx_error->mt_details )
                                            exp = 1 ).
        READ TABLE lx_error->mt_details INTO ls_detail INDEX 1.
        cl_abap_unit_assert=>assert_equals( act = ls_detail-filename
                                            exp = `zcl_a.clas.abap` ).
        cl_abap_unit_assert=>assert_equals( act = ls_detail-reason
                                            exp = `staged on refs/heads/other` ).
    ENDTRY.

    lo_index = NEW #( c_key ).
    lo_index->delete_files( VALUE #( ( path = `/src/` filename = `zcl_a.clas.abap` ) ) ).

    " Everything on the branch: the remote check needs the git credentials
    TRY.
        mi_cut->commit( iv_key     = `42`
                        is_request = VALUE #( message = `Fix` ) ).
        cl_abap_unit_assert=>fail( `Commit without credentials` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 401
                      iv_code   = `git_auth_required` ).
    ENDTRY.
  ENDMETHOD.


  METHOD unstage_selections.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA ls_result TYPE zif_abapgit_ortec_mcp=>ty_unstage_response.

    put_entry( iv_filename = `zcl_a.clas.abap`
               iv_obj_name = 'ZCL_A' ).
    put_entry( iv_filename = `zcl_b.clas.abap`
               iv_obj_name = 'ZCL_B' ).
    put_entry( iv_filename = `zcl_c.clas.abap`
               iv_obj_name = 'ZCL_C' ).

    TRY.
        mi_cut->unstage( iv_key     = `42`
                         is_request = VALUE #( ) ).
        cl_abap_unit_assert=>fail( `Unstage without selection accepted` ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
        assert_error( ix_error  = lx_error
                      iv_status = 400
                      iv_code   = `bad_request` ).
    ENDTRY.

    " The path is normalized
    ls_result = mi_cut->unstage( iv_key     = `42`
                                 is_request = VALUE #( files = VALUE #( ( path     = `src`
                                                                          filename = `zcl_a.clas.abap` ) ) ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-removed
                                        exp = 1 ).

    ls_result = mi_cut->unstage( iv_key     = `42`
                                 is_request = VALUE #( objects = VALUE #( ( type = `CLAS` name = `ZCL_B` ) ) ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-removed
                                        exp = 1 ).

    ls_result = mi_cut->unstage( iv_key     = `42`
                                 is_request = VALUE #( all = abap_true ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_result-removed
                                        exp = 1 ).
  ENDMETHOD.


  METHOD index_without_diff.
    DATA ls_result TYPE zif_abapgit_ortec_mcp=>ty_index_response.
    DATA ls_entry TYPE zif_abapgit_ortec_mcp=>ty_index_entry.

    put_entry( iv_filename = `zcl_b.clas.abap`
               iv_obj_name = 'ZCL_B' ).
    put_entry( iv_filename = `zcl_a.clas.abap`
               iv_obj_name = 'ZCL_A'
               iv_branch   = `refs/heads/other` ).

    ls_result = mi_cut->get_index( iv_key = `42` ).

    cl_abap_unit_assert=>assert_equals( act = ls_result-branch
                                        exp = c_main ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-entries )
                                        exp = 2 ).
    READ TABLE ls_result-entries INTO ls_entry INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_entry-filename
                                        exp = `zcl_a.clas.abap` ).
    cl_abap_unit_assert=>assert_true( ls_entry-stale ).
    cl_abap_unit_assert=>assert_initial( ls_entry-unified ).
    READ TABLE ls_result-entries INTO ls_entry INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = ls_entry-filename
                                        exp = `zcl_b.clas.abap` ).
    cl_abap_unit_assert=>assert_false( ls_entry-stale ).
  ENDMETHOD.


  METHOD repo_fields.
    DATA ls_repo TYPE zif_abapgit_ortec_mcp=>ty_repo.

    put_entry( iv_filename = `zcl_a.clas.abap`
               iv_obj_name = 'ZCL_A' ).
    put_entry( iv_filename = `zcl_b.clas.abap`
               iv_obj_name = 'ZCL_B' ).

    ls_repo = mi_cut->get_repo( iv_key = `42` ).

    cl_abap_unit_assert=>assert_equals( act = ls_repo-key
                                        exp = `000000000042` ).
    cl_abap_unit_assert=>assert_equals( act = ls_repo-name
                                        exp = `Beta repo` ).
    cl_abap_unit_assert=>assert_equals( act = ls_repo-package
                                        exp = `ZOR_ABAPGIT_TEST` ).
    cl_abap_unit_assert=>assert_equals( act = ls_repo-url
                                        exp = `https://example.org/test/repo.git` ).
    cl_abap_unit_assert=>assert_equals( act = ls_repo-branch
                                        exp = c_main ).
    cl_abap_unit_assert=>assert_equals( act = ls_repo-index_count
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_false( ls_repo-offline ).
    cl_abap_unit_assert=>assert_false( ls_repo-switched_origin ).
    cl_abap_unit_assert=>assert_not_initial( ls_repo-branch_scope ).
    " Without remote=true no remote access
    cl_abap_unit_assert=>assert_initial( ls_repo-head_sha1 ).
  ENDMETHOD.


  METHOD repo_list_filters.
    DATA lo_offline TYPE REF TO ltd_repo.
    DATA li_repo TYPE REF TO zif_abapgit_repo.
    DATA ls_result TYPE zif_abapgit_ortec_mcp=>ty_repos_response.
    DATA ls_repo TYPE zif_abapgit_ortec_mcp=>ty_repo.

    lo_offline = NEW #( iv_key     = '000000000043'
                        iv_name    = `Alpha repo`
                        iv_package = '$ALPHA'
                        iv_offline = abap_true ).
    li_repo = lo_offline.
    APPEND li_repo TO mo_srv->mt_repos.

    ls_result = mi_cut->list_repos( ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-repos )
                                        exp = 2 ).
    READ TABLE ls_result-repos INTO ls_repo INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_repo-name
                                        exp = `Alpha repo` ).
    cl_abap_unit_assert=>assert_true( ls_repo-offline ).
    cl_abap_unit_assert=>assert_initial( ls_repo-url ).
    READ TABLE ls_result-repos INTO ls_repo INDEX 2.
    cl_abap_unit_assert=>assert_equals( act = ls_repo-name
                                        exp = `Beta repo` ).

    ls_result = mi_cut->list_repos( iv_package = ` zor_abapgit_test ` ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-repos )
                                        exp = 1 ).
    READ TABLE ls_result-repos INTO ls_repo INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_repo-name
                                        exp = `Beta repo` ).

    ls_result = mi_cut->list_repos( iv_name = `alpha` ).
    cl_abap_unit_assert=>assert_equals( act = lines( ls_result-repos )
                                        exp = 1 ).
    READ TABLE ls_result-repos INTO ls_repo INDEX 1.
    cl_abap_unit_assert=>assert_equals( act = ls_repo-key
                                        exp = `000000000043` ).
  ENDMETHOD.


  METHOD info_fields.
    DATA ls_info TYPE zif_abapgit_ortec_mcp=>ty_info.

    ls_info = mi_cut->get_info( ).

    cl_abap_unit_assert=>assert_equals( act = ls_info-api_version
                                        exp = zif_abapgit_ortec_mcp=>c_api_version ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-system_id
                                        exp = CONV string( sy-sysid ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-client
                                        exp = CONV string( sy-mandt ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-user
                                        exp = CONV string( sy-uname ) ).
    cl_abap_unit_assert=>assert_not_initial( ls_info-abapgit_version ).
    cl_abap_unit_assert=>assert_not_initial( ls_info-language ).
  ENDMETHOD.

ENDCLASS.
