CLASS ltcl_git_stage DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_git_stage DEFINITION LOCAL FRIENDS ltcl_git_stage.

"! Unexpected (unchecked) failure raised by the repository double.
CLASS lcx_unexpected DEFINITION INHERITING FROM cx_no_check FINAL.
ENDCLASS.

CLASS lcx_unexpected IMPLEMENTATION.
ENDCLASS.

"! Repository double: fixed key and default .abapgit.xml (starting folder /src/).
CLASS ltd_repo DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo PARTIALLY IMPLEMENTED.
    DATA mv_key TYPE zif_abapgit_persistence=>ty_value VALUE '000000000077'.
    "! Number of get_dot_abapgit calls that fail with an unchecked exception
    DATA mv_dot_failures TYPE i.
ENDCLASS.

CLASS ltd_repo IMPLEMENTATION.
  METHOD zif_abapgit_repo~get_key.
    rv_key = mv_key.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_dot_abapgit.
    IF mv_dot_failures > 0.
      mv_dot_failures = mv_dot_failures - 1.
      RAISE EXCEPTION TYPE lcx_unexpected.
    ENDIF.
    ro_dot_abapgit = zcl_abapgit_dot_abapgit=>build_default( ).
  ENDMETHOD.
ENDCLASS.

"! CTS API double: no transport table access, configurable transport list.
CLASS ltd_cts_api DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_cts_api PARTIALLY IMPLEMENTED.
    DATA mv_chrec TYPE abap_bool VALUE abap_true.
    DATA mv_raise TYPE abap_bool.
    DATA mv_list_calls TYPE i.
    DATA mt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.
ENDCLASS.

CLASS ltd_cts_api IMPLEMENTATION.
  METHOD zif_abapgit_cts_api~is_chrec_possible_for_package.
    rv_possible = mv_chrec.
  ENDMETHOD.

  METHOD zif_abapgit_cts_api~get_transports_for_list.
    mv_list_calls = mv_list_calls + 1.
    IF mv_raise = abap_true.
      zcx_abapgit_exception=>raise( 'CTS failure' ).
    ENDIF.
    rt_transports = mt_transports.
  ENDMETHOD.

  METHOD zif_abapgit_cts_api~prefetch_descriptions.
    RETURN.
  ENDMETHOD.

  METHOD zif_abapgit_cts_api~read_description.
    rv_description = |Description { iv_trkorr }|.
  ENDMETHOD.

  METHOD zif_abapgit_cts_api~read_user.
    IF iv_trkorr = 'ES4K9Z0001'.
      rv_uname = 'TRUSER'.
    ENDIF.
  ENDMETHOD.
ENDCLASS.

CLASS ltcl_git_stage DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    CONSTANTS c_tr_local TYPE trkorr VALUE 'ES4K9Z0001'.
    CONSTANTS c_tr_remote TYPE trkorr VALUE 'ES4K9Z0002'.

    DATA mo_repo TYPE REF TO ltd_repo.
    DATA mo_cts TYPE REF TO ltd_cts_api.
    DATA ms_files TYPE zif_abapgit_definitions=>ty_stage_files.

    METHODS setup.
    METHODS teardown.
    METHODS add_local
      IMPORTING
        iv_type     TYPE tadir-object
        iv_name     TYPE tadir-obj_name
        iv_filename TYPE string.
    METHODS add_remote
      IMPORTING
        iv_filename TYPE string.
    METHODS render
      IMPORTING
        iv_window_size TYPE i DEFAULT 2
        iv_offset      TYPE i DEFAULT 0
        iv_total_count TYPE i OPTIONAL
        iv_filter      TYPE string OPTIONAL
        iv_transport   TYPE string OPTIONAL
        iv_with_nav    TYPE abap_bool DEFAULT abap_true
      RETURNING
        VALUE(rv_html) TYPE string
      RAISING
        zcx_abapgit_exception.

    METHODS virtual_active FOR TESTING.
    METHODS window_size_resolution FOR TESTING.
    METHODS normalize_inputs FOR TESTING.
    METHODS transport_filter FOR TESTING RAISING zcx_abapgit_exception.
    METHODS list_options FOR TESTING RAISING zcx_abapgit_exception.
    METHODS offset_beyond_result FOR TESTING RAISING zcx_abapgit_exception.
    METHODS search_rows_reused FOR TESTING RAISING zcx_abapgit_exception.
    METHODS jump_offset_guards FOR TESTING.
    METHODS jump_offset_search FOR TESTING.
    METHODS json_escaping FOR TESTING.
    METHODS render_first_page FOR TESTING RAISING zcx_abapgit_exception.
    METHODS render_mixed_and_last_page FOR TESTING RAISING zcx_abapgit_exception.
    METHODS render_without_navigation FOR TESTING RAISING zcx_abapgit_exception.
    METHODS render_filtered FOR TESTING RAISING zcx_abapgit_exception.
    METHODS stage_rows_fallbacks FOR TESTING RAISING zcx_abapgit_exception.
    METHODS transports_guarded FOR TESTING.
    METHODS changed_by_fallback FOR TESTING.
    METHODS filter_cache_lookups FOR TESTING RAISING zcx_abapgit_exception.
    METHODS remote_rows_only FOR TESTING RAISING zcx_abapgit_exception.
    METHODS local_rows_only FOR TESTING RAISING zcx_abapgit_exception.
    METHODS adapter_script FOR TESTING.
ENDCLASS.

CLASS ltcl_git_stage IMPLEMENTATION.

  METHOD setup.
    DATA ls_transport LIKE LINE OF mo_cts->mt_transports.

    CREATE OBJECT mo_repo.
    CREATE OBJECT mo_cts.
    zcl_abapgit_injector=>set_cts_api( mo_cts ).
    zcl_abapgit_ortec_git_stage=>reset_caches( ).

    add_local( iv_type = 'PROG' iv_name = 'ZTEST_STAGE_A' iv_filename = 'ztest_stage_a.prog.abap' ).
    add_local( iv_type = 'CLAS' iv_name = 'ZCL_TEST_STAGE_B' iv_filename = 'zcl_test_stage_b.clas.abap' ).
    add_remote( 'zcl_test_stage_c.clas.abap' ).
    add_remote( 'ztest_stage_d.prog.xml' ).

    ls_transport-obj_type = 'CLAS'.
    ls_transport-obj_name = 'ZCL_TEST_STAGE_B'.
    ls_transport-trkorr   = c_tr_local.
    INSERT ls_transport INTO TABLE mo_cts->mt_transports.
    ls_transport-obj_name = 'ZCL_TEST_STAGE_C'.
    ls_transport-trkorr   = c_tr_remote.
    INSERT ls_transport INTO TABLE mo_cts->mt_transports.
  ENDMETHOD.


  METHOD teardown.
    DATA li_cts TYPE REF TO zif_abapgit_cts_api.
    zcl_abapgit_injector=>set_cts_api( li_cts ).
    zcl_abapgit_ortec_git_stage=>reset_caches( ).
  ENDMETHOD.


  METHOD add_local.
    DATA ls_local LIKE LINE OF ms_files-local.
    DATA ls_status LIKE LINE OF ms_files-status.

    ls_local-item-obj_type = iv_type.
    ls_local-item-obj_name = iv_name.
    ls_local-item-devclass = '$ZTEST_STAGE'.
    ls_local-file-path     = '/src/'.
    ls_local-file-filename = iv_filename.
    APPEND ls_local TO ms_files-local.

    ls_status-path     = '/src/'.
    ls_status-filename = iv_filename.
    ls_status-lstate   = zif_abapgit_definitions=>c_state-modified.
    INSERT ls_status INTO TABLE ms_files-status.
  ENDMETHOD.


  METHOD add_remote.
    DATA ls_remote LIKE LINE OF ms_files-remote.
    DATA ls_status LIKE LINE OF ms_files-status.

    ls_remote-path     = '/src/'.
    ls_remote-filename = iv_filename.
    APPEND ls_remote TO ms_files-remote.

    ls_status-path     = '/src/'.
    ls_status-filename = iv_filename.
    ls_status-rstate   = zif_abapgit_definitions=>c_state-added.
    INSERT ls_status INTO TABLE ms_files-status.
  ENDMETHOD.


  METHOD render.
    IF iv_with_nav = abap_true.
      rv_html = zcl_abapgit_ortec_git_stage=>render_virtual_list(
        ii_repo         = mo_repo
        it_files        = ms_files
        iv_window_size  = iv_window_size
        iv_offset       = iv_offset
        iv_total_count  = iv_total_count
        iv_first_action = 'first'
        iv_prev_action  = 'prev'
        iv_next_action  = 'next'
        iv_last_action  = 'last'
        iv_jump_action  = 'jump'
        iv_filter_value = iv_filter
        iv_transport_filter = iv_transport )->render( ).
    ELSE.
      rv_html = zcl_abapgit_ortec_git_stage=>render_virtual_list(
        ii_repo         = mo_repo
        it_files        = ms_files
        iv_window_size  = iv_window_size
        iv_offset       = iv_offset
        iv_filter_value = iv_filter
        iv_transport_filter = iv_transport )->render( ).
    ENDIF.
  ENDMETHOD.


  METHOD virtual_active.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_stage=>is_virtual_active( iv_changed_file_count = 501 iv_load_all = abap_false iv_threshold = 500 )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_stage=>is_virtual_active( iv_changed_file_count = 500 iv_load_all = abap_false iv_threshold = 500 )
      exp = abap_false ).
  ENDMETHOD.


  METHOD window_size_resolution.
    " Nothing chosen: 200 files per page
    cl_abap_unit_assert=>assert_equals( exp = 200 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = zcl_abapgit_ortec_git_stage=>c_page_size-default iv_list_size = 0 iv_total = 20000 ) ).
    " Explicit number
    cl_abap_unit_assert=>assert_equals( exp = 500 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = 500 iv_list_size = 0 iv_total = 20000 ) ).
    " All files on one page
    cl_abap_unit_assert=>assert_equals( exp = 20000 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = zcl_abapgit_ortec_git_stage=>c_page_size-all iv_list_size = 50 iv_total = 20000 ) ).
    " "List Size": its value, 0 = all files, negative = default
    cl_abap_unit_assert=>assert_equals( exp = 50 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = zcl_abapgit_ortec_git_stage=>c_page_size-list_size iv_list_size = 50 iv_total = 20000 ) ).
    cl_abap_unit_assert=>assert_equals( exp = 20000 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = zcl_abapgit_ortec_git_stage=>c_page_size-list_size iv_list_size = 0 iv_total = 20000 ) ).
    cl_abap_unit_assert=>assert_equals( exp = 200 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = zcl_abapgit_ortec_git_stage=>c_page_size-list_size iv_list_size = -5 iv_total = 20000 ) ).
    " "List Size" 0 alone no longer puts every file on one page
    cl_abap_unit_assert=>assert_equals( exp = 200 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = zcl_abapgit_ortec_git_stage=>c_page_size-default iv_list_size = 0 iv_total = 20000 ) ).
    " Unknown negative choice and an empty stage
    cl_abap_unit_assert=>assert_equals( exp = 200 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = -7 iv_list_size = 0 iv_total = 20000 ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_git_stage=>resolve_window_size(
      iv_page_size = zcl_abapgit_ortec_git_stage=>c_page_size-all iv_list_size = 0 iv_total = 0 ) ).
  ENDMETHOD.


  METHOD normalize_inputs.
    cl_abap_unit_assert=>assert_equals( exp = 300 act = zcl_abapgit_ortec_git_stage=>normalize_page_size( ' 300 ' ) ).
    cl_abap_unit_assert=>assert_equals( exp = -1 act = zcl_abapgit_ortec_git_stage=>normalize_page_size( '-1' ) ).
    cl_abap_unit_assert=>assert_equals( exp = -2 act = zcl_abapgit_ortec_git_stage=>normalize_page_size( '-2' ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_git_stage=>normalize_page_size( '-3' ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_git_stage=>normalize_page_size( '' ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_git_stage=>normalize_page_size( 'custom' ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_git_stage=>normalize_page_size( '99999999999' ) ).

    cl_abap_unit_assert=>assert_equals( exp = 'assigned'
      act = zcl_abapgit_ortec_git_stage=>normalize_transport_filter( 'assigned' ) ).
    cl_abap_unit_assert=>assert_equals( exp = 'unassigned'
      act = zcl_abapgit_ortec_git_stage=>normalize_transport_filter( 'unassigned' ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_git_stage=>normalize_transport_filter( 'other' ) ).
  ENDMETHOD.


  METHOD transport_filter.
    DATA lv_html TYPE string.

    " B (local) and C (remote) are in a transport, A (local) and D (remote) are not
    lv_html = render( iv_window_size = 10 iv_transport = zcl_abapgit_ortec_git_stage=>c_transport_filter-assigned ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 2,*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_B"*"objName":"ZCL_TEST_STAGE_C"*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*ztest_stage_a*' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_git_stage=>get_filtered_total( ) exp = 2 ).

    lv_html = render( iv_window_size = 10 iv_transport = zcl_abapgit_ortec_git_stage=>c_transport_filter-unassigned ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 2,*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*ztest_stage_a.prog.abap*ztest_stage_d.prog.xml*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*ZCL_TEST_STAGE_B*' ).

    " Combined with a text filter
    lv_html = render( iv_window_size = 10
                      iv_filter      = 'stage_c'
                      iv_transport   = zcl_abapgit_ortec_git_stage=>c_transport_filter-unassigned ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 0,*' ).
    lv_html = render( iv_window_size = 10
                      iv_filter      = 'stage_c'
                      iv_transport   = zcl_abapgit_ortec_git_stage=>c_transport_filter-assigned ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 1,*' ).

    " All renders above read the transports once
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mv_list_calls exp = 1 ).
  ENDMETHOD.


  METHOD list_options.
    DATA lv_html TYPE string.

    " Without actions: no options, no forms (callers that do not support them)
    lv_html = render( ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*stagePageSize*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*stageTransportFilter*' ).

    " Default choice: 200 is selected
    lv_html = zcl_abapgit_ortec_git_stage=>render_virtual_list(
      ii_repo                    = mo_repo
      it_files                   = ms_files
      iv_window_size             = 200
      iv_list_size               = 0
      iv_page_size_action        = 'size'
      iv_transport_filter_action = 'tf' )->render( ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<select id="stagePageSize" data-current="200">*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="200" selected>200</option>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="-1">All</option>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="-2">List Size (all)</option>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="custom">Custom...</option>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="" selected>All files</option>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*action="sapevent:size"*name="pageSize"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*action="sapevent:tf"*name="transportFilter"*' ).

    " Custom number, "List Size" value and the chosen transport filter
    lv_html = zcl_abapgit_ortec_git_stage=>render_virtual_list(
      ii_repo                    = mo_repo
      it_files                   = ms_files
      iv_window_size             = 300
      iv_page_size               = 300
      iv_list_size               = 50
      iv_transport_filter        = zcl_abapgit_ortec_git_stage=>c_transport_filter-unassigned
      iv_page_size_action        = 'size'
      iv_transport_filter_action = 'tf' )->render( ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="300" selected>300</option>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="-2">List Size (50)</option>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="unassigned" selected>Without transport</option>*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*<option value="200" selected>*' ).

    " "All" chosen
    lv_html = zcl_abapgit_ortec_git_stage=>render_virtual_list(
      ii_repo             = mo_repo
      it_files            = ms_files
      iv_window_size      = 4
      iv_page_size        = zcl_abapgit_ortec_git_stage=>c_page_size-all
      iv_page_size_action = 'size' )->render( ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<option value="-1" selected>All</option>*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*stageTransportFilter*' ).
  ENDMETHOD.


  METHOD offset_beyond_result.
    DATA lv_html TYPE string.

    " Offset 3 with a result of 2 files (window 1): the last page (offset 1) is shown
    lv_html = render( iv_window_size = 1
                      iv_offset      = 3
                      iv_transport   = zcl_abapgit_ortec_git_stage=>c_transport_filter-assigned ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*offset: 1,*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>2&nbsp;/&nbsp;2</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_C"*' ).
  ENDMETHOD.


  METHOD search_rows_reused.
    DATA lv_html TYPE string.

    render( iv_filter = 'stage' ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_git_stage=>gs_filter_cache-rows ) exp = 4 ).

    " A file that was not part of the first filter run gets its search row on demand
    add_remote( 'zcl_test_stage_e.clas.abap' ).
    lv_html = render( iv_filter = 'stage_e' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 1,*' ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_git_stage=>gs_filter_cache-rows ) exp = 5 ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mv_list_calls exp = 1 ).

    " Reloading the stage files drops the rows
    zcl_abapgit_ortec_git_stage=>reset_caches( ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_git_stage=>gs_filter_cache ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_git_stage=>get_filtered_total( ) exp = 0 ).
  ENDMETHOD.


  METHOD jump_offset_guards.
    DATA ls_empty TYPE zif_abapgit_definitions=>ty_stage_files.

    cl_abap_unit_assert=>assert_equals( exp = -1 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = '   ' iv_window_size = 1 ) ).
    cl_abap_unit_assert=>assert_equals( exp = -1 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'STAGE' iv_window_size = 0 ) ).
    cl_abap_unit_assert=>assert_equals( exp = -1 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = '**' iv_window_size = 1 ) ).
    cl_abap_unit_assert=>assert_equals( exp = -1 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ls_empty iv_query = 'STAGE' iv_window_size = 1 ) ).
    cl_abap_unit_assert=>assert_equals( exp = -1 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'NO_SUCH_THING' iv_window_size = 1 ) ).
  ENDMETHOD.


  METHOD jump_offset_search.
    DATA ls_many TYPE zif_abapgit_definitions=>ty_stage_files.
    DATA ls_row LIKE LINE OF ls_many-local.

    " Rows: 0 = local A, 1 = local B, 2 = remote C, 3 = remote D; one row per page
    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'zcl_test*' iv_window_size = 1 ) ).
    " Search-next: from page 1 the next CLAS hit is the remote file
    cl_abap_unit_assert=>assert_equals( exp = 2 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'ZCL_TEST' iv_window_size = 1 iv_current_offset = 1 ) ).
    " Wrap around: hit only before the start position
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'STAGE_A' iv_window_size = 1 ) ).
    " On the last page the search restarts at the first row
    cl_abap_unit_assert=>assert_equals( exp = 3 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'stage_d' iv_window_size = 1 iv_current_offset = 3 ) ).
    " Several hits before the start position: the first one wins over later ones
    cl_abap_unit_assert=>assert_equals( exp = 3 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'test_stage' iv_window_size = 1 iv_current_offset = 2 ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'stage_a' iv_window_size = 1 iv_current_offset = 2 ) ).
    " Page start with a larger window (row 2 is the first row of page 2)
    cl_abap_unit_assert=>assert_equals( exp = 2 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'STAGE_C' iv_window_size = 2 ) ).
    " Remote rows: a file that cannot be mapped to an object is still searchable by name
    add_remote( 'README.md' ).
    cl_abap_unit_assert=>assert_equals( exp = 4 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'readme' iv_window_size = 1 ) ).

    " Page numbers use integer division: a hit in the second half of a page
    " (row 150, window 100) stays on that page instead of being rounded up
    DO 200 TIMES.
      APPEND ls_row TO ls_many-local.
    ENDDO.
    ls_many-local[ 151 ]-item-obj_name = 'ZCL_JUMP_TARGET'.
    cl_abap_unit_assert=>assert_equals( exp = 100 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ls_many iv_query = 'ZCL_JUMP_TARGET' iv_window_size = 100 ) ).
    " Current offset 150 is on page 100: the next page is the end, so the search wraps
    cl_abap_unit_assert=>assert_equals( exp = 100 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ls_many iv_query = 'ZCL_JUMP_TARGET' iv_window_size = 100
      iv_current_offset = 150 ) ).
  ENDMETHOD.


  METHOD json_escaping.
    DATA lv_json TYPE string.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_stage=>escape_json_string( `a"b</script>` )
      exp = `a\"b<\/script>` ).

    zcl_abapgit_ortec_git_stage=>append_json_field( EXPORTING iv_name = 'a' iv_value = 'x' CHANGING cv_json = lv_json ).
    zcl_abapgit_ortec_git_stage=>append_json_field( EXPORTING iv_name = 'b' iv_value = 'y' iv_last = abap_true
                                                    CHANGING cv_json = lv_json ).
    cl_abap_unit_assert=>assert_equals( act = lv_json exp = '"a":"x","b":"y"' ).
  ENDMETHOD.


  METHOD render_first_page.
    DATA lv_html TYPE string.

    lv_html = render( ).

    " Window = both local rows; navigation backwards disabled, forwards enabled
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"key":"/src/ztest_stage_a.prog.abap","context":"local"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_B"*"transport":"ES4K9Z0001"*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*"context":"remote"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<span id="stageVirtualFirst" class="grey">First</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<span id="stageVirtualPrev" class="grey">Prev</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<a id="stageVirtualNext" href="sapevent:next">Next</a>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<a id="stageVirtualLast" href="sapevent:last">Last</a>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>1&nbsp;/&nbsp;2</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*id="stageVirtualJumpForm" method="post" action="sapevent:jump"*' ).
    " SAP event bridges are real anchors: user, diff and transport of the local rows
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*id="stageVirtualEvent1"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"transportEventId":"stageVirtualEvent*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"defaultMethod":"A"*' ).
    " The "me" filter link is exposed to the command palette (class "command")
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*id="stageFilterByMe" class="command" title="Filter changed by ">me</a>*' ).
    " The unfiltered first page reads transports for its window only and builds no search rows
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_git_stage=>gs_filter_cache ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_git_stage=>get_filtered_total( ) exp = 4 ).
  ENDMETHOD.


  METHOD render_mixed_and_last_page.
    DATA lv_html TYPE string.

    " Window 2 at offset 1 spans local B and remote C
    lv_html = render( iv_offset = 1 ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_B"*"context":"remote"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_C"*"transport":"ES4K9Z0002"*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*ztest_stage_d*' ).

    " Last page: remote rows only, forward navigation disabled
    lv_html = render( iv_offset = 2 ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*"context":"local"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"filename":"ztest_stage_d.prog.xml"*"defaultMethod":"R"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<a id="stageVirtualFirst" href="sapevent:first">First</a>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<a id="stageVirtualPrev" href="sapevent:prev">Prev</a>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<span id="stageVirtualNext" class="grey">Next</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<span id="stageVirtualLast" class="grey">Last</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>2&nbsp;/&nbsp;2</span>*' ).

    " Caller-supplied total count is used for paging when not filtering
    lv_html = render( iv_total_count = 10 ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 10,*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>1&nbsp;/&nbsp;5</span>*' ).
  ENDMETHOD.


  METHOD render_without_navigation.
    DATA lv_html TYPE string.

    " Without actions every navigation element is a disabled label; no jump form
    lv_html = render( iv_offset = 1 iv_with_nav = abap_false ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<span id="stageVirtualFirst" class="grey">*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*<span id="stageVirtualNext" class="grey">*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*stageVirtualJumpForm*' ).

    " Window size 0: single page
    lv_html = render( iv_window_size = 0 iv_with_nav = abap_false ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*>1&nbsp;/&nbsp;1</span>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*window.OrtecStageRows = [];*' ).
  ENDMETHOD.


  METHOD render_filtered.
    DATA lv_html TYPE string.

    " Filter on a remote file name
    lv_html = render( iv_filter = 'stage_c' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_C"*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*"objName":"ZTEST_STAGE_A"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 1,*' ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mv_list_calls exp = 1 ).

    " Second filter round-trip reuses the cached transports: no new CTS call
    lv_html = render( iv_filter = 'ES4K9Z0001' ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mv_list_calls exp = 1 ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_B"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 1,*' ).

    " Match on the changed-by user (unknown for these test objects) selects all rows
    lv_html = render( iv_filter = 'unknown' iv_window_size = 10 ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 4,*' ).

    " Match on package of local rows only
    lv_html = render( iv_filter = '$ztest_stage' iv_window_size = 10 ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 2,*' ).

    " Matching files without status entry are kept in the filter result (outside the window here)
    DATA ls_local LIKE LINE OF ms_files-local.
    DATA ls_remote LIKE LINE OF ms_files-remote.
    ls_local-item-obj_type = 'PROG'.
    ls_local-item-obj_name = 'ZTEST_STAGE_X'.
    ls_local-file-path     = '/src/'.
    ls_local-file-filename = 'ztest_stage_x.prog.abap'.
    APPEND ls_local TO ms_files-local.
    ls_remote-path     = '/src/'.
    ls_remote-filename = 'ztest_stage_y.prog.abap'.
    APPEND ls_remote TO ms_files-remote.
    lv_html = render( iv_filter = 'test_stage' iv_window_size = 1 ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 6,*' ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*ztest_stage_x*' ).

    " Another repository invalidates the filter cache
    mo_repo->mv_key = '000000000078'.
    render( iv_filter = 'stage' ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mv_list_calls exp = 2 ).
  ENDMETHOD.


  METHOD stage_rows_fallbacks.
    DATA lt_changed_by TYPE zcl_abapgit_cts_integration=>ty_changed_by_tt.
    DATA ls_changed_by LIKE LINE OF lt_changed_by.
    DATA lt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.
    DATA ls_transport LIKE LINE OF lt_transports.
    DATA ls_files TYPE zif_abapgit_definitions=>ty_stage_files.
    DATA ls_local LIKE LINE OF ls_files-local.
    DATA ls_status LIKE LINE OF ls_files-status.
    DATA lv_json TYPE string.
    DATA lv_events TYPE string.

    " Local file without object (e.g. .abapgit.xml) that has a transport entry
    ls_local-file-path     = '/'.
    ls_local-file-filename = '.abapgit.xml'.
    APPEND ls_local TO ls_files-local.
    ls_status-path     = '/'.
    ls_status-filename = '.abapgit.xml'.
    INSERT ls_status INTO TABLE ls_files-status.
    ls_files-remote = ms_files-remote.
    INSERT LINES OF ms_files-status INTO TABLE ls_files-status.

    ls_transport-trkorr = c_tr_local.
    INSERT ls_transport INTO TABLE lt_transports.
    ls_transport-obj_type = 'CLAS'.
    ls_transport-obj_name = 'ZCL_TEST_STAGE_C'.
    ls_transport-trkorr   = c_tr_remote.
    INSERT ls_transport INTO TABLE lt_transports.

    " Changed-by entry found by object only (different path)
    ls_changed_by-item-obj_type = 'CLAS'.
    ls_changed_by-item-obj_name = 'ZCL_TEST_STAGE_C'.
    ls_changed_by-item-devclass = ''.
    ls_changed_by-path          = '/old/'.
    ls_changed_by-filename      = 'zcl_test_stage_c.clas.abap'.
    ls_changed_by-name          = 'MOVER'.
    INSERT ls_changed_by INTO TABLE lt_changed_by.

    zcl_abapgit_ortec_git_stage=>render_stage_data_json(
      EXPORTING
        ii_repo        = mo_repo
        it_files       = ls_files
        it_transports  = lt_transports
        it_changed_by  = lt_changed_by
      IMPORTING
        ev_json        = lv_json
        ev_event_html  = lv_events ).

    " Local transport without object: no type/name in the jump action
    cl_abap_unit_assert=>assert_char_cp( act = lv_events exp = '*transport=ES4K9Z0001"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_json exp = '*"key":"/.abapgit.xml"*"changedBy":"","userAction":"","userEventId":""*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_json exp = '*"changedBy":"MOVER"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_events exp = '*user=MOVER*' ).
    " Remote file without transport and without changed-by
    cl_abap_unit_assert=>assert_char_cp(
      act = lv_json
      exp = '*"filename":"ztest_stage_d.prog.xml"*"changedBy":"","userAction":""*"transport":""*' ).
  ENDMETHOD.


  METHOD transports_guarded.
    DATA lt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.

    " No change recording for the package: no transport lookup
    mo_cts->mv_chrec = abap_false.
    lt_transports = zcl_abapgit_ortec_git_stage=>find_transports( ii_repo = mo_repo it_files = ms_files ).
    cl_abap_unit_assert=>assert_initial( lt_transports ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mv_list_calls exp = 0 ).

    " CTS errors are swallowed
    mo_cts->mv_chrec = abap_true.
    mo_cts->mv_raise = abap_true.
    lt_transports = zcl_abapgit_ortec_git_stage=>find_transports( ii_repo = mo_repo it_files = ms_files ).
    cl_abap_unit_assert=>assert_initial( lt_transports ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mv_list_calls exp = 1 ).

    mo_cts->mv_raise = abap_false.
    lt_transports = zcl_abapgit_ortec_git_stage=>find_transports( ii_repo = mo_repo it_files = ms_files ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_transports ) exp = 2 ).
  ENDMETHOD.


  METHOD changed_by_fallback.
    " If the bulk CTS lookup fails unexpectedly, users are determined per object:
    " remote files take the transport owner, else UNKNOWN.
    DATA lt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.
    DATA ls_transport LIKE LINE OF lt_transports.
    DATA lt_changed_by TYPE zcl_abapgit_cts_integration=>ty_changed_by_tt.
    DATA ls_changed_by LIKE LINE OF lt_changed_by.

    ls_transport-obj_type = 'CLAS'.
    ls_transport-obj_name = 'ZCL_TEST_STAGE_C'.
    ls_transport-trkorr   = c_tr_local.
    INSERT ls_transport INTO TABLE lt_transports.
    ls_transport-obj_type = 'PROG'.
    ls_transport-obj_name = 'ZTEST_STAGE_D'.
    ls_transport-trkorr   = c_tr_remote.
    INSERT ls_transport INTO TABLE lt_transports.

    mo_repo->mv_dot_failures = 1.
    lt_changed_by = zcl_abapgit_ortec_git_stage=>find_changed_by(
      ii_repo       = mo_repo
      it_files      = ms_files
      it_transports = lt_transports ).

    cl_abap_unit_assert=>assert_equals( act = mo_repo->mv_dot_failures exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_changed_by ) exp = 4 ).
    LOOP AT lt_changed_by INTO ls_changed_by.
      CASE ls_changed_by-filename.
        WHEN 'zcl_test_stage_c.clas.abap'.
          cl_abap_unit_assert=>assert_equals( act = ls_changed_by-name exp = 'TRUSER' ).
        WHEN 'ztest_stage_d.prog.xml'.
          cl_abap_unit_assert=>assert_equals( act = ls_changed_by-name exp = zcl_abapgit_objects_super=>c_user_unknown ).
        WHEN OTHERS.
          cl_abap_unit_assert=>assert_not_initial( ls_changed_by-name ).
      ENDCASE.
    ENDLOOP.
  ENDMETHOD.


  METHOD filter_cache_lookups.
    " Cached changed-by entries recorded under another path are found by object
    DATA ls_changed_by LIKE LINE OF zcl_abapgit_ortec_git_stage=>gs_filter_cache-changed_by.
    DATA ls_transport LIKE LINE OF zcl_abapgit_ortec_git_stage=>gs_filter_cache-transports.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.
    DATA lv_html TYPE string.
    FIELD-SYMBOLS <ls_local> LIKE LINE OF ms_files-local.

    READ TABLE ms_files-local ASSIGNING <ls_local> INDEX 2.
    ls_changed_by-item     = <ls_local>-item.
    ls_changed_by-path     = '/old/'.
    ls_changed_by-filename = <ls_local>-file-filename.
    ls_changed_by-name     = 'ALICE'.
    INSERT ls_changed_by INTO TABLE zcl_abapgit_ortec_git_stage=>gs_filter_cache-changed_by.

    zcl_abapgit_filename_logic=>file_to_object(
      EXPORTING
        iv_filename = 'zcl_test_stage_c.clas.abap'
        iv_path     = '/src/'
        io_dot      = zcl_abapgit_dot_abapgit=>build_default( )
      IMPORTING
        es_item     = ls_item ).
    ls_changed_by-item     = ls_item.
    ls_changed_by-filename = 'zcl_test_stage_c.clas.abap'.
    ls_changed_by-name     = 'BOB'.
    INSERT ls_changed_by INTO TABLE zcl_abapgit_ortec_git_stage=>gs_filter_cache-changed_by.

    ls_transport-obj_type = 'CLAS'.
    ls_transport-obj_name = 'ZCL_TEST_STAGE_B'.
    ls_transport-trkorr   = c_tr_local.
    INSERT ls_transport INTO TABLE zcl_abapgit_ortec_git_stage=>gs_filter_cache-transports.
    zcl_abapgit_ortec_git_stage=>gs_filter_cache-repo_key = mo_repo->mv_key.
    zcl_abapgit_ortec_git_stage=>gs_filter_cache-valid    = abap_true.

    lv_html = render( iv_filter = 'alice' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 1,*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_B"*"changedBy":"ALICE"*' ).

    lv_html = render( iv_filter = 'bob' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 1,*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*"objName":"ZCL_TEST_STAGE_C"*"changedBy":"BOB"*' ).

    cl_abap_unit_assert=>assert_equals( act = mo_cts->mv_list_calls exp = 0 ).
  ENDMETHOD.


  METHOD remote_rows_only.
    DATA lv_html TYPE string.
    DATA lt_changed_by TYPE zcl_abapgit_cts_integration=>ty_changed_by_tt.
    DATA ls_changed_by LIKE LINE OF lt_changed_by.

    CLEAR ms_files-local.
    add_remote( 'zcl_test_stage_e.clas.abap' ).

    lv_html = render( iv_window_size = 10 ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*"context":"local"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 3,*' ).

    lv_html = render( iv_window_size = 10 iv_filter = 'stage_e' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 1,*' ).

    cl_abap_unit_assert=>assert_equals( exp = 2 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'STAGE_E' iv_window_size = 1 ) ).

    " Fallback user lookup: remote file without transport -> UNKNOWN
    mo_repo->mv_dot_failures = 1.
    lt_changed_by = zcl_abapgit_ortec_git_stage=>find_changed_by(
      ii_repo       = mo_repo
      it_files      = ms_files
      it_transports = mo_cts->mt_transports ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_changed_by ) exp = 3 ).
    LOOP AT lt_changed_by INTO ls_changed_by.
      cl_abap_unit_assert=>assert_equals( act = ls_changed_by-name exp = zcl_abapgit_objects_super=>c_user_unknown ).
    ENDLOOP.
  ENDMETHOD.


  METHOD local_rows_only.
    DATA lv_html TYPE string.

    CLEAR ms_files-remote.

    lv_html = render( iv_window_size = 10 ).
    cl_abap_unit_assert=>assert_char_np( act = lv_html exp = '*"context":"remote"*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 2,*' ).

    lv_html = render( iv_window_size = 10 iv_filter = 'stage_b' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*total: 1,*' ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_git_stage=>find_jump_offset(
      ii_repo = mo_repo it_files = ms_files iv_query = 'STAGE_B' iv_window_size = 1 ) ).
  ENDMETHOD.


  METHOD adapter_script.
    DATA lv_html TYPE string.

    lv_html = zcl_abapgit_ortec_git_stage=>render_virtual_adapter_script( )->render( ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*window.OrtecStageVirtualReady = true;*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*function submitVirtualFilter()*' ).
    " Patch label counts only the objects marked "add" (the patch page lists nothing else)
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*state[key] === methods.add*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*Patch <b>Selected</b> (" + m + ")"*' ).
    " Page size and transport filter post through their server-rendered forms
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*id("stagePageSizeForm")*form.submit()*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_html exp = '*id("stageTransportFilterForm")*form.submit()*' ).
  ENDMETHOD.

ENDCLASS.
