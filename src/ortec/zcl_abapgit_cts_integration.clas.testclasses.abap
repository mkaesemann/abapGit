CLASS ltcl_cts_integration DEFINITION DEFERRED.
CLASS ltcl_task_references DEFINITION DEFERRED.
CLASS zcl_abapgit_cts_integration DEFINITION LOCAL FRIENDS ltcl_cts_integration ltcl_task_references.

"! CTS API double: returns a configured lock list instead of reading the lock tables.
CLASS ltd_cts_api DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_cts_api PARTIALLY IMPLEMENTED.
    DATA mv_raise TYPE abap_bool.
    DATA mt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.
    "! Items requested by the last get_transports_for_list call
    DATA mt_items TYPE zif_abapgit_definitions=>ty_items_tt.
ENDCLASS.

CLASS ltd_cts_api IMPLEMENTATION.
  METHOD zif_abapgit_cts_api~get_transports_for_list.
    mt_items = it_items.
    IF mv_raise = abap_true.
      zcx_abapgit_exception=>raise( 'CTS failure' ).
    ENDIF.
    rt_transports = mt_transports.
  ENDMETHOD.

  METHOD zif_abapgit_cts_api~get_transport_for_object.
    " Objects of the fallback lookup are never locked in a transport
    zcx_abapgit_exception=>raise( 'Object is not in a transport' ).
  ENDMETHOD.
ENDCLASS.

"! Repository double with a configurable package and the default .abapgit.xml.
CLASS ltd_repo DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo PARTIALLY IMPLEMENTED.
    METHODS constructor
      IMPORTING
        iv_package TYPE devclass.
ENDCLASS.

CLASS ltd_repo IMPLEMENTATION.
  METHOD constructor.
    zif_abapgit_repo~ms_data-package = iv_package.
  ENDMETHOD.

  METHOD zif_abapgit_repo~get_dot_abapgit.
    ro_dot_abapgit = zcl_abapgit_dot_abapgit=>build_default( ).
  ENDMETHOD.
ENDCLASS.

"! Repository service double: returns the configured repository or fails when none is set.
CLASS ltd_repo_srv DEFINITION FOR TESTING FINAL.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_repo_srv PARTIALLY IMPLEMENTED.
    DATA mo_repo TYPE REF TO ltd_repo.
ENDCLASS.

CLASS ltd_repo_srv IMPLEMENTATION.
  METHOD zif_abapgit_repo_srv~get.
    IF mo_repo IS NOT BOUND.
      zcx_abapgit_exception=>raise( 'Repository not found' ).
    ENDIF.
    ri_repo = mo_repo.
  ENDMETHOD.
ENDCLASS.

"! Tests for the ORTEC CTS integration. Transport tables (E070, E071, E07T, DOKTL) are only read;
"! test data is looked up at runtime and a test is skipped when the system has no suitable data.
CLASS ltcl_cts_integration DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    TYPES:
      BEGIN OF ty_limu_task,
        transport TYPE trkorr,
        task      TYPE trkorr,
        obj_name  TYPE trobj_name,
      END OF ty_limu_task.

    CONSTANTS c_missing_prog TYPE trobj_name VALUE 'ZZZ_CTS_INT_NOT_IN_TASK'.
    CONSTANTS c_missing_task TYPE trkorr VALUE 'ZZZK9ZZZZ1'.

    DATA mo_cts TYPE REF TO ltd_cts_api.

    METHODS setup.
    METHODS teardown.

    "! Task (with its transport) that contains a LIMU METH entry; the class owning the method is returned
    METHODS find_limu_task
      RETURNING
        VALUE(rs_task) TYPE ty_limu_task.
    "! Class name of the LIMU METH entry of the task
    METHODS limu_class
      IMPORTING
        is_task        TYPE ty_limu_task
      RETURNING
        VALUE(rv_name) TYPE trobj_name.
    "! True when every task of the lock info has a header text (E07T), so reading the task
    "! documentation cannot create an E07T entry
    METHODS tasks_have_texts
      IMPORTING
        it_lock_info  TYPE zcl_abapgit_cts_integration=>tty_lock_info
      RETURNING
        VALUE(rv_yes) TYPE abap_bool.
    METHODS stage_entry
      IMPORTING
        iv_type         TYPE trobjtype
        iv_name         TYPE trobj_name
      RETURNING
        VALUE(rs_stage) TYPE zif_abapgit_definitions=>ty_stage.
    METHODS create_repo
      RETURNING
        VALUE(ri_repo) TYPE REF TO zif_abapgit_repo_online.
    METHODS assert_range_format
      IMPORTING
        it_requests TYPE trsel_trt_trkorr.

    METHODS lock_text_fallback FOR TESTING.
    METHODS default_comment_priority FOR TESTING.
    METHODS default_body_without_docu FOR TESTING.
    METHODS default_body_with_docu FOR TESTING.
    METHODS lock_info_empty_or_failed FOR TESTING.
    METHODS lock_info_resolves_limu FOR TESTING.
    METHODS supplement_task_info FOR TESTING.
    METHODS default_texts_without_locks FOR TESTING.
    METHODS default_texts_unmatched_lock FOR TESTING.
    METHODS default_texts_matched_lock FOR TESTING.
    METHODS open_requests_no_types FOR TESTING.
    METHODS open_requests_variants FOR TESTING.
    METHODS open_requests_os4_filter FOR TESTING.
    METHODS on_event_stores_repo_key FOR TESTING.
    METHODS changed_by_bulk_types FOR TESTING.
    METHODS find_changed_by_remote FOR TESTING.
    METHODS transportable_transports FOR TESTING.

    "! Requests returned by the selection dialog double (select_requests seam)
    DATA mt_requests TYPE trwbo_request_headers.

    "! Calls the popup with the dialog double and returns the raised error text, if any
    METHODS call_popup
      EXPORTING
        et_r_trkorr     TYPE zif_abapgit_definitions=>ty_trrngtrkor_tt
      RETURNING
        VALUE(rv_error) TYPE string.

    "! The selection dialog is replaced by the select_requests seam: selected requests,
    "! cancel, no selection and too many selections
    METHODS popup_select_requests FOR TESTING.
    "! The own-task lookups also work on a single lock (binary search on one row)
    METHODS default_comment_single_lock FOR TESTING.
    METHODS default_body_without_locks FOR TESTING.
    "! Nothing staged, and a staged file that cannot be mapped to an object
    METHODS default_texts_unmapped_file FOR TESTING.
    "! No remote files, and remote files that cannot be mapped to an object
    METHODS find_changed_by_unmapped FOR TESTING.
    "! Objects of every bulk type that do not exist, and no files at all
    METHODS changed_by_bulk_missing FOR TESTING.
    METHODS transportable_not_transported FOR TESTING.
ENDCLASS.

CLASS ltcl_cts_integration IMPLEMENTATION.

  METHOD setup.
    CREATE OBJECT mo_cts.
    zcl_abapgit_injector=>set_cts_api( mo_cts ).
    CLEAR zcl_abapgit_cts_integration=>m_current_repo_key.
    " The reference lookup in the tasks of the user is covered by ltcl_task_references: no tasks here
    zcl_abapgit_cts_integration=>gr_test_task_objects = NEW #( ).
  ENDMETHOD.


  METHOD teardown.
    DATA li_cts TYPE REF TO zif_abapgit_cts_api.

    zcl_abapgit_injector=>set_cts_api( li_cts ).
    zcl_abapgit_repo_srv=>inject_instance( ).
    CLEAR zcl_abapgit_cts_integration=>m_current_repo_key.
    CLEAR zcl_abapgit_cts_integration=>gr_test_requests.
    CLEAR zcl_abapgit_cts_integration=>gv_test_select_subrc.
    CLEAR zcl_abapgit_cts_integration=>gr_test_task_objects.
  ENDMETHOD.


  METHOD find_limu_task.
    " The transport also needs an R3TR entry in one of its tasks
    SELECT a~strkorr AS transport, a~trkorr AS task, b~obj_name
      FROM e070 AS a INNER JOIN e071 AS b ON b~trkorr = a~trkorr
      WHERE a~trfunction = 'S'
        AND a~strkorr   <> ' '
        AND b~pgmid      = 'LIMU'
        AND b~object     = 'METH'
        AND EXISTS ( SELECT c~trkorr FROM e070 AS c INNER JOIN e071 AS d ON d~trkorr = c~trkorr
                       WHERE c~strkorr = a~strkorr
                         AND d~pgmid   = 'R3TR' )
      ORDER BY a~strkorr DESCENDING, a~trkorr, b~obj_name
      INTO CORRESPONDING FIELDS OF @rs_task
      UP TO 1 ROWS.
    ENDSELECT.
    IF sy-subrc <> 0.
      cl_abap_unit_assert=>skip( 'No task with a LIMU METH entry in this system' ).
    ENDIF.
  ENDMETHOD.


  METHOD limu_class.
    rv_name = is_task-obj_name(30).
  ENDMETHOD.


  METHOD tasks_have_texts.
    DATA lv_count TYPE i.

    rv_yes = abap_true.
    LOOP AT it_lock_info INTO DATA(ls_lock_info) WHERE task IS NOT INITIAL.
      SELECT COUNT(*) FROM e07t WHERE trkorr = @ls_lock_info-task INTO @lv_count.
      IF lv_count = 0.
        rv_yes = abap_false.
        RETURN.
      ENDIF.
    ENDLOOP.
  ENDMETHOD.


  METHOD stage_entry.
    DATA lv_file TYPE string.

    lv_file = to_lower( iv_name ).
    REPLACE ALL OCCURRENCES OF '/' IN lv_file WITH '#'.
    rs_stage-file-path       = '/src/'.
    rs_stage-file-filename   = |{ lv_file }.{ to_lower( iv_type ) }.abap|.
    rs_stage-status-obj_type = iv_type.
    rs_stage-status-obj_name = iv_name.
    rs_stage-status-package  = '$ZTEST_CTS'.
  ENDMETHOD.


  METHOD create_repo.
    DATA ls_data TYPE zif_abapgit_persistence=>ty_repo.
    DATA lo_repo TYPE REF TO zcl_abapgit_repo_online.

    ls_data-key         = '000000000099'.
    ls_data-package     = '$ZTEST_CTS'.
    ls_data-dot_abapgit = zcl_abapgit_dot_abapgit=>build_default( )->get_data( ).
    CREATE OBJECT lo_repo
      EXPORTING
        is_data = ls_data.
    ri_repo = lo_repo.
  ENDMETHOD.


  METHOD assert_range_format.
    LOOP AT it_requests INTO DATA(ls_request).
      cl_abap_unit_assert=>assert_equals( act = ls_request-sign
                                          exp = 'I' ).
      cl_abap_unit_assert=>assert_equals( act = ls_request-option
                                          exp = 'EQ' ).
      cl_abap_unit_assert=>assert_not_initial( ls_request-low ).
    ENDLOOP.
  ENDMETHOD.


  METHOD lock_text_fallback.
    DATA ls_lock_info TYPE zcl_abapgit_cts_integration=>ty_lock_info.

    ls_lock_info-task_text      = 'Task text'.
    ls_lock_info-transport_text = 'Transport text'.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>get_lock_text( ls_lock_info )
                                        exp = 'Task text' ).

    CLEAR ls_lock_info-task_text.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>get_lock_text( ls_lock_info )
                                        exp = 'Transport text' ).
  ENDMETHOD.


  METHOD default_comment_priority.
    DATA lt_lock_info TYPE zcl_abapgit_cts_integration=>tty_lock_info.

    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZA' task = 'ZZZK900001' status = 'R'
                    task_text = 'Foreign' ) INTO TABLE lt_lock_info.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>propose_default_comment( lt_lock_info )
                                        exp = 'Foreign' ).

    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZB' task = 'ZZZK900002' status = 'R' current_user = abap_true
                    transport_text = 'Own released' ) INTO TABLE lt_lock_info.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>propose_default_comment( lt_lock_info )
                                        exp = 'Own released' ).

    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZC' task = 'ZZZK900003' status = 'D' current_user = abap_true
                    task_text = 'Own open' ) INTO TABLE lt_lock_info.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>propose_default_comment( lt_lock_info )
                                        exp = 'Own open' ).

    " Several own open tasks: the newest one wins
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZD' task = 'ZZZK900004' status = 'D' current_user = abap_true
                    task_text = 'Own newer open' ) INTO TABLE lt_lock_info.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>propose_default_comment( lt_lock_info )
                                        exp = 'Own newer open' ).
  ENDMETHOD.


  METHOD default_body_without_docu.
    DATA lt_lock_info TYPE zcl_abapgit_cts_integration=>tty_lock_info.
    DATA lv_count TYPE i.

    SELECT COUNT(*) FROM e070 WHERE trkorr = @c_missing_task INTO @lv_count.
    IF lv_count > 0.
      cl_abap_unit_assert=>skip( 'Test task number exists in this system' ).
    ENDIF.

    " Unknown task: the documentation read fails without touching any table
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZA' task = c_missing_task status = 'D' )
           INTO TABLE lt_lock_info.
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZB' task = c_missing_task status = 'D' )
           INTO TABLE lt_lock_info.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_cts_integration=>propose_default_body( lt_lock_info ) ).
  ENDMETHOD.


  METHOD default_body_with_docu.
    TYPES:
      BEGIN OF ty_docu,
        object TYPE doktl-object,
        langu  TYPE doktl-langu,
      END OF ty_docu.
    DATA lt_docu TYPE STANDARD TABLE OF ty_docu WITH EMPTY KEY.
    DATA lt_langu TYPE STANDARD TABLE OF e07t-langu WITH EMPTY KEY.
    DATA lv_task TYPE trkorr.
    DATA lv_count TYPE i.
    DATA lt_lock_info TYPE zcl_abapgit_cts_integration=>tty_lock_info.

    " Task whose documentation has a continuation line, stored in the language of its only E07T text
    SELECT DISTINCT object, langu FROM doktl
      WHERE id = 'TA'
        AND dokformat = '='
      ORDER BY object, langu
      INTO TABLE @lt_docu
      UP TO 50 ROWS.
    LOOP AT lt_docu INTO DATA(ls_docu).
      DATA(lv_candidate) = CONV trkorr( ls_docu-object ).
      SELECT langu FROM e07t WHERE trkorr = @lv_candidate INTO TABLE @lt_langu.
      IF lines( lt_langu ) = 1 AND lt_langu[ 1 ] = ls_docu-langu.
        lv_task = lv_candidate.
        EXIT.
      ENDIF.
    ENDLOOP.
    IF lv_task IS INITIAL.
      cl_abap_unit_assert=>skip( 'No documented task in this system' ).
    ENDIF.
    SELECT COUNT(*) FROM e070 WHERE trkorr = @c_missing_task INTO @lv_count.
    IF lv_count > 0.
      cl_abap_unit_assert=>skip( 'Test task number exists in this system' ).
    ENDIF.

    DATA(lv_docu) = zcl_abapgit_cts_integration=>get_task_docu( lv_task ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_docu
                                         exp = |{ lv_task }:*| ).

    " Own open, own released (same task, kept twice) and a foreign undocumented task
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZA' task = lv_task status = 'D' current_user = abap_true )
           INTO TABLE lt_lock_info.
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZB' task = lv_task status = 'R' current_user = abap_true )
           INTO TABLE lt_lock_info.
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZC' task = c_missing_task status = 'D' )
           INTO TABLE lt_lock_info.

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>propose_default_body( lt_lock_info )
                                        exp = lv_docu && cl_abap_char_utilities=>cr_lf && lv_docu ).
  ENDMETHOD.


  METHOD lock_info_empty_or_failed.
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.

    INSERT stage_entry( iv_type = 'PROG'
                        iv_name = c_missing_prog ) INTO TABLE lt_staged.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_cts_integration=>get_lock_info( lt_staged ) ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mt_items[ 1 ]-obj_name
                                        exp = c_missing_prog ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mt_items[ 1 ]-devclass
                                        exp = '$ZTEST_CTS' ).

    mo_cts->mv_raise = abap_true.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_cts_integration=>get_lock_info( lt_staged ) ).
  ENDMETHOD.


  METHOD lock_info_resolves_limu.
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.

    DATA(ls_task) = find_limu_task( ).
    DATA(lv_class) = limu_class( ls_task ).

    " The class is locked via the task, the unknown program via the transport itself
    INSERT VALUE #( obj_type = 'CLAS' obj_name = lv_class trkorr = ls_task-task ) INTO TABLE mo_cts->mt_transports.
    INSERT VALUE #( obj_type = 'PROG' obj_name = c_missing_prog trkorr = ls_task-transport )
           INTO TABLE mo_cts->mt_transports.
    INSERT stage_entry( iv_type = 'CLAS'
                        iv_name = lv_class ) INTO TABLE lt_staged.
    INSERT stage_entry( iv_type = 'PROG'
                        iv_name = c_missing_prog ) INTO TABLE lt_staged.

    DATA(lt_lock_info) = zcl_abapgit_cts_integration=>get_lock_info( lt_staged ).

    cl_abap_unit_assert=>assert_equals( act = lines( mo_cts->mt_items )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_lock_info )
                                        exp = 2 ).

    " The METH entry was resolved to its class and supplemented with task data of the transport
    DATA(ls_class) = lt_lock_info[ obj_type = 'CLAS' obj_name = lv_class ].
    cl_abap_unit_assert=>assert_equals( act = ls_class-transport
                                        exp = ls_task-transport ).
    cl_abap_unit_assert=>assert_not_initial( ls_class-task ).
    cl_abap_unit_assert=>assert_equals( act = ls_class-function
                                        exp = 'S' ).

    " An object without a task entry keeps only its lock
    DATA(ls_prog) = lt_lock_info[ obj_type = 'PROG' obj_name = c_missing_prog ].
    cl_abap_unit_assert=>assert_initial( ls_prog-task ).
    cl_abap_unit_assert=>assert_equals( act = ls_prog-trkorr
                                        exp = ls_task-transport ).
  ENDMETHOD.


  METHOD supplement_task_info.
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.
    DATA ls_commit TYPE zif_abapgit_services_git=>ty_commit_fields.

    ls_commit-comment = 'Fix'.
    zcl_abapgit_cts_integration=>supplement_task_info( EXPORTING it_staged = lt_staged
                                                       CHANGING  cs_commit = ls_commit ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = 'Fix' ).

    DATA(ls_task) = find_limu_task( ).
    DATA(lv_class) = limu_class( ls_task ).
    INSERT VALUE #( obj_type = 'CLAS' obj_name = lv_class trkorr = ls_task-task ) INTO TABLE mo_cts->mt_transports.
    INSERT VALUE #( obj_type = 'PROG' obj_name = c_missing_prog trkorr = ls_task-transport )
           INTO TABLE mo_cts->mt_transports.
    DATA(lt_lock_info) = zcl_abapgit_cts_integration=>get_lock_info( lt_staged ).
    DATA(ls_class) = lt_lock_info[ obj_type = 'CLAS' obj_name = lv_class ].

    zcl_abapgit_cts_integration=>supplement_task_info( EXPORTING it_staged = lt_staged
                                                       CHANGING  cs_commit = ls_commit ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = |Fix ({ ls_class-transport } // { ls_class-task } )| ).

    " Several transports and tasks: every one is listed once, comma separated
    DATA(lt_links_info) = VALUE zcl_abapgit_cts_integration=>tty_lock_info(
      ( obj_type = 'PROG' obj_name = 'ZA' transport = 'ZZZK900001' task = 'ZZZK900002' )
      ( obj_type = 'PROG' obj_name = 'ZB' transport = 'ZZZK900003' task = 'ZZZK900004' )
      ( obj_type = 'PROG' obj_name = 'ZC' transport = 'ZZZK900001' task = 'ZZZK900002' ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>build_lock_links( lt_links_info )
                                        exp = ` (ZZZK900001, ZZZK900003 // ZZZK900002, ZZZK900004 )` ).
  ENDMETHOD.


  METHOD default_texts_without_locks.
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.
    DATA ls_commit TYPE zif_abapgit_services_git=>ty_commit_fields.

    DATA(lo_form) = zcl_abapgit_string_map=>create( ).
    INSERT stage_entry( iv_type = 'CLAS'
                        iv_name = 'ZCL_ABAPGIT_CTS_INTEGRATION' ) INTO TABLE lt_staged.
    ls_commit-comment = 'Keep'.

    zcl_abapgit_cts_integration=>propose_default_texts( EXPORTING it_staged = lt_staged
                                                                  io_form   = lo_form
                                                                  io_repo   = create_repo( )
                                                        CHANGING  cs_commit = ls_commit ).

    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = 'Keep' ).
    cl_abap_unit_assert=>assert_equals( act = lo_form->size( )
                                        exp = 0 ).
    " The object was derived from the file name
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mt_items[ 1 ]-obj_type
                                        exp = 'CLAS' ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mt_items[ 1 ]-obj_name
                                        exp = 'ZCL_ABAPGIT_CTS_INTEGRATION' ).
  ENDMETHOD.


  METHOD default_texts_unmatched_lock.
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.
    DATA ls_commit TYPE zif_abapgit_services_git=>ty_commit_fields.

    DATA(ls_task) = find_limu_task( ).
    " Locked in a real transport, but in none of its tasks: no comment and no body is proposed
    INSERT VALUE #( obj_type = 'PROG' obj_name = c_missing_prog trkorr = ls_task-transport )
           INTO TABLE mo_cts->mt_transports.
    INSERT stage_entry( iv_type = 'PROG'
                        iv_name = c_missing_prog ) INTO TABLE lt_staged.

    DATA(lo_form) = zcl_abapgit_string_map=>create( ).
    ls_commit-comment        = 'Mine'.
    ls_commit-body           = 'Body'.
    ls_commit-committer_name = sy-uname.

    zcl_abapgit_cts_integration=>propose_default_texts( EXPORTING it_staged = lt_staged
                                                                  io_form   = lo_form
                                                                  io_repo   = create_repo( )
                                                        CHANGING  cs_commit = ls_commit ).

    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = 'Mine' ).
    cl_abap_unit_assert=>assert_char_cp( act = ls_commit-body
                                         exp = 'Body*----------*' ).
    cl_abap_unit_assert=>assert_equals( act = lo_form->get( 'comment' )
                                        exp = 'Mine' ).
    cl_abap_unit_assert=>assert_equals( act = lo_form->get( 'body' )
                                        exp = ls_commit-body ).
    cl_abap_unit_assert=>assert_equals( act = lo_form->get( 'committer_name' )
                                        exp = ls_commit-committer_name ).
    cl_abap_unit_assert=>assert_equals( act = lo_form->get( 'committer_email' )
                                        exp = ls_commit-committer_email ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-committer_email
                                        exp = to_lower( ls_commit-committer_email ) ).

    " A frozen form is not updated, the commit fields still are
    CLEAR ls_commit.
    ls_commit-comment = 'Mine'.
    lo_form = zcl_abapgit_string_map=>create( ).
    lo_form->freeze( ).
    zcl_abapgit_cts_integration=>propose_default_texts( EXPORTING it_staged = lt_staged
                                                                  io_form   = lo_form
                                                                  io_repo   = create_repo( )
                                                        CHANGING  cs_commit = ls_commit ).
    cl_abap_unit_assert=>assert_equals( act = lo_form->size( )
                                        exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = 'Mine' ).
  ENDMETHOD.


  METHOD default_texts_matched_lock.
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.
    DATA ls_commit TYPE zif_abapgit_services_git=>ty_commit_fields.

    DATA(ls_task) = find_limu_task( ).
    DATA(lv_class) = limu_class( ls_task ).
    INSERT VALUE #( obj_type = 'CLAS' obj_name = lv_class trkorr = ls_task-task ) INTO TABLE mo_cts->mt_transports.
    INSERT stage_entry( iv_type = 'CLAS'
                        iv_name = lv_class ) INTO TABLE lt_staged.

    DATA(lt_lock_info) = zcl_abapgit_cts_integration=>get_lock_info( lt_staged ).
    IF tasks_have_texts( lt_lock_info ) = abap_false.
      cl_abap_unit_assert=>skip( 'Task without header text: reading its documentation would create one' ).
    ENDIF.
    DATA(lv_default) = zcl_abapgit_cts_integration=>propose_default_comment( lt_lock_info ).

    DATA(lo_form) = zcl_abapgit_string_map=>create( ).
    ls_commit-committer_name  = 'Someone Else'.
    ls_commit-committer_email = 'someone@example.com'.

    zcl_abapgit_cts_integration=>propose_default_texts( EXPORTING it_staged = lt_staged
                                                                  io_form   = lo_form
                                                                  io_repo   = create_repo( )
                                                        CHANGING  cs_commit = ls_commit ).

    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = lv_default ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-body
                                        exp = zcl_abapgit_cts_integration=>propose_default_body( lt_lock_info ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-committer_name
                                        exp = 'Someone Else' ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-committer_email
                                        exp = 'someone@example.com' ).
    cl_abap_unit_assert=>assert_false( lo_form->has( 'committer_name' ) ).

    " An entered comment is kept behind the proposal
    CLEAR ls_commit.
    ls_commit-comment         = 'Extra'.
    ls_commit-committer_name  = 'Someone Else'.
    ls_commit-committer_email = 'someone@example.com'.
    zcl_abapgit_cts_integration=>propose_default_texts( EXPORTING it_staged = lt_staged
                                                                  io_form   = lo_form
                                                                  io_repo   = create_repo( )
                                                        CHANGING  cs_commit = ls_commit ).
    IF lv_default IS INITIAL.
      cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                          exp = 'Extra' ).
    ELSE.
      cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                          exp = |{ lv_default } - Extra| ).
    ENDIF.
  ENDMETHOD.


  METHOD open_requests_no_types.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_cts_integration=>get_open_user_requests(
                                             i_tasks    = abap_false
                                             i_requests = abap_false ) ).
  ENDMETHOD.


  METHOD open_requests_variants.
    DATA lt_with_parent TYPE trsel_trt_trkorr.
    DATA lt_without_parent TYPE trsel_trt_trkorr.

    lt_with_parent = zcl_abapgit_cts_integration=>get_open_user_requests( ).
    assert_range_format( lt_with_parent ).

    " Tasks only, without parents and without recently released ones
    lt_without_parent = zcl_abapgit_cts_integration=>get_open_user_requests( i_requests       = abap_false
                                                                             i_parent_request = abap_false
                                                                             i_recent_days    = 0 ).
    assert_range_format( lt_without_parent ).

    " A day count whose seconds overflow falls back to "now"
    assert_range_format( zcl_abapgit_cts_integration=>get_open_user_requests( i_tasks       = abap_false
                                                                              i_recent_days = 30000 ) ).
  ENDMETHOD.


  METHOD open_requests_os4_filter.
    DATA lo_srv TYPE REF TO ltd_repo_srv.

    CREATE OBJECT lo_srv.
    zcl_abapgit_repo_srv=>inject_instance( lo_srv ).
    zcl_abapgit_cts_integration=>m_current_repo_key = '000000000099'.

    " OS4 repository: only OS4 requests
    CREATE OBJECT lo_srv->mo_repo EXPORTING iv_package = '/LOT/OS'.
    assert_range_format( zcl_abapgit_cts_integration=>get_open_user_requests( ) ).

    " Other repository: no OS4 requests
    CREATE OBJECT lo_srv->mo_repo EXPORTING iv_package = '$ZTEST_CTS'.
    assert_range_format( zcl_abapgit_cts_integration=>get_open_user_requests( ) ).

    " Unknown repository: no filter
    CLEAR lo_srv->mo_repo.
    assert_range_format( zcl_abapgit_cts_integration=>get_open_user_requests( ) ).

    " Filter switched off
    assert_range_format( zcl_abapgit_cts_integration=>get_open_user_requests( i_eval_os4 = abap_false ) ).
  ENDMETHOD.


  METHOD on_event_stores_repo_key.
    DATA lt_postdata TYPE zif_abapgit_html_viewer=>ty_post_data.

    zcl_abapgit_cts_integration=>on_event( action   = zif_abapgit_definitions=>c_action-go_stage_transport
                                           getdata  = 'KEY=000000000042'
                                           postdata = lt_postdata ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>m_current_repo_key
                                        exp = '000000000042' ).

    " Other events leave the key alone
    zcl_abapgit_cts_integration=>on_event( action   = 'go_somewhere_else'
                                           getdata  = 'KEY=000000000043'
                                           postdata = lt_postdata ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>m_current_repo_key
                                        exp = '000000000042' ).
  ENDMETHOD.


  METHOD changed_by_bulk_types.
    TYPES:
      BEGIN OF ty_object,
        obj_type TYPE tadir-object,
        obj_name TYPE tadir-obj_name,
      END OF ty_object.
    DATA lt_objects TYPE STANDARD TABLE OF ty_object WITH EMPTY KEY.
    DATA lt_files TYPE zif_abapgit_definitions=>ty_files_item_tt.
    DATA lv_changedby TYPE vseoclass-changedby.

    " One existing object per type read in bulk, one other type and one missing object
    lt_objects = VALUE #( ( obj_type = 'PROG' obj_name = 'SAPMSSY0' )
                          ( obj_type = 'CLAS' obj_name = 'CL_ABAP_TYPEDESCR' )
                          ( obj_type = 'INTF' obj_name = 'IF_SERIALIZABLE_OBJECT' )
                          ( obj_type = 'TABL' obj_name = 'T000' )
                          ( obj_type = 'VIEW' obj_name = 'V_USR_NAME' )
                          ( obj_type = 'DTEL' obj_name = 'TRKORR' )
                          ( obj_type = 'DOMA' obj_name = 'TRKORR' )
                          ( obj_type = 'MSAG' obj_name = '00' )
                          ( obj_type = 'TRAN' obj_name = 'SE38' )
                          ( obj_type = 'PROG' obj_name = 'ZZZ_CTS_INT_MISSING' ) ).
    LOOP AT lt_objects INTO DATA(ls_object).
      INSERT VALUE #( item-obj_type   = ls_object-obj_type
                      item-obj_name   = ls_object-obj_name
                      file-path       = '/src/'
                      file-filename   = to_lower( |{ ls_object-obj_name }.{ ls_object-obj_type }.xml| ) )
             INTO TABLE lt_files.
    ENDLOOP.
    " Files without an object (e.g. .abapgit.xml) are skipped
    INSERT VALUE #( file-path = '/' file-filename = '.abapgit.xml' ) INTO TABLE lt_files.

    DATA(lt_changed_by) = zcl_abapgit_cts_integration=>changed_by_bulk( lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_changed_by )
                                        exp = 10 ).
    LOOP AT lt_changed_by INTO DATA(ls_changed_by).
      cl_abap_unit_assert=>assert_not_initial( act = ls_changed_by-name
                                               msg = |{ ls_changed_by-item-obj_type } { ls_changed_by-item-obj_name }| ).
    ENDLOOP.

    cl_abap_unit_assert=>assert_equals(
      act = lt_changed_by[ item-obj_type = 'PROG' item-obj_name = 'ZZZ_CTS_INT_MISSING' ]-name
      exp = zcl_abapgit_objects_super=>c_user_unknown ).

    SELECT SINGLE changedby FROM vseoclass WHERE clsname = 'CL_ABAP_TYPEDESCR' INTO @lv_changedby.
    IF lv_changedby IS NOT INITIAL.
      cl_abap_unit_assert=>assert_equals(
        act = lt_changed_by[ item-obj_type = 'CLAS' item-obj_name = 'CL_ABAP_TYPEDESCR' ]-name
        exp = lv_changedby ).
    ENDIF.
  ENDMETHOD.


  METHOD find_changed_by_remote.
    DATA ls_files TYPE zif_abapgit_definitions=>ty_stage_files.
    DATA lt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.
    DATA lv_trkorr TYPE trkorr.
    DATA lv_user TYPE e070-as4user.
    DATA lv_count TYPE i.

    SELECT trkorr, as4user FROM e070
      WHERE as4user <> ' '
      ORDER BY trkorr DESCENDING
      INTO (@lv_trkorr, @lv_user)
      UP TO 1 ROWS.
    ENDSELECT.
    IF sy-subrc <> 0.
      cl_abap_unit_assert=>skip( 'No transport in this system' ).
    ENDIF.
    SELECT COUNT(*) FROM e070 WHERE trkorr = @c_missing_task INTO @lv_count.
    IF lv_count > 0.
      cl_abap_unit_assert=>skip( 'Test task number exists in this system' ).
    ENDIF.

    INSERT VALUE #( item-obj_type = 'CLAS' item-obj_name = 'CL_ABAP_TYPEDESCR'
                    file-path = '/src/' file-filename = 'cl_abap_typedescr.clas.abap' ) INTO TABLE ls_files-local.
    INSERT VALUE #( path = '/src/' filename = 'zcl_cts_int_remote_a.clas.abap' ) INTO TABLE ls_files-remote.
    INSERT VALUE #( path = '/src/' filename = 'ztest_cts_int_b.prog.abap' ) INTO TABLE ls_files-remote.
    INSERT VALUE #( path = '/src/' filename = 'ztest_cts_int_c.prog.xml' ) INTO TABLE ls_files-remote.
    INSERT VALUE #( path = '/src/' ) INTO TABLE ls_files-remote.

    INSERT VALUE #( obj_type = 'CLAS' obj_name = 'ZCL_CTS_INT_REMOTE_A' trkorr = lv_trkorr ) INTO TABLE lt_transports.
    INSERT VALUE #( obj_type = 'CLAS' obj_name = 'ZCL_CTS_INT_OTHER' trkorr = lv_trkorr ) INTO TABLE lt_transports.
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZTEST_CTS_INT_B' trkorr = c_missing_task ) INTO TABLE lt_transports.
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZTEST_CTS_INT_OTHER' ) INTO TABLE lt_transports.

    DATA(lt_changed_by) = zcl_abapgit_cts_integration=>find_changed_by( ii_repo       = NEW ltd_repo( '$ZTEST_CTS' )
                                                                       it_files      = ls_files
                                                                       it_transports = lt_transports ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_changed_by )
                                        exp = 4 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_changed_by[ item-obj_type = 'CLAS' item-obj_name = 'ZCL_CTS_INT_REMOTE_A' ]-name
      exp = lv_user ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_changed_by[ item-obj_type = 'PROG' item-obj_name = 'ZTEST_CTS_INT_B' ]-name
      exp = zcl_abapgit_objects_super=>c_user_unknown ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_changed_by[ item-obj_type = 'PROG' item-obj_name = 'ZTEST_CTS_INT_C' ]-name
      exp = zcl_abapgit_objects_super=>c_user_unknown ).

    " Without transports every remote file is unknown
    CLEAR lt_transports.
    lt_changed_by = zcl_abapgit_cts_integration=>find_changed_by( ii_repo       = NEW ltd_repo( '$ZTEST_CTS' )
                                                                 it_files      = ls_files
                                                                 it_transports = lt_transports ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_changed_by[ item-obj_type = 'CLAS' item-obj_name = 'ZCL_CTS_INT_REMOTE_A' ]-name
      exp = zcl_abapgit_objects_super=>c_user_unknown ).
  ENDMETHOD.


  METHOD transportable_transports.
    TYPES:
      BEGIN OF ty_candidate,
        obj_type TYPE e071-object,
        obj_name TYPE e071-obj_name,
        cnt      TYPE i,
      END OF ty_candidate.
    DATA ls_multiple TYPE ty_candidate.
    DATA ls_single TYPE ty_candidate.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_items_tt.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_cts_integration=>get_transportable_transports( lt_items ) ).

    " Same selection as the method under test, limited to classes
    SELECT b~object AS obj_type, b~obj_name, COUNT( DISTINCT a~trkorr ) AS cnt
      FROM e070 AS a INNER JOIN e071 AS b ON a~trkorr = b~trkorr
      WHERE ( a~trstatus = 'D' OR a~trstatus = 'L' )
        AND a~trfunction <> 'G'
        AND NOT ( a~trfunction = 'F' AND ( a~tarsystem = ' ' OR a~tarsystem = 'SAP' ) )
        AND b~pgmid  = 'R3TR'
        AND b~object = 'CLAS'
      GROUP BY b~object, b~obj_name
      HAVING COUNT( DISTINCT a~trkorr ) > 1
      ORDER BY b~obj_name
      INTO CORRESPONDING FIELDS OF @ls_multiple
      UP TO 1 ROWS.
    ENDSELECT.
    SELECT b~object AS obj_type, b~obj_name, COUNT( DISTINCT a~trkorr ) AS cnt
      FROM e070 AS a INNER JOIN e071 AS b ON a~trkorr = b~trkorr
      WHERE ( a~trstatus = 'D' OR a~trstatus = 'L' )
        AND a~trfunction <> 'G'
        AND NOT ( a~trfunction = 'F' AND ( a~tarsystem = ' ' OR a~tarsystem = 'SAP' ) )
        AND b~pgmid  = 'R3TR'
        AND b~object = 'CLAS'
      GROUP BY b~object, b~obj_name
      HAVING COUNT( DISTINCT a~trkorr ) = 1
      ORDER BY b~obj_name
      INTO CORRESPONDING FIELDS OF @ls_single
      UP TO 1 ROWS.
    ENDSELECT.
    IF ls_multiple IS INITIAL OR ls_single IS INITIAL.
      cl_abap_unit_assert=>skip( 'No suitable modifiable transports in this system' ).
    ENDIF.

    INSERT VALUE #( obj_type = 'CLAS' obj_name = ls_multiple-obj_name ) INTO TABLE lt_items.
    INSERT VALUE #( obj_type = 'CLAS' obj_name = ls_single-obj_name ) INTO TABLE lt_items.
    INSERT VALUE #( obj_type = 'CLAS' obj_name = 'ZCL_CTS_INT_NOT_TRANSPORTED' ) INTO TABLE lt_items.
    INSERT VALUE #( obj_type = 'CLAS' ) INTO TABLE lt_items.

    DATA(lt_transports) = zcl_abapgit_cts_integration=>get_transportable_transports( lt_items ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_transports )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals(
      act = lt_transports[ obj_type = 'CLAS' obj_name = ls_multiple-obj_name ]-trkorr
      exp = zif_abapgit_definitions=>c_multiple_transports ).
    cl_abap_unit_assert=>assert_differs(
      act = lt_transports[ obj_type = 'CLAS' obj_name = ls_single-obj_name ]-trkorr
      exp = zif_abapgit_definitions=>c_multiple_transports ).
    cl_abap_unit_assert=>assert_not_initial( lt_transports[ obj_type = 'CLAS' obj_name = ls_single-obj_name ]-trkorr ).
  ENDMETHOD.


  METHOD call_popup.
    DATA ls_selection TYPE trwbo_selection.

    CLEAR et_r_trkorr.
    TRY.
        et_r_trkorr = zcl_abapgit_cts_integration=>popup_select_own_tr_requests(
                        is_selection = ls_selection
                        iv_title     = 'Test' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        rv_error = lx_error->get_text( ).
    ENDTRY.
  ENDMETHOD.


  METHOD popup_select_requests.
    DATA lo_srv TYPE REF TO ltd_repo_srv.
    DATA lt_r_trkorr TYPE zif_abapgit_definitions=>ty_trrngtrkor_tt.

    zcl_abapgit_cts_integration=>gr_test_requests = REF #( mt_requests ).

    " Selected requests become an include range
    mt_requests = VALUE #( ( trkorr = 'ZZZK900001' ) ( trkorr = 'ZZZK900002' ) ).
    cl_abap_unit_assert=>assert_initial( call_popup( IMPORTING et_r_trkorr = lt_r_trkorr ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_r_trkorr )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lt_r_trkorr[ 1 ]-low
                                        exp = 'ZZZK900001' ).
    cl_abap_unit_assert=>assert_equals( act = lt_r_trkorr[ 1 ]-sign
                                        exp = 'I' ).
    cl_abap_unit_assert=>assert_equals( act = lt_r_trkorr[ 1 ]-option
                                        exp = 'EQ' ).

    " The proposal of own open tasks depends on the repository: run both OS4 variants so
    " that the open-task ranges are used at least in one of them when the user has tasks
    CREATE OBJECT lo_srv.
    zcl_abapgit_repo_srv=>inject_instance( lo_srv ).
    zcl_abapgit_cts_integration=>m_current_repo_key = '000000000099'.
    CREATE OBJECT lo_srv->mo_repo EXPORTING iv_package = '/LOT/OS'.
    cl_abap_unit_assert=>assert_initial( call_popup( ) ).
    CREATE OBJECT lo_srv->mo_repo EXPORTING iv_package = '$ZTEST_CTS'.
    cl_abap_unit_assert=>assert_initial( call_popup( ) ).

    " Dialog canceled
    zcl_abapgit_cts_integration=>gv_test_select_subrc = 1.
    cl_abap_unit_assert=>assert_equals( act = call_popup( )
                                        exp = 'Selection canceled' ).
    zcl_abapgit_cts_integration=>gv_test_select_subrc = 0.

    " Nothing selected
    CLEAR mt_requests.
    cl_abap_unit_assert=>assert_equals( act = call_popup( )
                                        exp = 'No Request Found' ).

    " Too many requests selected
    DO 10001 TIMES.
      APPEND VALUE #( trkorr = |ZZZK{ sy-index WIDTH = 6 ALIGN = RIGHT PAD = '0' }| ) TO mt_requests.
    ENDDO.
    cl_abap_unit_assert=>assert_equals( act = call_popup( )
                                        exp = 'Too many requests selected (max 10000)' ).
  ENDMETHOD.


  METHOD default_comment_single_lock.
    DATA lt_lock_info TYPE zcl_abapgit_cts_integration=>tty_lock_info.

    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZA' task = 'ZZZK900003' status = 'D' current_user = abap_true
                    task_text = 'Own open' ) INTO TABLE lt_lock_info.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>propose_default_comment( lt_lock_info )
                                        exp = 'Own open' ).

    CLEAR lt_lock_info.
    INSERT VALUE #( obj_type = 'PROG' obj_name = 'ZB' task = 'ZZZK900002' status = 'R' current_user = abap_true
                    transport_text = 'Own released' ) INTO TABLE lt_lock_info.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>propose_default_comment( lt_lock_info )
                                        exp = 'Own released' ).
  ENDMETHOD.


  METHOD default_body_without_locks.
    DATA lt_lock_info TYPE zcl_abapgit_cts_integration=>tty_lock_info.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_cts_integration=>propose_default_body( lt_lock_info ) ).
  ENDMETHOD.


  METHOD default_texts_unmapped_file.
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.
    DATA ls_stage TYPE zif_abapgit_definitions=>ty_stage.
    DATA ls_commit TYPE zif_abapgit_services_git=>ty_commit_fields.

    DATA(lo_form) = zcl_abapgit_string_map=>create( ).
    ls_commit-comment = 'Keep'.

    " Nothing staged
    zcl_abapgit_cts_integration=>propose_default_texts( EXPORTING it_staged = lt_staged
                                                                  io_form   = lo_form
                                                                  io_repo   = create_repo( )
                                                        CHANGING  cs_commit = ls_commit ).
    cl_abap_unit_assert=>assert_initial( mo_cts->mt_items ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = 'Keep' ).

    " A package file with an unexpected name cannot be mapped: the staged status is used
    ls_stage = stage_entry( iv_type = 'PROG'
                            iv_name = c_missing_prog ).
    ls_stage-file-filename = 'other.devc.xml'.
    INSERT ls_stage INTO TABLE lt_staged.
    zcl_abapgit_cts_integration=>propose_default_texts( EXPORTING it_staged = lt_staged
                                                                  io_form   = lo_form
                                                                  io_repo   = create_repo( )
                                                        CHANGING  cs_commit = ls_commit ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mt_items[ 1 ]-obj_type
                                        exp = 'PROG' ).
    cl_abap_unit_assert=>assert_equals( act = mo_cts->mt_items[ 1 ]-obj_name
                                        exp = c_missing_prog ).
    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = 'Keep' ).
  ENDMETHOD.


  METHOD find_changed_by_unmapped.
    DATA ls_files TYPE zif_abapgit_definitions=>ty_stage_files.
    DATA lt_transports TYPE zif_abapgit_cts_api=>ty_transport_list.

    INSERT VALUE #( item-obj_type = 'CLAS' item-obj_name = 'CL_ABAP_TYPEDESCR'
                    file-path = '/src/' file-filename = 'cl_abap_typedescr.clas.abap' ) INTO TABLE ls_files-local.

    " No remote files: only the local file is returned
    DATA(lt_changed_by) = zcl_abapgit_cts_integration=>find_changed_by( ii_repo       = NEW ltd_repo( '$ZTEST_CTS' )
                                                                       it_files      = ls_files
                                                                       it_transports = lt_transports ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_changed_by )
                                        exp = 1 ).

    " A remote file that cannot be mapped to an object is skipped
    INSERT VALUE #( path = '/src/' filename = 'other.devc.xml' ) INTO TABLE ls_files-remote.
    lt_changed_by = zcl_abapgit_cts_integration=>find_changed_by( ii_repo       = NEW ltd_repo( '$ZTEST_CTS' )
                                                                 it_files      = ls_files
                                                                 it_transports = lt_transports ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_changed_by )
                                        exp = 1 ).
  ENDMETHOD.


  METHOD changed_by_bulk_missing.
    TYPES:
      BEGIN OF ty_object,
        obj_type TYPE tadir-object,
        obj_name TYPE tadir-obj_name,
      END OF ty_object.
    DATA lt_objects TYPE STANDARD TABLE OF ty_object WITH EMPTY KEY.
    DATA lt_files TYPE zif_abapgit_definitions=>ty_files_item_tt.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_cts_integration=>changed_by_bulk( lt_files ) ).

    " Every bulk type with an object that does not exist: the bulk reads find nothing
    lt_objects = VALUE #( ( obj_type = 'PROG' obj_name = 'ZZZ_CTS_INT_MISSING' )
                          ( obj_type = 'CLAS' obj_name = 'ZCL_CTS_INT_MISSING' )
                          ( obj_type = 'INTF' obj_name = 'ZIF_CTS_INT_MISSING' )
                          ( obj_type = 'TABL' obj_name = 'ZZZ_CTS_INT_MISS' )
                          ( obj_type = 'VIEW' obj_name = 'ZZZ_CTS_INT_MISV' )
                          ( obj_type = 'DTEL' obj_name = 'ZZZ_CTS_INT_MISSING' )
                          ( obj_type = 'DOMA' obj_name = 'ZZZ_CTS_INT_MISSING' )
                          ( obj_type = 'MSAG' obj_name = 'ZZZ_CTS_INT_MISS' ) ).
    LOOP AT lt_objects INTO DATA(ls_object).
      INSERT VALUE #( item-obj_type   = ls_object-obj_type
                      item-obj_name   = ls_object-obj_name
                      file-path       = '/src/'
                      file-filename   = to_lower( |{ ls_object-obj_name }.{ ls_object-obj_type }.xml| ) )
             INTO TABLE lt_files.
    ENDLOOP.

    DATA(lt_changed_by) = zcl_abapgit_cts_integration=>changed_by_bulk( lt_files ).

    cl_abap_unit_assert=>assert_equals( act = lines( lt_changed_by )
                                        exp = lines( lt_objects ) ).
    LOOP AT lt_changed_by INTO DATA(ls_changed_by).
      cl_abap_unit_assert=>assert_not_initial( act = ls_changed_by-name
                                               msg = |{ ls_changed_by-item-obj_type } { ls_changed_by-item-obj_name }| ).
    ENDLOOP.
  ENDMETHOD.


  METHOD transportable_not_transported.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_items_tt.

    INSERT VALUE #( obj_type = 'CLAS' obj_name = 'ZCL_CTS_INT_NOT_TRANSPORTED' ) INTO TABLE lt_items.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_cts_integration=>get_transportable_transports( lt_items ) ).
  ENDMETHOD.

ENDCLASS.


"! References of objects without lock: the open and recently released tasks/requests of the current user.
"! No database access: the CTS API and the task objects of the user are replaced by doubles.
CLASS ltcl_task_references DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.
  PRIVATE SECTION.
    DATA mo_cts          TYPE REF TO ltd_cts_api.
    DATA mt_task_objects TYPE zcl_abapgit_cts_integration=>tty_task_object.

    METHODS setup.
    METHODS teardown.
    METHODS add_task_object
      IMPORTING
        iv_name      TYPE trobj_name
        iv_task      TYPE trkorr
        iv_transport TYPE trkorr
        iv_status    TYPE trstatus DEFAULT 'D'
        iv_pgmid     TYPE pgmid DEFAULT 'R3TR'
        iv_object    TYPE trobjtype DEFAULT 'PROG'.
    METHODS staged
      IMPORTING
        iv_type          TYPE trobjtype DEFAULT 'PROG'
        iv_name          TYPE trobj_name
      RETURNING
        VALUE(rt_staged) TYPE zif_abapgit_definitions=>ty_stage_tt.
    METHODS lock_info
      IMPORTING
        it_staged           TYPE zif_abapgit_definitions=>ty_stage_tt
      RETURNING
        VALUE(rt_lock_info) TYPE zcl_abapgit_cts_integration=>tty_lock_info.

    "! Lock info row of the (only) staged program of that name; initial when there is none
    METHODS lock_row
      IMPORTING
        iv_name        TYPE trobj_name
      RETURNING
        VALUE(rs_info) TYPE zcl_abapgit_cts_integration=>ty_lock_info.

    METHODS open_task_of_user FOR TESTING.
    METHODS open_before_released FOR TESTING.
    METHODS newest_task_first FOR TESTING.
    METHODS request_entry_has_transport FOR TESTING.
    METHODS limu_entry_is_resolved FOR TESTING.
    METHODS other_object_no_reference FOR TESTING.
    METHODS no_tasks_of_user FOR TESTING.
    METHODS only_missing_objects_read FOR TESTING.
    METHODS links_no_reference FOR TESTING.
    METHODS links_transport_only FOR TESTING.
    METHODS supplement_no_reference FOR TESTING.
    METHODS supplement_file_without_object FOR TESTING.
    METHODS supplement_user_task FOR TESTING.
ENDCLASS.

CLASS ltcl_task_references IMPLEMENTATION.

  METHOD setup.
    CREATE OBJECT mo_cts.
    zcl_abapgit_injector=>set_cts_api( mo_cts ).
    CLEAR zcl_abapgit_cts_integration=>m_current_repo_key.
    zcl_abapgit_cts_integration=>gr_test_task_objects = REF #( mt_task_objects ).
  ENDMETHOD.


  METHOD teardown.
    DATA li_cts TYPE REF TO zif_abapgit_cts_api.

    zcl_abapgit_injector=>set_cts_api( li_cts ).
    CLEAR zcl_abapgit_cts_integration=>gr_test_task_objects.
  ENDMETHOD.


  METHOD add_task_object.
    APPEND VALUE #( pgmid          = iv_pgmid
                    object         = iv_object
                    obj_name       = iv_name
                    task           = iv_task
                    transport      = iv_transport
                    status         = iv_status
                    type           = 'S'
                    user           = sy-uname
                    current_user   = abap_true
                    task_text      = |Task { iv_task }|
                    transport_text = |Request { iv_transport }| ) TO mt_task_objects.
  ENDMETHOD.


  METHOD staged.
    APPEND VALUE #( file-path       = '/src/'
                    file-filename   = |{ to_lower( iv_name ) }.{ to_lower( iv_type ) }.abap|
                    status-obj_type = iv_type
                    status-obj_name = iv_name ) TO rt_staged.
  ENDMETHOD.


  METHOD lock_info.
    rt_lock_info = zcl_abapgit_cts_integration=>get_lock_info( it_staged ).
  ENDMETHOD.


  METHOD lock_row.
    DATA(lt_info) = lock_info( staged( iv_name = iv_name ) ).
    READ TABLE lt_info INTO rs_info WITH TABLE KEY obj_type = 'PROG'
                                                   obj_name = iv_name.
  ENDMETHOD.


  METHOD open_task_of_user.
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900002'
                     iv_transport = 'ZZZK900001' ).

    DATA(ls_info) = lock_row( 'ZA' ).

    cl_abap_unit_assert=>assert_equals( act = ls_info-task
                                        exp = 'ZZZK900002' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-transport
                                        exp = 'ZZZK900001' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-status
                                        exp = 'D' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-current_user
                                        exp = abap_true ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-task_text
                                        exp = 'Task ZZZK900002' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-trkorr
                                        exp = 'ZZZK900002' ).
  ENDMETHOD.


  METHOD open_before_released.
    " The released task is newer, but an open task of the user wins
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900009'
                     iv_transport = 'ZZZK900008'
                     iv_status    = 'R' ).
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900002'
                     iv_transport = 'ZZZK900001' ).

    DATA(ls_info) = lock_row( 'ZA' ).

    cl_abap_unit_assert=>assert_equals( act = ls_info-task
                                        exp = 'ZZZK900002' ).
  ENDMETHOD.


  METHOD newest_task_first.
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900002'
                     iv_transport = 'ZZZK900001' ).
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900004'
                     iv_transport = 'ZZZK900003'
                     iv_status    = 'R' ).
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900006'
                     iv_transport = 'ZZZK900005'
                     iv_status    = 'R' ).

    " An open task wins over newer released ones
    DATA(ls_info) = lock_row( 'ZA' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-task
                                        exp = 'ZZZK900002' ).

    CLEAR mt_task_objects.
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900004'
                     iv_transport = 'ZZZK900003'
                     iv_status    = 'R' ).
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900006'
                     iv_transport = 'ZZZK900005'
                     iv_status    = 'R' ).
    ls_info = lock_row( 'ZA' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-task
                                        exp = 'ZZZK900006' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-status
                                        exp = 'R' ).
  ENDMETHOD.


  METHOD request_entry_has_transport.
    " The object entry of a request itself: transport, no task
    add_task_object( iv_name      = 'ZA'
                     iv_task      = ''
                     iv_transport = 'ZZZK900001'
                     iv_status    = 'R' ).

    DATA(ls_info) = lock_row( 'ZA' ).

    cl_abap_unit_assert=>assert_initial( ls_info-task ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-transport
                                        exp = 'ZZZK900001' ).
    cl_abap_unit_assert=>assert_equals( act = ls_info-trkorr
                                        exp = 'ZZZK900001' ).
  ENDMETHOD.


  METHOD limu_entry_is_resolved.
    " A method entry in the task refers to the class
    add_task_object( iv_name      = |{ 'ZCL_TASK_REF' WIDTH = 30 }SOME_METHOD|
                     iv_task      = 'ZZZK900002'
                     iv_transport = 'ZZZK900001'
                     iv_pgmid     = 'LIMU'
                     iv_object    = 'METH' ).

    DATA(lt_info) = lock_info( staged( iv_type = 'CLAS'
                                       iv_name = 'ZCL_TASK_REF' ) ).

    cl_abap_unit_assert=>assert_equals( act = lt_info[ obj_type = 'CLAS' obj_name = 'ZCL_TASK_REF' ]-task
                                        exp = 'ZZZK900002' ).
  ENDMETHOD.


  METHOD other_object_no_reference.
    add_task_object( iv_name      = 'ZB'
                     iv_task      = 'ZZZK900002'
                     iv_transport = 'ZZZK900001' ).

    cl_abap_unit_assert=>assert_initial( lock_info( staged( iv_name = 'ZA' ) ) ).
  ENDMETHOD.


  METHOD no_tasks_of_user.
    cl_abap_unit_assert=>assert_initial( lock_info( staged( iv_name = 'ZA' ) ) ).
  ENDMETHOD.


  METHOD only_missing_objects_read.
    " Nothing staged that has an object: the transport tables are not touched
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.

    CLEAR zcl_abapgit_cts_integration=>gr_test_task_objects.
    APPEND VALUE #( file-path = '/' file-filename = '.abapgit.xml' ) TO lt_staged.
    cl_abap_unit_assert=>assert_initial( lock_info( lt_staged ) ).
  ENDMETHOD.


  METHOD links_no_reference.
    DATA lt_info TYPE zcl_abapgit_cts_integration=>tty_lock_info.

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>build_lock_links( lt_info )
                                        exp = | (No Task/Transport Reference)| ).

    " Rows without task and transport (a lock whose task could not be determined) have no reference either
    lt_info = VALUE #( ( obj_type = 'PROG' obj_name = 'ZA' trkorr = 'ZZZK900002' ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>build_lock_links( lt_info )
                                        exp = | (No Task/Transport Reference)| ).

    " ... and are ignored next to rows with a reference
    lt_info = VALUE #( ( obj_type = 'PROG' obj_name = 'ZA' trkorr = 'ZZZK900002' )
                       ( obj_type = 'PROG' obj_name = 'ZB' transport = 'ZZZK900001' task = 'ZZZK900002' ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>build_lock_links( lt_info )
                                        exp = | (ZZZK900001 // ZZZK900002 )| ).
  ENDMETHOD.


  METHOD links_transport_only.
    DATA(lt_info) = VALUE zcl_abapgit_cts_integration=>tty_lock_info(
      ( obj_type = 'PROG' obj_name = 'ZA' transport = 'ZZZK900001' )
      ( obj_type = 'PROG' obj_name = 'ZB' transport = 'ZZZK900003' ) ).

    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_cts_integration=>build_lock_links( lt_info )
                                        exp = | (ZZZK900001, ZZZK900003)| ).
  ENDMETHOD.


  METHOD supplement_no_reference.
    DATA ls_commit TYPE zif_abapgit_services_git=>ty_commit_fields.

    ls_commit-comment = 'Fix'.
    zcl_abapgit_cts_integration=>supplement_task_info( EXPORTING it_staged = staged( iv_name = 'ZLOCAL' )
                                                       CHANGING  cs_commit = ls_commit ).

    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = |Fix (No Task/Transport Reference)| ).
  ENDMETHOD.


  METHOD supplement_file_without_object.
    DATA lt_staged TYPE zif_abapgit_definitions=>ty_stage_tt.
    DATA ls_commit TYPE zif_abapgit_services_git=>ty_commit_fields.

    APPEND VALUE #( file-path = '/' file-filename = 'README.md' ) TO lt_staged.
    ls_commit-comment = 'Docs'.
    zcl_abapgit_cts_integration=>supplement_task_info( EXPORTING it_staged = lt_staged
                                                       CHANGING  cs_commit = ls_commit ).

    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = 'Docs' ).
  ENDMETHOD.


  METHOD supplement_user_task.
    DATA ls_commit TYPE zif_abapgit_services_git=>ty_commit_fields.

    " Repair task of the user in a local request: the reference the lock lookup used to miss
    add_task_object( iv_name      = 'ZA'
                     iv_task      = 'ZZZK900002'
                     iv_transport = 'ZZZK900001' ).
    ls_commit-comment = 'Fix'.
    zcl_abapgit_cts_integration=>supplement_task_info( EXPORTING it_staged = staged( iv_name = 'ZA' )
                                                       CHANGING  cs_commit = ls_commit ).

    cl_abap_unit_assert=>assert_equals( act = ls_commit-comment
                                        exp = |Fix (ZZZK900001 // ZZZK900002 )| ).
  ENDMETHOD.

ENDCLASS.
