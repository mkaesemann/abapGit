CLASS ltcl_stage_select DEFINITION FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS
  FINAL.

  PRIVATE SECTION.
    DATA mo_files  TYPE REF TO zcl_abapgit_string_map.
    DATA mt_status TYPE zif_abapgit_definitions=>ty_results_ts_path.
    DATA mt_local  TYPE zif_abapgit_definitions=>ty_files_item_tt.
    DATA mo_stage  TYPE REF TO zcl_abapgit_stage.
    DATA mx_error  TYPE REF TO zcx_abapgit_exception.

    METHODS setup.

    METHODS add_case_insensitive FOR TESTING RAISING zcx_abapgit_exception.
    METHODS ignore FOR TESTING RAISING zcx_abapgit_exception.
    METHODS remove FOR TESTING RAISING zcx_abapgit_exception.
    METHODS skip FOR TESTING RAISING zcx_abapgit_exception.
    METHODS empty_list FOR TESTING RAISING zcx_abapgit_exception.
    METHODS unknown_method FOR TESTING RAISING zcx_abapgit_exception.
    METHODS status_missing FOR TESTING RAISING zcx_abapgit_exception.
    METHODS local_missing FOR TESTING RAISING zcx_abapgit_exception.
    METHODS conflict_message FOR TESTING RAISING zcx_abapgit_exception.
    METHODS conflict_with_rm_allowed FOR TESTING RAISING zcx_abapgit_exception.
    METHODS conflict_package_allowed FOR TESTING RAISING zcx_abapgit_exception.
    METHODS conflict_wildcard_pattern FOR TESTING RAISING zcx_abapgit_exception.
    METHODS duplicate_status_first_wins FOR TESTING RAISING zcx_abapgit_exception.
    METHODS duplicate_local_first_wins FOR TESTING RAISING zcx_abapgit_exception.
    METHODS volume_linear FOR TESTING RAISING zcx_abapgit_exception.

    METHODS given_file
      IMPORTING
        iv_key   TYPE csequence
        iv_value TYPE csequence
      RAISING
        zcx_abapgit_exception.
    METHODS given_status
      IMPORTING
        iv_path     TYPE string
        iv_filename TYPE string
        iv_obj_name TYPE tadir-obj_name OPTIONAL.
    METHODS given_local
      IMPORTING
        iv_path     TYPE string
        iv_filename TYPE string
        iv_data     TYPE xstring OPTIONAL.
    METHODS when_stage_selected.
    METHODS then_no_error.
    METHODS then_error_is
      IMPORTING
        iv_exp_error TYPE string.
    METHODS then_error_contains
      IMPORTING
        iv_exp_error TYPE string.
    METHODS then_staged
      IMPORTING
        iv_path     TYPE string
        iv_filename TYPE string
        iv_method   TYPE zif_abapgit_definitions=>ty_method
      RETURNING
        VALUE(rs_stage) TYPE zif_abapgit_definitions=>ty_stage.

ENDCLASS.


CLASS ltcl_stage_select IMPLEMENTATION.

  METHOD setup.
    mo_files = zcl_abapgit_string_map=>create( ).
  ENDMETHOD.


  METHOD add_case_insensitive.

    DATA lv_data TYPE xstring.

    lv_data = 'CAFE'.

    given_file( iv_key   = '/SRC/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-add ).
    given_status( iv_path     = '/src/'
                  iv_filename = 'zddls.ddls.baseinfo' ).
    given_local( iv_path     = '/src/'
                 iv_filename = 'zddls.ddls.baseinfo'
                 iv_data     = lv_data ).

    when_stage_selected( ).

    then_no_error( ).
    cl_abap_unit_assert=>assert_equals(
      act = then_staged( iv_path     = '/src/'
                         iv_filename = 'zddls.ddls.baseinfo'
                         iv_method   = zif_abapgit_definitions=>c_method-add )-file-data
      exp = lv_data ).

  ENDMETHOD.


  METHOD ignore.

    given_file( iv_key   = '/SRC/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-ignore ).
    given_status( iv_path     = '/src/'
                  iv_filename = 'zddls.ddls.baseinfo' ).

    when_stage_selected( ).

    then_no_error( ).
    then_staged( iv_path     = '/src/'
                 iv_filename = 'zddls.ddls.baseinfo'
                 iv_method   = zif_abapgit_definitions=>c_method-ignore ).

  ENDMETHOD.


  METHOD remove.

    given_file( iv_key   = '/SRC/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-rm ).
    given_status( iv_path     = '/src/'
                  iv_filename = 'zddls.ddls.baseinfo'
                  iv_obj_name = 'ZDDLS' ).

    when_stage_selected( ).

    then_no_error( ).
    cl_abap_unit_assert=>assert_equals(
      act = then_staged( iv_path     = '/src/'
                         iv_filename = 'zddls.ddls.baseinfo'
                         iv_method   = zif_abapgit_definitions=>c_method-rm )-status-obj_name
      exp = 'ZDDLS' ).

  ENDMETHOD.


  METHOD skip.

    given_file( iv_key   = '/SRC/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-skip ).

    when_stage_selected( ).

    then_no_error( ).
    cl_abap_unit_assert=>assert_equals(
      act = mo_stage->count( )
      exp = 0 ).

  ENDMETHOD.


  METHOD empty_list.

    when_stage_selected( ).

    then_error_is( 'process_stage_list: empty list' ).

  ENDMETHOD.


  METHOD unknown_method.

    given_file( iv_key   = '/SRC/ZDDLS.DDLS.BASEINFO'
                iv_value = 'Z' ).
    given_status( iv_path     = '/src/'
                  iv_filename = 'zddls.ddls.baseinfo' ).

    when_stage_selected( ).

    then_error_is( 'process_stage_list: unknown method Z' ).

  ENDMETHOD.


  METHOD status_missing.

    given_file( iv_key   = '/SRC/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-add ).

    when_stage_selected( ).

    then_error_contains( 'Unable to stage ZDDLS.DDLS.BASEINFO' ).

  ENDMETHOD.


  METHOD local_missing.

    given_file( iv_key   = '/SRC/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-add ).
    given_status( iv_path     = '/src/'
                  iv_filename = 'zddls.ddls.baseinfo' ).

    when_stage_selected( ).

    then_error_is( 'process_stage_list: unknown file /src/zddls.ddls.baseinfo' ).

  ENDMETHOD.


  METHOD conflict_message.

    " Same message as the standard check: first added file, first other file in key order
    given_file( iv_key   = '/SRC/P1/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-add ).
    given_file( iv_key   = '/SRC/P2/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-ignore ).
    given_file( iv_key   = '/SRC/P3/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-add ).

    when_stage_selected( ).

    then_error_is( 'In order to add /src/p1/zddls.ddls.baseinfo, you have to remove /src/p2/zddls.ddls.baseinfo' ).

  ENDMETHOD.


  METHOD conflict_with_rm_allowed.

    given_file( iv_key   = '/SRC/P1/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-add ).
    given_file( iv_key   = '/SRC/P2/ZDDLS.DDLS.BASEINFO'
                iv_value = zif_abapgit_definitions=>c_method-rm ).
    given_status( iv_path     = '/src/p1/'
                  iv_filename = 'zddls.ddls.baseinfo' ).
    given_status( iv_path     = '/src/p2/'
                  iv_filename = 'zddls.ddls.baseinfo' ).
    given_local( iv_path     = '/src/p1/'
                 iv_filename = 'zddls.ddls.baseinfo' ).

    when_stage_selected( ).

    then_no_error( ).
    then_staged( iv_path     = '/src/p1/'
                 iv_filename = 'zddls.ddls.baseinfo'
                 iv_method   = zif_abapgit_definitions=>c_method-add ).
    then_staged( iv_path     = '/src/p2/'
                 iv_filename = 'zddls.ddls.baseinfo'
                 iv_method   = zif_abapgit_definitions=>c_method-rm ).

  ENDMETHOD.


  METHOD conflict_package_allowed.

    given_file( iv_key   = '/SRC/P1/PACKAGE.DEVC.XML'
                iv_value = zif_abapgit_definitions=>c_method-add ).
    given_file( iv_key   = '/SRC/P2/PACKAGE.DEVC.XML'
                iv_value = zif_abapgit_definitions=>c_method-add ).
    given_status( iv_path     = '/src/p1/'
                  iv_filename = 'package.devc.xml' ).
    given_status( iv_path     = '/src/p2/'
                  iv_filename = 'package.devc.xml' ).
    given_local( iv_path     = '/src/p1/'
                 iv_filename = 'package.devc.xml' ).
    given_local( iv_path     = '/src/p2/'
                 iv_filename = 'package.devc.xml' ).

    when_stage_selected( ).

    then_no_error( ).
    cl_abap_unit_assert=>assert_equals(
      act = mo_stage->count( )
      exp = 2 ).

  ENDMETHOD.


  METHOD conflict_wildcard_pattern.

    " A * in the file name is a CP wildcard in the standard check; the result must stay the same
    given_file( iv_key   = '/SRC/P1/A*B.TXT'
                iv_value = zif_abapgit_definitions=>c_method-add ).
    given_file( iv_key   = '/SRC/P2/AXYZB.TXT'
                iv_value = zif_abapgit_definitions=>c_method-ignore ).

    when_stage_selected( ).

    then_error_is( 'In order to add /src/p1/a*b.txt, you have to remove /src/p2/axyzb.txt' ).

  ENDMETHOD.


  METHOD duplicate_status_first_wins.

    " Two status rows that differ only in case: the standard scan takes the first one
    given_file( iv_key   = '/SRC/ZPROG.PROG.ABAP'
                iv_value = zif_abapgit_definitions=>c_method-rm ).
    given_status( iv_path     = '/src/'
                  iv_filename = 'zprog.prog.abap'
                  iv_obj_name = 'FIRST' ).
    given_status( iv_path     = '/SRC/'
                  iv_filename = 'ZPROG.PROG.ABAP'
                  iv_obj_name = 'SECOND' ).

    when_stage_selected( ).

    then_no_error( ).
    cl_abap_unit_assert=>assert_equals(
      act = then_staged( iv_path     = '/src/'
                         iv_filename = 'zprog.prog.abap'
                         iv_method   = zif_abapgit_definitions=>c_method-rm )-status-obj_name
      exp = 'FIRST' ).

  ENDMETHOD.


  METHOD duplicate_local_first_wins.

    DATA lv_first  TYPE xstring.
    DATA lv_second TYPE xstring.

    lv_first  = '01'.
    lv_second = '02'.

    given_file( iv_key   = '/SRC/ZPROG.PROG.ABAP'
                iv_value = zif_abapgit_definitions=>c_method-add ).
    given_status( iv_path     = '/src/'
                  iv_filename = 'zprog.prog.abap' ).
    given_local( iv_path     = '/src/'
                 iv_filename = 'zprog.prog.abap'
                 iv_data     = lv_first ).
    given_local( iv_path     = '/src/'
                 iv_filename = 'zprog.prog.abap'
                 iv_data     = lv_second ).

    when_stage_selected( ).

    then_no_error( ).
    cl_abap_unit_assert=>assert_equals(
      act = then_staged( iv_path     = '/src/'
                         iv_filename = 'zprog.prog.abap'
                         iv_method   = zif_abapgit_definitions=>c_method-add )-file-data
      exp = lv_first ).

  ENDMETHOD.


  METHOD volume_linear.

    " Size of the OS4 TIME_OUT: ~45,000 status rows, ~14,000 selected files (adds and removals).
    " The standard quadratic code needs minutes here; the indexed code must stay far below a second.
    CONSTANTS lc_status   TYPE i VALUE 45000.
    CONSTANTS lc_selected TYPE i VALUE 14000.

    DATA lv_index    TYPE i.
    DATA lv_filename TYPE string.
    DATA lv_path     TYPE string.
    DATA lv_start    TYPE i.
    DATA lv_end      TYPE i.

    DO lc_status TIMES.
      lv_index = sy-index.
      lv_path = |/src/p{ lv_index MOD 50 }/|.
      lv_filename = |zobj{ lv_index }.wapa.ui5file{ lv_index }|.
      given_status( iv_path     = lv_path
                    iv_filename = lv_filename ).
      IF lv_index <= lc_selected.
        IF lv_index MOD 2 = 0.
          given_local( iv_path     = lv_path
                       iv_filename = lv_filename ).
          given_file( iv_key   = to_upper( lv_path && lv_filename )
                      iv_value = zif_abapgit_definitions=>c_method-add ).
        ELSE.
          given_file( iv_key   = to_upper( lv_path && lv_filename )
                      iv_value = zif_abapgit_definitions=>c_method-rm ).
        ENDIF.
      ENDIF.
    ENDDO.

    GET RUN TIME FIELD lv_start.
    when_stage_selected( ).
    GET RUN TIME FIELD lv_end.

    then_no_error( ).
    cl_abap_unit_assert=>assert_equals(
      act = mo_stage->count( )
      exp = lc_selected ).
    " Generous bound (microseconds) that only a quadratic regression exceeds
    cl_abap_unit_assert=>assert_number_between(
      lower  = 0
      upper  = 20000000
      number = lv_end - lv_start ).

  ENDMETHOD.


  METHOD given_file.

    DATA lv_key TYPE string.

    lv_key = iv_key.
    mo_files->set( iv_key = lv_key
                   iv_val = iv_value ).

  ENDMETHOD.


  METHOD given_status.

    DATA ls_status LIKE LINE OF mt_status.

    ls_status-path     = iv_path.
    ls_status-filename = iv_filename.
    ls_status-obj_name = iv_obj_name.
    INSERT ls_status INTO TABLE mt_status.

  ENDMETHOD.


  METHOD given_local.

    DATA ls_local LIKE LINE OF mt_local.

    ls_local-file-path     = iv_path.
    ls_local-file-filename = iv_filename.
    ls_local-file-data     = iv_data.
    APPEND ls_local TO mt_local.

  ENDMETHOD.


  METHOD when_stage_selected.

    TRY.
        mo_stage = zcl_abapgit_ortec_stage_select=>stage_selected(
          io_files  = mo_files
          it_status = mt_status
          it_local  = mt_local ).
      CATCH zcx_abapgit_exception INTO mx_error.
    ENDTRY.

  ENDMETHOD.


  METHOD then_no_error.

    IF mx_error IS BOUND.
      cl_abap_unit_assert=>fail( msg = mx_error->get_text( ) ).
    ENDIF.

  ENDMETHOD.


  METHOD then_error_is.

    cl_abap_unit_assert=>assert_bound(
      act = mx_error
      msg = 'Exception expected' ).
    cl_abap_unit_assert=>assert_equals(
      act = mx_error->get_text( )
      exp = iv_exp_error ).

  ENDMETHOD.


  METHOD then_error_contains.

    cl_abap_unit_assert=>assert_bound(
      act = mx_error
      msg = 'Exception expected' ).
    cl_abap_unit_assert=>assert_char_cp(
      act = mx_error->get_text( )
      exp = |*{ iv_exp_error }*| ).

  ENDMETHOD.


  METHOD then_staged.

    DATA lt_stage TYPE zif_abapgit_definitions=>ty_stage_tt.

    lt_stage = mo_stage->get_all( ).

    READ TABLE lt_stage INTO rs_stage
      WITH TABLE KEY file-path     = iv_path
                     file-filename = iv_filename.
    cl_abap_unit_assert=>assert_subrc(
      exp = 0
      msg = |{ iv_path }{ iv_filename } is not staged| ).
    cl_abap_unit_assert=>assert_equals(
      act = rs_stage-method
      exp = iv_method
      msg = |Stage method of { iv_path }{ iv_filename }| ).

  ENDMETHOD.

ENDCLASS.
