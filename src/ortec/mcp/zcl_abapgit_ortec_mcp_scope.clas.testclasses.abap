CLASS ltcl_scope DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_me TYPE syuname VALUE 'MCP_ME'.
    CONSTANTS c_other TYPE syuname VALUE 'MCP_OTHER'.
    CONSTANTS c_root TYPE devclass VALUE 'ZMCP_ROOT'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    METHODS normalize_transports_ok FOR TESTING RAISING cx_static_check.
    METHODS normalize_transports_invalid FOR TESTING RAISING cx_static_check.
    METHODS expand_request_and_task FOR TESTING RAISING cx_static_check.
    METHODS expand_unknown_raises FOR TESTING RAISING cx_static_check.
    METHODS mine_own_open_only FOR TESTING RAISING cx_static_check.
    METHODS transport_scope_objects FOR TESTING RAISING cx_static_check.
    METHODS transport_scope_root_devc FOR TESTING RAISING cx_static_check.
    METHODS transport_scope_no_objects FOR TESTING RAISING cx_static_check.
    METHODS mine_scope_without_transports FOR TESTING RAISING cx_static_check.
    METHODS objects_scope FOR TESTING RAISING cx_static_check.
    METHODS objects_scope_invalid FOR TESTING RAISING cx_static_check.
    METHODS files_scope FOR TESTING RAISING cx_static_check.
    METHODS all_scope_needs_flag FOR TESTING RAISING cx_static_check.
    METHODS unknown_scope_type FOR TESTING RAISING cx_static_check.
    METHODS normalize_path FOR TESTING RAISING cx_static_check.

    METHODS given_e070
      IMPORTING
        iv_trkorr  TYPE trkorr
        iv_strkorr TYPE trkorr OPTIONAL
        iv_user    TYPE syuname
        iv_status  TYPE e070-trstatus DEFAULT 'D'.
    METHODS given_e071
      IMPORTING
        iv_trkorr   TYPE trkorr
        iv_object   TYPE e071-object
        iv_obj_name TYPE e071-obj_name.
    METHODS store_test_data.
    METHODS assert_error
      IMPORTING
        ix_error  TYPE REF TO zcx_abapgit_ortec_mcp
        iv_status TYPE i
        iv_code   TYPE string.

    DATA mt_e070 TYPE STANDARD TABLE OF e070 WITH DEFAULT KEY.
    DATA mt_e071 TYPE STANDARD TABLE OF e071 WITH DEFAULT KEY.
ENDCLASS.


CLASS ltcl_scope IMPLEMENTATION.

  METHOD class_setup.
    DATA lt_tables TYPE if_osql_test_environment=>ty_t_sobjnames.

    INSERT CONV #( 'E070' ) INTO TABLE lt_tables.
    INSERT CONV #( 'E071' ) INTO TABLE lt_tables.
    gi_environment = cl_osql_test_environment=>create( lt_tables ).
  ENDMETHOD.


  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.


  METHOD setup.
    gi_environment->clear_doubles( ).
    CLEAR: mt_e070, mt_e071.
  ENDMETHOD.


  METHOD given_e070.
    DATA ls_e070 LIKE LINE OF mt_e070.

    ls_e070-trkorr   = iv_trkorr.
    ls_e070-strkorr  = iv_strkorr.
    ls_e070-as4user  = iv_user.
    ls_e070-trstatus = iv_status.
    ls_e070-trfunction = COND #( WHEN iv_strkorr IS INITIAL THEN 'K' ELSE 'S' ).
    APPEND ls_e070 TO mt_e070.
  ENDMETHOD.


  METHOD given_e071.
    DATA ls_e071 LIKE LINE OF mt_e071.

    ls_e071-trkorr   = iv_trkorr.
    ls_e071-as4pos   = lines( mt_e071 ) + 1.
    ls_e071-pgmid    = 'R3TR'.
    ls_e071-object   = iv_object.
    ls_e071-obj_name = iv_obj_name.
    APPEND ls_e071 TO mt_e071.
  ENDMETHOD.


  METHOD store_test_data.
    IF mt_e070 IS NOT INITIAL.
      gi_environment->insert_test_data( mt_e070 ).
    ENDIF.
    IF mt_e071 IS NOT INITIAL.
      gi_environment->insert_test_data( mt_e071 ).
    ENDIF.
  ENDMETHOD.


  METHOD assert_error.
    cl_abap_unit_assert=>assert_bound( ix_error ).
    cl_abap_unit_assert=>assert_equals( act = ix_error->mv_status
                                        exp = iv_status ).
    cl_abap_unit_assert=>assert_equals( act = ix_error->mv_code
                                        exp = iv_code ).
  ENDMETHOD.


  METHOD normalize_transports_ok.
    DATA lt_in TYPE string_table.
    DATA lt_out TYPE zcl_abapgit_ortec_mcp_scope=>ty_trkorrs.

    lt_in = VALUE #( ( ` es4k900123 ` ) ( `ES4K900123` ) ( `ES4KA00001` ) ).
    lt_out = zcl_abapgit_ortec_mcp_scope=>normalize_transports( lt_in ).

    cl_abap_unit_assert=>assert_equals( act = lt_out
                                        exp = VALUE zcl_abapgit_ortec_mcp_scope=>ty_trkorrs( ( 'ES4K900123' )
                                                                                             ( 'ES4KA00001' ) ) ).
  ENDMETHOD.


  METHOD normalize_transports_invalid.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    TRY.
        zcl_abapgit_ortec_mcp_scope=>normalize_transports(
          VALUE #( ( `ES4K90012` ) ( `ES4K900123*` ) ( `ES4K900123` ) ( `ES4*` ) ) ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
    ENDTRY.

    assert_error( ix_error  = lx_error
                  iv_status = 400
                  iv_code   = `invalid_transport` ).
    cl_abap_unit_assert=>assert_equals( act = lines( lx_error->mt_details )
                                        exp = 3 ).
  ENDMETHOD.


  METHOD expand_request_and_task.
    given_e070( iv_trkorr = 'ES4K900100' iv_user = c_other ).
    given_e070( iv_trkorr = 'ES4K900101' iv_strkorr = 'ES4K900100' iv_user = c_me ).
    given_e070( iv_trkorr = 'ES4K900102' iv_strkorr = 'ES4K900100' iv_user = c_other ).
    given_e070( iv_trkorr = 'ES4K900200' iv_user = c_me ).
    given_e070( iv_trkorr = 'ES4K900201' iv_strkorr = 'ES4K900200' iv_user = c_me ).
    store_test_data( ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_mcp_scope=>expand_transports( VALUE #( ( 'ES4K900100' ) ) )
      exp = VALUE zcl_abapgit_ortec_mcp_scope=>ty_trkorrs( ( 'ES4K900100' ) ( 'ES4K900101' ) ( 'ES4K900102' ) ) ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_mcp_scope=>expand_transports( VALUE #( ( 'ES4K900101' ) ) )
      exp = VALUE zcl_abapgit_ortec_mcp_scope=>ty_trkorrs( ( 'ES4K900101' ) ) ).
  ENDMETHOD.


  METHOD expand_unknown_raises.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.

    given_e070( iv_trkorr = 'ES4K900100' iv_user = c_me ).
    store_test_data( ).

    TRY.
        zcl_abapgit_ortec_mcp_scope=>expand_transports( VALUE #( ( 'ES4K900100' ) ( 'ES4K999999' ) ) ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
    ENDTRY.

    assert_error( ix_error  = lx_error
                  iv_status = 404
                  iv_code   = `transport_not_found` ).
    cl_abap_unit_assert=>assert_equals( act = lines( lx_error->mt_details )
                                        exp = 1 ).
  ENDMETHOD.


  METHOD mine_own_open_only.
    " open request of a colleague with my task and a colleague's task
    given_e070( iv_trkorr = 'ES4K900100' iv_user = c_other ).
    given_e070( iv_trkorr = 'ES4K900101' iv_strkorr = 'ES4K900100' iv_user = c_me iv_status = 'R' ).
    given_e070( iv_trkorr = 'ES4K900102' iv_strkorr = 'ES4K900100' iv_user = c_other ).
    " released request with my task
    given_e070( iv_trkorr = 'ES4K900300' iv_user = c_me iv_status = 'R' ).
    given_e070( iv_trkorr = 'ES4K900301' iv_strkorr = 'ES4K900300' iv_user = c_me iv_status = 'R' ).
    " my own protected request
    given_e070( iv_trkorr = 'ES4K900400' iv_user = c_me iv_status = 'L' ).
    store_test_data( ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_mcp_scope=>mine_transports( c_me )
      exp = VALUE zcl_abapgit_ortec_mcp_scope=>ty_trkorrs( ( 'ES4K900101' ) ( 'ES4K900400' ) ) ).
  ENDMETHOD.


  METHOD transport_scope_objects.
    DATA lo_scope TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.
    DATA lt_filter TYPE zif_abapgit_definitions=>ty_tadir_tt.

    given_e070( iv_trkorr = 'ES4K900100' iv_user = c_me ).
    given_e070( iv_trkorr = 'ES4K900101' iv_strkorr = 'ES4K900100' iv_user = c_me ).
    given_e071( iv_trkorr = 'ES4K900101' iv_object = 'PROG' iv_obj_name = 'ZMCP_A' ).
    given_e071( iv_trkorr = 'ES4K900101' iv_object = 'CLAS' iv_obj_name = 'ZCL_MCP_B' ).
    store_test_data( ).

    ls_scope-type = `transport`.
    APPEND `es4k900100` TO ls_scope-transports.
    lo_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                                    iv_package = c_root ).

    cl_abap_unit_assert=>assert_equals( act = lo_scope->is_empty( )
                                        exp = abap_false ).
    cl_abap_unit_assert=>assert_equals( act = lines( lo_scope->get_objects( ) )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lo_scope->get_trkorrs( ) )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_bound( lo_scope->get_filter( ) ).

    " the abapGit filter itself keeps the root package, as in Stage > By Transport
    lt_filter = lo_scope->get_filter( )->get_filter( ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists( lt_filter[ object = 'DEVC' obj_name = c_root ] ) ) ).

    cl_abap_unit_assert=>assert_true( lo_scope->contains( iv_obj_type = 'PROG' iv_obj_name = 'ZMCP_A'
                                                          iv_path = `/src/` iv_filename = `zmcp_a.prog.abap` ) ).
    cl_abap_unit_assert=>assert_false( lo_scope->contains( iv_obj_type = 'DEVC' iv_obj_name = c_root
                                                           iv_path = `/src/` iv_filename = `package.devc.xml` ) ).
    cl_abap_unit_assert=>assert_false( lo_scope->contains( iv_obj_type = '' iv_obj_name = ''
                                                           iv_path = `/` iv_filename = `.abapgit.xml` ) ).
    cl_abap_unit_assert=>assert_false( lo_scope->contains( iv_obj_type = 'PROG' iv_obj_name = 'ZMCP_OTHER'
                                                           iv_path = `/src/` iv_filename = `zmcp_other.prog.abap` ) ).
  ENDMETHOD.


  METHOD transport_scope_root_devc.
    DATA lo_scope TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.

    given_e070( iv_trkorr = 'ES4K900100' iv_user = c_me ).
    given_e071( iv_trkorr = 'ES4K900100' iv_object = 'DEVC' iv_obj_name = CONV #( c_root ) ).
    store_test_data( ).

    ls_scope-type = `transport`.
    APPEND `ES4K900100` TO ls_scope-transports.
    lo_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                                    iv_package = c_root ).

    cl_abap_unit_assert=>assert_true( lo_scope->contains( iv_obj_type = 'DEVC' iv_obj_name = c_root
                                                          iv_path = `/src/` iv_filename = `package.devc.xml` ) ).
  ENDMETHOD.


  METHOD transport_scope_no_objects.
    DATA lo_scope TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.

    given_e070( iv_trkorr = 'ES4K900100' iv_user = c_me ).
    store_test_data( ).

    ls_scope-type = `transport`.
    APPEND `ES4K900100` TO ls_scope-transports.
    lo_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                                    iv_package = c_root ).

    cl_abap_unit_assert=>assert_true( lo_scope->is_empty( ) ).
    cl_abap_unit_assert=>assert_not_bound( lo_scope->get_filter( ) ).
  ENDMETHOD.


  METHOD mine_scope_without_transports.
    DATA lo_scope TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.

    ls_scope-type = `mine`.
    ls_scope-user = `mcp_me`.
    lo_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                                    iv_package = c_root ).

    cl_abap_unit_assert=>assert_true( lo_scope->is_empty( ) ).
    cl_abap_unit_assert=>assert_not_bound( lo_scope->get_filter( ) ).
    cl_abap_unit_assert=>assert_equals( act = lo_scope->get_type( )
                                        exp = `mine` ).
  ENDMETHOD.


  METHOD objects_scope.
    DATA lo_scope TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.
    DATA lt_filter TYPE zif_abapgit_definitions=>ty_tadir_tt.

    ls_scope-type    = `Objects`.
    ls_scope-objects = VALUE #( ( type = `clas` name = `zcl_mcp_x` )
                                ( type = `CLAS` name = ` ZCL_MCP_X ` )
                                ( type = `sicf` name = ` zmcp_api       ABCDEFGHIJKLMNOPQRSTUVWXY ` ) ).
    lo_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                                    iv_package = c_root ).

    lt_filter = lo_scope->get_filter( )->get_filter( ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_filter )
                                        exp = 2 ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists( lt_filter[ object = 'CLAS' obj_name = 'ZCL_MCP_X' ] ) ) ).
    " SICF names keep their inner blanks (name padded to 15 characters, then the parent GUID)
    cl_abap_unit_assert=>assert_true(
      xsdbool( line_exists( lt_filter[ object = 'SICF' obj_name = 'ZMCP_API       ABCDEFGHIJKLMNOPQRSTUVWXY' ] ) ) ).

    cl_abap_unit_assert=>assert_true( lo_scope->contains( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_MCP_X'
                                                          iv_path = `/src/` iv_filename = `zcl_mcp_x.clas.xml` ) ).
    cl_abap_unit_assert=>assert_false( lo_scope->contains( iv_obj_type = 'PROG' iv_obj_name = 'ZCL_MCP_X'
                                                           iv_path = `/src/` iv_filename = `zcl_mcp_x.prog.abap` ) ).
  ENDMETHOD.


  METHOD objects_scope_invalid.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.

    ls_scope-type    = `objects`.
    ls_scope-objects = VALUE #( ( type = `CLAS` name = `` ) ).
    TRY.
        zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                             iv_package = c_root ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
    ENDTRY.
    assert_error( ix_error  = lx_error
                  iv_status = 400
                  iv_code   = `bad_request` ).

    CLEAR: lx_error, ls_scope-objects.
    TRY.
        zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                             iv_package = c_root ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
    ENDTRY.
    assert_error( ix_error  = lx_error
                  iv_status = 400
                  iv_code   = `bad_request` ).
  ENDMETHOD.


  METHOD files_scope.
    DATA lo_scope TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.
    DATA lt_objects TYPE zcl_abapgit_ortec_mcp_scope=>ty_object_keys.
    DATA lt_root_files TYPE zcl_abapgit_ortec_mcp_scope=>ty_file_keys.

    ls_scope-type  = `files`.
    ls_scope-files = VALUE #( ( path = `src` filename = `zcl_mcp_x.clas.abap` )
                              ( path = `/` filename = `.abapgit.xml` ) ).
    lo_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                                    iv_package = c_root
                                                    io_dot     = zcl_abapgit_dot_abapgit=>build_default( ) ).

    cl_abap_unit_assert=>assert_equals( act = lo_scope->is_empty( )
                                        exp = abap_false ).
    lt_objects = lo_scope->get_objects( ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_objects )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists( lt_objects[ obj_type = 'CLAS' obj_name = 'ZCL_MCP_X' ] ) ) ).

    lt_root_files = lo_scope->get_root_files( ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_root_files )
                                        exp = 1 ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists( lt_root_files[ path = `/` filename = `.abapgit.xml` ] ) ) ).

    cl_abap_unit_assert=>assert_true( lo_scope->contains( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_MCP_X'
                                                          iv_path = `/src/` iv_filename = `zcl_mcp_x.clas.abap` ) ).
    cl_abap_unit_assert=>assert_false( lo_scope->contains( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_MCP_X'
                                                           iv_path = `/src/` iv_filename = `zcl_mcp_x.clas.xml` ) ).
    cl_abap_unit_assert=>assert_true( lo_scope->contains( iv_obj_type = '' iv_obj_name = ''
                                                          iv_path = `/` iv_filename = `.abapgit.xml` ) ).
  ENDMETHOD.


  METHOD all_scope_needs_flag.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA lo_scope TYPE REF TO zcl_abapgit_ortec_mcp_scope.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.

    ls_scope-type = `all`.
    TRY.
        zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                             iv_package = c_root ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
    ENDTRY.
    assert_error( ix_error  = lx_error
                  iv_status = 400
                  iv_code   = `full_scan_not_allowed` ).

    ls_scope-allow_full_scan = abap_true.
    lo_scope = zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                                    iv_package = c_root ).
    cl_abap_unit_assert=>assert_true( lo_scope->is_full( ) ).
    cl_abap_unit_assert=>assert_false( lo_scope->is_empty( ) ).
    cl_abap_unit_assert=>assert_not_bound( lo_scope->get_filter( ) ).
    cl_abap_unit_assert=>assert_true( lo_scope->contains( iv_obj_type = '' iv_obj_name = ''
                                                          iv_path = `/` iv_filename = `.abapgit.xml` ) ).
  ENDMETHOD.


  METHOD unknown_scope_type.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_mcp.
    DATA ls_scope TYPE zif_abapgit_ortec_mcp=>ty_scope.

    ls_scope-type = `package`.
    TRY.
        zcl_abapgit_ortec_mcp_scope=>create( is_scope   = ls_scope
                                             iv_package = c_root ).
      CATCH zcx_abapgit_ortec_mcp INTO lx_error.
    ENDTRY.
    assert_error( ix_error  = lx_error
                  iv_status = 400
                  iv_code   = `bad_request` ).
  ENDMETHOD.


  METHOD normalize_path.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_scope=>normalize_path( `src` )
                                        exp = `/src/` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_scope=>normalize_path( `/src/sub/` )
                                        exp = `/src/sub/` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_scope=>normalize_path( `` )
                                        exp = `/` ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_mcp_scope=>normalize_path( `/` )
                                        exp = `/` ).
  ENDMETHOD.

ENDCLASS.
