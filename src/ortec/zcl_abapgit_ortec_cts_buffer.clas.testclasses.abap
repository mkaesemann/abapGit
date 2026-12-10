CLASS ltcl_cts_buffer DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_cts_buffer DEFINITION LOCAL FRIENDS ltcl_cts_buffer.

"! Bulk transport determination against Open SQL test doubles for
"! TLOCK/E070/E071 - never reads real lock or transport data.
"! TR_CHECK_TYPE (real) classifies PROG as lockable ('L'), TDAT as
"! transportable but not lockable ('R') and an unknown type as neither.
CLASS ltcl_cts_buffer DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_tr_1 TYPE trkorr VALUE 'ZAOGTEST01'.
    CONSTANTS c_tr_2 TYPE trkorr VALUE 'ZAOGTEST02'.
    CONSTANTS c_tr_released TYPE trkorr VALUE 'ZAOGTEST03'.

    CLASS-DATA go_env TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    METHODS no_locks_resolves_from_db FOR TESTING.
    METHODS no_locks_only_lockable FOR TESTING.
    METHODS lock_single_request FOR TESTING.
    METHODS lock_multiple_requests FOR TESTING.
    METHODS lock_same_request_twice FOR TESTING.
    METHODS lock_miss_and_db_fallback FOR TESTING.
    METHODS released_request_ignored FOR TESTING.
    METHODS bulk_db_empty_input FOR TESTING.
    METHODS empty_list_no_locks FOR TESTING.
    METHODS empty_list_with_locks FOR TESTING.
    METHODS nameless_items_skipped FOR TESTING.

    METHODS add_lock
      IMPORTING iv_obj_type TYPE trobjtype
                iv_obj_name TYPE csequence
                iv_trkorr   TYPE trkorr
                iv_generic  TYPE abap_bool DEFAULT abap_false.
    METHODS add_request
      IMPORTING iv_trkorr   TYPE trkorr
                iv_status   TYPE e070-trstatus DEFAULT 'D'
                iv_obj_type TYPE trobjtype
                iv_obj_name TYPE csequence.
    METHODS item
      IMPORTING iv_obj_type    TYPE trobjtype
                iv_obj_name    TYPE csequence
      RETURNING VALUE(rs_item) TYPE zif_abapgit_definitions=>ty_repo_item.
    METHODS transport_of
      IMPORTING it_items        TYPE zif_abapgit_definitions=>ty_repo_item_tt
                iv_obj_name     TYPE csequence
      RETURNING VALUE(rv_trkorr) TYPE trkorr.
ENDCLASS.


CLASS ltcl_cts_buffer IMPLEMENTATION.

  METHOD class_setup.
    go_env = cl_osql_test_environment=>create(
      i_dependency_list = VALUE #( ( 'TLOCK' ) ( 'E070' ) ( 'E071' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    go_env->destroy( ).
  ENDMETHOD.

  METHOD setup.
    go_env->clear_doubles( ).
  ENDMETHOD.

  METHOD add_lock.
    DATA ls_e071 TYPE e071.
    DATA ls_lock_key TYPE tlock_int.
    DATA lv_result TYPE c LENGTH 1.
    DATA lt_tlock TYPE STANDARD TABLE OF tlock WITH EMPTY KEY.

    ls_e071-pgmid    = 'R3TR'.
    ls_e071-object   = iv_obj_type.
    ls_e071-obj_name = iv_obj_name.
    CALL FUNCTION 'TR_CHECK_TYPE'
      EXPORTING
        wi_e071     = ls_e071
      IMPORTING
        we_lock_key = ls_lock_key
        pe_result   = lv_result.

    IF iv_generic = abap_true.
      " Second, distinct lock row whose range also covers the object
      APPEND VALUE #( object = ls_lock_key-obj hikey = ls_lock_key-low lokey = space trkorr = iv_trkorr )
        TO lt_tlock.
    ELSE.
      APPEND VALUE #( object = ls_lock_key-obj hikey = ls_lock_key-hi lokey = ls_lock_key-low trkorr = iv_trkorr )
        TO lt_tlock.
    ENDIF.
    go_env->insert_test_data( lt_tlock ).
  ENDMETHOD.

  METHOD add_request.
    DATA lt_e070 TYPE STANDARD TABLE OF e070 WITH EMPTY KEY.
    DATA lt_e071 TYPE STANDARD TABLE OF e071 WITH EMPTY KEY.

    lt_e070 = VALUE #( ( trkorr = iv_trkorr trstatus = iv_status trfunction = 'K' tarsystem = 'ZZZ' ) ).
    lt_e071 = VALUE #( ( trkorr = iv_trkorr pgmid = 'R3TR' object = iv_obj_type obj_name = iv_obj_name ) ).
    go_env->insert_test_data( lt_e070 ).
    go_env->insert_test_data( lt_e071 ).
  ENDMETHOD.

  METHOD item.
    rs_item-obj_type = iv_obj_type.
    rs_item-obj_name = iv_obj_name.
  ENDMETHOD.

  METHOD transport_of.
    READ TABLE it_items INTO DATA(ls_item) WITH KEY obj_name = iv_obj_name.
    rv_trkorr = ls_item-transport.
  ENDMETHOD.

  METHOD no_locks_resolves_from_db.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    add_request( iv_trkorr = c_tr_1 iv_obj_type = 'TDAT' iv_obj_name = 'ZAOG_TEST_TDAT1' ).

    lt_items = VALUE #( ( item( iv_obj_type = 'TDAT' iv_obj_name = 'ZAOG_TEST_TDAT1' ) )
                        ( item( iv_obj_type = 'TDAT' iv_obj_name = 'ZAOG_TEST_TDAT2' ) )
                        ( item( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' ) )
                        ( item( iv_obj_type = 'ZZZZ' iv_obj_name = 'ZAOG_TEST_UNKN1' ) )
                        ( item( iv_obj_type = space  iv_obj_name = 'ZAOG_TEST_EMPTY' ) ) ).

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_equals( act = transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_TDAT1' )
                                        exp = c_tr_1 ).
    cl_abap_unit_assert=>assert_initial( transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_TDAT2' ) ).
    cl_abap_unit_assert=>assert_initial( transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_PROG1' ) ).
    cl_abap_unit_assert=>assert_initial( transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_UNKN1' ) ).
  ENDMETHOD.

  METHOD no_locks_only_lockable.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    lt_items = VALUE #( ( item( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' ) ) ).

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_initial( transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_PROG1' ) ).
  ENDMETHOD.

  METHOD lock_single_request.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    add_lock( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' iv_trkorr = c_tr_1 ).

    lt_items = VALUE #( ( item( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' ) )
                        ( item( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG2' ) )
                        ( item( iv_obj_type = 'ZZZZ' iv_obj_name = 'ZAOG_TEST_UNKN1' ) ) ).

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_equals( act = transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_PROG1' )
                                        exp = c_tr_1 ).
    cl_abap_unit_assert=>assert_initial( transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_PROG2' ) ).
    cl_abap_unit_assert=>assert_initial( transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_UNKN1' ) ).
  ENDMETHOD.

  METHOD lock_multiple_requests.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    add_lock( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' iv_trkorr = c_tr_1 ).
    add_lock( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' iv_trkorr = c_tr_2 iv_generic = abap_true ).

    lt_items = VALUE #( ( item( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' ) ) ).

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_equals( act = transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_PROG1' )
                                        exp = zif_abapgit_definitions=>c_multiple_transports ).
  ENDMETHOD.

  METHOD lock_same_request_twice.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    add_lock( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' iv_trkorr = c_tr_1 ).
    add_lock( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' iv_trkorr = c_tr_1 iv_generic = abap_true ).

    lt_items = VALUE #( ( item( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' ) ) ).

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_equals( act = transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_PROG1' )
                                        exp = c_tr_1 ).
  ENDMETHOD.

  METHOD lock_miss_and_db_fallback.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    add_lock( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' iv_trkorr = c_tr_1 ).
    add_request( iv_trkorr = c_tr_2 iv_obj_type = 'TDAT' iv_obj_name = 'ZAOG_TEST_TDAT1' ).

    lt_items = VALUE #( ( item( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' ) )
                        ( item( iv_obj_type = 'TDAT' iv_obj_name = 'ZAOG_TEST_TDAT1' ) )
                        ( item( iv_obj_type = 'TDAT' iv_obj_name = 'ZAOG_TEST_TDAT2' ) )
                        ( item( iv_obj_type = space  iv_obj_name = 'ZAOG_TEST_EMPTY' ) ) ).

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_equals( act = transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_PROG1' )
                                        exp = c_tr_1 ).
    cl_abap_unit_assert=>assert_equals( act = transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_TDAT1' )
                                        exp = c_tr_2 ).
    cl_abap_unit_assert=>assert_initial( transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_TDAT2' ) ).
  ENDMETHOD.

  METHOD released_request_ignored.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    add_request( iv_trkorr = c_tr_released iv_status = 'R' iv_obj_type = 'TDAT' iv_obj_name = 'ZAOG_TEST_TDAT1' ).

    lt_items = VALUE #( ( item( iv_obj_type = 'TDAT' iv_obj_name = 'ZAOG_TEST_TDAT1' ) ) ).

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_initial( transport_of( it_items = lt_items iv_obj_name = 'ZAOG_TEST_TDAT1' ) ).
  ENDMETHOD.

  METHOD bulk_db_empty_input.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_cts_buffer=>bulk_transport_from_db( VALUE #( ) ) ).
  ENDMETHOD.

  METHOD empty_list_no_locks.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_initial( lt_items ).
  ENDMETHOD.

  METHOD empty_list_with_locks.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    add_lock( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' iv_trkorr = c_tr_1 ).

    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).

    cl_abap_unit_assert=>assert_initial( lt_items ).
  ENDMETHOD.

  METHOD nameless_items_skipped.
    DATA lt_items TYPE zif_abapgit_definitions=>ty_repo_item_tt.

    " Type without name must be ignored on both the no-lock and lock paths
    lt_items = VALUE #( ( item( iv_obj_type = 'TDAT' iv_obj_name = '' ) ) ).
    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).
    cl_abap_unit_assert=>assert_initial( lt_items[ 1 ]-transport ).

    add_lock( iv_obj_type = 'PROG' iv_obj_name = 'ZAOG_TEST_PROG1' iv_trkorr = c_tr_1 ).
    zcl_abapgit_ortec_cts_buffer=>determine_transports_bulk( CHANGING ct_repo_items = lt_items ).
    cl_abap_unit_assert=>assert_initial( lt_items[ 1 ]-transport ).
  ENDMETHOD.

ENDCLASS.
