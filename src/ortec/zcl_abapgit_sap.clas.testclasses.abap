CLASS ltcl_sap DEFINITION DEFERRED.
CLASS zcl_abapgit_sap DEFINITION LOCAL FRIENDS ltcl_sap.

"! Namespace determination/evaluation against an Open SQL test double for
"! TRNSPACET (never depends on the system's real namespace settings).
CLASS ltcl_sap DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CLASS-DATA go_env TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.

    METHODS ns_initial_object FOR TESTING.
    METHODS ns_no_namespace FOR TESTING.
    METHODS ns_with_namespace FOR TESTING.
    METHODS ns_single_slash_only FOR TESTING.
    METHODS is_sap_initial_object FOR TESTING.
    METHODS is_sap_customer_ns FOR TESTING.
    METHODS is_sap_sap_ns FOR TESTING.
    METHODS is_sap_unknown_ns FOR TESTING.
    METHODS is_sap_no_ns FOR TESTING.
    METHODS is_sap_buffered FOR TESTING.
ENDCLASS.


CLASS ltcl_sap IMPLEMENTATION.

  METHOD class_setup.
    go_env = cl_osql_test_environment=>create( i_dependency_list = VALUE #( ( 'TRNSPACET' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    go_env->destroy( ).
  ENDMETHOD.

  METHOD setup.
    DATA lt_trnspacet TYPE STANDARD TABLE OF trnspacet WITH EMPTY KEY.

    go_env->clear_doubles( ).
    lt_trnspacet = VALUE #( ( namespace = '/ZAOGCUS/' role = 'P' sapflag = space )
                            ( namespace = '/ZAOGSAP/' role = 'C' sapflag = abap_true ) ).
    go_env->insert_test_data( lt_trnspacet ).
    CLEAR zcl_abapgit_sap=>mt_namespace_settings.
  ENDMETHOD.

  METHOD ns_initial_object.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_sap=>get_namespace( object = '' ) ).
  ENDMETHOD.

  METHOD ns_no_namespace.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_sap=>get_namespace( type = 'CLAS' object = 'ZCL_FOO' ) ).
  ENDMETHOD.

  METHOD ns_with_namespace.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_sap=>get_namespace( object = '/ZAOGCUS/CL_FOO' )
                                        exp = '/ZAOGCUS/' ).
  ENDMETHOD.

  METHOD ns_single_slash_only.
    " Leading slash without closing slash is no valid namespace
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_sap=>get_namespace( object = '/FOO' ) ).
  ENDMETHOD.

  METHOD is_sap_initial_object.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_sap=>is_sap_namespace( object = '' ) ).
  ENDMETHOD.

  METHOD is_sap_customer_ns.
    DATA lv_namespace TYPE namespace.

    cl_abap_unit_assert=>assert_false( zcl_abapgit_sap=>is_sap_namespace(
                                         EXPORTING object    = '/ZAOGCUS/CL_FOO'
                                         IMPORTING namespace = lv_namespace ) ).
    cl_abap_unit_assert=>assert_equals( act = lv_namespace exp = '/ZAOGCUS/' ).
  ENDMETHOD.

  METHOD is_sap_sap_ns.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_sap=>is_sap_namespace( object = '/ZAOGSAP/CL_FOO' ) ).
  ENDMETHOD.

  METHOD is_sap_unknown_ns.
    " Unknown namespaces default to SAP behaviour
    cl_abap_unit_assert=>assert_true( zcl_abapgit_sap=>is_sap_namespace( object = '/ZAOGUNK/CL_FOO' ) ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_sap=>mt_namespace_settings[ namespace = '/ZAOGUNK/' ]-role
      exp = 'C' ).
  ENDMETHOD.

  METHOD is_sap_no_ns.
    " Current behaviour: objects without namespace are looked up with an
    " initial namespace (unknown in TRNSPACET) and therefore count as SAP.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_sap=>is_sap_namespace( object = 'ZCL_FOO' ) ).
  ENDMETHOD.

  METHOD is_sap_buffered.
    " Second call is answered from the buffer, not from TRNSPACET
    cl_abap_unit_assert=>assert_false( zcl_abapgit_sap=>is_sap_namespace( object = '/ZAOGCUS/CL_FOO' ) ).
    go_env->clear_doubles( ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_sap=>is_sap_namespace( object = '/ZAOGCUS/CL_BAR' ) ).
  ENDMETHOD.

ENDCLASS.
