CLASS ltcl_prov_gen DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    METHODS supports_every_type FOR TESTING.
    METHODS version_is_one FOR TESTING.
    "! PREPARE/CLEAR/INJECT are no-ops and EXTRACT always yields an
    "! initial buffer, even after a PREPARE with real input.
    METHODS no_op_lifecycle FOR TESTING.
ENDCLASS.


CLASS ltcl_prov_gen IMPLEMENTATION.

  METHOD supports_every_type.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_prov_gen=>supports( 'CLAS' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_prov_gen=>supports( 'WAPA' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_prov_gen=>supports( space ) ).
  ENDMETHOD.

  METHOD version_is_one.
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_ser_prov_gen=>get_version( )
      exp = 1 ).
  ENDMETHOD.

  METHOD no_op_lifecycle.
    DATA lt_tadir TYPE zif_abapgit_definitions=>ty_tadir_tt.

    lt_tadir = VALUE #( ( object = 'PROG' obj_name = 'ZAOG_TEST_DUMMY' ) ).

    zcl_abapgit_ortec_ser_prov_gen=>prepare(
      it_tadir    = lt_tadir
      iv_language = 'E' ).
    zcl_abapgit_ortec_ser_prov_gen=>inject_from_buffer( CONV xstring( '0102' ) ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_prov_gen=>extract_for_batch( lt_tadir ) ).

    zcl_abapgit_ortec_ser_prov_gen=>clear( ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_prov_gen=>extract_for_batch( lt_tadir ) ).
  ENDMETHOD.

ENDCLASS.
