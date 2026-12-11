CLASS ltcl_dbcontent_decode DEFINITION FINAL FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.

  PRIVATE SECTION.
    METHODS decode_returns_form_fields FOR TESTING RAISING cx_static_check.
    METHODS decode_drops_leading_byte FOR TESTING RAISING cx_static_check.
    METHODS decode_empty_data_is_rejected FOR TESTING RAISING cx_static_check.
    METHODS decode_single_char_no_dump FOR TESTING RAISING cx_static_check.

    METHODS form
      IMPORTING iv_xmldata     TYPE string
      RETURNING VALUE(ro_form) TYPE REF TO zcl_abapgit_string_map
      RAISING   zcx_abapgit_exception.

ENDCLASS.

CLASS zcl_abapgit_gui_page_db_entry DEFINITION LOCAL FRIENDS ltcl_dbcontent_decode.

CLASS ltcl_dbcontent_decode IMPLEMENTATION.

  METHOD form.
    ro_form = zcl_abapgit_string_map=>create( ).
    ro_form->set( iv_key = 'TYPE'
                  iv_val = 'TESTTYPE' ).
    ro_form->set( iv_key = 'VALUE'
                  iv_val = 'TESTVALUE' ).
    ro_form->set( iv_key = 'XMLDATA'
                  iv_val = iv_xmldata ).
  ENDMETHOD.

  METHOD decode_returns_form_fields.

    DATA ls_content TYPE zif_abapgit_persistence=>ty_content.

    ls_content = zcl_abapgit_gui_page_db_entry=>dbcontent_decode( form( '<a>1</a>' ) ).

    cl_abap_unit_assert=>assert_equals( act = ls_content-type
                                        exp = 'TESTTYPE' ).
    cl_abap_unit_assert=>assert_equals( act = ls_content-value
                                        exp = 'TESTVALUE' ).
    cl_abap_unit_assert=>assert_equals( act = ls_content-data_str
                                        exp = '<a>1</a>' ).

  ENDMETHOD.

  METHOD decode_drops_leading_byte.

    " WebGUI may prepend one character (BOM) in front of the XML
    DATA ls_content TYPE zif_abapgit_persistence=>ty_content.

    ls_content = zcl_abapgit_gui_page_db_entry=>dbcontent_decode( form( `#<a>1</a>` ) ).

    cl_abap_unit_assert=>assert_equals( act = ls_content-data_str
                                        exp = '<a>1</a>' ).

  ENDMETHOD.

  METHOD decode_empty_data_is_rejected.

    TRY.
        zcl_abapgit_gui_page_db_entry=>dbcontent_decode( form( `` ) ).
        cl_abap_unit_assert=>fail( 'Empty data must raise an exception' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

  ENDMETHOD.

  METHOD decode_single_char_no_dump.

    " One character: the BOM check must not read behind the end of the string
    DATA ls_content TYPE zif_abapgit_persistence=>ty_content.

    ls_content = zcl_abapgit_gui_page_db_entry=>dbcontent_decode( form( `x` ) ).

    cl_abap_unit_assert=>assert_equals( act = ls_content-data_str
                                        exp = 'x' ).

  ENDMETHOD.

ENDCLASS.
