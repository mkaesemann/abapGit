CLASS ltcl_test DEFINITION FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS FINAL.

  PRIVATE SECTION.
    METHODS:
      adler32 FOR TESTING,
      adler32_overflow_regression FOR TESTING,
      build_repeated_bytes
        IMPORTING iv_pattern        TYPE xstring
                  iv_length         TYPE i
        RETURNING VALUE(rv_xstring) TYPE xstring,
      sha1 FOR TESTING RAISING zcx_abapgit_exception,
      sha1_raw_valid FOR TESTING RAISING zcx_abapgit_exception,
      sha1_raw_empty FOR TESTING RAISING zcx_abapgit_exception.

ENDCLASS.


CLASS ltcl_test IMPLEMENTATION.

  METHOD adler32.

    DATA: lv_adler TYPE zif_abapgit_git_definitions=>ty_adler32.

    lv_adler = zcl_abapgit_hash=>adler32( '1122334455667788' ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_adler
      exp = '08000265' ).

  ENDMETHOD.


  METHOD adler32_overflow_regression.

    DATA lv_payload TYPE xstring.

    lv_payload = build_repeated_bytes(
      iv_pattern = 'FF'
      iv_length  = 5552 ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_hash=>adler32( lv_payload )
      exp = 'F18F9B8C' ).

  ENDMETHOD.


  METHOD build_repeated_bytes.

    DATA lv_chunk TYPE xstring.

    lv_chunk = iv_pattern.
    WHILE xstrlen( lv_chunk ) < iv_length.
      CONCATENATE lv_chunk lv_chunk INTO lv_chunk IN BYTE MODE.
    ENDWHILE.

    rv_xstring = lv_chunk(iv_length).

  ENDMETHOD.


  METHOD sha1.

    DATA: lv_sha1 TYPE zif_abapgit_git_definitions=>ty_sha1.

    lv_sha1 = zcl_abapgit_hash=>sha1(
      iv_type = zif_abapgit_git_definitions=>c_type-commit
      iv_data = '112211221122' ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_sha1
      exp = 'af2261a340c5188baf86a64a581d22012303023c' ).

  ENDMETHOD.


  METHOD sha1_raw_valid.

    DATA: lv_sha1  TYPE zif_abapgit_git_definitions=>ty_sha1,
          lv_input TYPE xstring.

    lv_input = 'C5188BAF86A64A581D2201'.
    lv_sha1 = zcl_abapgit_hash=>sha1_raw( lv_input ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_sha1
      exp = '0ec2eba75071f87988ced3237cae5ec7c5efd795' ).

  ENDMETHOD.


  METHOD sha1_raw_empty.

    DATA: lv_sha1  TYPE zif_abapgit_git_definitions=>ty_sha1,
          lv_input TYPE xstring.

* a value like 'LOREM_IPSUM' will get an empty xstring,
    lv_input = ''.
    lv_sha1 = zcl_abapgit_hash=>sha1_raw( lv_input ).

    cl_abap_unit_assert=>assert_equals(
      act = lv_sha1
      exp = 'da39a3ee5e6b4b0d3255bfef95601890afd80709' ).

  ENDMETHOD.

ENDCLASS.
