CLASS ltcl_ortec_git_cx DEFINITION DEFERRED.
CLASS zcx_abapgit_ortec_git DEFINITION LOCAL FRIENDS ltcl_ortec_git_cx.

CLASS ltcl_ortec_git_cx DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    METHODS:
      raise_sets_text_and_retry FOR TESTING RAISING cx_static_check,
      raise_default_no_retry FOR TESTING RAISING cx_static_check,
      raise_unsupported_capability FOR TESTING RAISING cx_static_check,
      raise_corruption_is_abapgit_cx FOR TESTING RAISING cx_static_check,
      constructor_keeps_all_flags FOR TESTING RAISING cx_static_check,
      empty_text_uses_super FOR TESTING RAISING cx_static_check,
      source_position_is_caller FOR TESTING RAISING cx_static_check,
      source_position_empty_stack FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_ortec_git_cx IMPLEMENTATION.

  METHOD raise_sets_text_and_retry.

    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.

    TRY.
        zcx_abapgit_ortec_git=>raise(
          iv_text                = 'boom'
          iv_retry_without_haves = abap_true ).
        cl_abap_unit_assert=>fail( 'raise must raise' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        cl_abap_unit_assert=>assert_equals(
          act = lx_error->get_text( )
          exp = `boom` ).
        cl_abap_unit_assert=>assert_equals(
          act = lx_error->mv_retry_without_haves
          exp = abap_true ).
        cl_abap_unit_assert=>assert_equals(
          act = lx_error->mv_is_corruption
          exp = abap_false ).
        cl_abap_unit_assert=>assert_equals(
          act = lx_error->mv_unsupported_capability
          exp = abap_false ).
    ENDTRY.

  ENDMETHOD.

  METHOD raise_default_no_retry.

    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.

    TRY.
        zcx_abapgit_ortec_git=>raise( 'plain' ).
        cl_abap_unit_assert=>fail( 'raise must raise' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        cl_abap_unit_assert=>assert_equals(
          act = lx_error->mv_retry_without_haves
          exp = abap_false ).
    ENDTRY.

  ENDMETHOD.

  METHOD raise_unsupported_capability.

    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.

    TRY.
        zcx_abapgit_ortec_git=>raise_unsupported_capability(
          iv_mode       = zcl_abapgit_ortec_fetch_req=>cs_fetch_mode-initial_branch_blobless
          iv_capability = `filter` ).
        cl_abap_unit_assert=>fail( 'raise_unsupported_capability must raise' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
        cl_abap_unit_assert=>assert_equals(
          act = lx_error->mv_unsupported_capability
          exp = abap_true ).
        cl_abap_unit_assert=>assert_equals(
          act = lx_error->mv_missing_capability
          exp = `filter` ).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = '*mode B *filter' ).
    ENDTRY.

  ENDMETHOD.

  METHOD raise_corruption_is_abapgit_cx.

    DATA lx_error TYPE REF TO zcx_abapgit_exception.

    TRY.
        zcx_abapgit_ortec_git=>raise_corruption( 'bad pack' ).
        cl_abap_unit_assert=>fail( 'raise_corruption must raise' ).
      CATCH zcx_abapgit_exception INTO lx_error.
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( )
          exp = 'ORTEC Git corruption: bad pack*' ).
    ENDTRY.

  ENDMETHOD.

  METHOD constructor_keeps_all_flags.

    DATA lx_previous TYPE REF TO zcx_abapgit_ortec_git.
    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.

    lx_previous = NEW #( iv_text = 'inner' ).
    lx_error = NEW #(
      iv_text                   = 'outer'
      iv_is_corruption          = abap_true
      iv_retry_without_haves    = abap_true
      iv_unsupported_capability = abap_true
      iv_missing_capability     = `cap`
      previous                  = lx_previous ).

    cl_abap_unit_assert=>assert_equals(
      act = lx_error->mv_text
      exp = `outer` ).
    cl_abap_unit_assert=>assert_equals(
      act = lx_error->mv_is_corruption
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = lx_error->mv_retry_without_haves
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = lx_error->mv_unsupported_capability
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = lx_error->mv_missing_capability
      exp = `cap` ).
    cl_abap_unit_assert=>assert_equals(
      act = lx_error->previous
      exp = lx_previous ).

  ENDMETHOD.

  METHOD empty_text_uses_super.

    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.
    DATA lv_text TYPE string.

    lx_error = NEW #( ).
    lv_text = lx_error->get_text( ).

    " No T100 key and no mv_text: falls through to cx_root's default text,
    " which must not be our own (empty) mv_text.
    cl_abap_unit_assert=>assert_initial( lx_error->mv_text ).
    cl_abap_unit_assert=>assert_differs(
      act = lv_text
      exp = `outer` ).

  ENDMETHOD.

  "! The captured source position must point at the calling code (this test
  "! class), not at the exception class's own raise( )/constructor frames.
  METHOD source_position_is_caller.

    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.
    DATA lv_program TYPE syrepid.
    DATA lv_include TYPE syrepid.
    DATA lv_line TYPE i.

    TRY.
        zcx_abapgit_ortec_git=>raise( 'pos' ).
      CATCH zcx_abapgit_ortec_git INTO lx_error.
    ENDTRY.
    cl_abap_unit_assert=>assert_bound( lx_error ).

    lx_error->get_source_position(
      IMPORTING
        program_name = lv_program
        include_name = lv_include
        source_line  = lv_line ).

    cl_abap_unit_assert=>assert_not_initial( lx_error->mt_callstack ).
    cl_abap_unit_assert=>assert_equals(
      act = lv_program
      exp = lx_error->ms_src_info-program ).
    cl_abap_unit_assert=>assert_equals(
      act = lv_line
      exp = lx_error->ms_src_info-line ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_line > 0 ) ).
    cl_abap_unit_assert=>assert_differs(
      act = lx_error->mt_callstack[ 1 ]-blockname
      exp = 'RAISE' ).

  ENDMETHOD.

  METHOD source_position_empty_stack.

    DATA lx_error TYPE REF TO zcx_abapgit_ortec_git.
    DATA lv_program TYPE syrepid.
    DATA lv_include TYPE syrepid.
    DATA lv_line TYPE i.

    lx_error = NEW #( iv_text = 'x' ).
    CLEAR lx_error->mt_callstack.

    " Without a captured stack the inherited cx_root position is used.
    lx_error->get_source_position(
      IMPORTING
        program_name = lv_program
        include_name = lv_include
        source_line  = lv_line ).

    cl_abap_unit_assert=>assert_not_initial( lv_program ).

  ENDMETHOD.

ENDCLASS.
