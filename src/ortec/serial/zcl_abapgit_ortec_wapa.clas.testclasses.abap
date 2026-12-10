CLASS zcl_abapgit_ortec_wapa DEFINITION LOCAL FRIENDS ltcl_wapa.

CLASS ltcl_wapa DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PUBLIC SECTION.
    " Only LTCL_WAPA is forward-declared (locals_imp) and can be friend;
    " LTCL_WAPA_REAL reaches the private API through these wrappers.
    TYPES: BEGIN OF ty_real_page,
             handlers           TYPE i,
             first_has_source   TYPE abap_bool,
             parameters         TYPE i,
           END OF ty_real_page.

    CLASS-METHODS real_context_page_dirs
      IMPORTING
        !iv_name        TYPE o2applname
        !it_pages       TYPE o2pagelist
      EXPORTING
        !ev_name        TYPE o2applname
        !ev_page_dirs   TYPE i.

    CLASS-METHODS read_real_page
      IMPORTING
        !iv_name       TYPE o2applname
        !iv_pagekey    TYPE o2pagdir-pagekey
        !iv_raw_active TYPE abap_bool DEFAULT abap_false
        !io_files      TYPE REF TO zcl_abapgit_objects_files
      RETURNING
        VALUE(rs_page) TYPE ty_real_page
      RAISING
        zcx_abapgit_exception.

  " SER-SLICE-0 scope note: only T-WAPA-1 (serialization_wapa_review.md)
  " is implemented here originally. T-WAPA-2..5 all require calling
  " ZCL_ABAPGIT_ORTEC_WAPA=>serialize(), which unconditionally dispatches
  " to the concrete, non-injectable standard classes
  " CL_O2_API_APPLICATION=>LOAD/CL_O2_API_PAGES=>GET_ALL_PAGES/
  " GET_MASTER_LANGUAGE (hardcoded static calls, no interface or seam in
  " ZCL_ABAPGIT_ORTEC_WAPA to substitute a test double) - that part
  " remains BLOCKED_MISSING_PRODUCTION_SEAM, unchanged.
  "
  " SER-FINAL update: the Stage C raw O2PAGCON prefetch introduced its
  " own bulk `SELECT` against the real, TRANSPARENT `O2PAGCON` table
  " (IT8-confirmed TABLE_CATEGORY=TRANSPARENT) instead of
  " `IMPORT ... FROM DATABASE`. A plain `SELECT` on a transparent table
  " IS interceptable by CL_OSQL_TEST_ENVIRONMENT (only IMPORT/EXPORT
  " FROM/TO DATABASE cluster access is not) - so READ_RAW_ROWS and
  " TRY_RAW_PREFETCH are now locally testable via a double on `O2PAGCON`
  " itself, and ASSEMBLE_AND_DECODE/BUILD_REQUESTED_KEYS are testable
  " with zero DB dependency at all (pure, hand-built input tables). None
  " of this coverage depends on real, repository-specific O2 data.

  PRIVATE SECTION.
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    TYPES: BEGIN OF ty_raw_row,
             pagekey TYPE o2pagdir-pagekey,
             objtype TYPE o2pconkey-objtype,
             srtf2   TYPE i,
             clustr  TYPE i,
             clustd  TYPE xstring,
           END OF ty_raw_row.
    TYPES ty_raw_row_tt TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.

    METHODS setup.

    METHODS t_wapa_1_active_only FOR TESTING RAISING cx_static_check.
    METHODS t_wapa_1_inactive_only FOR TESTING RAISING cx_static_check.
    METHODS t_wapa_1_neither FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " GIVEN helpers - build IMPORT-FROM-DATA-BUFFER-compatible raw
    " buffers and split them into synthetic O2PAGCON physical rows,
    " exactly mirroring how a real cluster write would chunk them.
    "--------------------------------------------------------------
    METHODS build_page_buffer
      IMPORTING
        !iv_line          TYPE string DEFAULT 'test content line'
      RETURNING
        VALUE(rv_buffer)  TYPE xstring.

    METHODS build_evhandler_buffer
      IMPORTING
        !iv_name          TYPE string DEFAULT 'ON_INIT'
        !iv_source        TYPE string DEFAULT 'test handler source'
      RETURNING
        VALUE(rv_buffer)  TYPE xstring.

    METHODS build_typesource_buffer
      IMPORTING
        !iv_line          TYPE string DEFAULT 'TYPES: ty_test TYPE i.'
      RETURNING
        VALUE(rv_buffer)  TYPE xstring.

    METHODS split_buffer
      IMPORTING
        !iv_pagekey      TYPE o2pagdir-pagekey
        !iv_objtype      TYPE o2pconkey-objtype
        !iv_buffer       TYPE xstring
        !iv_chunk_size   TYPE i DEFAULT 4000
      RETURNING
        VALUE(rt_rows)   TYPE ty_raw_row_tt.

    "--------------------------------------------------------------
    " ASSEMBLE_AND_DECODE - pure reconstruction/decode, no DB
    "--------------------------------------------------------------
    METHODS single_row_page_reconstructs FOR TESTING RAISING cx_static_check.
    METHODS multi_row_ordered_by_srtf2 FOR TESTING RAISING cx_static_check.
    METHODS clustr_truncation_ignores_pad FOR TESTING RAISING cx_static_check.
    METHODS interleaved_rows_multi_keys FOR TESTING RAISING cx_static_check.
    METHODS page_evhndl_types_separated FOR TESTING RAISING cx_static_check.
    METHODS optionl_evhndl_absent_is_empty FOR TESTING RAISING cx_static_check.
    METHODS optional_types_absent_is_empty FOR TESTING RAISING cx_static_check.
    METHODS missing_page_content_raises FOR TESTING RAISING cx_static_check.
    METHODS duplicate_srtf2_raises FOR TESTING RAISING cx_static_check.
    METHODS gapped_srtf2_raises FOR TESTING RAISING cx_static_check.
    METHODS malformed_clustr_raises FOR TESTING RAISING cx_static_check.
    METHODS byte_cap_exceeded_raises FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " BUILD_REQUESTED_KEYS - pure, hand-built context
    "--------------------------------------------------------------
    METHODS keys_skip_controller_pages FOR TESTING RAISING cx_static_check.
    METHODS keys_full_page_needs_types FOR TESTING RAISING cx_static_check.
    METHODS keys_fl_pge_req_evhndl_if_pres FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " READ_RAW_ROWS / TRY_RAW_PREFETCH - real O2PAGCON double
    "--------------------------------------------------------------
    METHODS read_raw_rows_filters_by_key FOR TESTING RAISING cx_static_check.
    METHODS prefetch_hit_feeds_content FOR TESTING RAISING cx_static_check.
    METHODS prefetch_row_cap_falls_back FOR TESTING RAISING cx_static_check.
    METHODS prftch_no_pages_is_trivial_hit FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " Counters
    "--------------------------------------------------------------
    METHODS counters_reset_to_zero FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " Additional helpers
    "--------------------------------------------------------------
    METHODS insert_pagcon
      IMPORTING
        !iv_pagekey TYPE o2pagdir-pagekey
        !iv_objtype TYPE o2pconkey-objtype
        !iv_buffer  TYPE xstring.

    METHODS build_full_page_context
      RETURNING
        VALUE(rs_context) TYPE zcl_abapgit_ortec_wapa=>ty_context.

    METHODS new_files
      RETURNING
        VALUE(ro_files) TYPE REF TO zcl_abapgit_objects_files.

    "--------------------------------------------------------------
    " ASSEMBLE_AND_DECODE - remaining branches
    "--------------------------------------------------------------
    METHODS unexpected_objtype_raises FOR TESTING RAISING cx_static_check.
    METHODS zero_clustr_row_is_skipped FOR TESTING RAISING cx_static_check.
    METHODS total_byte_cap_raises FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " DECODE_RAW_PAGE - pure, hand-built rows
    "--------------------------------------------------------------
    METHODS decode_page_not_requested FOR TESTING RAISING cx_static_check.
    METHODS decode_all_three_objtypes FOR TESTING RAISING cx_static_check.
    METHODS decode_page_only_defaults FOR TESTING RAISING cx_static_check.
    METHODS decode_no_rows_raises FOR TESTING RAISING cx_static_check.
    METHODS decode_no_content_raises FOR TESTING RAISING cx_static_check.
    METHODS decode_other_objtype_raises FOR TESTING RAISING cx_static_check.
    METHODS decode_other_objtype_ignored FOR TESTING RAISING cx_static_check.
    METHODS decode_malformed_row_raises FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " READ_RAW_MANIFEST / READ_RAW_ROWS - O2PAGCON double
    "--------------------------------------------------------------
    METHODS manifest_invalid_limits_raise FOR TESTING RAISING cx_static_check.
    METHODS manifest_no_keys_admitted FOR TESTING RAISING cx_static_check.
    METHODS manifest_row_cap_rejects FOR TESTING RAISING cx_static_check.
    METHODS manifest_byte_cap_rejects FOR TESTING RAISING cx_static_check.
    METHODS manifest_srtf2_gap_rejects FOR TESTING RAISING cx_static_check.
    METHODS keys_unknown_page_skipped FOR TESTING RAISING cx_static_check.
    METHODS manifest_optional_subkeys FOR TESTING RAISING cx_static_check.
    METHODS rows_empty_manifest_complete FOR TESTING RAISING cx_static_check.
    METHODS rows_count_mismatch FOR TESTING RAISING cx_static_check.
    METHODS rows_verify_mismatch FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " RAW_PREFETCH_AND_READ - O2PAGCON double, hand-built context
    "--------------------------------------------------------------
    METHODS rpr_all_controller_pages FOR TESTING RAISING cx_static_check.
    METHODS rpr_hit_fills_page_details FOR TESTING RAISING cx_static_check.
    METHODS rpr_controller_suffix_fallback FOR TESTING RAISING cx_static_check.
    METHODS rpr_rejected_manifest_splits FOR TESTING RAISING cx_static_check.
    METHODS rpr_depth_ceiling_reference FOR TESTING RAISING cx_static_check.
    METHODS rpr_depth_exceeded_raises FOR TESTING RAISING cx_static_check.
    METHODS serialize_app_without_pages FOR TESTING RAISING cx_static_check.

    "--------------------------------------------------------------
    " Page helpers - pure
    "--------------------------------------------------------------
    METHODS mimetype_rules FOR TESTING RAISING cx_static_check.
    METHODS clear_attributes_clears_admin FOR TESTING RAISING cx_static_check.
    METHODS page_description_fallback FOR TESTING RAISING cx_static_check.
    METHODS param_description_fallback FOR TESTING RAISING cx_static_check.
    METHODS full_details_skip_non_full FOR TESTING RAISING cx_static_check.
    METHODS full_details_raw_miss_db FOR TESTING RAISING cx_static_check.
    METHODS content_file_layout_default FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_wapa IMPLEMENTATION.

  METHOD class_setup.
    DATA lt_tables TYPE if_osql_test_environment=>ty_t_sobjnames.
    APPEND 'O2APPL' TO lt_tables.
    APPEND 'O2PAGCON' TO lt_tables.
    gi_environment = cl_osql_test_environment=>create( lt_tables ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_wapa=>reset_raw_prefetch_counters( ).
  ENDMETHOD.

  METHOD t_wapa_1_active_only.
    DATA lt_o2appl TYPE STANDARD TABLE OF o2appl WITH DEFAULT KEY.
    APPEND VALUE #( applname = 'ZTST_BEX_WAPA1' version = 'A' ) TO lt_o2appl.
    gi_environment->insert_test_data( lt_o2appl ).

    DATA(lv_exists) = zcl_abapgit_ortec_wapa=>exists( 'ZTST_BEX_WAPA1' ).

    cl_abap_unit_assert=>assert_true( lv_exists ).
  ENDMETHOD.

  METHOD t_wapa_1_inactive_only.
    DATA lt_o2appl TYPE STANDARD TABLE OF o2appl WITH DEFAULT KEY.
    APPEND VALUE #( applname = 'ZTST_BEX_WAPA2' version = 'I' ) TO lt_o2appl.
    gi_environment->insert_test_data( lt_o2appl ).

    DATA(lv_exists) = zcl_abapgit_ortec_wapa=>exists( 'ZTST_BEX_WAPA2' ).

    cl_abap_unit_assert=>assert_true( lv_exists ).
  ENDMETHOD.

  METHOD t_wapa_1_neither.
    " No O2APPL row inserted at all for this name.
    DATA(lv_exists) = zcl_abapgit_ortec_wapa=>exists( 'ZTST_BEX_WAPA3' ).

    cl_abap_unit_assert=>assert_false( lv_exists ).
  ENDMETHOD.

  METHOD build_page_buffer.
    DATA lt_content TYPE o2pageline_table.
    DATA lv_xml_source TYPE xstring.

    APPEND iv_line TO lt_content.

    EXPORT content    = lt_content
           xml_source = lv_xml_source
           TO DATA BUFFER rv_buffer.
  ENDMETHOD.

  METHOD build_evhandler_buffer.
    DATA lt_evhandler TYPE so2_ev_handler_t.

    APPEND VALUE #( name = iv_name source = VALUE #( ( iv_source ) ) ) TO lt_evhandler.

    EXPORT evhandler = lt_evhandler TO DATA BUFFER rv_buffer.
  ENDMETHOD.

  METHOD build_typesource_buffer.
    DATA lt_typesource TYPE rswsourcet.

    APPEND iv_line TO lt_typesource.

    EXPORT typesource = lt_typesource TO DATA BUFFER rv_buffer.
  ENDMETHOD.

  METHOD split_buffer.
    DATA lv_offset TYPE i.
    DATA lv_len    TYPE i.
    DATA lv_srtf2  TYPE i.
    DATA ls_row    TYPE ty_raw_row.
    DATA(lv_total) = xstrlen( iv_buffer ).

    WHILE lv_offset < lv_total.
      lv_len = iv_chunk_size.
      IF lv_offset + lv_len > lv_total.
        lv_len = lv_total - lv_offset.
      ENDIF.

      CLEAR ls_row.
      ls_row-pagekey = iv_pagekey.
      ls_row-objtype = iv_objtype.
      ls_row-srtf2   = lv_srtf2.
      ls_row-clustr  = lv_len.
      ls_row-clustd  = iv_buffer+lv_offset(lv_len).
      APPEND ls_row TO rt_rows.

      lv_offset = lv_offset + lv_len.
      lv_srtf2  = lv_srtf2 + 1.
    ENDWHILE.

    IF rt_rows IS INITIAL.
      " zero-length buffer - still emit one, empty, valid row
      CLEAR ls_row.
      ls_row-pagekey = iv_pagekey.
      ls_row-objtype = iv_objtype.
      APPEND ls_row TO rt_rows.
    ENDIF.
  ENDMETHOD.

  METHOD single_row_page_reconstructs.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    lt_rows = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( 'hello' )
                            iv_chunk_size = 10000 ).

    zcl_abapgit_ortec_wapa=>assemble_and_decode(
      EXPORTING
        it_keys       = lt_keys
        it_rows       = lt_rows
      IMPORTING
        et_content    = lt_content
        et_evhandler  = lt_evhandler
        et_typesource = lt_typesource ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_content ) ).
    READ TABLE lt_content INTO DATA(ls_content) WITH TABLE KEY pagekey = 'PAGE1'.
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( ls_content-content ) ).
    READ TABLE ls_content-content INTO DATA(lv_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'hello' act = lv_line ).
  ENDMETHOD.

  METHOD multi_row_ordered_by_srtf2.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.
    DATA lt_expected_content TYPE o2pageline_table.
    DATA lv_expected_xml     TYPE xstring.
    DATA lv_expected_buffer  TYPE xstring.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    " force many small physical rows for one logical key
    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page
                                  iv_buffer = build_page_buffer( repeat( val = 'AB' occ = 5000 ) )
                                  iv_chunk_size = 37 ).
    lv_expected_buffer = build_page_buffer( repeat( val = 'AB' occ = 5000 ) ).
    IMPORT content    = lt_expected_content
           xml_source = lv_expected_xml
           FROM DATA BUFFER lv_expected_buffer.
    cl_abap_unit_assert=>assert_true( xsdbool( lines( lt_rows ) > 1 ) ).

    " scramble the physical row order - ASSEMBLE_AND_DECODE must not rely
    " on caller-side pre-sorting.
    DATA(lt_scrambled) = lt_rows.
    SORT lt_scrambled BY clustr DESCENDING.

    zcl_abapgit_ortec_wapa=>assemble_and_decode(
      EXPORTING
        it_keys       = lt_keys
        it_rows       = lt_scrambled
      IMPORTING
        et_content    = lt_content
        et_evhandler  = lt_evhandler
        et_typesource = lt_typesource ).

    READ TABLE lt_content INTO DATA(ls_content) WITH TABLE KEY pagekey = 'PAGE1'.
    READ TABLE lt_expected_content INTO DATA(lv_expected_line) INDEX 1.
    READ TABLE ls_content-content INTO DATA(lv_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = lv_expected_line act = lv_line ).
  ENDMETHOD.

  METHOD clustr_truncation_ignores_pad.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.
    DATA ls_row        TYPE zcl_abapgit_ortec_wapa=>ty_raw_row.
    DATA lv_padded     TYPE xstring.

    DATA(lv_real) = build_page_buffer( 'real content' ).
    DATA(lv_garbage) = CONV xstring( '00112233445566778899' ).
    CONCATENATE lv_real lv_garbage INTO lv_padded IN BYTE MODE.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    ls_row-pagekey = 'PAGE1'.
    ls_row-objtype = so2_objtype_page.
    ls_row-srtf2   = 0.
    ls_row-clustr  = xstrlen( lv_real ).  " only the real, non-garbage portion is valid
    ls_row-clustd  = lv_padded.
    APPEND ls_row TO lt_rows.

    zcl_abapgit_ortec_wapa=>assemble_and_decode(
      EXPORTING
        it_keys       = lt_keys
        it_rows       = lt_rows
      IMPORTING
        et_content    = lt_content
        et_evhandler  = lt_evhandler
        et_typesource = lt_typesource ).

    READ TABLE lt_content INTO DATA(ls_content) WITH TABLE KEY pagekey = 'PAGE1'.
    READ TABLE ls_content-content INTO DATA(lv_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'real content' act = lv_line ).
  ENDMETHOD.

  METHOD interleaved_rows_multi_keys.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lv_idx        TYPE i VALUE 1.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    INSERT VALUE #( pagekey = 'PAGE2' ) INTO TABLE lt_keys.

    DATA(lt_rows_1) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page
                                    iv_buffer = build_page_buffer( 'content one' ) iv_chunk_size = 6 ).
    DATA(lt_rows_2) = split_buffer( iv_pagekey = 'PAGE2' iv_objtype = so2_objtype_page
                                    iv_buffer = build_page_buffer( 'content two' ) iv_chunk_size = 6 ).

    " interleave: 1,2,1,2,... - proves rows are grouped by full logical
    " key, not assumed contiguous in the input table.
    DO.
      IF lv_idx > lines( lt_rows_1 ) AND lv_idx > lines( lt_rows_2 ).
        EXIT.
      ENDIF.
      IF lv_idx <= lines( lt_rows_1 ).
        APPEND LINES OF lt_rows_1 FROM lv_idx TO lv_idx TO lt_rows.
      ENDIF.
      IF lv_idx <= lines( lt_rows_2 ).
        APPEND LINES OF lt_rows_2 FROM lv_idx TO lv_idx TO lt_rows.
      ENDIF.
      lv_idx = lv_idx + 1.
    ENDDO.

    zcl_abapgit_ortec_wapa=>assemble_and_decode(
      EXPORTING
        it_keys       = lt_keys
        it_rows       = lt_rows
      IMPORTING
        et_content    = lt_content
        et_evhandler  = lt_evhandler
        et_typesource = lt_typesource ).

    READ TABLE lt_content INTO DATA(ls_content_1) WITH TABLE KEY pagekey = 'PAGE1'.
    READ TABLE ls_content_1-content INTO DATA(lv_line_1) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'content one' act = lv_line_1 ).

    READ TABLE lt_content INTO DATA(ls_content_2) WITH TABLE KEY pagekey = 'PAGE2'.
    READ TABLE ls_content_2-content INTO DATA(lv_line_2) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'content two' act = lv_line_2 ).
  ENDMETHOD.

  METHOD page_evhndl_types_separated.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    INSERT VALUE #( pagekey = 'PAGE1' need_evhndl = abap_true need_types = abap_true ) INTO TABLE lt_keys.

    APPEND LINES OF split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page
      iv_buffer = build_page_buffer( 'the content' ) ) TO lt_rows.
    APPEND LINES OF split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_evhndl
      iv_buffer = build_evhandler_buffer( ) ) TO lt_rows.
    APPEND LINES OF split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_types
      iv_buffer = build_typesource_buffer( ) ) TO lt_rows.

    zcl_abapgit_ortec_wapa=>assemble_and_decode(
      EXPORTING
        it_keys       = lt_keys
        it_rows       = lt_rows
      IMPORTING
        et_content    = lt_content
        et_evhandler  = lt_evhandler
        et_typesource = lt_typesource ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_content ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_evhandler ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_typesource ) ).

    READ TABLE lt_evhandler INTO DATA(ls_evhandler) WITH TABLE KEY pagekey = 'PAGE1'.
    READ TABLE ls_evhandler-evhandler INTO DATA(ls_handler) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'ON_INIT' act = ls_handler-name ).

    READ TABLE lt_typesource INTO DATA(ls_typesource) WITH TABLE KEY pagekey = 'PAGE1'.
    READ TABLE ls_typesource-typesource INTO DATA(lv_type_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'TYPES: ty_test TYPE i.' act = lv_type_line ).
  ENDMETHOD.

  METHOD optionl_evhndl_absent_is_empty.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    " EVHNDL requested but has zero physical rows - normal, not an anomaly
    INSERT VALUE #( pagekey = 'PAGE1' need_evhndl = abap_true ) INTO TABLE lt_keys.
    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( 'x' ) ).

    zcl_abapgit_ortec_wapa=>assemble_and_decode(
      EXPORTING
        it_keys       = lt_keys
        it_rows       = lt_rows
      IMPORTING
        et_content    = lt_content
        et_evhandler  = lt_evhandler
        et_typesource = lt_typesource ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_evhandler ) ).
    READ TABLE lt_evhandler INTO DATA(ls_evhandler) WITH TABLE KEY pagekey = 'PAGE1'.
    cl_abap_unit_assert=>assert_initial( ls_evhandler-evhandler ).
  ENDMETHOD.

  METHOD optional_types_absent_is_empty.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    INSERT VALUE #( pagekey = 'PAGE1' need_types = abap_true ) INTO TABLE lt_keys.
    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( 'x' ) ).

    zcl_abapgit_ortec_wapa=>assemble_and_decode(
      EXPORTING
        it_keys       = lt_keys
        it_rows       = lt_rows
      IMPORTING
        et_content    = lt_content
        et_evhandler  = lt_evhandler
        et_typesource = lt_typesource ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_typesource ) ).
    READ TABLE lt_typesource INTO DATA(ls_typesource) WITH TABLE KEY pagekey = 'PAGE1'.
    cl_abap_unit_assert=>assert_initial( ls_typesource-typesource ).
  ENDMETHOD.

  METHOD missing_page_content_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    " requested PAGE-content key with NO rows at all - unlike EVHNDL/TYPES
    " this must raise (mirrors the reference path's own hard error).
    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    TRY.
        zcl_abapgit_ortec_wapa=>assemble_and_decode(
          EXPORTING
            it_keys       = lt_keys
            it_rows       = lt_rows
          IMPORTING
            et_content    = lt_content
            et_evhandler  = lt_evhandler
            et_typesource = lt_typesource ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD duplicate_srtf2_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = 0 clustr = 1 clustd = '41' ) TO lt_rows.
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = 0 clustr = 1 clustd = '42' ) TO lt_rows.

    TRY.
        zcl_abapgit_ortec_wapa=>assemble_and_decode(
          EXPORTING
            it_keys       = lt_keys
            it_rows       = lt_rows
          IMPORTING
            et_content    = lt_content
            et_evhandler  = lt_evhandler
            et_typesource = lt_typesource ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for duplicate SRTF2' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD gapped_srtf2_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = 0 clustr = 1 clustd = '41' ) TO lt_rows.
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = 2 clustr = 1 clustd = '42' ) TO lt_rows.

    TRY.
        zcl_abapgit_ortec_wapa=>assemble_and_decode(
          EXPORTING
            it_keys       = lt_keys
            it_rows       = lt_rows
          IMPORTING
            et_content    = lt_content
            et_evhandler  = lt_evhandler
            et_typesource = lt_typesource ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for gapped SRTF2' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD malformed_clustr_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.
    DATA lv_wrong_content TYPE i VALUE 42.
    DATA lv_xml_source    TYPE xstring.
    DATA lv_buffer        TYPE xstring.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    " CLUSTR claims 5 valid bytes but CLUSTD only has 1
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = 0 clustr = 5 clustd = '41' ) TO lt_rows.

    TRY.
        zcl_abapgit_ortec_wapa=>assemble_and_decode(
          EXPORTING
            it_keys       = lt_keys
            it_rows       = lt_rows
          IMPORTING
            et_content    = lt_content
            et_evhandler  = lt_evhandler
            et_typesource = lt_typesource ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for malformed CLUSTR' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    " Well-formed rows whose cluster holds CONTENT with an incompatible type:
    " the IMPORT mismatch must surface as ZCX_ABAPGIT_EXCEPTION, not as a dump
    EXPORT content    = lv_wrong_content
           xml_source = lv_xml_source
           TO DATA BUFFER lv_buffer.
    lt_rows = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = lv_buffer ).

    TRY.
        zcl_abapgit_ortec_wapa=>assemble_and_decode(
          EXPORTING
            it_keys       = lt_keys
            it_rows       = lt_rows
          IMPORTING
            et_content    = lt_content
            et_evhandler  = lt_evhandler
            et_typesource = lt_typesource ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for an incompatible cluster' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true(
          act = xsdbool( lx_error->previous IS INSTANCE OF cx_sy_import_mismatch_error )
          msg = 'IMPORT mismatch is the previous exception' ).
    ENDTRY.
  ENDMETHOD.

  METHOD byte_cap_exceeded_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    " CLUSTR claims more bytes than the (deliberately small) CLUSTD chunk
    " actually holds - this is caught by the malformed-CLUSTR guard,
    " which fires strictly before the byte-cap accumulator would ever be
    " reached for a claim this large; both guards independently protect
    " the same invariant (never trust an unverifiable byte count), so
    " either one raising here is the correct, safe outcome.
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = 0
                    clustr = zcl_abapgit_ortec_ser_orch=>c_max_object_output_bytes + 1
                    clustd = '41' )
      TO lt_rows.

    TRY.
        zcl_abapgit_ortec_wapa=>assemble_and_decode(
          EXPORTING
            it_keys       = lt_keys
            it_rows       = lt_rows
          IMPORTING
            et_content    = lt_content
            et_evhandler  = lt_evhandler
            et_typesource = lt_typesource ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for an over-cap byte claim' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD keys_skip_controller_pages.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lt_pages   TYPE o2pagelist.

    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1' pagetype = 'C' ) INTO TABLE ls_context-page_dirs.
    ls_context-name = 'ZTST'.
    APPEND VALUE #( pagekey = 'PAGE1' ) TO lt_pages.

    DATA(lt_keys) = zcl_abapgit_ortec_wapa=>build_requested_keys( it_pages = lt_pages is_context = ls_context ).

    cl_abap_unit_assert=>assert_initial( lt_keys ).
  ENDMETHOD.

  METHOD keys_full_page_needs_types.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lt_pages   TYPE o2pagelist.

    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1' pagetype = so2_full_page ) INTO TABLE ls_context-page_dirs.
    ls_context-name = 'ZTST'.
    APPEND VALUE #( pagekey = 'PAGE1' ) TO lt_pages.

    DATA(lt_keys) = zcl_abapgit_ortec_wapa=>build_requested_keys( it_pages = lt_pages is_context = ls_context ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_keys ) ).
    READ TABLE lt_keys INTO DATA(ls_key) WITH TABLE KEY pagekey = 'PAGE1'.
    cl_abap_unit_assert=>assert_true( ls_key-need_types ).
    cl_abap_unit_assert=>assert_false( ls_key-need_evhndl ).
  ENDMETHOD.

  METHOD keys_fl_pge_req_evhndl_if_pres.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lt_pages   TYPE o2pagelist.

    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1' pagetype = so2_full_page ) INTO TABLE ls_context-page_dirs.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1' version = 'A' evhandler = 'ON_INIT' )
      INTO TABLE ls_context-event_handlers.
    ls_context-name = 'ZTST'.
    APPEND VALUE #( pagekey = 'PAGE1' ) TO lt_pages.

    DATA(lt_keys) = zcl_abapgit_ortec_wapa=>build_requested_keys( it_pages = lt_pages is_context = ls_context ).

    READ TABLE lt_keys INTO DATA(ls_key) WITH TABLE KEY pagekey = 'PAGE1'.
    cl_abap_unit_assert=>assert_true( ls_key-need_evhndl ).
  ENDMETHOD.

  METHOD read_raw_rows_filters_by_key.
    DATA lt_keys        TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest    TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lt_rows        TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lv_admitted    TYPE abap_bool.
    DATA lv_complete    TYPE abap_bool.
    DATA lv_reject_reason TYPE zcl_abapgit_ortec_wapa=>ty_raw_reject_reason.
    DATA lt_o2pagcon    TYPE STANDARD TABLE OF o2pagcon WITH DEFAULT KEY.

    APPEND VALUE #( relid = 'TR' applname = 'ZTST' pagekey = 'PAGE1' objtype = so2_objtype_page version = 'A'
                    srtf2 = 0 clustr = 1 clustd = '41' ) TO lt_o2pagcon.
    " a different, non-requested page - must NOT be returned
    APPEND VALUE #( relid = 'TR' applname = 'ZTST' pagekey = 'PAGE2' objtype = so2_objtype_page version = 'A'
                    srtf2 = 0 clustr = 1 clustd = '42' ) TO lt_o2pagcon.
    " same key but inactive version - must NOT be returned
    APPEND VALUE #( relid = 'TR' applname = 'ZTST' pagekey = 'PAGE1' objtype = so2_objtype_page version = 'I'
                    srtf2 = 0 clustr = 1 clustd = '43' ) TO lt_o2pagcon.
    gi_environment->insert_test_data( lt_o2pagcon ).

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    zcl_abapgit_ortec_wapa=>read_raw_manifest(
      EXPORTING
        iv_name = 'ZTST'
        it_keys = lt_keys
      IMPORTING
        et_manifest = lt_manifest
        ev_admitted = lv_admitted
        ev_reject_reason = lv_reject_reason ).
    cl_abap_unit_assert=>assert_true( lv_admitted ).

    zcl_abapgit_ortec_wapa=>read_raw_rows(
      EXPORTING
        iv_name     = 'ZTST'
        it_keys     = lt_keys
        it_manifest = lt_manifest
      IMPORTING
        et_rows     = lt_rows
        ev_complete = lv_complete ).

    cl_abap_unit_assert=>assert_true( lv_complete ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_rows ) ).
    READ TABLE lt_rows INTO DATA(ls_row) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'PAGE1' act = ls_row-pagekey ).
  ENDMETHOD.

  METHOD prefetch_hit_feeds_content.
    DATA ls_context  TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lt_pages    TYPE o2pagelist.
    DATA lt_o2pagcon TYPE STANDARD TABLE OF o2pagcon WITH DEFAULT KEY.

    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1' pagetype = 'N' ) INTO TABLE ls_context-page_dirs.
    ls_context-name = 'ZTST'.
    APPEND VALUE #( pagekey = 'PAGE1' ) TO lt_pages.

    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page
                                  iv_buffer = build_page_buffer( 'hit content' ) ).
    LOOP AT lt_rows INTO DATA(ls_row).
      APPEND VALUE #( relid = 'TR' applname = 'ZTST' pagekey = ls_row-pagekey objtype = ls_row-objtype
                      version = 'A' srtf2 = ls_row-srtf2 clustr = ls_row-clustr clustd = ls_row-clustd )
        TO lt_o2pagcon.
    ENDLOOP.
    gi_environment->insert_test_data( lt_o2pagcon ).

    zcl_abapgit_ortec_wapa=>try_raw_prefetch(
      EXPORTING
        it_pages   = lt_pages
      CHANGING
        cs_context = ls_context ).

    cl_abap_unit_assert=>assert_true( ls_context-raw_prefetch_active ).
    READ TABLE ls_context-raw_content INTO DATA(ls_content) WITH TABLE KEY pagekey = 'PAGE1'.
    READ TABLE ls_content-content INTO DATA(lv_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'hit content' act = lv_line ).

    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING ev_hits = DATA(lv_hits) ev_fallbacks = DATA(lv_fallbacks) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_hits ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_fallbacks ).
  ENDMETHOD.

  METHOD prefetch_row_cap_falls_back.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lt_pages   TYPE o2pagelist.

    " no O2PAGCON rows inserted at all -> read_raw_rows finds nothing for
    " the one requested PAGE key -> assemble_and_decode raises (missing
    " content) -> try_raw_prefetch must fall back cleanly, not propagate.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1' pagetype = 'N' ) INTO TABLE ls_context-page_dirs.
    ls_context-name = 'ZTST'.
    APPEND VALUE #( pagekey = 'PAGE1' ) TO lt_pages.

    zcl_abapgit_ortec_wapa=>try_raw_prefetch(
      EXPORTING
        it_pages   = lt_pages
      CHANGING
        cs_context = ls_context ).

    cl_abap_unit_assert=>assert_false( ls_context-raw_prefetch_active ).

    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING ev_hits = DATA(lv_hits) ev_fallbacks = DATA(lv_fallbacks) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_hits ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_fallbacks ).
  ENDMETHOD.

  METHOD prftch_no_pages_is_trivial_hit.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lt_pages   TYPE o2pagelist.

    " an all-controller WAPA - nothing ever needs O2PAGCON content at all.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1' pagetype = 'C' ) INTO TABLE ls_context-page_dirs.
    ls_context-name = 'ZTST'.
    APPEND VALUE #( pagekey = 'PAGE1' ) TO lt_pages.

    zcl_abapgit_ortec_wapa=>try_raw_prefetch(
      EXPORTING
        it_pages   = lt_pages
      CHANGING
        cs_context = ls_context ).

    cl_abap_unit_assert=>assert_true( ls_context-raw_prefetch_active ).
    cl_abap_unit_assert=>assert_initial( ls_context-raw_content ).
  ENDMETHOD.

  METHOD counters_reset_to_zero.
    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING ev_hits = DATA(lv_hits) ev_fallbacks = DATA(lv_fallbacks) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_hits ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_fallbacks ).
  ENDMETHOD.

  METHOD real_context_page_dirs.
    DATA(ls_context) = zcl_abapgit_ortec_wapa=>build_context( iv_name = iv_name it_pages = it_pages ).

    ev_name      = ls_context-name.
    ev_page_dirs = lines( ls_context-page_dirs ).
  ENDMETHOD.

  METHOD read_real_page.
    DATA lt_pages TYPE o2pagelist.
    DATA ls_page  TYPE o2pagattr.
    DATA ls_read  TYPE zcl_abapgit_ortec_wapa=>ty_page.

    ls_page-applname = iv_name.
    ls_page-pagekey  = iv_pagekey.
    APPEND ls_page TO lt_pages.

    DATA(ls_context) = zcl_abapgit_ortec_wapa=>build_context( iv_name = iv_name it_pages = lt_pages ).
    ls_context-raw_prefetch_active = iv_raw_active.

    ls_read = zcl_abapgit_ortec_wapa=>read_page( is_context = ls_context is_page = ls_page io_files = io_files ).

    rs_page-handlers   = lines( ls_read-event_handlers ).
    rs_page-parameters = lines( ls_read-parameters ).
    READ TABLE ls_read-event_handlers INTO DATA(ls_handler) INDEX 1.
    IF sy-subrc = 0.
      rs_page-first_has_source = xsdbool( ls_handler-source IS NOT INITIAL ).
    ENDIF.
  ENDMETHOD.

  METHOD insert_pagcon.
    DATA lt_o2pagcon TYPE STANDARD TABLE OF o2pagcon WITH DEFAULT KEY.
    DATA lt_rows     TYPE ty_raw_row_tt.
    DATA ls_row      TYPE zcl_abapgit_ortec_wapa=>ty_raw_row.

    lt_rows = split_buffer( iv_pagekey = iv_pagekey iv_objtype = iv_objtype iv_buffer = iv_buffer
                            iv_chunk_size = 20 ).
    LOOP AT lt_rows INTO ls_row.
      APPEND VALUE #( relid = 'TR' applname = 'ZTST' pagekey = ls_row-pagekey objtype = ls_row-objtype
                      version = 'A' srtf2 = ls_row-srtf2 clustr = ls_row-clustr clustd = ls_row-clustd )
        TO lt_o2pagcon.
    ENDLOOP.
    gi_environment->insert_test_data( lt_o2pagcon ).
  ENDMETHOD.

  METHOD build_full_page_context.
    rs_context-name = 'ZTST'.
    rs_context-master_language = sy-langu.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1.HTM' pagename = 'page1.htm' pagetype = so2_full_page
                    layoutlangu = sy-langu ) INTO TABLE rs_context-page_dirs.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1.HTM' langu = sy-langu descript = 'Page one' )
      INTO TABLE rs_context-page_texts.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1.HTM' version = 'A' evhandler = so2_ini_evh )
      INTO TABLE rs_context-event_handlers.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1.HTM' version = 'A' evhandler = so2_input_evh )
      INTO TABLE rs_context-event_handlers.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1.HTM' version = 'A' evhandler = 'ZZ_CUSTOM' )
      INTO TABLE rs_context-event_handlers.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1.HTM' version = 'A' compname = 'COUNTER' )
      INTO TABLE rs_context-parameters.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1.HTM' version = 'A' compname = 'ALIASED' aliasname = 'myAlias' )
      INTO TABLE rs_context-parameters.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE1.HTM' compname = 'COUNTER' langu = sy-langu descript = 'Counter' )
      INTO TABLE rs_context-parameter_texts.
  ENDMETHOD.

  METHOD new_files.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    ls_item-obj_type = 'WAPA'.
    ls_item-obj_name = 'ZTST'.
    ro_files = zcl_abapgit_objects_files=>new( ls_item ).
  ENDMETHOD.

  METHOD unexpected_objtype_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_mime iv_buffer = build_page_buffer( ) ).

    TRY.
        zcl_abapgit_ortec_wapa=>assemble_and_decode(
          EXPORTING
            it_keys       = lt_keys
            it_rows       = lt_rows
          IMPORTING
            et_content    = lt_content
            et_evhandler  = lt_evhandler
            et_typesource = lt_typesource ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for an unexpected OBJTYPE' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD zero_clustr_row_is_skipped.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( 'z' ) ).
    " trailing physical row with zero valid bytes contributes nothing
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = lines( lt_rows ) clustr = 0 ) TO lt_rows.

    zcl_abapgit_ortec_wapa=>assemble_and_decode(
      EXPORTING
        it_keys       = lt_keys
        it_rows       = lt_rows
      IMPORTING
        et_content    = lt_content
        et_evhandler  = lt_evhandler
        et_typesource = lt_typesource ).

    READ TABLE lt_content INTO DATA(ls_content) WITH TABLE KEY pagekey = 'PAGE1'.
    READ TABLE ls_content-content INTO DATA(lv_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'z' act = lv_line ).
  ENDMETHOD.

  METHOD total_byte_cap_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lt_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content_tt.
    DATA lt_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler_tt.
    DATA lt_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource_tt.
    DATA lv_chunk      TYPE xstring VALUE '00'.
    DATA lv_len        TYPE i.
    DATA lv_srtf2      TYPE i.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    " 1 MiB per well-formed row; the 21st row pushes the running total
    " beyond the 20 MiB object output cap
    DO 20 TIMES.
      CONCATENATE lv_chunk lv_chunk INTO lv_chunk IN BYTE MODE.
    ENDDO.
    lv_len = xstrlen( lv_chunk ).
    DO 21 TIMES.
      lv_srtf2 = sy-index - 1.
      APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = lv_srtf2 clustr = lv_len clustd = lv_chunk )
        TO lt_rows.
    ENDDO.

    TRY.
        zcl_abapgit_ortec_wapa=>assemble_and_decode(
          EXPORTING
            it_keys       = lt_keys
            it_rows       = lt_rows
          IMPORTING
            et_content    = lt_content
            et_evhandler  = lt_evhandler
            et_typesource = lt_typesource ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for the total byte cap' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*byte cap*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD decode_page_not_requested.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA ls_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA ls_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler.
    DATA ls_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource.
    DATA lv_bytes      TYPE int8.

    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( ) ).

    zcl_abapgit_ortec_wapa=>decode_raw_page(
      EXPORTING
        it_keys           = lt_keys
        iv_pagekey        = 'PAGE1'
      IMPORTING
        es_content        = ls_content
        es_evhandler      = ls_evhandler
        es_typesource     = ls_typesource
        ev_decoded_bytes  = lv_bytes
      CHANGING
        ct_rows           = lt_rows ).

    cl_abap_unit_assert=>assert_initial( ls_content ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_rows ) ).
  ENDMETHOD.

  METHOD decode_all_three_objtypes.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA ls_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA ls_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler.
    DATA ls_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource.
    DATA lv_bytes      TYPE int8.

    INSERT VALUE #( pagekey = 'PAGE1' need_evhndl = abap_true need_types = abap_true ) INTO TABLE lt_keys.
    INSERT VALUE #( pagekey = 'PAGE2' ) INTO TABLE lt_keys.

    " EV < PD < TY: EVHNDL and PAGE are decoded inside the row loop,
    " TYPES after it; PAGE2's rows must stay untouched in CT_ROWS
    APPEND LINES OF split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page
      iv_buffer = build_page_buffer( 'decoded page' ) iv_chunk_size = 16 ) TO lt_rows.
    APPEND LINES OF split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_evhndl
      iv_buffer = build_evhandler_buffer( ) iv_chunk_size = 16 ) TO lt_rows.
    APPEND LINES OF split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_types
      iv_buffer = build_typesource_buffer( ) iv_chunk_size = 16 ) TO lt_rows.
    DATA(lt_page2_rows) = split_buffer( iv_pagekey = 'PAGE2' iv_objtype = so2_objtype_page
      iv_buffer = build_page_buffer( 'other page' ) ).
    APPEND LINES OF lt_page2_rows TO lt_rows.

    zcl_abapgit_ortec_wapa=>decode_raw_page(
      EXPORTING
        it_keys           = lt_keys
        iv_pagekey        = 'PAGE1'
      IMPORTING
        es_content        = ls_content
        es_evhandler      = ls_evhandler
        es_typesource     = ls_typesource
        ev_decoded_bytes  = lv_bytes
      CHANGING
        ct_rows           = lt_rows ).

    READ TABLE ls_content-content INTO DATA(lv_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'decoded page' act = lv_line ).
    READ TABLE ls_evhandler-evhandler INTO DATA(ls_handler) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'ON_INIT' act = ls_handler-name ).
    READ TABLE ls_typesource-typesource INTO DATA(lv_type_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'TYPES: ty_test TYPE i.' act = lv_type_line ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_bytes > 0 ) ).
    cl_abap_unit_assert=>assert_equals( exp = lines( lt_page2_rows ) act = lines( lt_rows ) ).
    LOOP AT lt_rows INTO DATA(ls_row).
      cl_abap_unit_assert=>assert_equals( exp = 'PAGE2' act = ls_row-pagekey ).
    ENDLOOP.
  ENDMETHOD.

  METHOD decode_page_only_defaults.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA ls_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA ls_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler.
    DATA ls_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource.
    DATA lv_bytes      TYPE int8.

    INSERT VALUE #( pagekey = 'PAGE1' need_evhndl = abap_true need_types = abap_true ) INTO TABLE lt_keys.
    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page
                                  iv_buffer = build_page_buffer( 'only page' ) ).

    zcl_abapgit_ortec_wapa=>decode_raw_page(
      EXPORTING
        it_keys           = lt_keys
        iv_pagekey        = 'PAGE1'
      IMPORTING
        es_content        = ls_content
        es_evhandler      = ls_evhandler
        es_typesource     = ls_typesource
        ev_decoded_bytes  = lv_bytes
      CHANGING
        ct_rows           = lt_rows ).

    cl_abap_unit_assert=>assert_equals( exp = 'PAGE1' act = ls_content-pagekey ).
    cl_abap_unit_assert=>assert_equals( exp = 'PAGE1' act = ls_evhandler-pagekey ).
    cl_abap_unit_assert=>assert_initial( ls_evhandler-evhandler ).
    cl_abap_unit_assert=>assert_equals( exp = 'PAGE1' act = ls_typesource-pagekey ).
    cl_abap_unit_assert=>assert_initial( ls_typesource-typesource ).
    cl_abap_unit_assert=>assert_initial( lt_rows ).
  ENDMETHOD.

  METHOD decode_no_rows_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA ls_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA ls_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler.
    DATA ls_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource.
    DATA lv_bytes      TYPE int8.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    TRY.
        zcl_abapgit_ortec_wapa=>decode_raw_page(
          EXPORTING
            it_keys           = lt_keys
            iv_pagekey        = 'PAGE1'
          IMPORTING
            es_content        = ls_content
            es_evhandler      = ls_evhandler
            es_typesource     = ls_typesource
            ev_decoded_bytes  = lv_bytes
          CHANGING
            ct_rows           = lt_rows ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for a page without rows' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD decode_no_content_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA ls_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA ls_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler.
    DATA ls_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource.
    DATA lv_bytes      TYPE int8.

    " EVHNDL rows only (decoded after the loop) - the mandatory PAGE
    " content is missing
    INSERT VALUE #( pagekey = 'PAGE1' need_evhndl = abap_true ) INTO TABLE lt_keys.
    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_evhndl
                                  iv_buffer = build_evhandler_buffer( ) ).

    TRY.
        zcl_abapgit_ortec_wapa=>decode_raw_page(
          EXPORTING
            it_keys           = lt_keys
            iv_pagekey        = 'PAGE1'
          IMPORTING
            es_content        = ls_content
            es_evhandler      = ls_evhandler
            es_typesource     = ls_typesource
            ev_decoded_bytes  = lv_bytes
          CHANGING
            ct_rows           = lt_rows ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for missing PAGE content' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD decode_other_objtype_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA ls_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA ls_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler.
    DATA ls_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource.
    DATA lv_bytes      TYPE int8.

    " only MIME rows - none of the three decoded sub-keys, so no content
    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    DATA(lt_rows) = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_mime
                                  iv_buffer = build_page_buffer( ) ).

    TRY.
        zcl_abapgit_ortec_wapa=>decode_raw_page(
          EXPORTING
            it_keys           = lt_keys
            iv_pagekey        = 'PAGE1'
          IMPORTING
            es_content        = ls_content
            es_evhandler      = ls_evhandler
            es_typesource     = ls_typesource
            ev_decoded_bytes  = lv_bytes
          CHANGING
            ct_rows           = lt_rows ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for missing PAGE content' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD decode_other_objtype_ignored.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA ls_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA ls_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler.
    DATA ls_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource.
    DATA lv_bytes      TYPE int8.

    " rows of another object type ('AA' sorts before 'PD') are consumed
    " inside the loop without being decoded
    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    APPEND LINES OF split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_ts_type_objname
      iv_buffer = build_typesource_buffer( ) ) TO lt_rows.
    APPEND LINES OF split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page
      iv_buffer = build_page_buffer( 'after other' ) ) TO lt_rows.

    zcl_abapgit_ortec_wapa=>decode_raw_page(
      EXPORTING
        it_keys           = lt_keys
        iv_pagekey        = 'PAGE1'
      IMPORTING
        es_content        = ls_content
        es_evhandler      = ls_evhandler
        es_typesource     = ls_typesource
        ev_decoded_bytes  = lv_bytes
      CHANGING
        ct_rows           = lt_rows ).

    READ TABLE ls_content-content INTO DATA(lv_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'after other' act = lv_line ).
    cl_abap_unit_assert=>assert_initial( ls_typesource ).
    cl_abap_unit_assert=>assert_initial( lt_rows ).
  ENDMETHOD.

  METHOD decode_malformed_row_raises.
    DATA lt_keys       TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA ls_content    TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA ls_evhandler  TYPE zcl_abapgit_ortec_wapa=>ty_raw_evhandler.
    DATA ls_typesource TYPE zcl_abapgit_ortec_wapa=>ty_raw_typesource.
    DATA lv_bytes      TYPE int8.
    DATA lt_rows       TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lv_wrong_content TYPE i VALUE 42.
    DATA lv_xml_source    TYPE xstring.
    DATA lv_buffer        TYPE xstring.

    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    " sequence starts at 1 instead of 0
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = 1 clustr = 1 clustd = '41' ) TO lt_rows.

    TRY.
        zcl_abapgit_ortec_wapa=>decode_raw_page(
          EXPORTING
            it_keys           = lt_keys
            iv_pagekey        = 'PAGE1'
          IMPORTING
            es_content        = ls_content
            es_evhandler      = ls_evhandler
            es_typesource     = ls_typesource
            ev_decoded_bytes  = lv_bytes
          CHANGING
            ct_rows           = lt_rows ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for a malformed row' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    " Well-formed rows, but the cluster holds CONTENT with an incompatible
    " type: the IMPORT error must surface as ZCX_ABAPGIT_EXCEPTION, not as a dump
    EXPORT content    = lv_wrong_content
           xml_source = lv_xml_source
           TO DATA BUFFER lv_buffer.
    lt_rows = split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = lv_buffer ).

    TRY.
        zcl_abapgit_ortec_wapa=>decode_raw_page(
          EXPORTING
            it_keys           = lt_keys
            iv_pagekey        = 'PAGE1'
          IMPORTING
            es_content        = ls_content
            es_evhandler      = ls_evhandler
            es_typesource     = ls_typesource
            ev_decoded_bytes  = lv_bytes
          CHANGING
            ct_rows           = lt_rows ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for an incompatible cluster' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_true(
          act = xsdbool( lx_error->previous IS INSTANCE OF cx_sy_import_mismatch_error )
          msg = 'IMPORT mismatch is the previous exception' ).
    ENDTRY.
  ENDMETHOD.

  METHOD manifest_invalid_limits_raise.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lv_admitted TYPE abap_bool.

    TRY.
        zcl_abapgit_ortec_wapa=>read_raw_manifest(
          EXPORTING
            iv_name     = 'ZTST'
            it_keys     = lt_keys
            iv_max_rows = 0
          IMPORTING
            et_manifest = lt_manifest
            ev_admitted = lv_admitted ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for invalid limits' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD manifest_no_keys_admitted.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lv_admitted TYPE abap_bool.

    zcl_abapgit_ortec_wapa=>read_raw_manifest(
      EXPORTING
        iv_name     = 'ZTST'
        it_keys     = lt_keys
      IMPORTING
        et_manifest = lt_manifest
        ev_admitted = lv_admitted ).

    cl_abap_unit_assert=>assert_true( lv_admitted ).
    cl_abap_unit_assert=>assert_initial( lt_manifest ).
    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters( IMPORTING ev_manifest_selects = DATA(lv_selects) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_selects ).
  ENDMETHOD.

  METHOD manifest_row_cap_rejects.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lv_admitted TYPE abap_bool.
    DATA lv_reason   TYPE zcl_abapgit_ortec_wapa=>ty_raw_reject_reason.

    insert_pagcon( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( ) ).
    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    zcl_abapgit_ortec_wapa=>read_raw_manifest(
      EXPORTING
        iv_name          = 'ZTST'
        it_keys          = lt_keys
        iv_max_rows      = 1
      IMPORTING
        et_manifest      = lt_manifest
        ev_admitted      = lv_admitted
        ev_reject_reason = lv_reason ).

    cl_abap_unit_assert=>assert_false( lv_admitted ).
    cl_abap_unit_assert=>assert_equals( exp = 'R' act = lv_reason ).
    cl_abap_unit_assert=>assert_initial( lt_manifest ).
  ENDMETHOD.

  METHOD manifest_byte_cap_rejects.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lv_admitted TYPE abap_bool.
    DATA lv_reason   TYPE zcl_abapgit_ortec_wapa=>ty_raw_reject_reason.

    insert_pagcon( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( ) ).
    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    zcl_abapgit_ortec_wapa=>read_raw_manifest(
      EXPORTING
        iv_name              = 'ZTST'
        it_keys              = lt_keys
        iv_max_payload_bytes = 1
      IMPORTING
        et_manifest          = lt_manifest
        ev_admitted          = lv_admitted
        ev_reject_reason     = lv_reason ).

    cl_abap_unit_assert=>assert_false( lv_admitted ).
    cl_abap_unit_assert=>assert_equals( exp = 'B' act = lv_reason ).
  ENDMETHOD.

  METHOD manifest_srtf2_gap_rejects.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lv_admitted TYPE abap_bool.
    DATA lv_reason   TYPE zcl_abapgit_ortec_wapa=>ty_raw_reject_reason.
    DATA lt_o2pagcon TYPE STANDARD TABLE OF o2pagcon WITH DEFAULT KEY.

    APPEND VALUE #( relid = 'TR' applname = 'ZTST' pagekey = 'PAGE1' objtype = so2_objtype_page version = 'A'
                    srtf2 = 0 clustr = 1 clustd = '41' ) TO lt_o2pagcon.
    APPEND VALUE #( relid = 'TR' applname = 'ZTST' pagekey = 'PAGE1' objtype = so2_objtype_page version = 'A'
                    srtf2 = 2 clustr = 1 clustd = '42' ) TO lt_o2pagcon.
    gi_environment->insert_test_data( lt_o2pagcon ).
    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    zcl_abapgit_ortec_wapa=>read_raw_manifest(
      EXPORTING
        iv_name          = 'ZTST'
        it_keys          = lt_keys
      IMPORTING
        et_manifest      = lt_manifest
        ev_admitted      = lv_admitted
        ev_reject_reason = lv_reason ).

    cl_abap_unit_assert=>assert_false( lv_admitted ).
    cl_abap_unit_assert=>assert_equals( exp = 'A' act = lv_reason ).
  ENDMETHOD.

  METHOD keys_unknown_page_skipped.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lt_pages   TYPE o2pagelist.

    " a page without directory entry is not requested (READ_PAGE raises later)
    ls_context-name = 'ZTST'.
    APPEND VALUE #( pagekey = 'PAGE1' ) TO lt_pages.

    DATA(lt_keys) = zcl_abapgit_ortec_wapa=>build_requested_keys( it_pages = lt_pages is_context = ls_context ).

    cl_abap_unit_assert=>assert_initial( lt_keys ).
  ENDMETHOD.

  METHOD manifest_optional_subkeys.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lv_admitted TYPE abap_bool.
    DATA lv_rows     TYPE i.

    insert_pagcon( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( ) ).
    insert_pagcon( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_evhndl iv_buffer = build_evhandler_buffer( ) ).
    insert_pagcon( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_types iv_buffer = build_typesource_buffer( ) ).
    INSERT VALUE #( pagekey = 'PAGE1' need_evhndl = abap_true need_types = abap_true ) INTO TABLE lt_keys.

    zcl_abapgit_ortec_wapa=>read_raw_manifest(
      EXPORTING
        iv_name     = 'ZTST'
        it_keys     = lt_keys
      IMPORTING
        et_manifest = lt_manifest
        ev_admitted = lv_admitted ).

    cl_abap_unit_assert=>assert_true( lv_admitted ).
    lv_rows = lines( split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page
                                   iv_buffer = build_page_buffer( ) iv_chunk_size = 20 ) )
            + lines( split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_evhndl
                                   iv_buffer = build_evhandler_buffer( ) iv_chunk_size = 20 ) )
            + lines( split_buffer( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_types
                                   iv_buffer = build_typesource_buffer( ) iv_chunk_size = 20 ) ).
    cl_abap_unit_assert=>assert_equals( exp = lv_rows act = lines( lt_manifest ) ).
  ENDMETHOD.

  METHOD rows_empty_manifest_complete.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lt_rows     TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lv_complete TYPE abap_bool.

    zcl_abapgit_ortec_wapa=>read_raw_rows(
      EXPORTING
        iv_name     = 'ZTST'
        it_keys     = lt_keys
        it_manifest = lt_manifest
      IMPORTING
        et_rows     = lt_rows
        ev_complete = lv_complete ).

    cl_abap_unit_assert=>assert_true( lv_complete ).
    cl_abap_unit_assert=>assert_initial( lt_rows ).
  ENDMETHOD.

  METHOD rows_count_mismatch.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lt_rows     TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lv_complete TYPE abap_bool.

    " manifest claims a row that the table does not hold
    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.
    APPEND VALUE #( pagekey = 'PAGE1' objtype = so2_objtype_page srtf2 = 0 clustr = 7 ) TO lt_manifest.

    zcl_abapgit_ortec_wapa=>read_raw_rows(
      EXPORTING
        iv_name     = 'ZTST'
        it_keys     = lt_keys
        it_manifest = lt_manifest
      IMPORTING
        et_rows     = lt_rows
        ev_complete = lv_complete ).

    cl_abap_unit_assert=>assert_false( lv_complete ).
    cl_abap_unit_assert=>assert_initial( lt_rows ).
  ENDMETHOD.

  METHOD rows_verify_mismatch.
    DATA lt_keys     TYPE zcl_abapgit_ortec_wapa=>ty_raw_key_tt.
    DATA lt_manifest TYPE zcl_abapgit_ortec_wapa=>ty_raw_manifest_tt.
    DATA lt_rows     TYPE zcl_abapgit_ortec_wapa=>ty_raw_row_tt.
    DATA lv_admitted TYPE abap_bool.
    DATA lv_complete TYPE abap_bool.

    insert_pagcon( iv_pagekey = 'PAGE1' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( ) ).
    INSERT VALUE #( pagekey = 'PAGE1' ) INTO TABLE lt_keys.

    zcl_abapgit_ortec_wapa=>read_raw_manifest(
      EXPORTING
        iv_name     = 'ZTST'
        it_keys     = lt_keys
      IMPORTING
        et_manifest = lt_manifest
        ev_admitted = lv_admitted ).
    cl_abap_unit_assert=>assert_true( xsdbool( lines( lt_manifest ) > 1 ) ).

    " a stale (shorter) manifest: the payload read matches it row by row,
    " but the verification manifest re-read does not
    DELETE lt_manifest FROM 2.

    zcl_abapgit_ortec_wapa=>read_raw_rows(
      EXPORTING
        iv_name     = 'ZTST'
        it_keys     = lt_keys
        it_manifest = lt_manifest
      IMPORTING
        et_rows     = lt_rows
        ev_complete = lv_complete ).

    cl_abap_unit_assert=>assert_false( lv_complete ).
    cl_abap_unit_assert=>assert_initial( lt_rows ).
    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters( IMPORTING ev_verify_selects = DATA(lv_verify) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_verify ).
  ENDMETHOD.

  METHOD rpr_all_controller_pages.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lt_pages   TYPE o2pagelist.
    DATA lt_info    TYPE zcl_abapgit_ortec_wapa=>ty_pages_tt.

    ls_context-name = 'ZTST'.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'MAIN.DO' pagename = 'main.do' pagetype = so2_controller
                    author = 'SOMEONE' ) INTO TABLE ls_context-page_dirs.
    APPEND VALUE #( pagekey = 'MAIN.DO' ) TO lt_pages.

    zcl_abapgit_ortec_wapa=>raw_prefetch_and_read(
      EXPORTING
        it_pages      = lt_pages
        io_files      = new_files( )
      CHANGING
        cs_context    = ls_context
        ct_pages_info = lt_info ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_info ) ).
    READ TABLE lt_info INTO DATA(ls_info) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'MAIN.DO' act = ls_info-attributes-pagekey ).
    cl_abap_unit_assert=>assert_initial( ls_info-attributes-mimetype ).
    cl_abap_unit_assert=>assert_initial( ls_info-attributes-author ).
  ENDMETHOD.

  METHOD rpr_hit_fills_page_details.
    DATA lt_pages TYPE o2pagelist.
    DATA lt_info  TYPE zcl_abapgit_ortec_wapa=>ty_pages_tt.

    DATA(ls_context) = build_full_page_context( ).
    APPEND VALUE #( pagekey = 'PAGE1.HTM' ) TO lt_pages.
    insert_pagcon( iv_pagekey = 'PAGE1.HTM' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( 'raw page' ) ).
    insert_pagcon( iv_pagekey = 'PAGE1.HTM' iv_objtype = so2_objtype_evhndl
                   iv_buffer = build_evhandler_buffer( iv_name = CONV #( so2_ini_evh ) iv_source = 'init source' ) ).
    insert_pagcon( iv_pagekey = 'PAGE1.HTM' iv_objtype = so2_objtype_types iv_buffer = build_typesource_buffer( ) ).
    DATA(lo_files) = new_files( ).

    zcl_abapgit_ortec_wapa=>raw_prefetch_and_read(
      EXPORTING
        it_pages      = lt_pages
        io_files      = lo_files
      CHANGING
        cs_context    = ls_context
        ct_pages_info = lt_info ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_info ) ).
    READ TABLE lt_info INTO DATA(ls_info) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'Page one' act = ls_info-attributes-descript ).
    cl_abap_unit_assert=>assert_not_initial( ls_info-attributes-mimetype ).

    " standard handlers only; the one with raw source gets it, the other none
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_info-event_handlers ) ).
    LOOP AT ls_info-event_handlers INTO DATA(ls_handler).
      IF ls_handler-evhandler = so2_ini_evh.
        cl_abap_unit_assert=>assert_not_initial( ls_handler-source ).
      ELSE.
        cl_abap_unit_assert=>assert_initial( ls_handler-source ).
      ENDIF.
    ENDLOOP.

    READ TABLE ls_info-types INTO DATA(lv_type_line) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'TYPES: ty_test TYPE i.' act = lv_type_line ).

    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_info-parameters ) ).
    LOOP AT ls_info-parameters INTO DATA(ls_parameter).
      CASE ls_parameter-compname.
        WHEN 'COUNTER'.
          cl_abap_unit_assert=>assert_equals( exp = 'counter' act = ls_parameter-aliasname ).
          cl_abap_unit_assert=>assert_equals( exp = 'Counter' act = ls_parameter-text ).
        WHEN OTHERS.
          cl_abap_unit_assert=>assert_equals( exp = 'myAlias' act = ls_parameter-aliasname ).
      ENDCASE.
    ENDLOOP.

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lo_files->get_files( ) ) ).
    cl_abap_unit_assert=>assert_false( ls_context-raw_prefetch_active ).
  ENDMETHOD.

  METHOD rpr_controller_suffix_fallback.
    DATA lt_pages TYPE o2pagelist.
    DATA lt_info  TYPE zcl_abapgit_ortec_wapa=>ty_pages_tt.

    " a controller page has no requested raw key; reaching it in the
    " decode loop sends the remaining suffix to the reference path
    " (O2PAGELIST is sorted by page key: PAGE1.HTM < ZMAIN.DO)
    DATA(ls_context) = build_full_page_context( ).
    INSERT VALUE #( applname = 'ZTST' pagekey = 'ZMAIN.DO' pagename = 'zmain.do' pagetype = so2_controller )
      INTO TABLE ls_context-page_dirs.
    INSERT VALUE #( pagekey = 'PAGE1.HTM' ) INTO TABLE lt_pages.
    INSERT VALUE #( pagekey = 'ZMAIN.DO' ) INTO TABLE lt_pages.
    insert_pagcon( iv_pagekey = 'PAGE1.HTM' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( ) ).

    zcl_abapgit_ortec_wapa=>raw_prefetch_and_read(
      EXPORTING
        it_pages      = lt_pages
        io_files      = new_files( )
      CHANGING
        cs_context    = ls_context
        ct_pages_info = lt_info ).

    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( lt_info ) ).
    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING
        ev_decode_fallback_pages = DATA(lv_decode_fallback_pages)
        ev_range_fallbacks       = DATA(lv_range_fallbacks)
        ev_reference_pages       = DATA(lv_reference_pages) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_decode_fallback_pages ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_range_fallbacks ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_reference_pages ).
  ENDMETHOD.

  METHOD rpr_rejected_manifest_splits.
    DATA lt_pages TYPE o2pagelist.
    DATA lt_info  TYPE zcl_abapgit_ortec_wapa=>ty_pages_tt.

    " PAGE2 has no content rows -> the whole range is rejected and split;
    " the left half (PAGE1) is served raw, the right half (PAGE2) goes to
    " the reference path, which raises for the missing content
    DATA(ls_context) = build_full_page_context( ).
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE2.HTM' pagename = 'page2.htm' pagetype = so2_view_page )
      INTO TABLE ls_context-page_dirs.
    APPEND VALUE #( pagekey = 'PAGE1.HTM' ) TO lt_pages.
    APPEND VALUE #( pagekey = 'PAGE2.HTM' ) TO lt_pages.
    insert_pagcon( iv_pagekey = 'PAGE1.HTM' iv_objtype = so2_objtype_page iv_buffer = build_page_buffer( ) ).

    TRY.
        zcl_abapgit_ortec_wapa=>raw_prefetch_and_read(
          EXPORTING
            it_pages      = lt_pages
            io_files      = new_files( )
          CHANGING
            cs_context    = ls_context
            ct_pages_info = lt_info ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for PAGE2 without content' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_info ) ).
    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING
        ev_split_events        = DATA(lv_split_events)
        ev_range_fallbacks     = DATA(lv_range_fallbacks)
        ev_max_raw_split_depth = DATA(lv_max_depth) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_split_events ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_range_fallbacks ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_max_depth ).
  ENDMETHOD.

  METHOD rpr_depth_ceiling_reference.
    DATA lt_pages TYPE o2pagelist.
    DATA lt_info  TYPE zcl_abapgit_ortec_wapa=>ty_pages_tt.

    DATA(ls_context) = build_full_page_context( ).
    INSERT VALUE #( applname = 'ZTST' pagekey = 'PAGE2.HTM' pagename = 'page2.htm' pagetype = so2_view_page )
      INTO TABLE ls_context-page_dirs.
    INSERT VALUE #( pagekey = 'PAGE1.HTM' ) INTO TABLE lt_pages.
    INSERT VALUE #( pagekey = 'PAGE2.HTM' ) INTO TABLE lt_pages.

    TRY.
        zcl_abapgit_ortec_wapa=>raw_prefetch_and_read(
          EXPORTING
            it_pages       = lt_pages
            io_files       = new_files( )
            iv_split_depth = 5
          CHANGING
            cs_context     = ls_context
            ct_pages_info  = lt_info ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for PAGE2 without content' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING
        ev_split_events       = DATA(lv_split_events)
        ev_depth_ceiling_hits = DATA(lv_ceiling_hits) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_split_events ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_ceiling_hits ).
  ENDMETHOD.

  METHOD rpr_depth_exceeded_raises.
    DATA lt_pages TYPE o2pagelist.
    DATA lt_info  TYPE zcl_abapgit_ortec_wapa=>ty_pages_tt.

    DATA(ls_context) = build_full_page_context( ).
    APPEND VALUE #( pagekey = 'PAGE1.HTM' ) TO lt_pages.

    TRY.
        zcl_abapgit_ortec_wapa=>raw_prefetch_and_read(
          EXPORTING
            it_pages       = lt_pages
            io_files       = new_files( )
            iv_split_depth = 6
          CHANGING
            cs_context     = ls_context
            ct_pages_info  = lt_info ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for split depth' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( lt_info ).
  ENDMETHOD.

  METHOD serialize_app_without_pages.
    DATA lt_o2appl TYPE STANDARD TABLE OF o2appl WITH DEFAULT KEY.
    DATA ls_item   TYPE zif_abapgit_definitions=>ty_item.

    " application header only (O2APPL double), no pages at all
    APPEND VALUE #( applname = 'ZTST_BEX_WAPA4' version = 'A' ) TO lt_o2appl.
    gi_environment->insert_test_data( lt_o2appl ).
    ls_item-obj_type = 'WAPA'.
    ls_item-obj_name = 'ZTST_BEX_WAPA4'.
    DATA(lo_files) = zcl_abapgit_objects_files=>new( ls_item ).

    zcl_abapgit_ortec_wapa=>serialize(
      is_item        = ls_item
      io_files       = lo_files
      io_xml         = NEW zcl_abapgit_xml_output( )
      io_i18n_params = zcl_abapgit_i18n_params=>new( ) ).

    cl_abap_unit_assert=>assert_initial( lo_files->get_files( ) ).
    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING
        ev_hits      = DATA(lv_hits)
        ev_fallbacks = DATA(lv_fallbacks) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_hits + lv_fallbacks ).
  ENDMETHOD.

  METHOD mimetype_rules.
    DATA ls_attributes TYPE o2pagattr.

    ls_attributes-pagetype = so2_controller.
    ls_attributes-mimetype = 'text/html'.
    zcl_abapgit_ortec_wapa=>adjust_mimetype( CHANGING cs_attributes = ls_attributes ).
    cl_abap_unit_assert=>assert_initial( ls_attributes-mimetype ).

    CLEAR ls_attributes.
    ls_attributes-pagetype = so2_fragment_page.
    ls_attributes-pagekey  = 'FRAGMENT.HTM'.
    zcl_abapgit_ortec_wapa=>adjust_mimetype( CHANGING cs_attributes = ls_attributes ).
    cl_abap_unit_assert=>assert_initial( ls_attributes-mimetype ).

    CLEAR ls_attributes.
    ls_attributes-pagetype = so2_full_page.
    ls_attributes-pagekey  = 'PAGE.HTM'.
    ls_attributes-mimetype = 'text/plain'.
    zcl_abapgit_ortec_wapa=>adjust_mimetype( CHANGING cs_attributes = ls_attributes ).
    cl_abap_unit_assert=>assert_equals( exp = 'text/plain' act = ls_attributes-mimetype ).

    CLEAR ls_attributes.
    ls_attributes-pagetype = so2_full_page.
    ls_attributes-pagekey  = 'PAGE.HTM'.
    zcl_abapgit_ortec_wapa=>adjust_mimetype( CHANGING cs_attributes = ls_attributes ).
    cl_abap_unit_assert=>assert_not_initial( ls_attributes-mimetype ).

    " no file extension - falls back to the O2 default MIME type
    CLEAR ls_attributes.
    ls_attributes-pagetype = so2_full_page.
    ls_attributes-pagekey  = 'NOEXTENSION'.
    zcl_abapgit_ortec_wapa=>adjust_mimetype( CHANGING cs_attributes = ls_attributes ).
    cl_abap_unit_assert=>assert_not_initial( ls_attributes-mimetype ).

    " unknown extension and no key at all - never left without MIME type
    CLEAR ls_attributes.
    ls_attributes-pagetype = so2_full_page.
    ls_attributes-pagekey  = 'FILE.ZZQ9X'.
    zcl_abapgit_ortec_wapa=>adjust_mimetype( CHANGING cs_attributes = ls_attributes ).
    cl_abap_unit_assert=>assert_not_initial( ls_attributes-mimetype ).

    CLEAR ls_attributes.
    ls_attributes-pagetype = so2_view_page.
    zcl_abapgit_ortec_wapa=>adjust_mimetype( CHANGING cs_attributes = ls_attributes ).
    cl_abap_unit_assert=>assert_not_initial( ls_attributes-mimetype ).
  ENDMETHOD.

  METHOD clear_attributes_clears_admin.
    DATA ls_attributes TYPE o2pagattr.

    ls_attributes-pagekey   = 'PAGE.HTM'.
    ls_attributes-author    = 'AUTHOR'.
    ls_attributes-changedby = 'CHANGER'.
    ls_attributes-createdon = sy-datum.
    ls_attributes-devclass  = '$TMP'.

    zcl_abapgit_ortec_wapa=>clear_page_attributes( CHANGING cs_attributes = ls_attributes ).

    cl_abap_unit_assert=>assert_equals( exp = 'PAGE.HTM' act = ls_attributes-pagekey ).
    cl_abap_unit_assert=>assert_initial( ls_attributes-author ).
    cl_abap_unit_assert=>assert_initial( ls_attributes-changedby ).
    cl_abap_unit_assert=>assert_initial( ls_attributes-createdon ).
    cl_abap_unit_assert=>assert_initial( ls_attributes-devclass ).
  ENDMETHOD.

  METHOD page_description_fallback.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lv_other   TYPE langu.

    lv_other = COND #( WHEN sy-langu = 'E' THEN 'D' ELSE 'E' ).
    ls_context-name = 'ZTST'.
    ls_context-master_language = lv_other.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'P1' langu = sy-langu descript = 'logon' ) INTO TABLE ls_context-page_texts.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'P2' langu = lv_other descript = 'master' ) INTO TABLE ls_context-page_texts.

    cl_abap_unit_assert=>assert_equals(
      exp = 'logon'
      act = zcl_abapgit_ortec_wapa=>get_page_description( is_context = ls_context iv_pagekey = 'P1' ) ).
    cl_abap_unit_assert=>assert_equals(
      exp = 'master'
      act = zcl_abapgit_ortec_wapa=>get_page_description( is_context = ls_context iv_pagekey = 'P2' ) ).
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_wapa=>get_page_description( is_context = ls_context iv_pagekey = 'P3' ) ).
  ENDMETHOD.

  METHOD param_description_fallback.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA lv_other   TYPE langu.

    lv_other = COND #( WHEN sy-langu = 'E' THEN 'D' ELSE 'E' ).
    ls_context-name = 'ZTST'.
    ls_context-master_language = lv_other.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'P1' compname = 'A' langu = sy-langu descript = 'logon' )
      INTO TABLE ls_context-parameter_texts.
    INSERT VALUE #( applname = 'ZTST' pagekey = 'P1' compname = 'B' langu = lv_other descript = 'master' )
      INTO TABLE ls_context-parameter_texts.

    cl_abap_unit_assert=>assert_equals(
      exp = 'logon'
      act = zcl_abapgit_ortec_wapa=>get_parameter_description(
              is_context = ls_context iv_pagekey = 'P1' iv_compname = 'A' iv_language = sy-langu ) ).
    cl_abap_unit_assert=>assert_equals(
      exp = 'master'
      act = zcl_abapgit_ortec_wapa=>get_parameter_description(
              is_context = ls_context iv_pagekey = 'P1' iv_compname = 'B' iv_language = sy-langu ) ).
    " requested language IS the master language - no second lookup
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_wapa=>get_parameter_description(
        is_context = ls_context iv_pagekey = 'P1' iv_compname = 'A' iv_language = lv_other ) ).
  ENDMETHOD.

  METHOD full_details_skip_non_full.
    DATA ls_page TYPE zcl_abapgit_ortec_wapa=>ty_page.

    DATA(ls_context) = build_full_page_context( ).
    ls_page-attributes-pagekey  = 'PAGE1.HTM'.
    ls_page-attributes-pagetype = so2_view_page.

    zcl_abapgit_ortec_wapa=>add_full_page_details( EXPORTING is_context = ls_context CHANGING cs_page = ls_page ).

    cl_abap_unit_assert=>assert_initial( ls_page-event_handlers ).
    cl_abap_unit_assert=>assert_initial( ls_page-types ).
  ENDMETHOD.

  METHOD full_details_raw_miss_db.
    DATA ls_page TYPE zcl_abapgit_ortec_wapa=>ty_page.

    " raw prefetch active but without entries for this page - the
    " per-key IMPORT path is used and finds nothing for a test name
    DATA(ls_context) = build_full_page_context( ).
    ls_context-raw_prefetch_active = abap_true.
    ls_page-attributes-pagekey  = 'PAGE1.HTM'.
    ls_page-attributes-pagetype = so2_full_page.

    zcl_abapgit_ortec_wapa=>add_full_page_details( EXPORTING is_context = ls_context CHANGING cs_page = ls_page ).

    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_page-event_handlers ) ).
    LOOP AT ls_page-event_handlers INTO DATA(ls_handler).
      cl_abap_unit_assert=>assert_initial( ls_handler-source ).
    ENDLOOP.
    cl_abap_unit_assert=>assert_initial( ls_page-types ).
  ENDMETHOD.

  METHOD content_file_layout_default.
    DATA ls_context TYPE zcl_abapgit_ortec_wapa=>ty_context.
    DATA ls_page    TYPE zcl_abapgit_ortec_wapa=>ty_page.
    DATA ls_raw     TYPE zcl_abapgit_ortec_wapa=>ty_raw_content.
    DATA lv_prefix  TYPE xstring.

    ls_context-name = 'ZTST'.
    ls_context-master_language = sy-langu.
    ls_context-raw_prefetch_active = abap_true.
    ls_raw-pagekey = 'NAV/PAGE.HTM'.
    APPEND 'abc' TO ls_raw-content.
    INSERT ls_raw INTO TABLE ls_context-raw_content.

    ls_page-attributes-pagekey   = 'NAV/PAGE.HTM'.
    ls_page-attributes-pagename  = 'nav/page.htm'.
    ls_page-attributes-langu     = sy-langu.
    ls_page-attributes-implclass = 'ZCL_SOME_IMPL'.
    DATA(lo_files) = new_files( ).

    zcl_abapgit_ortec_wapa=>add_page_content_file(
      EXPORTING
        is_context = ls_context
        io_files   = lo_files
      CHANGING
        cs_page    = ls_page ).

    DATA(lt_files) = lo_files->get_files( ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_files ) ).
    READ TABLE lt_files INTO DATA(ls_file) INDEX 1.
    " page lines are concatenated RESPECTING BLANKS - only the prefix is fixed
    lv_prefix = ls_file-data(3).
    cl_abap_unit_assert=>assert_equals( exp = CONV xstring( '616263' ) act = lv_prefix ).
    cl_abap_unit_assert=>assert_char_cp( act = ls_file-filename exp = '*nav_-page*' ).
    cl_abap_unit_assert=>assert_initial( ls_page-attributes-implclass ).
  ENDMETHOD.

ENDCLASS.


"! Read-only tests against real, SAP-delivered BSP test applications
"! (IT00, IT01, IT05 - SAP's own BSP test/demo applications). No O2*
"! doubles here: SERIALIZE and the per-key reference path
"! use CL_O2_API_* and IMPORT ... FROM DATABASE, which cannot be doubled.
CLASS ltcl_wapa_real DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    METHODS setup.

    METHODS serialize_app
      IMPORTING
        !iv_name        TYPE csequence
      RETURNING
        VALUE(ro_files) TYPE REF TO zcl_abapgit_objects_files
      RAISING
        zcx_abapgit_exception.

    METHODS serialize_full_pages FOR TESTING RAISING cx_static_check.
    METHODS serialize_with_controllers FOR TESTING RAISING cx_static_check.
    METHODS serialize_missing_app FOR TESTING RAISING cx_static_check.
    METHODS build_context_without_pages FOR TESTING RAISING cx_static_check.
    METHODS reference_page_full_details FOR TESTING RAISING cx_static_check.
    METHODS reference_page_with_otr FOR TESTING RAISING cx_static_check.
    METHODS raw_miss_uses_reference FOR TESTING RAISING cx_static_check.
    METHODS read_unknown_page_raises FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_wapa_real IMPLEMENTATION.

  METHOD setup.
    zcl_abapgit_ortec_wapa=>reset_raw_prefetch_counters( ).
  ENDMETHOD.

  METHOD serialize_app.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    ls_item-obj_type = 'WAPA'.
    ls_item-obj_name = iv_name.
    ro_files = zcl_abapgit_objects_files=>new( ls_item ).

    zcl_abapgit_ortec_wapa=>serialize(
      is_item        = ls_item
      io_files       = ro_files
      io_xml         = NEW zcl_abapgit_xml_output( )
      io_i18n_params = zcl_abapgit_i18n_params=>new( ) ).
  ENDMETHOD.

  METHOD serialize_full_pages.
    " IT01: five full pages, two with an event handler and a parameter
    DATA(lo_files) = serialize_app( 'IT01' ).

    cl_abap_unit_assert=>assert_equals( exp = 5 act = lines( lo_files->get_files( ) ) ).
    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING
        ev_hits      = DATA(lv_hits)
        ev_fallbacks = DATA(lv_fallbacks) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_hits + lv_fallbacks ).
  ENDMETHOD.

  METHOD serialize_with_controllers.
    " IT05: controller, view and full pages; controllers write no file
    DATA(lo_files) = serialize_app( 'IT05' ).

    cl_abap_unit_assert=>assert_equals( exp = 9 act = lines( lo_files->get_files( ) ) ).
    zcl_abapgit_ortec_wapa=>get_raw_prefetch_counters(
      IMPORTING
        ev_hits      = DATA(lv_hits)
        ev_fallbacks = DATA(lv_fallbacks) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lv_hits + lv_fallbacks ).
  ENDMETHOD.

  METHOD serialize_missing_app.
    DATA(lo_files) = serialize_app( 'ZZ_NO_SUCH_WAPA_ORTEC' ).

    cl_abap_unit_assert=>assert_initial( lo_files->get_files( ) ).
  ENDMETHOD.

  METHOD build_context_without_pages.
    DATA lt_pages TYPE o2pagelist.

    ltcl_wapa=>real_context_page_dirs(
      EXPORTING
        iv_name      = 'IT01'
        it_pages     = lt_pages
      IMPORTING
        ev_name      = DATA(lv_name)
        ev_page_dirs = DATA(lv_page_dirs) ).

    cl_abap_unit_assert=>assert_equals( exp = 'IT01' act = lv_name ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_page_dirs ).
  ENDMETHOD.

  METHOD reference_page_full_details.
    DATA(lo_files) = zcl_abapgit_objects_files=>new( VALUE #( obj_type = 'WAPA' obj_name = 'IT01' ) ).

    DATA(ls_page) = ltcl_wapa=>read_real_page( iv_name = 'IT01' iv_pagekey = 'SPFLI_A.HTML' io_files = lo_files ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = ls_page-handlers ).
    cl_abap_unit_assert=>assert_true( ls_page-first_has_source ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = ls_page-parameters ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lo_files->get_files( ) ) ).
  ENDMETHOD.

  METHOD reference_page_with_otr.
    DATA(lo_files) = zcl_abapgit_objects_files=>new( VALUE #( obj_type = 'WAPA' obj_name = 'IT00' ) ).

    ltcl_wapa=>read_real_page( iv_name = 'IT00' iv_pagekey = 'BASIC_OTR_ABAP.HTM' io_files = lo_files ).

    DATA(lt_files) = lo_files->get_files( ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_files ) ).
    READ TABLE lt_files INTO DATA(ls_file) INDEX 1.
    cl_abap_unit_assert=>assert_not_initial( ls_file-data ).
  ENDMETHOD.

  METHOD raw_miss_uses_reference.
    " raw prefetch flagged active but empty maps - every sub-key falls
    " back to the per-key IMPORT path
    DATA(lo_files) = zcl_abapgit_objects_files=>new( VALUE #( obj_type = 'WAPA' obj_name = 'IT01' ) ).

    DATA(ls_page) = ltcl_wapa=>read_real_page( iv_name = 'IT01' iv_pagekey = 'SPFLI_A.HTML' iv_raw_active = abap_true
                                               io_files = lo_files ).

    cl_abap_unit_assert=>assert_true( ls_page-first_has_source ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lo_files->get_files( ) ) ).
  ENDMETHOD.

  METHOD read_unknown_page_raises.
    DATA lo_files TYPE REF TO zcl_abapgit_objects_files.

    lo_files = zcl_abapgit_objects_files=>new( VALUE #( obj_type = 'WAPA' obj_name = 'IT01' ) ).
    TRY.
        ltcl_wapa=>read_real_page( iv_name = 'IT01' iv_pagekey = 'ZZ_NO_SUCH_PAGE.HTM' io_files = lo_files ).
        cl_abap_unit_assert=>fail( 'expected ZCX_ABAPGIT_EXCEPTION for an unknown page' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

ENDCLASS.
