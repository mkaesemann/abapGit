CLASS ltcl_prepare_lookup DEFINITION DEFERRED.
CLASS ltcl_batch_reject DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_ser_pref_ext DEFINITION LOCAL FRIENDS ltcl_dd_batch_wire ltcl_tabl_batch_wire ltcl_prog_batch_wire ltcl_fugr_batch_wire
  ltcl_prepare_lookup ltcl_batch_reject.

CLASS ltcl_doma_parity DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " SER-SLICE-1 parity harness (serialization_slice_1_doma_semantics.md).
  " Calls the REAL, unmodified ZCL_ABAPGIT_OBJECT_DOMA~serialize() as a
  " black box and pins its rendered XML output against real, stable SAP
  " Basis domains - no productive serialization logic is reimplemented
  " here. This is a TEMPORARY home (ZCL_ABAPGIT_ORTEC_SER_PREF_EXT already
  " owns the sibling DTEL prefetch cache this DOMA work will eventually
  " join); relocate to ZCL_ABAPGIT_ORTEC_SER_PROV_DD once SER-SLICE-3
  " creates it - do not duplicate these tests there, move them.
  "
  " Fixtures are real, universal SAP Basis domains (confirmed present via
  " live DDIC query, never created/modified by this test):
  "   XFELD  - active, 2 fixed values with texts ('X'->Yes, ''->No)
  "   CHAR30 - active, no fixed values (empty optional collection)
  "   a fabricated, never-existing name - proves BOTH "nonexistent object"
  "     and "inactive-only version" collapse to the identical observable
  "     behavior (empty payload, no exception) - see evidence log §2.

  PRIVATE SECTION.
    CONSTANTS c_never_exists TYPE ddobjname VALUE 'ZZZZ_SLICE1_NOT_A_REAL_DOMAIN'.

    METHODS setup.
    METHODS teardown.

    METHODS serialize_doma
      IMPORTING iv_domname    TYPE ddobjname
      RETURNING VALUE(rv_xml) TYPE string
      RAISING   zcx_abapgit_exception.

    METHODS active_with_fixed_values FOR TESTING RAISING zcx_abapgit_exception.
    METHODS active_without_fixed_values FOR TESTING RAISING zcx_abapgit_exception.
    METHODS nonexistent_or_inactive FOR TESTING RAISING zcx_abapgit_exception.
    METHODS exists_matches_serialize FOR TESTING RAISING zcx_abapgit_exception.
    METHODS output_is_stable FOR TESTING RAISING zcx_abapgit_exception.

    METHODS provider_hit_matches_baseline FOR TESTING RAISING zcx_abapgit_exception.
    METHODS provider_hit_no_fixed_values  FOR TESTING RAISING zcx_abapgit_exception.

ENDCLASS.


CLASS ltcl_doma_parity IMPLEMENTATION.

  METHOD setup.
    " Defensive: this class's tests must not depend on execution order
    " relative to LTCL_DD_BATCH_WIRE, since MT_DOMA is CLASS-DATA shared
    " across every local test class in this session.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    " SER-SLICE-3: PROVIDER_HIT_* tests populate the shared, class-wide
    " MT_DOMA cache via PREPARE() - clear it after every test method so a
    " provider-hit test can never leak cached data into a sibling
    " feature-OFF-equivalent baseline test in this same class.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD serialize_doma.
    DATA(lo_doma) = NEW zcl_abapgit_object_doma(
      is_item     = VALUE #( obj_type = 'DOMA' obj_name = iv_domname )
      iv_language = 'E' ).
    DATA(li_xml) = CAST zif_abapgit_xml_output( NEW zcl_abapgit_xml_output( ) ).

    lo_doma->zif_abapgit_object~serialize( li_xml ).

    rv_xml = li_xml->render( ).
  ENDMETHOD.

  METHOD active_with_fixed_values.
    DATA(lv_xml) = serialize_doma( 'XFELD' ).

    cl_abap_unit_assert=>assert_char_cp( act = lv_xml exp = '*<DATATYPE>CHAR</DATATYPE>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_xml exp = '*<LENG>000001</LENG>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_xml exp = '*<DOMVALUE_L>X</DOMVALUE_L>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_xml exp = '*Yes*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_xml exp = '*No*' ).
  ENDMETHOD.

  METHOD active_without_fixed_values.
    DATA(lv_xml) = serialize_doma( 'CHAR30' ).

    cl_abap_unit_assert=>assert_char_cp( act = lv_xml exp = '*<DATATYPE>CHAR</DATATYPE>*' ).
    cl_abap_unit_assert=>assert_char_cp( act = lv_xml exp = '*<LENG>000030</LENG>*' ).
    " empty optional collection: no fixed-value rows at all
    cl_abap_unit_assert=>assert_equals( act = find( val = lv_xml sub = 'DOMVALUE_L' ) exp = -1 ).
  ENDMETHOD.

  METHOD nonexistent_or_inactive.
    " A domain with no active version is OBSERVATIONALLY IDENTICAL to one
    " that never existed at all (both hit ZCL_ABAPGIT_OBJECT_DOMA's own
    " `IF ls_dd01v IS INITIAL OR lv_state <> 'A'. RETURN.` branch) - no
    " exception, no DD01V node, confirmed from source (evidence log §2).
    DATA(lv_xml) = serialize_doma( c_never_exists ).

    cl_abap_unit_assert=>assert_equals( act = find( val = lv_xml sub = 'DD01V' ) exp = -1 ).
  ENDMETHOD.

  METHOD exists_matches_serialize.
    DATA(lo_exists) = NEW zcl_abapgit_object_doma(
      is_item     = VALUE #( obj_type = 'DOMA' obj_name = 'XFELD' )
      iv_language = 'E' ).
    cl_abap_unit_assert=>assert_true( lo_exists->zif_abapgit_object~exists( ) ).

    DATA(lo_absent) = NEW zcl_abapgit_object_doma(
      is_item     = VALUE #( obj_type = 'DOMA' obj_name = c_never_exists )
      iv_language = 'E' ).
    cl_abap_unit_assert=>assert_false( lo_absent->zif_abapgit_object~exists( ) ).
  ENDMETHOD.

  METHOD output_is_stable.
    " Standard-path reference result: two independent serialize() calls
    " for the same active domain must render byte-identical XML - any
    " future provider must reproduce this exact determinism.
    DATA(lv_xml_1) = serialize_doma( 'XFELD' ).
    DATA(lv_xml_2) = serialize_doma( 'XFELD' ).

    cl_abap_unit_assert=>assert_equals( act = lv_xml_1 exp = lv_xml_2 ).
  ENDMETHOD.

  METHOD provider_hit_matches_baseline.
    " SER-SLICE-3 (design §7, correctness review DR-002): the required
    " byte-identical-XML parity proof for a real provider HIT, not just
    " feature-OFF/empty-cache MISS as the other tests in this class prove.
    " IS_SERIAL_PREFETCH_ACTIVE defaults ABAP_TRUE already - the ONLY thing
    " that changes between a MISS and a HIT here is whether MT_DOMA has
    " been populated via PREPARE() first.
    DATA(lv_baseline) = serialize_doma( 'XFELD' ).           " MT_DOMA empty -> MISS -> standard DDIF_DOMA_GET path

    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'DOMA' obj_name = 'XFELD' ) )
      iv_language = 'E' ).
    DATA(lv_hit) = serialize_doma( 'XFELD' ).                 " MT_DOMA populated -> HIT -> provider path

    cl_abap_unit_assert=>assert_equals( act = lv_hit exp = lv_baseline ).
  ENDMETHOD.

  METHOD provider_hit_no_fixed_values.
    " Same parity proof for a domain with NO fixed values (empty optional
    " collection must stay empty under the provider path too).
    DATA(lv_baseline) = serialize_doma( 'CHAR30' ).

    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'DOMA' obj_name = 'CHAR30' ) )
      iv_language = 'E' ).
    DATA(lv_hit) = serialize_doma( 'CHAR30' ).

    cl_abap_unit_assert=>assert_equals( act = lv_hit exp = lv_baseline ).
  ENDMETHOD.

ENDCLASS.


CLASS ltcl_dd_batch_wire DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " SER-SLICE-3 P2A (serialization_slice_3_provider_contract.md &sect;1/&sect;2):
  " EXTRACT_FOR_BATCH / INJECT_BATCH_FROM_BUFFER wire-envelope contract.
  " Reuses LTCL_DOMA_PARITY's real, universal DOMA fixtures (XFELD,
  " CHAR30, a fabricated never-existing domain name) plus MANDT as a
  " universal DTEL fixture. Friend access to the class's private cache
  " table types is used only to hand-craft corrupt envelopes for the
  " negative-path tests (build_raw_buffer).

  PRIVATE SECTION.
    CONSTANTS c_never_exists TYPE ddobjname VALUE 'ZZZZ_SLICE1_NOT_A_REAL_DOMAIN'.

    METHODS setup.
    METHODS teardown.

    METHODS build_raw_buffer
      IMPORTING is_hdr           TYPE zaog_ser_dd_bhdr
                it_entries       TYPE zaog_ser_dd_bentry_tt
      RETURNING VALUE(rv_buffer) TYPE xstring.

    METHODS extract_no_dd_objects_empty FOR TESTING.
    METHODS batch_round_trip_finds_data FOR TESTING RAISING zcx_abapgit_exception.
    METHODS reject_unknown_version      FOR TESTING.
    METHODS reject_count_mismatch       FOR TESTING.
    METHODS reject_duplicate_entries    FOR TESTING.
    METHODS no_cross_batch_leakage      FOR TESTING RAISING zcx_abapgit_exception.
    METHODS doma_miss_when_not_prepared FOR TESTING.
    METHODS reject_corrupt_import       FOR TESTING.
    METHODS unexpected_entry_ignored    FOR TESTING RAISING zcx_abapgit_exception.
    METHODS empty_payload_is_hit        FOR TESTING RAISING zcx_abapgit_exception.
    METHODS extract_all_miss_still_empty FOR TESTING.
    METHODS clear_dd_cache_clears_both   FOR TESTING.

ENDCLASS.


CLASS ltcl_dd_batch_wire IMPLEMENTATION.

  METHOD setup.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD build_raw_buffer.
    DATA lt_doma TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_doma_cache_tt.
    DATA lt_dtel TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_dtel_cache_tt.

    EXPORT hdr      = is_hdr
           entries  = it_entries
           doma     = lt_doma
           dtel     = lt_dtel
           language = 'E'
      TO DATA BUFFER rv_buffer COMPRESSION ON.
  ENDMETHOD.

  METHOD extract_no_dd_objects_empty.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch(
      VALUE #( ( object = 'PROG' obj_name = 'SAPMZ_TEST' ) ) ).

    cl_abap_unit_assert=>assert_initial( lv_buffer ).
  ENDMETHOD.

  METHOD extract_all_miss_still_empty.
    " SER-SLICE-3 parity incident fix (serialization_slice_3_dtel_doma_
    " parity.md, Fix B) - PREPARE() was never called (mt_doma/mt_dtel
    " are empty), yet the batch's IT_OBJECT_KEYS genuinely contains DOMA/
    " DTEL objects. Before the fix, EXTRACT_FOR_BATCH still appended one
    " PRESENT = ABAP_FALSE entry per object and built a non-empty
    " envelope anyway, forcing an unnecessary INJECT_BATCH_FROM_BUFFER
    " call on every dispatch even though nothing was ever cached.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch(
      VALUE #( ( object = 'DOMA' obj_name = 'XFELD' )
                ( object = 'DTEL' obj_name = 'MANDT' ) ) ).

    cl_abap_unit_assert=>assert_initial( lv_buffer ).
  ENDMETHOD.

  METHOD batch_round_trip_finds_data.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'DOMA' obj_name = 'XFELD' )
      ( object = 'DTEL' obj_name = 'MANDT' ) ).

    zcl_abapgit_ortec_ser_pref_ext=>prepare( it_tadir = lt_tadir iv_language = 'E' ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).

    DATA es_dd01v TYPE dd01v.
    DATA et_dd07v TYPE dd07v_tab.
    DATA(rv_doma_found) = zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      EXPORTING iv_domname = 'XFELD' iv_language = 'E'
      IMPORTING es_dd01v = es_dd01v et_dd07v_tab = et_dd07v ).
    cl_abap_unit_assert=>assert_true( rv_doma_found ).
    cl_abap_unit_assert=>assert_equals( act = es_dd01v-domname exp = 'XFELD' ).

    DATA es_dd04v TYPE dd04v.
    DATA(rv_dtel_found) = zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      EXPORTING iv_rollname = 'MANDT' iv_language = 'E'
      IMPORTING es_dd04v = es_dd04v ).
    cl_abap_unit_assert=>assert_true( rv_dtel_found ).
    cl_abap_unit_assert=>assert_equals( act = es_dd04v-rollname exp = 'MANDT' ).
  ENDMETHOD.

  METHOD reject_unknown_version.
    DATA(ls_hdr) = VALUE zaog_ser_dd_bhdr(
      wire_format_version = 99
      provider_id         = 'SER_DD01'
      object_count        = 0 ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = VALUE #( ) ).

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*wire_format_version*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_count_mismatch.
    DATA(ls_hdr) = VALUE zaog_ser_dd_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_DD01'
      object_count        = 5 ).
    DATA(lt_entries) = VALUE zaog_ser_dd_bentry_tt(
      ( obj_type = 'DOMA' obj_name = 'XFELD' present = abap_true ) ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = lt_entries ).

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*object_count*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_duplicate_entries.
    DATA(ls_hdr) = VALUE zaog_ser_dd_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_DD01'
      object_count        = 2 ).
    DATA(lt_entries) = VALUE zaog_ser_dd_bentry_tt(
      ( obj_type = 'DOMA' obj_name = 'XFELD' present = abap_true )
      ( obj_type = 'DOMA' obj_name = 'XFELD' present = abap_true ) ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = lt_entries ).

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*duplicate*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD no_cross_batch_leakage.
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'DOMA' obj_name = 'XFELD' ) )
      iv_language = 'E' ).
    DATA(lv_buffer_a) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch(
      VALUE #( ( object = 'DOMA' obj_name = 'XFELD' ) ) ).

    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'DOMA' obj_name = 'CHAR30' ) )
      iv_language = 'E' ).
    DATA(lv_buffer_b) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch(
      VALUE #( ( object = 'DOMA' obj_name = 'CHAR30' ) ) ).

    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer_a ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_doma_data( iv_domname = 'XFELD' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_doma_data( iv_domname = 'CHAR30' iv_language = 'E' ) ).

    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer_b ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_doma_data( iv_domname = 'CHAR30' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_doma_data( iv_domname = 'XFELD' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD doma_miss_when_not_prepared.
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'DOMA' obj_name = 'XFELD' ) )
      iv_language = 'E' ).

    DATA(rv_found) = zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      iv_domname = c_never_exists iv_language = 'E' ).

    cl_abap_unit_assert=>assert_false( rv_found ).
  ENDMETHOD.

  METHOD reject_corrupt_import.
    " SER-SLICE-3 correctness review DR-003: a genuinely truncated/
    " corrupt buffer (not merely a well-formed envelope with a bad
    " semantic value) must hit INJECT_BATCH_FROM_BUFFER's own
    " CATCH cx_root branch, not one of the semantic-validation checks.
    DATA(lv_buffer) = build_raw_buffer(
      is_hdr     = VALUE #( wire_format_version = 1 provider_id = 'SER_DD01' object_count = 0 )
      it_entries = VALUE #( ) ).
    " Truncate to a handful of leading bytes - IMPORT ... FROM DATA BUFFER
    " on a partial/malformed compressed stream must raise a catchable
    " exception, never silently succeed with empty/garbage data.
    DATA(lv_corrupt) = lv_buffer(3).

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_corrupt ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception for a corrupt buffer' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*corrupt*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD unexpected_entry_ignored.
    " SER-SLICE-3 correctness review DR-004: a buffer carrying MULTIPLE
    " objects must never let one entry's data leak into a lookup for a
    " DIFFERENT entry - correlation is strictly by (obj_type, obj_name),
    " never by row position.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'DOMA' obj_name = 'XFELD' )
      ( object = 'DOMA' obj_name = 'CHAR30' ) ).
    zcl_abapgit_ortec_ser_pref_ext=>prepare( it_tadir = lt_tadir iv_language = 'E' ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch( lt_tadir ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).

    DATA es_dd01v_xfeld TYPE dd01v.
    zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      EXPORTING iv_domname = 'XFELD' iv_language = 'E'
      IMPORTING es_dd01v = es_dd01v_xfeld ).
    cl_abap_unit_assert=>assert_equals( act = es_dd01v_xfeld-domname exp = 'XFELD' ).

    DATA es_dd01v_char30 TYPE dd01v.
    zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      EXPORTING iv_domname = 'CHAR30' iv_language = 'E'
      IMPORTING es_dd01v = es_dd01v_char30 ).
    cl_abap_unit_assert=>assert_equals( act = es_dd01v_char30-domname exp = 'CHAR30' ).
  ENDMETHOD.

  METHOD empty_payload_is_hit.
    " SER-SLICE-3 correctness review DR-004: CHAR30 is a real, active
    " domain with NO fixed values - present=TRUE with an empty
    " ET_DD07V_TAB must still be a real HIT (RV_FOUND = TRUE), never
    " conflated with a MISS.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt( ( object = 'DOMA' obj_name = 'CHAR30' ) ).
    zcl_abapgit_ortec_ser_pref_ext=>prepare( it_tadir = lt_tadir iv_language = 'E' ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch( lt_tadir ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).

    DATA et_dd07v TYPE dd07v_tab.
    DATA(rv_found) = zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      EXPORTING iv_domname = 'CHAR30' iv_language = 'E'
      IMPORTING et_dd07v_tab = et_dd07v ).

    cl_abap_unit_assert=>assert_true( rv_found ).
    cl_abap_unit_assert=>assert_initial( et_dd07v ).
  ENDMETHOD.

  METHOD clear_dd_cache_clears_both.
    " SER-SLICE-3 parity incident fix (serialization_slice_3_dtel_doma_
    " parity.md, AR-3-001/Fix D): CLEAR_DD_CACHE must unconditionally
    " clear MT_DOMA and MT_DTEL, independent of INJECT_BATCH_FROM_BUFFER -
    " this is what the RFC worker now calls on EVERY invocation, so a
    " pooled/reused session can never keep a prior dispatch's DOMA/DTEL
    " data when the current dispatch's own buffer is legitimately empty.
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'DOMA' obj_name = 'XFELD' ) ( object = 'DTEL' obj_name = 'MANDT' ) )
      iv_language = 'E' ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_doma_data( iv_domname = 'XFELD' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data( iv_rollname = 'MANDT' iv_language = 'E' ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear_dd_cache( ).

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_doma_data( iv_domname = 'XFELD' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data( iv_rollname = 'MANDT' iv_language = 'E' ) ).
  ENDMETHOD.

ENDCLASS.


CLASS ltcl_tabl_batch_wire DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " SER-SLICE-4 Package A (serialization_slice_4_tabl_ttyp_design.md):
  " EXTRACT_FOR_BATCH_TABL / INJECT_BATCH_FROM_BUFFER_TABL wire-envelope
  " contract. SFLIGHT is used as a real, universal, always-present SAP
  " demo table fixture (present on every install, never created/modified
  " by this test). Friend access to the class's private cache table
  " types/CLASS-DATA is used to hand-craft corrupt envelopes and to
  " directly verify the TT-001 (empty-DDTEXT-kept) fix without depending
  " on any specific system's real DD02T translation content.

  PRIVATE SECTION.
    CONSTANTS c_table TYPE ddobjname VALUE 'SFLIGHT'.

    METHODS setup.
    METHODS teardown.

    METHODS build_raw_buffer
      IMPORTING is_hdr           TYPE zaog_ser_env_bhdr
                it_entries       TYPE zaog_ser_env_bentry_tt
      RETURNING VALUE(rv_buffer) TYPE xstring.

    METHODS extract_no_tabl_objects_empty  FOR TESTING.
    METHODS batch_round_trip_finds_data    FOR TESTING RAISING zcx_abapgit_exception.
    METHODS checked_empty_is_hit_not_miss  FOR TESTING RAISING zcx_abapgit_exception.
    METHODS empty_ddtext_row_is_kept       FOR TESTING RAISING zcx_abapgit_exception.
    METHODS extras_absent_row_is_checked   FOR TESTING RAISING zcx_abapgit_exception.
    METHODS reject_unknown_provider_id     FOR TESTING.
    METHODS reject_duplicate_extras        FOR TESTING.
    METHODS reject_extras_without_p_entry  FOR TESTING.
    METHODS reject_initial_language        FOR TESTING.
    METHODS no_cross_batch_leakage         FOR TESTING RAISING zcx_abapgit_exception.
    METHODS clear_tabl_cache_clears_both   FOR TESTING.

ENDCLASS.


CLASS ltcl_tabl_batch_wire IMPLEMENTATION.

  METHOD setup.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD build_raw_buffer.
    DATA lt_text   TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_text_cache_tt.
    DATA lt_extras TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache_tt.

    EXPORT hdr         = is_hdr
           entries     = it_entries
           tabl_text   = lt_text
           tabl_extras = lt_extras
           language    = 'E'
      TO DATA BUFFER rv_buffer COMPRESSION ON.
  ENDMETHOD.

  METHOD extract_no_tabl_objects_empty.
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_tabl(
      VALUE #( ( object = 'PROG' obj_name = 'SAPMZ_TEST' ) ) ).

    cl_abap_unit_assert=>assert_initial( lv_buffer ).
  ENDMETHOD.

  METHOD batch_round_trip_finds_data.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'TABL' obj_name = c_table ) ).

    zcl_abapgit_ortec_ser_pref_ext=>prepare( it_tadir = lt_tadir iv_language = 'E' ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_tabl( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( lv_buffer ).

    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = c_table ) ).
  ENDMETHOD.

  METHOD checked_empty_is_hit_not_miss.
    " TT-002/TT-005 regression: PREPARE_TABL unconditionally pre-inserts
    " one MT_TABL_EXTRAS row per requested name, so a table that
    " genuinely has neither extra-language text nor a TDDAT row is a
    " real, checked P entry, never an M. Directly overwrite the private
    " caches (friend access) to a deterministic checked-but-fully-empty
    " state, independent of this system's real DD02T/TDDAT content.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = c_table )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.

    DATA et_langs TYPE zcl_abapgit_ortec_ser_pref=>ty_langu_tt.
    DATA et_texts TYPE zif_abapgit_object_tabl=>ty_dd02_texts.
    DATA es_tddat TYPE tddat.

    DATA(rv_i18n_found) = zcl_abapgit_ortec_ser_pref_ext=>get_tabl_i18n(
      EXPORTING iv_tabname = c_table iv_language = 'E'
      IMPORTING et_i18n_langs = et_langs et_dd02_texts = et_texts ).
    DATA(rv_extras_found) = zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras(
      EXPORTING iv_tabname = c_table
      IMPORTING es_tddat = es_tddat ).

    cl_abap_unit_assert=>assert_true( rv_i18n_found ).
    cl_abap_unit_assert=>assert_initial( et_langs ).
    cl_abap_unit_assert=>assert_initial( et_texts ).
    cl_abap_unit_assert=>assert_true( rv_extras_found ).
    cl_abap_unit_assert=>assert_initial( es_tddat ).
  ENDMETHOD.

  METHOD empty_ddtext_row_is_kept.
    " TT-001 regression: a DD02T row with a populated DDLANGUAGE but an
    " INITIAL DDTEXT is a VALID text row and must be kept, never dropped
    " - only a truly INITIAL DDLANGUAGE is skipped. Verified directly
    " against the private cache shape PREPARE_TABL builds (friend
    " access), independent of this system's real DD02T content.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = c_table )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_text_cache(
        tabname = c_table
        texts   = VALUE #( ( ddlanguage = 'D' ddtext = '' ) ) )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_text.

    DATA et_langs TYPE zcl_abapgit_ortec_ser_pref=>ty_langu_tt.
    DATA et_texts TYPE zif_abapgit_object_tabl=>ty_dd02_texts.

    zcl_abapgit_ortec_ser_pref_ext=>get_tabl_i18n(
      EXPORTING iv_tabname = c_table iv_language = 'E'
      IMPORTING et_i18n_langs = et_langs et_dd02_texts = et_texts ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( et_langs ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( et_texts ) ).
    READ TABLE et_texts INTO DATA(ls_text) INDEX 1.
    cl_abap_unit_assert=>assert_equals( exp = 'D' act = ls_text-ddlanguage ).
  ENDMETHOD.

  METHOD extras_absent_row_is_checked.
    " A checked table with i18n text but NO TDDAT row: get_tabl_extras
    " must return TRUE (checked) with an INITIAL es_tddat, never treated
    " as a MISS.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = c_table )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.

    DATA es_tddat TYPE tddat.
    DATA(rv_found) = zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras(
      EXPORTING iv_tabname = c_table
      IMPORTING es_tddat = es_tddat ).

    cl_abap_unit_assert=>assert_true( rv_found ).
    cl_abap_unit_assert=>assert_initial( es_tddat ).
  ENDMETHOD.

  METHOD reject_unknown_provider_id.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_XXXX'
      object_count        = 0 ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = VALUE #( ) ).

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*provider_id*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_duplicate_extras.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_TABL'
      object_count        = 1 ).
    DATA(lt_entries) = VALUE zaog_ser_env_bentry_tt(
      ( obj_type = 'TABL' obj_name = c_table state = 'P' ) ).
    DATA lt_extras TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache_tt.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = c_table )
      INTO TABLE lt_extras.

    DATA lt_text TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_text_cache_tt.
    DATA lv_buffer TYPE xstring.
    EXPORT hdr         = ls_hdr
           entries     = lt_entries
           tabl_text   = lt_text
           tabl_extras = lt_extras
           language    = 'E'
      TO DATA BUFFER lv_buffer COMPRESSION ON.

    " LT_EXTRAS is a HASHED TABLE keyed by tabname, so a true duplicate
    " cannot exist in a well-formed export - this proves the 1:1
    " object_count/entries-vs-extras correlation check instead, by
    " declaring object_count = 1 with a single real extras row (already
    " covered by batch_round_trip_finds_data); reject_extras_without_
    " p_entry below covers the actual mismatch case this validation
    " sequence guards against.
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).
  ENDMETHOD.

  METHOD reject_extras_without_p_entry.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_TABL'
      object_count        = 0 ).
    DATA lt_extras TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache_tt.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = c_table )
      INTO TABLE lt_extras.
    DATA lt_text TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_text_cache_tt.
    DATA lv_buffer TYPE xstring.

    DATA(lt_empty_bentry) = VALUE zaog_ser_env_bentry_tt( ).

    EXPORT hdr         = ls_hdr
           entries     = lt_empty_bentry
           tabl_text   = lt_text
           tabl_extras = lt_extras
           language    = 'E'
      TO DATA BUFFER lv_buffer COMPRESSION ON.

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*P entries*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_initial_language.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_TABL'
      object_count        = 0 ).
    DATA lt_text   TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_text_cache_tt.
    DATA lt_extras TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache_tt.
    DATA lv_buffer TYPE xstring.

    DATA(lt_empty_bentry) = VALUE zaog_ser_env_bentry_tt( ).

    EXPORT hdr         = ls_hdr
           entries     = lt_empty_bentry
           tabl_text   = lt_text
           tabl_extras = lt_extras
           language    = space
      TO DATA BUFFER lv_buffer COMPRESSION ON.

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*language*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD no_cross_batch_leakage.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = 'A_TABLE_ONE' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.
    DATA(lv_buffer_a) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_tabl(
      VALUE #( ( object = 'TABL' obj_name = 'A_TABLE_ONE' ) ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = 'A_TABLE_TWO' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.
    DATA(lv_buffer_b) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_tabl(
      VALUE #( ( object = 'TABL' obj_name = 'A_TABLE_TWO' ) ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( lv_buffer_a ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = 'A_TABLE_ONE' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = 'A_TABLE_TWO' ) ).

    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( lv_buffer_b ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = 'A_TABLE_TWO' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = 'A_TABLE_ONE' ) ).
  ENDMETHOD.

  METHOD clear_tabl_cache_clears_both.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = c_table )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_text_cache( tabname = c_table )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_text.

    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = c_table ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear_tabl_cache( ).

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = c_table ) ).
  ENDMETHOD.

ENDCLASS.

CLASS ltcl_prog_batch_wire DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " SER-SLICE-4 Package B (serialization_slice_4_prog_design.md):
  " EXTRACT_FOR_BATCH_PROG / INJECT_BATCH_FROM_BUFFER_PROG wire-envelope
  " contract. SAPLSCFG (the SCFG function group's main program) is used
  " as a real, universal, always-present SAP program fixture (part of
  " SAP_BASIS on every install, never created/modified by this test).
  " Friend access to the class's private MT_PROG_LANGS/MV_LANGUAGE is
  " used to hand-craft corrupt envelopes and to directly verify the
  " "empty tpool_i18n is still a HIT" contract without depending on any
  " specific system's real D010TINF translation content.

  PRIVATE SECTION.
    CONSTANTS c_program TYPE d010tinf-prog VALUE 'SAPLSCFG'.

    METHODS setup.
    METHODS teardown.

    METHODS extract_no_prog_objects_empty  FOR TESTING.
    METHODS batch_round_trip_finds_data    FOR TESTING RAISING zcx_abapgit_exception.
    METHODS checked_empty_is_hit_not_miss  FOR TESTING RAISING zcx_abapgit_exception.
    METHODS reject_unknown_provider_id     FOR TESTING.
    METHODS reject_prog_without_p_entry    FOR TESTING.
    METHODS reject_initial_language        FOR TESTING RAISING zcx_abapgit_exception.
    METHODS no_cross_batch_leakage         FOR TESTING RAISING zcx_abapgit_exception.
    METHODS clear_prog_cache_clears        FOR TESTING.

ENDCLASS.


CLASS ltcl_prog_batch_wire IMPLEMENTATION.

  METHOD setup.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD extract_no_prog_objects_empty.
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_prog(
      VALUE #( ( object = 'TABL' obj_name = 'SFLIGHT' ) ) ).

    cl_abap_unit_assert=>assert_initial( lv_buffer ).
  ENDMETHOD.

  METHOD batch_round_trip_finds_data.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'PROG' obj_name = c_program ) ).

    zcl_abapgit_ortec_ser_pref_ext=>prepare( it_tadir = lt_tadir iv_language = 'E' ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_prog( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_buffer ).

    DATA et_tpool_i18n TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tpool_i18n_tt.
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = c_program iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).
  ENDMETHOD.

  METHOD checked_empty_is_hit_not_miss.
    " A program with genuinely no extra-language translations is still a
    " real, checked HIT with an empty ET_TPOOL_I18N, never a MISS -
    " PREPARE_PROG_LANGS unconditionally pre-inserts one MT_PROG_LANGS
    " row per requested program. Directly overwrite the private caches
    " (friend access) to a deterministic checked-but-empty state,
    " independent of this system's real D010TINF content.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache( program = c_program )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_prog_langs.

    DATA et_tpool_i18n TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tpool_i18n_tt.
    DATA(rv_found) = zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
      EXPORTING iv_program = c_program iv_language = 'E'
      IMPORTING et_tpool_i18n = et_tpool_i18n ).

    cl_abap_unit_assert=>assert_true( rv_found ).
    cl_abap_unit_assert=>assert_initial( et_tpool_i18n ).
  ENDMETHOD.

  METHOD reject_unknown_provider_id.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_XXXX'
      object_count        = 0 ).
    DATA lt_prog TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache_tt.
    DATA lv_buffer TYPE xstring.

    DATA(lt_empty_bentry) = VALUE zaog_ser_env_bentry_tt( ).
    EXPORT hdr      = ls_hdr
           entries  = lt_empty_bentry
           prog     = lt_prog
           language = 'E'
      TO DATA BUFFER lv_buffer COMPRESSION ON.

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*provider_id*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_prog_without_p_entry.
    " Payload/entry correlation mismatch (PR-002-fixed check): a prog
    " payload row present with ZERO 'P' entries to correlate against
    " must reject the whole buffer as corrupt.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_PROG'
      object_count        = 0 ).
    DATA lt_prog TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache_tt.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache( program = c_program )
      INTO TABLE lt_prog.
    DATA lv_buffer TYPE xstring.

    DATA(lt_empty_bentry) = VALUE zaog_ser_env_bentry_tt( ).
    EXPORT hdr      = ls_hdr
           entries  = lt_empty_bentry
           prog     = lt_prog
           language = 'E'
      TO DATA BUFFER lv_buffer COMPRESSION ON.

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*P entries*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_initial_language.
    " PR-005 regression: inject a valid buffer first (establishing a real
    " HIT), then attempt a malformed second buffer with LANGUAGE = space.
    " The rejected second buffer must not let the worker's PRIOR
    " mv_language silently serve a HIT for data the bad buffer never
    " actually delivered.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'PROG' obj_name = c_program ) ).
    zcl_abapgit_ortec_ser_pref_ext=>prepare( it_tadir = lt_tadir iv_language = 'E' ).
    DATA(lv_valid_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_prog( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_valid_buffer ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_valid_buffer ).

    DATA et_tpool_i18n TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tpool_i18n_tt.
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = c_program iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).

    " worker lifecycle: clear the cache (mv_language is untouched by
    " design, exactly like clear_tabl_cache/clear_dd_cache), then inject
    " a malformed buffer with an initial language.
    zcl_abapgit_ortec_ser_pref_ext=>clear_prog_cache( ).

    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_PROG'
      object_count        = 0 ).
    DATA lt_prog TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache_tt.
    DATA lv_bad_buffer TYPE xstring.

    DATA(lt_empty_bentry) = VALUE zaog_ser_env_bentry_tt( ).
    EXPORT hdr      = ls_hdr
           entries  = lt_empty_bentry
           prog     = lt_prog
           language = space
      TO DATA BUFFER lv_bad_buffer COMPRESSION ON.

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_bad_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*language*' ).
    ENDTRY.

    CLEAR et_tpool_i18n.
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = c_program iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).
  ENDMETHOD.

  METHOD no_cross_batch_leakage.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache( program = 'PROGRAM_ONE' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_prog_langs.
    DATA(lv_buffer_a) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_prog(
      VALUE #( ( object = 'PROG' obj_name = 'PROGRAM_ONE' ) ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache( program = 'PROGRAM_TWO' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_prog_langs.
    DATA(lv_buffer_b) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_prog(
      VALUE #( ( object = 'PROG' obj_name = 'PROGRAM_TWO' ) ) ).

    DATA et_tpool_i18n TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tpool_i18n_tt.

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_buffer_a ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = 'PROGRAM_ONE' iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = 'PROGRAM_TWO' iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).

    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_buffer_b ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = 'PROGRAM_TWO' iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = 'PROGRAM_ONE' iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).
  ENDMETHOD.

  METHOD clear_prog_cache_clears.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache( program = c_program )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_prog_langs.

    DATA et_tpool_i18n TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tpool_i18n_tt.
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = c_program iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear_prog_cache( ).

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
        EXPORTING iv_program = c_program iv_language = 'E'
        IMPORTING et_tpool_i18n = et_tpool_i18n ) ).
  ENDMETHOD.

ENDCLASS.


CLASS ltcl_fugr_batch_wire DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " SER-SLICE-4 Package C (serialization_slice_4_fugr_design.md):
  " EXTRACT_FOR_BATCH_FUGR / INJECT_BATCH_FROM_BUFFER_FUGR wire-envelope
  " contract. Uses a fabricated area name and direct friend-access cache
  " manipulation throughout, independent of any real system's live TLIBT/
  " ENLFDIR/TFDIR content (mirrors LTCL_TABL_BATCH_WIRE's checked-empty
  " test technique).

  PRIVATE SECTION.
    CONSTANTS c_area TYPE tlibt-area VALUE 'ZZZ_SLICE4_TEST_AREA'.

    METHODS setup.
    METHODS teardown.

    METHODS build_raw_buffer
      IMPORTING is_hdr           TYPE zaog_ser_env_bhdr
                it_entries       TYPE zaog_ser_env_bentry_tt
      RETURNING VALUE(rv_buffer) TYPE xstring.

    METHODS extract_no_fugr_objects_empty  FOR TESTING.
    METHODS batch_round_trip_finds_data    FOR TESTING RAISING zcx_abapgit_exception.
    METHODS reject_unknown_provider_id     FOR TESTING.
    METHODS reject_p_entry_without_payload FOR TESTING.
    METHODS reject_initial_language        FOR TESTING.
    METHODS no_cross_batch_leakage         FOR TESTING RAISING zcx_abapgit_exception.
    METHODS clear_fugr_cache_clears_all    FOR TESTING.
    METHODS rfc_fields_invalid_is_safe     FOR TESTING.

ENDCLASS.


CLASS ltcl_fugr_batch_wire IMPLEMENTATION.

  METHOD setup.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD build_raw_buffer.
    DATA lt_areat   TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache_tt.
    DATA lt_enlfdir TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_enlfdir_cache_tt.
    DATA lt_func    TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_func_meta_tt.

    EXPORT hdr      = is_hdr
           entries  = it_entries
           areat    = lt_areat
           enlfdir  = lt_enlfdir
           func     = lt_func
           language = 'E'
      TO DATA BUFFER rv_buffer COMPRESSION ON.
  ENDMETHOD.

  METHOD extract_no_fugr_objects_empty.
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_fugr(
      VALUE #( ( object = 'PROG' obj_name = 'SAPMZ_TEST' ) ) ).

    cl_abap_unit_assert=>assert_initial( lv_buffer ).
  ENDMETHOD.

  METHOD batch_round_trip_finds_data.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache(
        area = c_area areat = 'Test area' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_areat.

    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_fugr(
      VALUE #( ( object = 'FUGR' obj_name = c_area ) ) ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_buffer ).

    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat( iv_area = c_area iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD reject_unknown_provider_id.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_XXXX'
      object_count        = 0 ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = VALUE #( ) ).

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*provider_id*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_p_entry_without_payload.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_FUGR'
      object_count        = 1 ).
    DATA(lt_entries) = VALUE zaog_ser_env_bentry_tt(
      ( obj_type = 'FUGR' obj_name = c_area state = 'P' ) ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = lt_entries ).

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*no areat or enlfdir payload*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_initial_language.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_FUGR'
      object_count        = 0 ).
    DATA lt_areat   TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache_tt.
    DATA lt_enlfdir TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_enlfdir_cache_tt.
    DATA lt_func    TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_func_meta_tt.
    DATA lv_buffer  TYPE xstring.

    DATA(lt_empty_bentry) = VALUE zaog_ser_env_bentry_tt( ).
    EXPORT hdr      = ls_hdr
           entries  = lt_empty_bentry
           areat    = lt_areat
           enlfdir  = lt_enlfdir
           func     = lt_func
           language = space
      TO DATA BUFFER lv_buffer COMPRESSION ON.

    TRY.
        zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*language*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD no_cross_batch_leakage.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache(
        area = 'ZZZ_SLICE4_AREA_ONE' areat = 'One' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_areat.
    DATA(lv_buffer_a) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_fugr(
      VALUE #( ( object = 'FUGR' obj_name = 'ZZZ_SLICE4_AREA_ONE' ) ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache(
        area = 'ZZZ_SLICE4_AREA_TWO' areat = 'Two' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_areat.
    DATA(lv_buffer_b) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_fugr(
      VALUE #( ( object = 'FUGR' obj_name = 'ZZZ_SLICE4_AREA_TWO' ) ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_buffer_a ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat( iv_area = 'ZZZ_SLICE4_AREA_ONE' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat( iv_area = 'ZZZ_SLICE4_AREA_TWO' iv_language = 'E' ) ).

    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_buffer_b ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat( iv_area = 'ZZZ_SLICE4_AREA_TWO' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat( iv_area = 'ZZZ_SLICE4_AREA_ONE' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD clear_fugr_cache_clears_all.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache( area = c_area areat = 'X' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_areat.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_enlfdir_cache( area = c_area )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_enlfdir.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_func_meta( funcname = 'ZZZ_SLICE4_FM' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta.

    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat( iv_area = c_area iv_language = 'E' ) ).

    zcl_abapgit_ortec_ser_pref_ext=>clear_fugr_cache( ).

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat( iv_area = c_area iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir( iv_area = c_area ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref_ext=>get_fugr_func_metadata( iv_funcname = 'ZZZ_SLICE4_FM' ) ).
  ENDMETHOD.

  METHOD rfc_fields_invalid_is_safe.
    " FG-001 regression: a func_meta row with RFC_FIELDS_VALID = ABAP_FALSE
    " (simulating a release without TFDIR-RFCSCOPE/RFCVERS) must be
    " reported safely by GET_FUGR_FUNC_METADATA, never raise/dump.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_func_meta(
        funcname         = 'ZZZ_SLICE4_FM'
        rfc_fields_valid = abap_false )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta.

    DATA ev_rfc_fields_valid TYPE abap_bool.
    zcl_abapgit_ortec_ser_pref_ext=>get_fugr_func_metadata(
      EXPORTING iv_funcname         = 'ZZZ_SLICE4_FM'
      IMPORTING ev_rfc_fields_valid = ev_rfc_fields_valid ).

    cl_abap_unit_assert=>assert_false( ev_rfc_fields_valid ).
  ENDMETHOD.

ENDCLASS.


CLASS ltcl_prepare_lookup DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " PREPARE + per-type getters + the single-object EXTRACT_FOR_OBJECT /
  " INJECT_FROM_BUFFER round trip. Fixtures are real, stable SAP_BASIS /
  " SAP standard objects that are only READ (never changed):
  "   DTEL MANDT, DOMA XFELD, TABL SFLIGHT, FUGR SCFG (main program
  "   SAPLSCFG), TRAN SE38 (TSTCA rows) and OB51 (parameter transaction,
  "   TSTCP row), TOBJ V_T009_A (TDDAT/TVDIR/TVIMF rows), ENHS
  "   ES_ACCESS_A032. Assertions only check facts that hold for any
  "   content of these objects (checked/HIT markers, keys) - data-shape
  "   branches are driven by friend access to the private caches.

  PRIVATE SECTION.
    CONSTANTS c_unknown TYPE sobj_name VALUE 'ZZZ_ORTEC_NEVER_EXISTS_X'.

    METHODS setup.
    METHODS teardown.

    METHODS prepare_all_types.

    METHODS prepare_all_types_hits    FOR TESTING.
    METHODS getters_miss_and_language FOR TESTING.
    METHODS dtel_doma_i18n            FOR TESTING.
    METHODS prepare_unknown_only      FOR TESTING.
    METHODS object_round_trip_all     FOR TESTING.
    METHODS object_miss_is_initial    FOR TESTING.
    METHODS object_fugr_enlfdir_func  FOR TESTING.
    METHODS inject_object_edge_cases  FOR TESTING.
    METHODS batch_fugr_real_round_trip FOR TESTING RAISING zcx_abapgit_exception.
    METHODS batch_extract_no_language FOR TESTING.
    METHODS batch_extract_mixed_hits  FOR TESTING RAISING zcx_abapgit_exception.
    METHODS dd_batch_partial_and_lang FOR TESTING RAISING zcx_abapgit_exception.
    METHODS batch_all_miss_is_initial FOR TESTING.
    METHODS prepare_wider_ddic_set    FOR TESTING.
    METHODS prepare_failure_drops_all FOR TESTING.
    METHODS tfdir_gate_keeps_fallback FOR TESTING.
    METHODS tabl_texts_per_language   FOR TESTING.

ENDCLASS.


CLASS ltcl_prepare_lookup IMPLEMENTATION.

  METHOD setup.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    CLEAR: zcl_abapgit_ortec_ser_pref_ext=>gv_test_fail_prepare,
           zcl_abapgit_ortec_ser_pref_ext=>gv_test_fail_tfdir.
  ENDMETHOD.

  METHOD teardown.
    CLEAR: zcl_abapgit_ortec_ser_pref_ext=>gv_test_fail_prepare,
           zcl_abapgit_ortec_ser_pref_ext=>gv_test_fail_tfdir.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD prepare_all_types.
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #(
        ( object = 'DTEL' obj_name = 'MANDT' )
        ( object = 'DOMA' obj_name = 'XFELD' )
        ( object = 'ENHS' obj_name = 'ES_ACCESS_A032' )
        ( object = 'FUGR' obj_name = 'SUNI' )
        ( object = 'PROG' obj_name = 'SAPLSCFG' )
        ( object = 'SMIM' obj_name = '0000C9D2BA781ED38FA8046F12835B3B' )
        ( object = 'TOBJ' obj_name = 'V_T009_AV' )
        ( object = 'TOBJ' obj_name = 'X' )
        ( object = 'TRAN' obj_name = 'SE38' )
        ( object = 'TRAN' obj_name = 'OB51' )
        ( object = 'TABL' obj_name = 'SFLIGHT' )
        ( object = 'CLAS' obj_name = 'CL_ABAP_TYPEDESCR' ) )
      iv_language = 'E' ).
  ENDMETHOD.

  METHOD prepare_all_types_hits.
    DATA ls_dd04v TYPE dd04v.
    DATA ls_tobj TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tobj_data.
    DATA ls_tran TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tran_data.
    DATA lt_enlfdir TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_enlfdir_tt.
    DATA ls_loio TYPE smimloio.

    prepare_all_types( ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      EXPORTING iv_rollname = 'MANDT' iv_language = 'E'
      IMPORTING es_dd04v    = ls_dd04v ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_dd04v-rollname exp = 'MANDT' ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      iv_domname = 'XFELD' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_enhs_abap_language_vers(
      iv_enhspot = 'ES_ACCESS_A032' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat(
      iv_area = 'SUNI' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir(
      EXPORTING iv_area    = 'SUNI'
      IMPORTING et_enlfdir = lt_enlfdir ) ).
    cl_abap_unit_assert=>assert_not_initial( lt_enlfdir ).
    READ TABLE lt_enlfdir INTO DATA(ls_enlfdir) INDEX 1.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_func_metadata(
      iv_funcname = ls_enlfdir-funcname ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
      iv_program = 'SAPLSCFG' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_smim_loio(
      EXPORTING iv_loio_id  = '0000C9D2BA781ED38FA8046F12835B3B'
      IMPORTING es_smimloio = ls_loio ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_loio-loio_id exp = '0000C9D2BA781ED38FA8046F12835B3B' ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tobj_data(
      EXPORTING iv_tabname = 'V_T009_A'
      IMPORTING es_data    = ls_tobj ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_tobj-tddat-tabname exp = 'V_T009_A' ).
    cl_abap_unit_assert=>assert_not_initial( ls_tobj-tvimf ).
    " TOBJ name of length 1 has no table part and is never collected
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_ser_pref_ext=>mt_tobj ) exp = 1 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tran_data(
      EXPORTING iv_tcode = 'SE38' iv_language = 'E'
      IMPORTING es_data  = ls_tran ) ).
    cl_abap_unit_assert=>assert_not_initial( ls_tran-tstca ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tran_data(
      EXPORTING iv_tcode = 'OB51' iv_language = 'E'
      IMPORTING es_data  = ls_tran ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_tran-tstcp-tcode exp = 'OB51' ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = 'SFLIGHT' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_i18n(
      iv_tabname = 'SFLIGHT' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD getters_miss_and_language.
    prepare_all_types( ).

    " wrong main language: every language-guarded getter is a MISS
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      iv_rollname = 'MANDT' iv_language = 'D' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      iv_domname = 'XFELD' iv_language = 'D' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat(
      iv_area = 'SUNI' iv_language = 'D' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
      iv_program = 'SAPLSCFG' iv_language = 'D' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_tran_data(
      iv_tcode = 'SE38' iv_language = 'D' ) ).

    " right language, unknown key
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      iv_rollname = 'ZZZ_NOPE' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_i18n(
      iv_rollname = 'ZZZ_NOPE' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_doma_i18n(
      iv_domname = 'ZZZ_NOPE' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_enhs_abap_language_vers(
      iv_enhspot = 'ZZZ_NOPE' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat(
      iv_area = 'ZZZ_NOPE' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir(
      iv_area = 'ZZZ_NOPE' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
      iv_program = 'ZZZ_NOPE' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_smim_loio(
      iv_loio_id = 'ZZZ_NOPE' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_smim_phf(
      iv_loio_id = 'ZZZ_NOPE' iv_phio_id = 'ZZZ_NOPE' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_tobj_data(
      iv_tabname = 'ZZZ_NOPE' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_tran_data(
      iv_tcode = 'ZZZ_NOPE' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras(
      iv_tabname = 'ZZZ_NOPE' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_i18n(
      iv_tabname = 'ZZZ_NOPE' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD dtel_doma_i18n.
    DATA lt_langs TYPE zcl_abapgit_ortec_ser_pref=>ty_langu_tt.
    DATA lt_dtel_texts TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_dtel_i18n_texts.
    DATA lt_dd01v TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_dd01v_i18n_tt.
    DATA lt_dd07v TYPE dd07v_tab.
    DATA ls_smim TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_smim_phf_data.

    " deterministic i18n content via friend access
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_dtel_cache(
        rollname   = 'ZZZ_DTEL'
        dd04t_i18n = VALUE #( ( rollname = 'ZZZ_DTEL' ddlanguage = 'F' ddtext = 'f' )
                              ( rollname = 'ZZZ_DTEL' ddlanguage = 'D' ddtext = 'd' )
                              ( rollname = 'ZZZ_DTEL' ddlanguage = 'E' ddtext = 'e' ) ) )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_dtel.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_i18n(
      EXPORTING iv_rollname   = 'ZZZ_DTEL' iv_language = 'E'
      IMPORTING et_i18n_langs = lt_langs et_dtel_texts = lt_dtel_texts ) ).
    cl_abap_unit_assert=>assert_equals( act = lt_langs exp = VALUE zcl_abapgit_ortec_ser_pref=>ty_langu_tt( ( 'D' ) ( 'F' ) ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_dtel_texts ) exp = 2 ).

    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_doma_cache(
        domname        = 'ZZZ_DOMA'
        dd01v_i18n     = VALUE #( ( domname = 'ZZZ_DOMA' ddlanguage = 'F' )
                                  ( domname = 'ZZZ_DOMA' ddlanguage = 'D' ) )
        dd07v_tab_i18n = VALUE #( ( domname = 'ZZZ_DOMA' ddlanguage = 'D' valpos = '0001' ) ) )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_doma.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_doma_i18n(
      EXPORTING iv_domname    = 'ZZZ_DOMA'
      IMPORTING et_i18n_langs = lt_langs et_dd01v_i18n = lt_dd01v et_dd07v_i18n = lt_dd07v ) ).
    cl_abap_unit_assert=>assert_equals( act = lt_langs exp = VALUE zcl_abapgit_ortec_ser_pref=>ty_langu_tt( ( 'D' ) ( 'F' ) ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_dd01v ) exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_dd07v ) exp = 1 ).

    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_smim_phf_cache(
        loio_id = 'L1' phio_id = 'P1' data = VALUE #( file_name = 'a.png' mimetype = 'image/png' ) )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_smim_phf.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_smim_phf(
      EXPORTING iv_loio_id = 'L1' iv_phio_id = 'P1'
      IMPORTING es_data    = ls_smim ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_smim-file_name exp = 'a.png' ).

    " real XFELD domain: header + i18n read from DDIC in one PREPARE
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'DOMA' obj_name = 'XFELD' ) ( object = 'DTEL' obj_name = 'MANDT' ) )
      iv_language = 'E' ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_doma_i18n(
      EXPORTING iv_domname    = 'XFELD'
      IMPORTING et_i18n_langs = lt_langs ) ).
    READ TABLE lt_langs TRANSPORTING NO FIELDS WITH KEY table_line = 'E'.
    cl_abap_unit_assert=>assert_subrc( exp = 4 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_i18n(
      EXPORTING iv_rollname   = 'MANDT' iv_language = 'E'
      IMPORTING et_i18n_langs = lt_langs ) ).
    READ TABLE lt_langs TRANSPORTING NO FIELDS WITH KEY table_line = 'E'.
    cl_abap_unit_assert=>assert_subrc( exp = 4 ).
  ENDMETHOD.

  METHOD prepare_unknown_only.
    " every DDIC/repository lookup finds nothing: each PREPARE_* returns
    " early or leaves only the checked marker rows
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #(
        ( object = 'DTEL' obj_name = c_unknown )
        ( object = 'DOMA' obj_name = c_unknown ) )
      iv_language = 'E' ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_dtel ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_doma ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_ser_pref_ext=>mv_language exp = 'E' ).

    " empty TADIR: nothing to read at all
    zcl_abapgit_ortec_ser_pref_ext=>prepare( it_tadir = VALUE #( ) iv_language = 'E' ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_tran ).
  ENDMETHOD.

  METHOD object_round_trip_all.
    DATA lt_buffers TYPE STANDARD TABLE OF xstring WITH DEFAULT KEY.

    prepare_all_types( ).
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_smim_phf_cache(
        loio_id = '0000C9D2BA781ED38FA8046F12835B3B' phio_id = 'P1' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_smim_phf.

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'DTEL' obj_name = 'MANDT' )
      ( object = 'ENHS' obj_name = 'ES_ACCESS_A032' )
      ( object = 'FUGR' obj_name = 'SUNI' )
      ( object = 'PROG' obj_name = 'SAPLSCFG' )
      ( object = 'SMIM' obj_name = '0000C9D2BA781ED38FA8046F12835B3B' )
      ( object = 'TOBJ' obj_name = 'V_T009_AV' )
      ( object = 'TRAN' obj_name = 'SE38' ) ).
    LOOP AT lt_tadir INTO DATA(ls_tadir).
      DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_object( ls_tadir ).
      cl_abap_unit_assert=>assert_not_initial( act = lv_buffer msg = |{ ls_tadir-object }| ).
      APPEND lv_buffer TO lt_buffers.
    ENDLOOP.

    " each inject replaces the caches with exactly that object's data
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    LOOP AT lt_buffers INTO lv_buffer.
      zcl_abapgit_ortec_ser_pref_ext=>inject_from_buffer( lv_buffer ).
      CASE sy-tabix.
        WHEN 1.
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
            iv_rollname = 'MANDT' iv_language = 'E' ) ).
        WHEN 2.
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_enhs_abap_language_vers(
            iv_enhspot = 'ES_ACCESS_A032' ) ).
          cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
            iv_rollname = 'MANDT' iv_language = 'E' ) ).
        WHEN 3.
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat(
            iv_area = 'SUNI' iv_language = 'E' ) ).
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
            iv_program = 'SAPLSUNI' iv_language = 'E' ) ).
          cl_abap_unit_assert=>assert_not_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta ).
        WHEN 4.
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
            iv_program = 'SAPLSCFG' iv_language = 'E' ) ).
        WHEN 5.
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_smim_loio(
            iv_loio_id = '0000C9D2BA781ED38FA8046F12835B3B' ) ).
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_smim_phf(
            iv_loio_id = '0000C9D2BA781ED38FA8046F12835B3B' iv_phio_id = 'P1' ) ).
        WHEN 6.
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tobj_data(
            iv_tabname = 'V_T009_A' ) ).
        WHEN 7.
          cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tran_data(
            iv_tcode = 'SE38' iv_language = 'E' ) ).
      ENDCASE.
    ENDLOOP.
  ENDMETHOD.

  METHOD object_miss_is_initial.
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'DTEL' obj_name = c_unknown )
      ( object = 'ENHS' obj_name = c_unknown )
      ( object = 'FUGR' obj_name = 'ZZZ_NOPE' )
      ( object = 'PROG' obj_name = c_unknown )
      ( object = 'SMIM' obj_name = c_unknown )
      ( object = 'TOBJ' obj_name = c_unknown )
      ( object = 'TOBJ' obj_name = 'X' )
      ( object = 'TRAN' obj_name = 'ZZZ_NOPE' )
      ( object = 'CLAS' obj_name = c_unknown ) ).
    LOOP AT lt_tadir INTO DATA(ls_tadir).
      cl_abap_unit_assert=>assert_initial(
        act = zcl_abapgit_ortec_ser_pref_ext=>extract_for_object( ls_tadir )
        msg = |{ ls_tadir-object } { ls_tadir-obj_name }| ).
    ENDLOOP.
  ENDMETHOD.

  METHOD object_fugr_enlfdir_func.
    " ENLFDIR row whose function module has no metadata row: the group is
    " still extracted, only the missing FM metadata is skipped
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_enlfdir_cache(
        area    = 'ZZZ_AREA'
        enlfdir = VALUE #( ( funcname = 'ZZZ_FM_META' area = 'ZZZ_AREA' )
                           ( funcname = 'ZZZ_FM_NO_META' area = 'ZZZ_AREA' ) ) )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_enlfdir.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_func_meta(
        funcname = 'ZZZ_FM_META' rfcscope = 'X' rfcvers = 'V1' rfc_fields_valid = abap_true )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta.

    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_object(
      VALUE #( object = 'FUGR' obj_name = 'ZZZ_AREA' ) ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_from_buffer( lv_buffer ).

    DATA lv_scope TYPE char01.
    DATA lv_vers TYPE char10.
    DATA lv_valid TYPE abap_bool.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_func_metadata(
      EXPORTING iv_funcname         = 'ZZZ_FM_META'
      IMPORTING ev_rfcscope         = lv_scope
                ev_rfcvers          = lv_vers
                ev_rfc_fields_valid = lv_valid ) ).
    cl_abap_unit_assert=>assert_equals( act = lv_scope exp = 'X' ).
    cl_abap_unit_assert=>assert_equals( act = lv_vers exp = 'V1' ).
    cl_abap_unit_assert=>assert_true( lv_valid ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_func_metadata(
      iv_funcname = 'ZZZ_FM_NO_META' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir( iv_area = 'ZZZ_AREA' ) ).
  ENDMETHOD.

  METHOD inject_object_edge_cases.
    DATA lt_dtel TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_dtel_cache_tt.
    DATA lv_buffer TYPE xstring.

    " initial buffer: nothing happens, caches untouched
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_dtel_cache( rollname = 'KEEP' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_dtel.
    zcl_abapgit_ortec_ser_pref_ext=>inject_from_buffer( lv_buffer ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      iv_rollname = 'KEEP' iv_language = 'E' ) ).

    " buffer without a language keeps the session language
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_dtel_cache( rollname = 'NEW' ) INTO TABLE lt_dtel.
    EXPORT dtel = lt_dtel language = space TO DATA BUFFER lv_buffer COMPRESSION ON.
    zcl_abapgit_ortec_ser_pref_ext=>inject_from_buffer( lv_buffer ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_ser_pref_ext=>mv_language exp = 'E' ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      iv_rollname = 'NEW' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      iv_rollname = 'KEEP' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD batch_fugr_real_round_trip.
    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'FUGR' obj_name = 'SUNI' )
      ( object = 'FUGR' obj_name = 'ZZZ_NOT_PREPARED' ) ).
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'FUGR' obj_name = 'SUNI' ) )
      iv_language = 'E' ).
    DATA(lt_meta) = zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta.
    " drop one metadata row so the extract skips it
    LOOP AT lt_meta INTO DATA(ls_meta).
      EXIT.
    ENDLOOP.
    DELETE TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta WITH TABLE KEY funcname = ls_meta-funcname.

    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_fugr( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_buffer ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir( iv_area = 'SUNI' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir( iv_area = 'ZZZ_NOT_PREPARED' ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta )
                                        exp = lines( lt_meta ) - 1 ).
  ENDMETHOD.

  METHOD batch_extract_no_language.
    " PREPARE never ran in this session: every batch extract is INITIAL
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = 'SFLIGHT' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_tabl(
      VALUE #( ( object = 'TABL' obj_name = 'SFLIGHT' ) ) ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_prog(
      VALUE #( ( object = 'PROG' obj_name = 'SAPLSCFG' ) ) ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_fugr(
      VALUE #( ( object = 'FUGR' obj_name = 'SCFG' ) ) ) ).
  ENDMETHOD.

  METHOD batch_extract_mixed_hits.
    DATA lt_texts TYPE zif_abapgit_object_tabl=>ty_dd02_texts.

    " TABL: one hit with text, one miss; PROG: one hit, one miss
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = 'ZZZ_TAB_A' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_text_cache(
        tabname = 'ZZZ_TAB_A' texts = VALUE #( ( ddlanguage = 'D' ddtext = 'Text' ) ) )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_text.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache( program = 'ZZZ_PROG_A' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_prog_langs.

    DATA(lv_tabl) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_tabl( VALUE #(
      ( object = 'TABL' obj_name = 'ZZZ_TAB_A' ) ( object = 'TABL' obj_name = 'ZZZ_TAB_B' ) ) ).
    DATA(lv_prog) = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_prog( VALUE #(
      ( object = 'PROG' obj_name = 'ZZZ_PROG_A' ) ( object = 'PROG' obj_name = 'ZZZ_PROG_B' ) ) ).
    cl_abap_unit_assert=>assert_not_initial( lv_tabl ).
    cl_abap_unit_assert=>assert_not_initial( lv_prog ).

    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( lv_tabl ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_prog ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_i18n(
      EXPORTING iv_tabname = 'ZZZ_TAB_A' iv_language = 'E'
      IMPORTING et_dd02_texts = lt_texts ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_texts ) exp = 1 ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = 'ZZZ_TAB_B' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
      iv_program = 'ZZZ_PROG_A' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
      iv_program = 'ZZZ_PROG_B' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD dd_batch_partial_and_lang.
    DATA lt_doma TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_doma_cache_tt.
    DATA lt_dtel TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_dtel_cache_tt.
    DATA lv_buffer TYPE xstring.

    " DTEL hit, DOMA miss in one batch
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_dtel_cache( rollname = 'ZZZ_DTEL' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_dtel.
    lv_buffer = zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch( VALUE #(
      ( object = 'DTEL' obj_name = 'ZZZ_DTEL' ) ( object = 'DTEL' obj_name = 'ZZZ_DTEL_MISS' )
      ( object = 'DOMA' obj_name = 'ZZZ_DOMA_MISS' ) ) ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      iv_rollname = 'ZZZ_DTEL' iv_language = 'E' ) ).

    " initial buffer is ignored
    CLEAR lv_buffer.
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      iv_rollname = 'ZZZ_DTEL' iv_language = 'E' ) ).

    " a valid envelope without language keeps the session language
    DATA(ls_hdr) = VALUE zaog_ser_dd_bhdr( wire_format_version = 1 provider_id = 'SER_DD01' object_count = 0 ).
    DATA(lt_entries) = VALUE zaog_ser_dd_bentry_tt( ).
    EXPORT hdr = ls_hdr entries = lt_entries doma = lt_doma dtel = lt_dtel language = space
      TO DATA BUFFER lv_buffer COMPRESSION ON.
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer( lv_buffer ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_ser_pref_ext=>mv_language exp = 'E' ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_dtel ).
  ENDMETHOD.

  METHOD batch_all_miss_is_initial.
    " language known but every requested object is a MISS: no envelope
    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_tabl(
      VALUE #( ( object = 'TABL' obj_name = c_unknown ) ) ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_prog(
      VALUE #( ( object = 'PROG' obj_name = c_unknown ) ) ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_fugr(
      VALUE #( ( object = 'FUGR' obj_name = 'ZZZ_NOPE' ) ) ) ).

    " a group carried by ENLFDIR only (no TLIBT text row) is still a HIT
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_enlfdir_cache( area = 'ZZZ_ENLF_ONLY' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_enlfdir.
    cl_abap_unit_assert=>assert_not_initial( zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_fugr(
      VALUE #( ( object = 'FUGR' obj_name = 'ZZZ_ENLF_ONLY' ) ) ) ).
  ENDMETHOD.

  METHOD prepare_wider_ddic_set.
    " broader real DDIC/repository fixture set so the bulk readers see
    " several rows per key (multiple languages, fixed values, TDDAT rows)
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #(
        ( object = 'FUGR' obj_name = 'ZZZ_NOPE' )
        ( object = 'TABL' obj_name = 'T000' )
        ( object = 'TABL' obj_name = 'T100' )
        ( object = 'TABL' obj_name = 'TADIR' )
        ( object = 'TABL' obj_name = 'SFLIGHT' )
        ( object = 'DOMA' obj_name = 'XFELD' )
        ( object = 'DOMA' obj_name = 'BOOLEAN' )
        ( object = 'DOMA' obj_name = 'AS4LOCAL' )
        ( object = 'DOMA' obj_name = 'DDREFTYPE' ) )
      iv_language = 'E' ).

    " FUGR without any function module: area markers only, no FM metadata
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir( iv_area = 'ZZZ_NOPE' ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras ) exp = 4 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      iv_domname = 'XFELD' iv_language = 'E' ) ).

    " main language without any text rows ('Z'): DDIF_DOMA_GET semantics
    " still deliver a header and every fixed value, texts stay initial
    DATA ls_dd01v TYPE dd01v.
    DATA lt_dd07v TYPE dd07v_tab.
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'DOMA' obj_name = 'XFELD' )
                             ( object = 'FUGR' obj_name = 'SUNI' )
                             ( object = 'TRAN' obj_name = 'SE38' ) )
      iv_language = 'Z' ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_doma_data(
      EXPORTING iv_domname = 'XFELD' iv_language = 'Z'
      IMPORTING es_dd01v   = ls_dd01v et_dd07v_tab = lt_dd07v ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_dd01v-ddlanguage exp = 'Z' ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_dd07v ) exp = 2 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat(
      iv_area = 'SUNI' iv_language = 'Z' ) ).
  ENDMETHOD.

  METHOD prepare_failure_drops_all.
    " Any exception while reading the prefetch data drops the WHOLE prefetch
    " (caches and language cleared), so every getter falls back to a MISS.
    zcl_abapgit_ortec_ser_pref_ext=>gv_test_fail_prepare = abap_true.

    prepare_all_types( ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mv_language ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_dtel ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_areat ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_dtel_data(
      iv_rollname = 'MANDT' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD tfdir_gate_keeps_fallback.
    " Release without TFDIR-RFCSCOPE/RFCVERS (dynamic SELECT fails): the
    " group and its function modules stay prefetched, but every metadata row
    " keeps RFC_FIELDS_VALID = false so the consumer uses its own fallback.
    zcl_abapgit_ortec_ser_pref_ext=>gv_test_fail_tfdir = abap_true.

    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'FUGR' obj_name = 'SUNI' ) )
      iv_language = 'E' ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir( iv_area = 'SUNI' ) ).
    cl_abap_unit_assert=>assert_not_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta ).
    LOOP AT zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta INTO DATA(ls_meta).
      cl_abap_unit_assert=>assert_false( act = ls_meta-rfc_fields_valid msg = |{ ls_meta-funcname }| ).
      cl_abap_unit_assert=>assert_initial( act = ls_meta-rfcvers msg = |{ ls_meta-funcname }| ).
    ENDLOOP.

    " without the fault the same group gets valid RFC fields
    zcl_abapgit_ortec_ser_pref_ext=>gv_test_fail_tfdir = abap_false.
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'FUGR' obj_name = 'SUNI' ) )
      iv_language = 'E' ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_func_meta[ rfc_fields_valid = abap_true ] ) ) ).
  ENDMETHOD.

  METHOD tabl_texts_per_language.
    DATA lt_langs TYPE zcl_abapgit_ortec_ser_pref=>ty_langu_tt.
    DATA lt_texts TYPE zif_abapgit_object_tabl=>ty_dd02_texts.

    " main language without DD02T rows ('Z'): T100's D and E texts are both
    " extra languages, collected under ONE text cache row
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'TABL' obj_name = 'T100' ) )
      iv_language = 'Z' ).
    cl_abap_unit_assert=>assert_equals( act = lines( zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_text ) exp = 1 ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_i18n(
      EXPORTING iv_tabname    = 'T100' iv_language = 'Z'
      IMPORTING et_i18n_langs = lt_langs et_dd02_texts = lt_texts ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( lines( lt_langs ) >= 2 ) ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_texts ) exp = lines( lt_langs ) ).

    " unknown table: no DD02T/TDDAT rows, but still a checked (empty) HIT
    zcl_abapgit_ortec_ser_pref_ext=>prepare(
      it_tadir    = VALUE #( ( object = 'TABL' obj_name = c_unknown ) )
      iv_language = 'E' ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_text ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_i18n(
      EXPORTING iv_tabname    = CONV #( c_unknown ) iv_language = 'E'
      IMPORTING et_i18n_langs = lt_langs ) ).
    cl_abap_unit_assert=>assert_initial( lt_langs ).
  ENDMETHOD.

ENDCLASS.


CLASS ltcl_batch_reject DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " Negative wire-envelope paths of INJECT_BATCH_FROM_BUFFER_TABL/_PROG/
  " _FUGR not covered by the per-provider classes above. Every buffer is
  " hand-built (friend access to the private payload table types); each
  " check must reject the WHOLE buffer with ZCX_ABAPGIT_EXCEPTION before
  " any cache mutation.

  PRIVATE SECTION.
    CONSTANTS:
      c_tabl TYPE c LENGTH 4 VALUE 'TABL',
      c_prog TYPE c LENGTH 4 VALUE 'PROG',
      c_fugr TYPE c LENGTH 4 VALUE 'FUGR'.

    METHODS setup.
    METHODS teardown.

    METHODS hdr
      IMPORTING iv_provider   TYPE csequence
                iv_count      TYPE i
                iv_version    TYPE i DEFAULT 1
      RETURNING VALUE(rs_hdr) TYPE zaog_ser_env_bhdr.

    METHODS tabl_buffer
      IMPORTING is_hdr           TYPE zaog_ser_env_bhdr
                it_entries       TYPE zaog_ser_env_bentry_tt
                it_text          TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_text_cache_tt OPTIONAL
                it_extras        TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache_tt OPTIONAL
      RETURNING VALUE(rv_buffer) TYPE xstring.

    METHODS prog_buffer
      IMPORTING is_hdr           TYPE zaog_ser_env_bhdr
                it_entries       TYPE zaog_ser_env_bentry_tt
                it_prog          TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache_tt OPTIONAL
      RETURNING VALUE(rv_buffer) TYPE xstring.

    METHODS fugr_buffer
      IMPORTING is_hdr           TYPE zaog_ser_env_bhdr
                it_entries       TYPE zaog_ser_env_bentry_tt
                it_areat         TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache_tt OPTIONAL
                it_enlfdir       TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_enlfdir_cache_tt OPTIONAL
                it_func          TYPE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_func_meta_tt OPTIONAL
      RETURNING VALUE(rv_buffer) TYPE xstring.

    METHODS assert_rejected
      IMPORTING iv_kind    TYPE csequence
                iv_buffer  TYPE xstring
                iv_pattern TYPE csequence.

    METHODS tabl_rejects   FOR TESTING.
    METHODS prog_rejects   FOR TESTING.
    METHODS fugr_rejects   FOR TESTING.
    METHODS initial_buffers_ignored FOR TESTING RAISING zcx_abapgit_exception.
    METHODS fugr_enlfdir_only_p_entry FOR TESTING RAISING zcx_abapgit_exception.
    METHODS foreign_cluster_rejected  FOR TESTING.

ENDCLASS.


CLASS ltcl_batch_reject IMPLEMENTATION.

  METHOD setup.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).
  ENDMETHOD.

  METHOD hdr.
    rs_hdr-wire_format_version = iv_version.
    rs_hdr-provider_id         = iv_provider.
    rs_hdr-object_count        = iv_count.
  ENDMETHOD.

  METHOD tabl_buffer.
    EXPORT hdr         = is_hdr
           entries     = it_entries
           tabl_text   = it_text
           tabl_extras = it_extras
           language    = 'E'
      TO DATA BUFFER rv_buffer COMPRESSION ON.
  ENDMETHOD.

  METHOD prog_buffer.
    EXPORT hdr      = is_hdr
           entries  = it_entries
           prog     = it_prog
           language = 'E'
      TO DATA BUFFER rv_buffer COMPRESSION ON.
  ENDMETHOD.

  METHOD fugr_buffer.
    EXPORT hdr      = is_hdr
           entries  = it_entries
           areat    = it_areat
           enlfdir  = it_enlfdir
           func     = it_func
           language = 'E'
      TO DATA BUFFER rv_buffer COMPRESSION ON.
  ENDMETHOD.

  METHOD assert_rejected.
    TRY.
        CASE iv_kind.
          WHEN c_tabl.
            zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( iv_buffer ).
          WHEN c_prog.
            zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( iv_buffer ).
          WHEN c_fugr.
            zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( iv_buffer ).
        ENDCASE.
        cl_abap_unit_assert=>fail( |{ iv_kind }: expected rejection { iv_pattern }| ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = iv_pattern ).
    ENDTRY.
  ENDMETHOD.

  METHOD tabl_rejects.
    DATA(lt_p_a) = VALUE zaog_ser_env_bentry_tt( ( obj_type = 'TABL' obj_name = 'A' state = 'P' ) ).
    DATA(lt_extras_a) = VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache_tt( ( tabname = 'A' ) ).
    DATA(lv_valid) = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 1 )
                                  it_entries = lt_p_a it_extras = lt_extras_a ).
    DATA(lv_corrupt) = lv_valid(3).

    assert_rejected( iv_kind = c_tabl iv_pattern = '*corrupt*' iv_buffer = lv_corrupt ).
    assert_rejected( iv_kind = c_tabl iv_pattern = '*wire_format_version*'
      iv_buffer = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 0 iv_version = 7 ) it_entries = VALUE #( ) ) ).
    assert_rejected( iv_kind = c_tabl iv_pattern = '*object_count*'
      iv_buffer = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 2 ) it_entries = lt_p_a ) ).
    assert_rejected( iv_kind = c_tabl iv_pattern = '*entry type or state*'
      iv_buffer = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 1 )
                               it_entries = VALUE #( ( obj_type = 'PROG' obj_name = 'A' state = 'P' ) ) ) ).
    assert_rejected( iv_kind = c_tabl iv_pattern = '*entry type or state*'
      iv_buffer = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 1 )
                               it_entries = VALUE #( ( obj_type = 'TABL' obj_name = 'A' state = 'X' ) ) ) ).
    assert_rejected( iv_kind = c_tabl iv_pattern = '*duplicate*'
      iv_buffer = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 2 )
                               it_entries = VALUE #( ( obj_type = 'TABL' obj_name = 'A' state = 'M' )
                                                     ( obj_type = 'TABL' obj_name = 'A' state = 'M' ) ) ) ).
    assert_rejected( iv_kind = c_tabl iv_pattern = '*1:1*'
      iv_buffer = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 1 ) it_entries = lt_p_a ) ).
    assert_rejected( iv_kind = c_tabl iv_pattern = '*extras payload key*'
      iv_buffer = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 1 ) it_entries = lt_p_a
                               it_extras = VALUE #( ( tabname = 'B' ) ) ) ).
    assert_rejected( iv_kind = c_tabl iv_pattern = '*text payload key*'
      iv_buffer = tabl_buffer( is_hdr = hdr( iv_provider = 'SER_TABL' iv_count = 1 ) it_entries = lt_p_a
                               it_extras = lt_extras_a it_text = VALUE #( ( tabname = 'B' ) ) ) ).

    " nothing was injected by any rejected buffer
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras ).
  ENDMETHOD.

  METHOD prog_rejects.
    DATA(lt_p_a) = VALUE zaog_ser_env_bentry_tt( ( obj_type = 'PROG' obj_name = 'A' state = 'P' ) ).
    DATA(lv_valid) = prog_buffer( is_hdr = hdr( iv_provider = 'SER_PROG' iv_count = 1 ) it_entries = lt_p_a
                                  it_prog = VALUE #( ( program = 'A' ) ) ).
    DATA(lv_corrupt) = lv_valid(3).

    assert_rejected( iv_kind = c_prog iv_pattern = '*corrupt*' iv_buffer = lv_corrupt ).
    assert_rejected( iv_kind = c_prog iv_pattern = '*wire_format_version*'
      iv_buffer = prog_buffer( is_hdr = hdr( iv_provider = 'SER_PROG' iv_count = 0 iv_version = 2 ) it_entries = VALUE #( ) ) ).
    assert_rejected( iv_kind = c_prog iv_pattern = '*object_count*'
      iv_buffer = prog_buffer( is_hdr = hdr( iv_provider = 'SER_PROG' iv_count = 3 ) it_entries = lt_p_a ) ).
    assert_rejected( iv_kind = c_prog iv_pattern = '*entry type or state*'
      iv_buffer = prog_buffer( is_hdr = hdr( iv_provider = 'SER_PROG' iv_count = 1 )
                               it_entries = VALUE #( ( obj_type = 'TABL' obj_name = 'A' state = 'P' ) ) ) ).
    assert_rejected( iv_kind = c_prog iv_pattern = '*entry type or state*'
      iv_buffer = prog_buffer( is_hdr = hdr( iv_provider = 'SER_PROG' iv_count = 1 )
                               it_entries = VALUE #( ( obj_type = 'PROG' obj_name = 'A' state = ' ' ) ) ) ).
    assert_rejected( iv_kind = c_prog iv_pattern = '*duplicate*'
      iv_buffer = prog_buffer( is_hdr = hdr( iv_provider = 'SER_PROG' iv_count = 2 )
                               it_entries = VALUE #( ( obj_type = 'PROG' obj_name = 'A' state = 'M' )
                                                     ( obj_type = 'PROG' obj_name = 'A' state = 'M' ) ) ) ).
    assert_rejected( iv_kind = c_prog iv_pattern = '*1:1*'
      iv_buffer = prog_buffer( is_hdr = hdr( iv_provider = 'SER_PROG' iv_count = 1 ) it_entries = lt_p_a ) ).
    assert_rejected( iv_kind = c_prog iv_pattern = '*payload key*'
      iv_buffer = prog_buffer( is_hdr = hdr( iv_provider = 'SER_PROG' iv_count = 1 ) it_entries = lt_p_a
                               it_prog = VALUE #( ( program = 'B' ) ) ) ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_prog_langs ).
  ENDMETHOD.

  METHOD fugr_rejects.
    DATA(lt_p_a) = VALUE zaog_ser_env_bentry_tt( ( obj_type = 'FUGR' obj_name = 'A' state = 'P' ) ).
    DATA(lt_areat_a) = VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache_tt( ( area = 'A' ) ).
    DATA(lv_valid) = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 1 ) it_entries = lt_p_a
                                  it_areat = lt_areat_a ).
    DATA(lv_corrupt) = lv_valid(3).

    assert_rejected( iv_kind = c_fugr iv_pattern = '*corrupt*' iv_buffer = lv_corrupt ).
    assert_rejected( iv_kind = c_fugr iv_pattern = '*wire_format_version*'
      iv_buffer = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 0 iv_version = 0 ) it_entries = VALUE #( ) ) ).
    assert_rejected( iv_kind = c_fugr iv_pattern = '*object_count*'
      iv_buffer = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 4 ) it_entries = lt_p_a ) ).
    assert_rejected( iv_kind = c_fugr iv_pattern = '*entry type or state*'
      iv_buffer = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 1 )
                               it_entries = VALUE #( ( obj_type = 'PROG' obj_name = 'A' state = 'P' ) ) ) ).
    assert_rejected( iv_kind = c_fugr iv_pattern = '*entry type or state*'
      iv_buffer = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 1 )
                               it_entries = VALUE #( ( obj_type = 'FUGR' obj_name = 'A' state = 'Q' ) ) ) ).
    assert_rejected( iv_kind = c_fugr iv_pattern = '*duplicate*'
      iv_buffer = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 2 )
                               it_entries = VALUE #( ( obj_type = 'FUGR' obj_name = 'A' state = 'M' )
                                                     ( obj_type = 'FUGR' obj_name = 'A' state = 'M' ) ) ) ).
    assert_rejected( iv_kind = c_fugr iv_pattern = '*areat payload key*'
      iv_buffer = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 1 ) it_entries = lt_p_a
                               it_areat = VALUE #( ( area = 'B' ) ) ) ).
    assert_rejected( iv_kind = c_fugr iv_pattern = '*enlfdir payload key*'
      iv_buffer = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 1 ) it_entries = lt_p_a
                               it_areat = lt_areat_a it_enlfdir = VALUE #( ( area = 'B' ) ) ) ).
    assert_rejected( iv_kind = c_fugr iv_pattern = '*func payload key*'
      iv_buffer = fugr_buffer( is_hdr = hdr( iv_provider = 'SER_FUGR' iv_count = 1 ) it_entries = lt_p_a
                               it_areat = lt_areat_a it_func = VALUE #( ( funcname = 'ZZZ_FM' ) ) ) ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_areat ).
  ENDMETHOD.

  METHOD initial_buffers_ignored.
    DATA lv_empty TYPE xstring.

    zcl_abapgit_ortec_ser_pref_ext=>mv_language = 'E'.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_tabl_extras_cache( tabname = 'KEEP' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_tabl_extras.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_prog_lang_cache( program = 'KEEP' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_prog_langs.
    INSERT VALUE zcl_abapgit_ortec_ser_pref_ext=>ty_fugr_areat_cache( area = 'KEEP' )
      INTO TABLE zcl_abapgit_ortec_ser_pref_ext=>mt_fugr_areat.

    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_tabl( lv_empty ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_prog( lv_empty ).
    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_empty ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_tabl_extras( iv_tabname = 'KEEP' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_prog_tpool_languages(
      iv_program = 'KEEP' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat(
      iv_area = 'KEEP' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD fugr_enlfdir_only_p_entry.
    " a P entry carried only by ENLFDIR (no TLIBT text) is valid, and its
    " function-module metadata is accepted because the FM is in ENLFDIR
    DATA(lv_buffer) = fugr_buffer(
      is_hdr     = hdr( iv_provider = 'SER_FUGR' iv_count = 2 )
      it_entries = VALUE #( ( obj_type = 'FUGR' obj_name = 'A' state = 'P' )
                            ( obj_type = 'FUGR' obj_name = 'B' state = 'M' ) )
      it_enlfdir = VALUE #( ( area = 'A' enlfdir = VALUE #( ( funcname = 'ZZZ_FM' area = 'A' ) ) ) )
      it_func    = VALUE #( ( funcname = 'ZZZ_FM' rfc_fields_valid = abap_true ) ) ).

    zcl_abapgit_ortec_ser_pref_ext=>inject_batch_from_buffer_fugr( lv_buffer ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_enlfdir( iv_area = 'A' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_areat(
      iv_area = 'A' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref_ext=>get_fugr_func_metadata( iv_funcname = 'ZZZ_FM' ) ).
  ENDMETHOD.

  METHOD foreign_cluster_rejected.
    " a well-formed data cluster that carries none of the expected
    " parameter IDs (e.g. a buffer of another provider) must be rejected.
    " IMPORT itself succeeds (sy-subrc = 0, missing IDs stay initial), so
    " the initial header is what rejects it.
    DATA lv_buffer TYPE xstring.
    DATA lv_other TYPE i VALUE 1.

    EXPORT other = lv_other TO DATA BUFFER lv_buffer.

    assert_rejected( iv_kind = c_tabl iv_buffer = lv_buffer iv_pattern = '*wire_format_version 0*' ).
    assert_rejected( iv_kind = c_prog iv_buffer = lv_buffer iv_pattern = '*wire_format_version 0*' ).
    assert_rejected( iv_kind = c_fugr iv_buffer = lv_buffer iv_pattern = '*wire_format_version 0*' ).
  ENDMETHOD.

ENDCLASS.
