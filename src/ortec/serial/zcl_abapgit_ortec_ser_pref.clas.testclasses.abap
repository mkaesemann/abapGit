CLASS ltcl_ser_pref_units DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_ser_pref DEFINITION LOCAL FRIENDS ltcl_msag_batch_wire ltcl_ser_pref_units.

CLASS ltcl_msag_batch_wire DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  " SER-SLICE-3 Phase 6 (serialization_slice_3_msag.md):
  " EXTRACT_FOR_BATCH / INJECT_BATCH_FROM_BUFFER wire-envelope contract for
  " the MSAG (T100/T100A/T100T) provider, mirroring
  " ZCL_ABAPGIT_ORTEC_SER_PREF_OO's LTCL_OO_BATCH_WIRE test class exactly.
  " No live MSAG objects are read from the database - fixtures are seeded
  " directly into the private MT_MSAG cache via friend access, with
  " MV_LANGUAGE set the same way PREPARE() itself would leave it, so every
  " test is deterministic and independent of live SAP Basis DDIC content.
  " MT_DOKIL/MV_DOKIL_PREPARED are explicitly OUT OF SCOPE for this batch
  " envelope - see INJECT_DOES_NOT_TOUCH_DOKIL for the regression proving
  " that boundary

  PRIVATE SECTION.
    METHODS setup.
    METHODS teardown.

    METHODS seed_msag
      IMPORTING iv_msg_id TYPE rglif-message_id
                iv_msgnr  TYPE t100-msgnr DEFAULT '000'
                iv_langu  TYPE spras DEFAULT 'D'
                iv_text   TYPE t100-text DEFAULT 'Message text'.

    METHODS build_raw_buffer
      IMPORTING is_hdr           TYPE zaog_ser_env_bhdr
                it_entries       TYPE zaog_ser_env_bentry_tt
      RETURNING VALUE(rv_buffer) TYPE xstring.
    METHODS read_envelope
      IMPORTING iv_buffer  TYPE xstring
      EXPORTING es_hdr     TYPE zaog_ser_env_bhdr
                et_entries TYPE zaog_ser_env_bentry_tt.

    METHODS small_message_class_one_row     FOR TESTING RAISING zcx_abapgit_exception.
    METHODS message_class_multiple_msgnrs   FOR TESTING RAISING zcx_abapgit_exception.
    METHODS multiple_languages_round_trip   FOR TESTING RAISING zcx_abapgit_exception.
    METHODS namespaced_name_round_trip      FOR TESTING RAISING zcx_abapgit_exception.
    METHODS mixed_msag_batch_partial        FOR TESTING RAISING zcx_abapgit_exception.
    METHODS all_miss_batch_is_initial       FOR TESTING.
    METHODS reject_unknown_version          FOR TESTING.
    METHODS reject_duplicate_entries        FOR TESTING.
    METHODS reject_count_mismatch           FOR TESTING.
    METHODS reject_corrupt_import           FOR TESTING.
    METHODS cross_batch_isolation           FOR TESTING RAISING zcx_abapgit_exception.
    METHODS full_round_trip_byte_ident      FOR TESTING RAISING zcx_abapgit_exception.
    METHODS extract_no_msag_objects_empty   FOR TESTING.
    METHODS extract_not_prepared_empty      FOR TESTING.
    METHODS inject_does_not_touch_dokil     FOR TESTING RAISING zcx_abapgit_exception.
    METHODS extract_dokil_prefix_range      FOR TESTING RAISING zcx_abapgit_exception.
    METHODS extract_dokil_prefix_no_match   FOR TESTING RAISING zcx_abapgit_exception.

ENDCLASS.


CLASS ltcl_msag_batch_wire IMPLEMENTATION.

  METHOD setup.
    zcl_abapgit_ortec_ser_pref=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ser_pref=>clear( ).
  ENDMETHOD.

  METHOD seed_msag.
    DATA ls_t100  TYPE t100.
    DATA ls_t100t TYPE t100t.

    IF NOT line_exists( zcl_abapgit_ortec_ser_pref=>mt_msag[ msg_id = iv_msg_id ] ).
      INSERT VALUE #( msg_id = iv_msg_id
                       data   = VALUE #( t100a = VALUE #( arbgb = iv_msg_id ) ) )
        INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_msag.
    ENDIF.

    ls_t100-arbgb = iv_msg_id.
    ls_t100-msgnr = iv_msgnr.
    ls_t100-sprsl = iv_langu.
    ls_t100-text  = iv_text.

    ls_t100t-arbgb = iv_msg_id.
    ls_t100t-sprsl = iv_langu.
    ls_t100t-stext = iv_text.

    READ TABLE zcl_abapgit_ortec_ser_pref=>mt_msag ASSIGNING FIELD-SYMBOL(<ls_cache>)
      WITH TABLE KEY msg_id = iv_msg_id.

    IF iv_langu = zcl_abapgit_ortec_ser_pref=>mv_language.
      APPEND ls_t100 TO <ls_cache>-data-t100.
    ELSE.
      APPEND ls_t100 TO <ls_cache>-data-t100_i18n.
    ENDIF.
    APPEND ls_t100t TO <ls_cache>-data-t100t.
  ENDMETHOD.

  METHOD build_raw_buffer.
    DATA lt_msag TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_cache_tt.

    EXPORT hdr      = is_hdr
           entries  = it_entries
           msag     = lt_msag
           language = 'E'
      TO DATA BUFFER rv_buffer COMPRESSION ON.
  ENDMETHOD.

  METHOD read_envelope.
    DATA lt_msag TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_cache_tt.
    DATA lv_language TYPE spras.

    IMPORT hdr      = es_hdr
           entries  = et_entries
           msag     = lt_msag
           language = lv_language
      FROM DATA BUFFER iv_buffer.
  ENDMETHOD.

  METHOD small_message_class_one_row.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    seed_msag( iv_msg_id = 'ZTEST_SMALL' iv_msgnr = '000' iv_langu = 'D' iv_text = 'Kleine Nachricht' ).

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt( ( object = 'MSAG' obj_name = 'ZTEST_SMALL' ) ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    DATA es_data TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    DATA(rv_found) = zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = 'ZTEST_SMALL' iv_language = 'E'
      IMPORTING es_data = es_data ).

    cl_abap_unit_assert=>assert_true( rv_found ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( es_data-t100t ) ).
    READ TABLE es_data-t100t INDEX 1 INTO DATA(ls_t100t).
    cl_abap_unit_assert=>assert_equals( exp = 'Kleine Nachricht' act = ls_t100t-stext ).
  ENDMETHOD.

  METHOD message_class_multiple_msgnrs.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.

    DO 5 TIMES.
      seed_msag( iv_msg_id = 'ZTEST_MULTI' iv_msgnr = CONV #( sy-index ) iv_langu = 'E'
                 iv_text = |Message { sy-index }| ).
    ENDDO.

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt( ( object = 'MSAG' obj_name = 'ZTEST_MULTI' ) ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    DATA es_data TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = 'ZTEST_MULTI' iv_language = 'E'
      IMPORTING es_data = es_data ).

    cl_abap_unit_assert=>assert_equals( exp = 5 act = lines( es_data-t100 ) ).
    cl_abap_unit_assert=>assert_equals( exp = 5 act = lines( es_data-t100t ) ).
  ENDMETHOD.

  METHOD multiple_languages_round_trip.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    seed_msag( iv_msg_id = 'ZTEST_LANG' iv_msgnr = '000' iv_langu = 'E' iv_text = 'English text' ).
    seed_msag( iv_msg_id = 'ZTEST_LANG' iv_msgnr = '000' iv_langu = 'D' iv_text = 'German text' ).
    seed_msag( iv_msg_id = 'ZTEST_LANG' iv_msgnr = '000' iv_langu = 'F' iv_text = 'French text' ).

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt( ( object = 'MSAG' obj_name = 'ZTEST_LANG' ) ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    DATA et_i18n_langs TYPE zcl_abapgit_ortec_ser_pref=>ty_langu_tt.
    DATA et_t100t      TYPE zcl_abapgit_ortec_ser_pref=>ty_t100t_tt.
    DATA et_t100_i18n  TYPE zcl_abapgit_ortec_ser_pref=>ty_t100_tt.
    DATA(rv_found) = zcl_abapgit_ortec_ser_pref=>get_msag_i18n_data(
      EXPORTING iv_msg_id = 'ZTEST_LANG' iv_language = 'E'
      IMPORTING et_i18n_langs = et_i18n_langs et_t100t = et_t100t et_t100_i18n = et_t100_i18n ).

    cl_abap_unit_assert=>assert_true( rv_found ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( et_i18n_langs ) ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( et_t100_i18n ) ).
  ENDMETHOD.

  METHOD namespaced_name_round_trip.
    " CHAR40-safe round trip, mirroring the OO/DD provider's identical
    " check for the OBJ_NAME (SOBJ_NAME) field.
    DATA(lv_msg_id) = CONV rglif-message_id( '/NS/ZTEST_MSG' ).
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    seed_msag( iv_msg_id = lv_msg_id iv_langu = 'D' iv_text = 'Namespaced message' ).

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt( ( object = 'MSAG' obj_name = CONV #( lv_msg_id ) ) ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    DATA(rv_found) = zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = lv_msg_id iv_language = 'E' ).
    cl_abap_unit_assert=>assert_true( rv_found ).
  ENDMETHOD.

  METHOD mixed_msag_batch_partial.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    seed_msag( iv_msg_id = 'ZTEST_PRESENT' iv_langu = 'D' iv_text = 'Present message' ).

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'MSAG' obj_name = 'ZTEST_PRESENT' )
      ( object = 'MSAG' obj_name = 'ZTEST_ABSENT' ) ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    DATA ls_hdr TYPE zaog_ser_env_bhdr.
    DATA lt_entries TYPE zaog_ser_env_bentry_tt.
    read_envelope( EXPORTING iv_buffer = lv_buffer IMPORTING es_hdr = ls_hdr et_entries = lt_entries ).

    READ TABLE lt_entries INTO DATA(ls_present) WITH KEY obj_name = 'ZTEST_PRESENT'.
    cl_abap_unit_assert=>assert_subrc( exp = 0 act = sy-subrc ).
    cl_abap_unit_assert=>assert_equals( exp = 'P' act = ls_present-state ).

    READ TABLE lt_entries INTO DATA(ls_absent) WITH KEY obj_name = 'ZTEST_ABSENT'.
    cl_abap_unit_assert=>assert_subrc( exp = 0 act = sy-subrc ).
    cl_abap_unit_assert=>assert_equals( exp = 'M' act = ls_absent-state ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = ls_absent-actual_bytes ).

    " No cross-contamination: injecting must not expose ZTEST_ABSENT data.
    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZTEST_PRESENT' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZTEST_ABSENT' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD all_miss_batch_is_initial.
    " No PREPARE()-equivalent flag exists on this class - MT_MSAG simply
    " stays empty until PREPARE() populates it, so every lookup below
    " misses and no envelope must be built, mirroring the OO/DD providers'
    " identical "nothing genuinely useful to send" guard.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'MSAG' obj_name = 'ZTEST_NEVER_CACHED' )
      ( object = 'MSAG' obj_name = 'ZTEST_NEVER_CACHED2' ) ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch( lt_tadir ).

    cl_abap_unit_assert=>assert_initial( lv_buffer ).
  ENDMETHOD.

  METHOD reject_unknown_version.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 99
      provider_id         = 'SER_MSAG'
      object_count        = 0 ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = VALUE #( ) ).

    TRY.
        zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*wire_format_version*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_duplicate_entries.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_MSAG'
      object_count        = 2 ).
    DATA(lt_entries) = VALUE zaog_ser_env_bentry_tt(
      ( obj_type = 'MSAG' obj_name = 'ZTEST_DUP' state = 'P' )
      ( obj_type = 'MSAG' obj_name = 'ZTEST_DUP' state = 'P' ) ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = lt_entries ).

    TRY.
        zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*duplicate*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_count_mismatch.
    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr(
      wire_format_version = 1
      provider_id         = 'SER_MSAG'
      object_count        = 5 ).
    DATA(lt_entries) = VALUE zaog_ser_env_bentry_tt(
      ( obj_type = 'MSAG' obj_name = 'ZTEST_ONE' state = 'P' ) ).
    DATA(lv_buffer) = build_raw_buffer( is_hdr = ls_hdr it_entries = lt_entries ).

    TRY.
        zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*object_count*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD reject_corrupt_import.
    DATA(lv_buffer) = build_raw_buffer(
      is_hdr     = VALUE #( wire_format_version = 1 provider_id = 'SER_MSAG' object_count = 0 )
      it_entries = VALUE #( ) ).
    DATA(lv_corrupt) = lv_buffer(3).

    TRY.
        zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_corrupt ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception for a corrupt buffer' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp(
          act = lx_error->get_text( ) exp = '*corrupt*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD cross_batch_isolation.
    " Simulates two sequential worker-style INJECT_BATCH_FROM_BUFFER calls
    " for two independently PREPARE()'d batches - the second call must not
    " retain any of the first batch's cached rows.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    seed_msag( iv_msg_id = 'ZTEST_BATCH_A' iv_langu = 'D' iv_text = 'Batch A' ).
    DATA(lv_buffer_a) = zcl_abapgit_ortec_ser_pref=>extract_for_batch(
      VALUE #( ( object = 'MSAG' obj_name = 'ZTEST_BATCH_A' ) ) ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    seed_msag( iv_msg_id = 'ZTEST_BATCH_B' iv_langu = 'D' iv_text = 'Batch B' ).
    DATA(lv_buffer_b) = zcl_abapgit_ortec_ser_pref=>extract_for_batch(
      VALUE #( ( object = 'MSAG' obj_name = 'ZTEST_BATCH_B' ) ) ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer_a ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZTEST_BATCH_A' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZTEST_BATCH_B' iv_language = 'E' ) ).

    " A pooled worker session is reused for the SECOND dispatch WITHOUT an
    " intervening CLEAR( ) - INJECT_BATCH_FROM_BUFFER itself must clear
    " MT_MSAG, not rely on the caller to do so.
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer_b ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZTEST_BATCH_B' iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZTEST_BATCH_A' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD full_round_trip_byte_ident.
    " Full EXTRACT_FOR_BATCH -> (simulated worker) INJECT_BATCH_FROM_BUFFER
    " -> GET_MSAG_DATA round trip returns byte-identical data to what was
    " originally prepared, for a fixture with several message classes,
    " message numbers and languages. Live serialized-file-set parity
    " against a real MSAG object remains an IT8-only step (no live SAP
    " connectivity this session) - same disclosed boundary DOMA/DTEL/OO
    " had before their own IT8 validation.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    seed_msag( iv_msg_id = 'ZTEST_FULL_A' iv_msgnr = '000' iv_langu = 'E' iv_text = 'Full A EN' ).
    seed_msag( iv_msg_id = 'ZTEST_FULL_A' iv_msgnr = '000' iv_langu = 'D' iv_text = 'Full A DE' ).
    seed_msag( iv_msg_id = 'ZTEST_FULL_A' iv_msgnr = '001' iv_langu = 'E' iv_text = 'Full A EN 2' ).
    seed_msag( iv_msg_id = 'ZTEST_FULL_B' iv_msgnr = '000' iv_langu = 'D' iv_text = 'Full B DE' ).

    DATA es_data_a_before TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    DATA es_data_b_before TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = 'ZTEST_FULL_A' iv_language = 'E' IMPORTING es_data = es_data_a_before ).
    zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = 'ZTEST_FULL_B' iv_language = 'E' IMPORTING es_data = es_data_b_before ).

    DATA(lt_tadir) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( object = 'MSAG' obj_name = 'ZTEST_FULL_A' )
      ( object = 'MSAG' obj_name = 'ZTEST_FULL_B' ) ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch( lt_tadir ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    DATA es_data_a_after TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    DATA es_data_b_after TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = 'ZTEST_FULL_A' iv_language = 'E' IMPORTING es_data = es_data_a_after ).
    zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = 'ZTEST_FULL_B' iv_language = 'E' IMPORTING es_data = es_data_b_after ).

    cl_abap_unit_assert=>assert_equals( exp = es_data_a_before act = es_data_a_after ).
    cl_abap_unit_assert=>assert_equals( exp = es_data_b_before act = es_data_b_after ).
  ENDMETHOD.

  METHOD extract_no_msag_objects_empty.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.

    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch(
      VALUE #( ( object = 'PROG' obj_name = 'SAPMZ_TEST' ) ) ).

    cl_abap_unit_assert=>assert_initial( lv_buffer ).
  ENDMETHOD.

  METHOD extract_not_prepared_empty.
    " PREPARE() was never called - MT_MSAG is empty, so every lookup below
    " misses and EXTRACT_FOR_BATCH must return INITIAL with no DB access,
    " even though the object keys are genuine MSAG rows.
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch(
      VALUE #( ( object = 'MSAG' obj_name = 'ZTEST_ANYTHING' ) ) ).

    cl_abap_unit_assert=>assert_initial( lv_buffer ).
  ENDMETHOD.

  METHOD inject_does_not_touch_dokil.
    " Regression proving the disclosed scope boundary
    " (serialization_slice_3_msag.md): DOKIL is explicitly OUT OF SCOPE
    " for the MSAG batch envelope. MT_DOKIL/MV_DOKIL_PREPARED are seeded
    " directly via friend access (no live DB read needed) and must be
    " left completely untouched by INJECT_BATCH_FROM_BUFFER, even though
    " that call unconditionally clears MT_MSAG.
    INSERT VALUE #( id = 'DE' object = 'ZTEST_SENTINEL' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.

    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    seed_msag( iv_msg_id = 'ZTEST_DOKIL_SCOPE' iv_langu = 'D' iv_text = 'Message text' ).
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_batch(
      VALUE #( ( object = 'MSAG' obj_name = 'ZTEST_DOKIL_SCOPE' ) ) ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_pref=>mt_dokil ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
  ENDMETHOD.

  METHOD extract_dokil_prefix_range.
    " EXTRACT_FOR_OBJECT must return exactly the DOKIL rows whose OBJECT starts with
    " the object name (prefix match), independent of the id. Seeded via friend access.
    DATA lt_dokil TYPE zif_abapgit_definitions=>ty_dokil_tt.
    DATA lt_msag  TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_cache_tt.
    DATA lv_lang  TYPE spras.
    DATA lv_prep  TYPE abap_bool.

    INSERT VALUE #( id = 'DE' object = 'ZFOO' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZFOO_A' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZFOP' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZFON' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'CO' object = 'ZFOO_B' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZAAA' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.

    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'CLAS' obj_name = 'ZFOO' ) ).

    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).
    IMPORT msag = lt_msag dokil = lt_dokil language = lv_lang dokil_prepared = lv_prep
      FROM DATA BUFFER lv_buffer.
    cl_abap_unit_assert=>assert_equals( exp = 3 act = lines( lt_dokil ) ).
    LOOP AT lt_dokil INTO DATA(ls_dokil).
      cl_abap_unit_assert=>assert_true( boolc( ls_dokil-object CP 'ZFOO*' ) ).
    ENDLOOP.
  ENDMETHOD.

  METHOD extract_dokil_prefix_no_match.
    " Prefix sorts after every entry / between entries: nothing may be returned.
    INSERT VALUE #( id = 'DE' object = 'ZAAA' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZFOP' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'CLAS' obj_name = 'ZZZZ' ) ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'CLAS' obj_name = 'ZFOO' ) ) ).
  ENDMETHOD.

ENDCLASS.

"! ABAP SQL test doubles for every table the prefetch reads (T100A, T100, T100T, DOKIL)
"! and DOCU_READ reads for the long text content (DOKHL, DOKTL), seeded with fictitious
"! objects, so no test depends on live SAP content.
CLASS ltc_fixture DEFINITION FOR TESTING FINAL.

  PUBLIC SECTION.
    "! Message class with 2 texts in E, 1 translation in D and short texts in E and D
    CONSTANTS c_msag TYPE rglif-message_id VALUE 'ZTEST_ORTEC_MSAG'.
    "! Class with method documentation (CO) in D and E and attribute documentation (CA) in E
    CONSTANTS c_class TYPE tadir-obj_name VALUE 'ZCL_ORTEC_TEST_DOCU'.

    TYPES ty_dokhl_tt TYPE STANDARD TABLE OF dokhl WITH DEFAULT KEY.
    TYPES ty_doktl_tt TYPE STANDARD TABLE OF doktl WITH DEFAULT KEY.

    CLASS-METHODS create_environment
      RETURNING VALUE(ri_environment) TYPE REF TO if_osql_test_environment.
    CLASS-METHODS seed_msag
      IMPORTING ii_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS seed_docu
      IMPORTING ii_environment TYPE REF TO if_osql_test_environment.

  PRIVATE SECTION.
    CLASS-METHODS add_docu
      IMPORTING iv_id      TYPE dokil-id
                iv_object  TYPE dokil-object
                iv_langu   TYPE dokil-langu
                it_text    TYPE string_table
      CHANGING  ct_dokil   TYPE zif_abapgit_definitions=>ty_dokil_tt
                ct_dokhl   TYPE ty_dokhl_tt
                ct_doktl   TYPE ty_doktl_tt.

ENDCLASS.


CLASS ltc_fixture IMPLEMENTATION.

  METHOD create_environment.
    ri_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'T100A' )
      ( 'T100' )
      ( 'T100T' )
      ( 'DOKIL' )
      ( 'DOKHL' )
      ( 'DOKTL' ) ) ).
  ENDMETHOD.

  METHOD seed_msag.
    DATA lt_t100a TYPE STANDARD TABLE OF t100a WITH DEFAULT KEY.
    DATA lt_t100 TYPE STANDARD TABLE OF t100 WITH DEFAULT KEY.
    DATA lt_t100t TYPE STANDARD TABLE OF t100t WITH DEFAULT KEY.
    DATA lt_dokil TYPE STANDARD TABLE OF dokil WITH DEFAULT KEY.

    lt_t100a = VALUE #( ( arbgb = c_msag masterlang = 'E' stext = 'ORTEC test message class' ) ).
    lt_t100 = VALUE #(
      ( sprsl = 'E' arbgb = c_msag msgnr = '000' text = 'First message' )
      ( sprsl = 'E' arbgb = c_msag msgnr = '001' text = 'Second message' )
      ( sprsl = 'D' arbgb = c_msag msgnr = '000' text = 'Erste Nachricht' ) ).
    lt_t100t = VALUE #(
      ( sprsl = 'D' arbgb = c_msag stext = 'ORTEC Testnachrichtenklasse' )
      ( sprsl = 'E' arbgb = c_msag stext = 'ORTEC test message class' ) ).
    " Message long text: DOKIL object = message class + number, found by the prefix index
    lt_dokil = VALUE #( ( id = 'NA' object = |{ c_msag }000| langu = 'E' typ = 'E' version = '0001'
                          masterlang = abap_true txtlines = 1 dokstate = 'A' ) ).

    ii_environment->insert_test_data( lt_t100a ).
    ii_environment->insert_test_data( lt_t100 ).
    ii_environment->insert_test_data( lt_t100t ).
    ii_environment->insert_test_data( lt_dokil ).
  ENDMETHOD.

  METHOD seed_docu.
    DATA lt_dokil TYPE zif_abapgit_definitions=>ty_dokil_tt.
    DATA lt_dokhl TYPE ty_dokhl_tt.
    DATA lt_doktl TYPE ty_doktl_tt.
    DATA lv_method TYPE dokil-object.
    DATA lv_attribute TYPE dokil-object.

    " Sub-object documentation: first 30 characters = class name, then the component
    lv_method = c_class.
    lv_method+30 = 'DESCRIBE_BY_NAME'.
    lv_attribute = c_class.
    lv_attribute+30 = 'MV_KIND'.

    add_docu( EXPORTING iv_id     = 'CO'
                        iv_object = lv_method
                        iv_langu  = 'D'
                        it_text   = VALUE #( ( `Beschreibt einen Typ anhand seines Namens.` ) )
              CHANGING  ct_dokil  = lt_dokil
                        ct_dokhl  = lt_dokhl
                        ct_doktl  = lt_doktl ).
    add_docu( EXPORTING iv_id     = 'CO'
                        iv_object = lv_method
                        iv_langu  = 'E'
                        it_text   = VALUE #( ( `Describes a type by its name.` ) ( `Second line.` ) )
              CHANGING  ct_dokil  = lt_dokil
                        ct_dokhl  = lt_dokhl
                        ct_doktl  = lt_doktl ).
    add_docu( EXPORTING iv_id     = 'CA'
                        iv_object = lv_attribute
                        iv_langu  = 'E'
                        it_text   = VALUE #( ( `Kind of the type.` ) )
              CHANGING  ct_dokil  = lt_dokil
                        ct_dokhl  = lt_dokhl
                        ct_doktl  = lt_doktl ).

    ii_environment->insert_test_data( lt_dokil ).
    ii_environment->insert_test_data( lt_dokhl ).
    ii_environment->insert_test_data( lt_doktl ).
  ENDMETHOD.

  METHOD add_docu.
    DATA ls_dokhl TYPE dokhl.
    DATA ls_doktl TYPE doktl.

    APPEND VALUE #( id = iv_id object = iv_object langu = iv_langu typ = 'E' version = '0001'
                    masterlang = xsdbool( iv_langu = 'E' ) txtlines = lines( it_text ) dokstate = 'A' )
      TO ct_dokil.

    ls_dokhl-id         = iv_id.
    ls_dokhl-object     = iv_object.
    ls_dokhl-langu      = iv_langu.
    ls_dokhl-typ        = 'E'.
    ls_dokhl-dokversion = '0001'.
    ls_dokhl-dokstate   = 'A'.
    ls_dokhl-dokform    = 'S_DOCU_SHOW'.
    ls_dokhl-dokstyle   = 'S_DOCUS1'.
    ls_dokhl-dokfuser   = 'TESTER'.
    ls_dokhl-dokfreles  = '756'.
    ls_dokhl-dokfdate   = '20260101'.
    ls_dokhl-dokftime   = '120000'.
    ls_dokhl-dokluser   = 'TESTER'.
    ls_dokhl-doklreles  = '756'.
    ls_dokhl-dokldate   = '20260101'.
    ls_dokhl-dokltime   = '120000'.
    APPEND ls_dokhl TO ct_dokhl.

    LOOP AT it_text INTO DATA(lv_text).
      ls_doktl-id         = iv_id.
      ls_doktl-object     = iv_object.
      ls_doktl-langu      = iv_langu.
      ls_doktl-typ        = 'E'.
      ls_doktl-dokversion = '0001'.
      ls_doktl-line       = sy-tabix.
      ls_doktl-dokformat  = 'AS'.
      ls_doktl-doktext    = lv_text.
      APPEND ls_doktl TO ct_doktl.
    ENDLOOP.
  ENDMETHOD.

ENDCLASS.


"! SERIALIZE_LONGTEXTS_MULTIPLE (CLAS/INTF long texts from the DOKIL prefetch) against
"! the standard ZCL_ABAPGIT_LONGTEXTS->SERIALIZE_MULTIPLE, on the seeded documentation of
"! LTC_FIXTURE=>C_CLASS (method documentation in D and E, attribute documentation in E).
CLASS ltcl_longtexts_multiple DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_class TYPE tadir-obj_name VALUE ltc_fixture=>c_class.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    DATA mv_prefetch_was_active TYPE abap_bool.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.

    METHODS longtext_ids
      RETURNING VALUE(rt_ids) TYPE zif_abapgit_longtexts=>ty_longtext_ids.

    "! Same XML as the standard implementation, with seeded content
    METHODS same_xml_as_standard   FOR TESTING RAISING zcx_abapgit_exception.
    "! Without an active prefetch nothing is written and the caller runs the standard code
    METHODS not_handled_inactive   FOR TESTING RAISING zcx_abapgit_exception.
    "! Prefix object names in different SELECT chunks must not duplicate DOKIL rows
    METHODS prefetch_no_duplicates FOR TESTING.

ENDCLASS.


CLASS ltcl_longtexts_multiple IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = ltc_fixture=>create_environment( ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    ltc_fixture=>seed_docu( gi_environment ).
    mv_prefetch_was_active = zcl_abapgit_ortec_git_switch=>is_serial_prefetch_active( ).
    zcl_abapgit_ortec_ser_pref=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( mv_prefetch_was_active ).
  ENDMETHOD.

  METHOD longtext_ids.
    " Same IDs and names as ZCL_ABAPGIT_OBJECT_CLAS
    APPEND VALUE #( id = 'CA' name = 'LONGTEXTS_CA' ) TO rt_ids.
    APPEND VALUE #( id = 'CO' name = 'LONGTEXTS_CO' ) TO rt_ids.
    APPEND VALUE #( id = 'CE' name = 'LONGTEXTS_CE' ) TO rt_ids.
    APPEND VALUE #( id = 'CT' name = 'LONGTEXTS_CT' ) TO rt_ids.
  ENDMETHOD.

  METHOD same_xml_as_standard.
    DATA lt_tadir    TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA lo_i18n     TYPE REF TO zcl_abapgit_i18n_params.
    DATA li_xml_ortec TYPE REF TO zif_abapgit_xml_output.
    DATA li_xml_std  TYPE REF TO zif_abapgit_xml_output.
    DATA lv_xml_ortec TYPE string.
    DATA lv_xml_std  TYPE string.

    lo_i18n = zcl_abapgit_i18n_params=>new( ).
    APPEND VALUE #( object = 'CLAS' obj_name = c_class ) TO lt_tadir.

    zcl_abapgit_ortec_ser_pref=>prepare_dokil_only( lt_tadir ).
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_true ).

    CREATE OBJECT li_xml_ortec TYPE zcl_abapgit_xml_output.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>serialize_longtexts_multiple(
      iv_object_name  = c_class
      it_longtext_ids = longtext_ids( )
      io_i18n_params  = lo_i18n
      ii_xml          = li_xml_ortec ) ).
    lv_xml_ortec = li_xml_ortec->render( ).

    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_false ).
    CREATE OBJECT li_xml_std TYPE zcl_abapgit_xml_output.
    zcl_abapgit_factory=>get_longtexts( )->serialize_multiple(
      iv_object_name  = c_class
      it_longtext_ids = longtext_ids( )
      io_i18n_params  = lo_i18n
      ii_xml          = li_xml_std ).
    lv_xml_std = li_xml_std->render( ).

    cl_abap_unit_assert=>assert_char_cp( act = lv_xml_std
                                         exp = '*LONGTEXTS_CO*DESCRIBE_BY_NAME*' ).
    " The text lines come from the DOKTL double through DOCU_READ
    cl_abap_unit_assert=>assert_char_cp( act = lv_xml_std
                                         exp = '*Describes a type by its name.*' ).
    cl_abap_unit_assert=>assert_equals( exp = lv_xml_std
                                        act = lv_xml_ortec ).
  ENDMETHOD.

  METHOD not_handled_inactive.
    DATA lt_tadir TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA li_xml   TYPE REF TO zif_abapgit_xml_output.
    DATA li_empty TYPE REF TO zif_abapgit_xml_output.

    CREATE OBJECT li_xml TYPE zcl_abapgit_xml_output.
    CREATE OBJECT li_empty TYPE zcl_abapgit_xml_output.

    " Prefetch not prepared
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_true ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>serialize_longtexts_multiple(
      iv_object_name  = c_class
      it_longtext_ids = longtext_ids( )
      io_i18n_params  = zcl_abapgit_i18n_params=>new( )
      ii_xml          = li_xml ) ).

    " Prepared, but the serializer prefetch switch is off
    APPEND VALUE #( object = 'CLAS' obj_name = c_class ) TO lt_tadir.
    zcl_abapgit_ortec_ser_pref=>prepare_dokil_only( lt_tadir ).
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_false ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>serialize_longtexts_multiple(
      iv_object_name  = c_class
      it_longtext_ids = longtext_ids( )
      io_i18n_params  = zcl_abapgit_i18n_params=>new( )
      ii_xml          = li_xml ) ).

    cl_abap_unit_assert=>assert_equals( exp = li_empty->render( )
                                        act = li_xml->render( ) ).
  ENDMETHOD.

  METHOD prefetch_no_duplicates.
    DATA lt_tadir  TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA lt_dokil  TYPE zif_abapgit_definitions=>ty_dokil_tt.
    DATA lt_unique TYPE zif_abapgit_definitions=>ty_dokil_tt.

    " ZCL_ORTEC_TEST* sorts first, 499 fillers follow, ZCL_ORTEC_TEST_DOCU* lands in the
    " second chunk of 500: both patterns match the ZCL_ORTEC_TEST_DOCU rows
    APPEND VALUE #( object = 'CLAS' obj_name = 'ZCL_ORTEC_TEST' ) TO lt_tadir.
    DO 499 TIMES.
      APPEND VALUE #( object = 'CLAS'
                      obj_name = |ZCL_ORTEC_TESTA{ sy-index WIDTH = 4 ALIGN = RIGHT PAD = '0' }| ) TO lt_tadir.
    ENDDO.
    APPEND VALUE #( object = 'CLAS' obj_name = c_class ) TO lt_tadir.

    zcl_abapgit_ortec_ser_pref=>prepare_dokil_only( lt_tadir ).

    lt_dokil = zcl_abapgit_ortec_ser_pref=>get_dokil( iv_longtext_id = 'CO'
                                                      iv_object_name = c_class ).
    " The seeded method documentation in D and E, each once
    cl_abap_unit_assert=>assert_equals( exp = 2
                                        act = lines( lt_dokil ) ).

    lt_unique = lt_dokil.
    SORT lt_unique BY id object langu typ version.
    DELETE ADJACENT DUPLICATES FROM lt_unique COMPARING id object langu typ version.
    cl_abap_unit_assert=>assert_equals( exp = lines( lt_unique )
                                        act = lines( lt_dokil ) ).
  ENDMETHOD.

ENDCLASS.

"! PREPARE against the seeded message class LTC_FIXTURE=>C_MSAG (texts in D and E), the
"! GET_DOKIL matching modes, the single-object EXTRACT_FOR_OBJECT/INJECT_FROM_BUFFER wire
"! format and the guard branches of SERIALIZE_LONGTEXTS_MULTIPLE. T100*/DOKIL/DOKHL/DOKTL
"! are ABAP SQL test doubles.
CLASS ltcl_ser_pref_units DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_msag TYPE rglif-message_id VALUE ltc_fixture=>c_msag.
    CONSTANTS c_class TYPE tadir-obj_name VALUE ltc_fixture=>c_class.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    DATA mv_prefetch_was_active TYPE abap_bool.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.

    METHODS prepare_reads_msag            FOR TESTING.
    METHODS prepare_unknown_msag          FOR TESTING.
    METHODS prepare_without_msag          FOR TESTING.
    METHODS prepare_empty_tadir           FOR TESTING.
    METHODS prepare_escapes_asterisk      FOR TESTING.
    METHODS msag_other_language_is_miss   FOR TESTING.
    METHODS i18n_unknown_msag_is_miss     FOR TESTING.
    METHODS get_dokil_not_prepared        FOR TESTING.
    METHODS get_dokil_match_modes         FOR TESTING.
    METHODS single_object_round_trip      FOR TESTING.
    METHODS extract_object_nothing        FOR TESTING.
    METHODS extract_object_full_length    FOR TESTING.
    METHODS inject_initial_buffer_noop    FOR TESTING.
    METHODS inject_keeps_state_if_unset   FOR TESTING.
    METHODS clear_msag_cache_keeps_dokil  FOR TESTING.
    METHODS batch_keeps_language_if_none  FOR TESTING RAISING zcx_abapgit_exception.
    METHODS batch_initial_buffer_noop     FOR TESTING RAISING zcx_abapgit_exception.
    METHODS longtexts_initial_id_raises   FOR TESTING.
    METHODS longtexts_invalid_name_raises FOR TESTING.
    METHODS longtexts_default_name        FOR TESTING RAISING zcx_abapgit_exception.
    METHODS longtexts_nothing_found       FOR TESTING RAISING zcx_abapgit_exception.
    METHODS prepare_msag_without_messages FOR TESTING.
    METHODS prepare_exact_chunk_size      FOR TESTING.
    METHODS extract_empty_dokil_index     FOR TESTING.
    METHODS inject_foreign_cluster        FOR TESTING.
    METHODS inject_dokil_only             FOR TESTING.
    METHODS batch_without_msag_rows       FOR TESTING RAISING zcx_abapgit_exception.

ENDCLASS.


CLASS ltcl_ser_pref_units IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = ltc_fixture=>create_environment( ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    ltc_fixture=>seed_msag( gi_environment ).
    ltc_fixture=>seed_docu( gi_environment ).
    mv_prefetch_was_active = zcl_abapgit_ortec_git_switch=>is_serial_prefetch_active( ).
    zcl_abapgit_ortec_ser_pref=>clear( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( mv_prefetch_was_active ).
  ENDMETHOD.

  METHOD prepare_reads_msag.
    DATA ls_data TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    DATA lt_langs TYPE zcl_abapgit_ortec_ser_pref=>ty_langu_tt.
    DATA lt_t100t TYPE zcl_abapgit_ortec_ser_pref=>ty_t100t_tt.
    DATA lt_t100_i18n TYPE zcl_abapgit_ortec_ser_pref=>ty_t100_tt.

    zcl_abapgit_ortec_ser_pref=>prepare(
      it_tadir    = VALUE #( ( object = 'MSAG' obj_name = c_msag )
                             ( object = 'PROG' obj_name = 'ZTEST_ORTEC_NO_DOCU' ) )
      iv_language = 'E' ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    " Only the message long text matches the prefixes of the two objects
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_pref=>mt_dokil ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = c_msag iv_language = 'E'
      IMPORTING es_data = ls_data ) ).
    cl_abap_unit_assert=>assert_equals( exp = c_msag act = ls_data-t100a-arbgb ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_data-t100 ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( ls_data-t100_i18n ) ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_data-t100t ) ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>get_msag_i18n_data(
      EXPORTING iv_msg_id = c_msag iv_language = 'E'
      IMPORTING et_i18n_langs = lt_langs et_t100t = lt_t100t et_t100_i18n = lt_t100_i18n ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_t100t ) ).
    LOOP AT lt_t100t INTO DATA(ls_t100t).
      cl_abap_unit_assert=>assert_differs( exp = 'E' act = ls_t100t-sprsl ).
    ENDLOOP.
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_t100_i18n ) ).
  ENDMETHOD.

  METHOD prepare_unknown_msag.
    zcl_abapgit_ortec_ser_pref=>prepare(
      it_tadir    = VALUE #( ( object = 'MSAG' obj_name = 'ZZ_ORTEC_NO_MSAG' ) )
      iv_language = 'E' ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mt_msag ).
    cl_abap_unit_assert=>assert_equals( exp = 'E' act = zcl_abapgit_ortec_ser_pref=>mv_language ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZZ_ORTEC_NO_MSAG' iv_language = 'E' ) ).
  ENDMETHOD.

  METHOD prepare_without_msag.
    zcl_abapgit_ortec_ser_pref=>prepare(
      it_tadir    = VALUE #( ( object = 'PROG' obj_name = 'ZZ_ORTEC_NO_SUCH_PROG' ) )
      iv_language = 'E' ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mt_msag ).
    " the DOKIL index is still built (empty) and authoritative
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mt_dokil ).
  ENDMETHOD.

  METHOD prepare_empty_tadir.
    zcl_abapgit_ortec_ser_pref=>prepare(
      it_tadir    = VALUE #( )
      iv_language = 'E' ).

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>get_dokil(
      iv_longtext_id = 'DE' iv_object_name = 'MANDT' ) ).
  ENDMETHOD.

  METHOD prepare_escapes_asterisk.
    " A literal '*' in an object name is escaped, so it does not act as a wildcard
    DATA lt_dokil TYPE STANDARD TABLE OF dokil WITH DEFAULT KEY.

    lt_dokil = VALUE #( ( id = 'RE' object = 'Z*STAR' langu = 'E' typ = 'E' version = '0001' txtlines = 1 )
                        ( id = 'RE' object = 'ZTEST_PLAIN' langu = 'E' typ = 'E' version = '0001' txtlines = 1 ) ).
    gi_environment->insert_test_data( lt_dokil ).

    zcl_abapgit_ortec_ser_pref=>prepare_dokil_only(
      VALUE #( ( object = 'PROG' obj_name = 'Z*' ) ) ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_pref=>mt_dokil ) ).
    LOOP AT zcl_abapgit_ortec_ser_pref=>mt_dokil INTO DATA(ls_dokil).
      cl_abap_unit_assert=>assert_equals( exp = 'Z*' act = ls_dokil-object(2) ).
    ENDLOOP.
  ENDMETHOD.

  METHOD msag_other_language_is_miss.
    DATA ls_data TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    DATA lt_langs TYPE zcl_abapgit_ortec_ser_pref=>ty_langu_tt.
    DATA lt_t100_i18n TYPE zcl_abapgit_ortec_ser_pref=>ty_t100_tt.

    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    INSERT VALUE #( msg_id = 'ZTEST_LANG'
                    data   = VALUE #( t100a     = VALUE #( arbgb = 'ZTEST_LANG' )
                                      t100_i18n = VALUE #( ( arbgb = 'ZTEST_LANG' sprsl = 'D' msgnr = '000' ) ) ) )
      INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_msag.
    ls_data-t100a-arbgb = 'X'.

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = 'ZTEST_LANG' iv_language = 'D'
      IMPORTING es_data = ls_data ) ).
    cl_abap_unit_assert=>assert_initial( ls_data ).

    " The i18n split belongs to the prepared main language E only
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>get_msag_i18n_data(
      EXPORTING iv_msg_id = 'ZTEST_LANG' iv_language = 'E'
      IMPORTING et_i18n_langs = lt_langs et_t100_i18n = lt_t100_i18n ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_t100_i18n ) ).

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>get_msag_i18n_data(
      EXPORTING iv_msg_id = 'ZTEST_LANG' iv_language = 'D'
      IMPORTING et_i18n_langs = lt_langs et_t100_i18n = lt_t100_i18n ) ).
    cl_abap_unit_assert=>assert_initial( lt_langs ).
    cl_abap_unit_assert=>assert_initial( lt_t100_i18n ).
  ENDMETHOD.

  METHOD i18n_unknown_msag_is_miss.
    DATA lt_langs TYPE zcl_abapgit_ortec_ser_pref=>ty_langu_tt.

    lt_langs = VALUE #( ( 'X' ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>get_msag_i18n_data(
      EXPORTING iv_msg_id = 'ZTEST_NOT_CACHED' iv_language = 'E'
      IMPORTING et_i18n_langs = lt_langs ) ).
    cl_abap_unit_assert=>assert_initial( lt_langs ).
  ENDMETHOD.

  METHOD get_dokil_not_prepared.
    INSERT VALUE #( id = 'DE' object = 'ZTEST_DTEL' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>get_dokil(
      iv_longtext_id = 'DE' iv_object_name = 'ZTEST_DTEL' ) ).
  ENDMETHOD.

  METHOD get_dokil_match_modes.
    DATA lv_sub TYPE dokil-object.
    DATA lv_od TYPE dokil-object.
    DATA lt_dokil TYPE zif_abapgit_definitions=>ty_dokil_tt.

    " CO: first 30 characters = class name, rest = component
    lv_sub = 'ZCL_TEST'.
    lv_sub+30 = 'METHOD1'.
    " OD: first 10 characters = object name
    lv_od = 'ZTEST_OD'.
    lv_od+10 = 'SUFFIX'.

    INSERT VALUE #( id = 'CO' object = lv_sub ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'OD' object = lv_od ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZTEST_DTEL' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZTEST_DTEL_LONGER' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.

    lt_dokil = zcl_abapgit_ortec_ser_pref=>get_dokil( iv_longtext_id = 'CO' iv_object_name = 'ZCL_TEST' ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_dokil ) ).
    cl_abap_unit_assert=>assert_equals( exp = lv_sub act = lt_dokil[ 1 ]-object ).

    lt_dokil = zcl_abapgit_ortec_ser_pref=>get_dokil( iv_longtext_id = 'OD' iv_object_name = 'ZTEST_OD' ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_dokil ) ).
    cl_abap_unit_assert=>assert_equals( exp = lv_od act = lt_dokil[ 1 ]-object ).

    " exact match only, the longer name is not a hit
    lt_dokil = zcl_abapgit_ortec_ser_pref=>get_dokil( iv_longtext_id = 'DE' iv_object_name = 'ZTEST_DTEL' ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_dokil ) ).
    cl_abap_unit_assert=>assert_equals( exp = 'ZTEST_DTEL' act = lt_dokil[ 1 ]-object ).

    " Rows with the same ID and OBJECT inserted one by one (per-object inject)
    " end up in reverse order in the sorted index; the result is still in
    " DOKIL primary key order (LANGU, TYP, VERSION)
    INSERT VALUE #( id = 'DE' object = 'ZTEST_LANGS' langu = 'D' typ = 'E' version = '0001' )
      INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZTEST_LANGS' langu = 'E' typ = 'E' version = '0001' )
      INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    lt_dokil = zcl_abapgit_ortec_ser_pref=>get_dokil( iv_longtext_id = 'DE' iv_object_name = 'ZTEST_LANGS' ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( lt_dokil ) ).
    cl_abap_unit_assert=>assert_equals( exp = 'D' act = lt_dokil[ 1 ]-langu ).
    cl_abap_unit_assert=>assert_equals( exp = 'E' act = lt_dokil[ 2 ]-langu ).
  ENDMETHOD.

  METHOD single_object_round_trip.
    DATA ls_before TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    DATA ls_after TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.

    zcl_abapgit_ortec_ser_pref=>prepare(
      it_tadir    = VALUE #( ( object = 'MSAG' obj_name = c_msag ) )
      iv_language = 'E' ).
    zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = c_msag iv_language = 'E'
      IMPORTING es_data = ls_before ).
    DATA(lt_dokil_before) = zcl_abapgit_ortec_ser_pref=>mt_dokil.

    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'MSAG' obj_name = c_msag ) ).
    cl_abap_unit_assert=>assert_not_initial( lv_buffer ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_from_buffer( lv_buffer ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_equals( exp = 'E' act = zcl_abapgit_ortec_ser_pref=>mv_language ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = c_msag iv_language = 'E'
      IMPORTING es_data = ls_after ) ).
    cl_abap_unit_assert=>assert_equals( exp = ls_before act = ls_after ).
    " Same DOKIL rows; the order among rows with equal (ID, OBJECT) is not preserved by the
    " re-insert into the SORTED NON-UNIQUE table, so compare in full primary key order
    DATA lt_exp_dokil TYPE STANDARD TABLE OF dokil WITH DEFAULT KEY.
    DATA lt_act_dokil TYPE STANDARD TABLE OF dokil WITH DEFAULT KEY.
    lt_exp_dokil = lt_dokil_before.
    lt_act_dokil = zcl_abapgit_ortec_ser_pref=>mt_dokil.
    SORT lt_exp_dokil BY id object langu typ version.
    SORT lt_act_dokil BY id object langu typ version.
    cl_abap_unit_assert=>assert_equals( exp = lt_exp_dokil act = lt_act_dokil ).
  ENDMETHOD.

  METHOD extract_object_nothing.
    " MSAG not cached and no DOKIL index: nothing to send
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'MSAG' obj_name = 'ZTEST_NOT_CACHED' ) ) ).

    " DOKIL index prepared, but an empty object name selects nothing
    INSERT VALUE #( id = 'DE' object = 'ZTEST_DTEL' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'PROG' obj_name = '' ) ) ).
  ENDMETHOD.

  METHOD extract_object_full_length.
    " A maximum-length (40 character) object name still selects the longer DOKIL objects
    " it is a prefix of, and nothing else
    DATA lv_object TYPE dokil-object.
    DATA lt_msag TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_cache_tt.
    DATA lt_dokil TYPE zif_abapgit_definitions=>ty_dokil_tt.
    DATA lv_lang TYPE spras.
    DATA lv_prep TYPE abap_bool.

    lv_object = repeat( val = 'Z' occ = 60 ).
    INSERT VALUE #( id = 'DE' object = lv_object ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    INSERT VALUE #( id = 'DE' object = 'ZTEST_OTHER' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.

    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'PROG' obj_name = lv_object ) ).

    IMPORT msag = lt_msag dokil = lt_dokil language = lv_lang dokil_prepared = lv_prep
      FROM DATA BUFFER lv_buffer.
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_dokil ) ).
    cl_abap_unit_assert=>assert_equals( exp = lv_object act = lt_dokil[ 1 ]-object ).
    cl_abap_unit_assert=>assert_equals( exp = abap_true act = lv_prep ).
  ENDMETHOD.

  METHOD inject_initial_buffer_noop.
    DATA lv_empty TYPE xstring.

    zcl_abapgit_ortec_ser_pref=>inject_from_buffer( lv_empty ).

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mv_language ).
  ENDMETHOD.

  METHOD inject_keeps_state_if_unset.
    DATA lt_msag TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_cache_tt.
    DATA lt_dokil LIKE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    DATA lv_language TYPE spras.
    DATA lv_dokil_prepared TYPE abap_bool.
    DATA lv_buffer TYPE xstring.

    INSERT VALUE #( msg_id = 'ZTEST_INJ' ) INTO TABLE lt_msag.
    EXPORT msag = lt_msag
           dokil = lt_dokil
           language = lv_language
           dokil_prepared = lv_dokil_prepared
      TO DATA BUFFER lv_buffer.

    zcl_abapgit_ortec_ser_pref=>mv_language = 'D'.
    zcl_abapgit_ortec_ser_pref=>inject_from_buffer( lv_buffer ).

    cl_abap_unit_assert=>assert_equals( exp = 'D' act = zcl_abapgit_ortec_ser_pref=>mv_language ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZTEST_INJ' iv_language = 'D' ) ).
  ENDMETHOD.

  METHOD clear_msag_cache_keeps_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    INSERT VALUE #( msg_id = 'ZTEST_CLR' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_msag.
    INSERT VALUE #( id = 'DE' object = 'ZTEST_DTEL' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.

    zcl_abapgit_ortec_ser_pref=>clear_msag_cache( ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mt_msag ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_pref=>mt_dokil ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_equals( exp = 'E' act = zcl_abapgit_ortec_ser_pref=>mv_language ).
  ENDMETHOD.

  METHOD batch_keeps_language_if_none.
    DATA lt_msag TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_cache_tt.
    DATA lv_language TYPE spras.
    DATA lv_buffer TYPE xstring.

    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr( wire_format_version = 1 provider_id = 'SER_MSAG' object_count = 1 ).
    DATA(lt_entries) = VALUE zaog_ser_env_bentry_tt( ( obj_type = 'MSAG' obj_name = 'ZTEST_INJ_B' state = 'P' ) ).
    INSERT VALUE #( msg_id = 'ZTEST_INJ_B' ) INTO TABLE lt_msag.
    EXPORT hdr      = ls_hdr
           entries  = lt_entries
           msag     = lt_msag
           language = lv_language
      TO DATA BUFFER lv_buffer.

    zcl_abapgit_ortec_ser_pref=>mv_language = 'D'.
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    cl_abap_unit_assert=>assert_equals( exp = 'D' act = zcl_abapgit_ortec_ser_pref=>mv_language ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = 'ZTEST_INJ_B' iv_language = 'D' ) ).
  ENDMETHOD.

  METHOD batch_initial_buffer_noop.
    DATA lv_empty TYPE xstring.

    INSERT VALUE #( msg_id = 'ZTEST_KEEP' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_msag.

    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_empty ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_pref=>mt_msag ) ).
  ENDMETHOD.

  METHOD longtexts_initial_id_raises.
    DATA li_xml TYPE REF TO zif_abapgit_xml_output.

    CREATE OBJECT li_xml TYPE zcl_abapgit_xml_output.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_true ).

    TRY.
        zcl_abapgit_ortec_ser_pref=>serialize_longtexts_multiple(
          iv_object_name  = c_class
          it_longtext_ids = VALUE #( ( id = 'CO' name = 'LONGTEXTS_CO' ) ( id = '' name = 'X' ) )
          io_i18n_params  = zcl_abapgit_i18n_params=>new( )
          ii_xml          = li_xml ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*parameter error*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD longtexts_invalid_name_raises.
    DATA li_xml TYPE REF TO zif_abapgit_xml_output.

    CREATE OBJECT li_xml TYPE zcl_abapgit_xml_output.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_true ).

    TRY.
        zcl_abapgit_ortec_ser_pref=>serialize_longtexts_multiple(
          iv_object_name  = 'ZCL_INVALID#NAME'
          it_longtext_ids = VALUE #( ( id = 'CO' name = 'LONGTEXTS_CO' ) )
          io_i18n_params  = zcl_abapgit_i18n_params=>new( )
          ii_xml          = li_xml ).
        cl_abap_unit_assert=>fail( 'expected zcx_abapgit_exception' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( act = lx_error->get_text( ) exp = '*Invalid name for longtext*' ).
    ENDTRY.
  ENDMETHOD.

  METHOD longtexts_default_name.
    " An initial longtext name falls back to the node name LONGTEXTS
    DATA li_xml TYPE REF TO zif_abapgit_xml_output.

    CREATE OBJECT li_xml TYPE zcl_abapgit_xml_output.
    zcl_abapgit_ortec_ser_pref=>prepare_dokil_only( VALUE #( ( object = 'CLAS' obj_name = c_class ) ) ).
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_true ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>serialize_longtexts_multiple(
      iv_object_name  = c_class
      it_longtext_ids = VALUE #( ( id = 'CO' ) )
      io_i18n_params  = zcl_abapgit_i18n_params=>new( )
      ii_xml          = li_xml ) ).

    cl_abap_unit_assert=>assert_char_cp( act = li_xml->render( ) exp = '*<LONGTEXTS>*DESCRIBE_BY_NAME*' ).
  ENDMETHOD.

  METHOD longtexts_nothing_found.
    " Authoritative prefetch without rows: handled, but nothing written
    DATA li_xml TYPE REF TO zif_abapgit_xml_output.
    DATA li_empty TYPE REF TO zif_abapgit_xml_output.

    CREATE OBJECT li_xml TYPE zcl_abapgit_xml_output.
    CREATE OBJECT li_empty TYPE zcl_abapgit_xml_output.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_true ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>serialize_longtexts_multiple(
      iv_object_name  = 'ZCL_NO_DOCU'
      it_longtext_ids = VALUE #( ( id = 'CO' name = 'LONGTEXTS_CO' ) ( id = 'CA' name = 'LONGTEXTS_CA' ) )
      io_i18n_params  = zcl_abapgit_i18n_params=>new( )
      ii_xml          = li_xml ) ).

    cl_abap_unit_assert=>assert_equals( exp = li_empty->render( ) act = li_xml->render( ) ).
  ENDMETHOD.

  METHOD prepare_msag_without_messages.
    " ZTEST_HDR_ONLY: T100A header without T100/T100T rows; ZTEST_NO_HDR: T100/T100T rows
    " without a T100A header, so its rows are skipped
    CONSTANTS lc_hdr_only TYPE rglif-message_id VALUE 'ZTEST_HDR_ONLY'.
    CONSTANTS lc_no_hdr TYPE rglif-message_id VALUE 'ZTEST_NO_HDR'.
    DATA ls_data TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_data.
    DATA lt_t100a TYPE STANDARD TABLE OF t100a WITH DEFAULT KEY.
    DATA lt_t100 TYPE STANDARD TABLE OF t100 WITH DEFAULT KEY.
    DATA lt_t100t TYPE STANDARD TABLE OF t100t WITH DEFAULT KEY.

    lt_t100a = VALUE #( ( arbgb = lc_hdr_only masterlang = 'E' ) ).
    lt_t100 = VALUE #( ( sprsl = 'E' arbgb = lc_no_hdr msgnr = '000' text = 'Orphan message' ) ).
    lt_t100t = VALUE #( ( sprsl = 'E' arbgb = lc_no_hdr stext = 'Orphan short text' ) ).
    gi_environment->insert_test_data( lt_t100a ).
    gi_environment->insert_test_data( lt_t100 ).
    gi_environment->insert_test_data( lt_t100t ).

    " header only
    zcl_abapgit_ortec_ser_pref=>prepare(
      it_tadir    = VALUE #( ( object = 'MSAG' obj_name = lc_hdr_only ) )
      iv_language = 'E' ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>get_msag_data(
      EXPORTING iv_msg_id = lc_hdr_only iv_language = 'E'
      IMPORTING es_data = ls_data ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0
                                        act = lines( ls_data-t100 ) + lines( ls_data-t100_i18n ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lines( ls_data-t100t ) ).

    " header plus texts without header
    zcl_abapgit_ortec_ser_pref=>prepare(
      it_tadir    = VALUE #( ( object = 'MSAG' obj_name = lc_hdr_only )
                             ( object = 'MSAG' obj_name = lc_no_hdr ) )
      iv_language = 'E' ).
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = lc_hdr_only iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_pref=>get_msag_data( iv_msg_id = lc_no_hdr iv_language = 'E' ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_pref=>mt_msag ) ).
  ENDMETHOD.

  METHOD prepare_exact_chunk_size.
    " Exactly one full chunk: flushed inside the loop, no remainder SELECT
    DATA lt_tadir TYPE zif_abapgit_definitions=>ty_tadir_tt.

    DO zcl_abapgit_ortec_ser_pref=>c_dokil_range_chunk TIMES.
      APPEND VALUE #( object = 'PROG'
                      obj_name = |ZZ_ORTEC_NO_DOCU_{ sy-index WIDTH = 4 ALIGN = RIGHT PAD = '0' }| ) TO lt_tadir.
    ENDDO.

    zcl_abapgit_ortec_ser_pref=>prepare_dokil_only( lt_tadir ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mt_dokil ).
  ENDMETHOD.

  METHOD extract_empty_dokil_index.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.

    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_ser_pref=>find_first_object_ge( 'ZFOO' ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'CLAS' obj_name = 'ZFOO' ) ) ).
  ENDMETHOD.

  METHOD inject_foreign_cluster.
    " A valid data cluster without any of the expected IDs leaves the state untouched
    DATA lv_buffer TYPE xstring.
    DATA lv_other TYPE i VALUE 42.

    EXPORT other = lv_other TO DATA BUFFER lv_buffer.
    zcl_abapgit_ortec_ser_pref=>inject_from_buffer( lv_buffer ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mt_msag ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mv_language ).
  ENDMETHOD.

  METHOD inject_dokil_only.
    INSERT VALUE #( id = 'DE' object = 'ZTEST_DTEL' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_dokil.
    zcl_abapgit_ortec_ser_pref=>mv_dokil_prepared = abap_true.
    zcl_abapgit_ortec_ser_pref=>mv_language = 'E'.
    DATA(lv_buffer) = zcl_abapgit_ortec_ser_pref=>extract_for_object(
      VALUE #( object = 'DTEL' obj_name = 'ZTEST_DTEL' ) ).

    zcl_abapgit_ortec_ser_pref=>clear( ).
    zcl_abapgit_ortec_ser_pref=>inject_from_buffer( lv_buffer ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mt_msag ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_pref=>get_dokil(
      iv_longtext_id = 'DE' iv_object_name = 'ZTEST_DTEL' ) ) ).
  ENDMETHOD.

  METHOD batch_without_msag_rows.
    DATA lt_msag TYPE zcl_abapgit_ortec_ser_pref=>ty_msag_cache_tt.
    DATA lv_buffer TYPE xstring.

    DATA(ls_hdr) = VALUE zaog_ser_env_bhdr( wire_format_version = 1 provider_id = 'SER_MSAG' object_count = 0 ).
    DATA(lt_entries) = VALUE zaog_ser_env_bentry_tt( ).
    EXPORT hdr      = ls_hdr
           entries  = lt_entries
           msag     = lt_msag
           language = 'E'
      TO DATA BUFFER lv_buffer.

    INSERT VALUE #( msg_id = 'ZTEST_STALE' ) INTO TABLE zcl_abapgit_ortec_ser_pref=>mt_msag.
    zcl_abapgit_ortec_ser_pref=>inject_batch_from_buffer( lv_buffer ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_pref=>mt_msag ).
    cl_abap_unit_assert=>assert_equals( exp = 'E' act = zcl_abapgit_ortec_ser_pref=>mv_language ).
  ENDMETHOD.

ENDCLASS.
