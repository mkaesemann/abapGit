CLASS ltcl_ssfo_cache DEFINITION DEFERRED.
CLASS ltcl_ssfo_signature DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_ssfo_cache DEFINITION LOCAL FRIENDS ltcl_ssfo_cache ltcl_ssfo_signature.

"! ZAOG_SSFO_CACHE is replaced by an ABAP SQL test double, so no test reads
"! or writes live cache rows. The end-to-end tests still serialize the SAP
"! demo form C_REAL_FORM through the standard serializer (Smart Forms API,
"! read-only); the STXF* source tables are not doubled here because that
"! API reads them too.
CLASS ltcl_ssfo_cache DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    CONSTANTS c_test_prefix TYPE tdsfname VALUE 'ZAOG_TEST_SSFO'.
    CONSTANTS c_test_form TYPE tdsfname VALUE 'ZAOG_TEST_SSFO'.
    CONSTANTS c_real_form TYPE tdsfname VALUE 'SF_EXAMPLE_01'.
    CONSTANTS c_ctx TYPE char40 VALUE 'CTX1'.
    CONSTANTS c_sig TYPE char40 VALUE 'SIG1'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    DATA mv_active TYPE abap_bool.
    DATA mv_real_exists TYPE abap_bool.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    METHODS i18n
      RETURNING VALUE(rs_params) TYPE zif_abapgit_definitions=>ty_i18n_params.
    METHODS test_item
      RETURNING VALUE(rs_item) TYPE zif_abapgit_definitions=>ty_item.
    METHODS one_file
      IMPORTING iv_data          TYPE xstring
      RETURNING VALUE(rs_result) TYPE zif_abapgit_objects=>ty_serialization.
    METHODS row_count
      IMPORTING iv_formname     TYPE tdsfname
      RETURNING VALUE(rv_count) TYPE i.
    METHODS read_test_row
      RETURNING VALUE(rv_found) TYPE abap_bool.
    METHODS store_test_row
      IMPORTING is_serialization TYPE zif_abapgit_objects=>ty_serialization.
    METHODS insert_payload
      IMPORTING is_payload TYPE zcl_abapgit_ortec_ssfo_cache=>ty_payload.
    METHODS skip_without_real_form.

    METHODS non_ssfo_passes_through FOR TESTING RAISING zcx_abapgit_exception.
    METHODS cache_off_passes_through FOR TESTING RAISING zcx_abapgit_exception.
    "! First call misses and stores, second call is served from the cache
    "! with an identical result.
    METHODS real_form_miss_then_hit FOR TESTING RAISING zcx_abapgit_exception.
    "! Unknown form: no context/signature, standard path decides, no row.
    METHODS unknown_form_not_cached FOR TESTING.
    METHODS language_of_real_form FOR TESTING RAISING cx_ssf_fb.
    METHODS context_hash_guards FOR TESTING.
    METHODS context_hash_is_stable FOR TESTING.
    METHODS read_missing_row FOR TESTING.
    "! A payload that cannot be IMPORTed is reported as a miss.
    METHODS read_corrupt_payload FOR TESTING.
    "! Stored metadata not matching the request is deleted (self-heal).
    METHODS read_mismatch_self_heals FOR TESTING.
    "! A stored zero-file serialization is deleted (self-heal).
    METHODS read_zero_files_self_heals FOR TESTING.
    "! Stored content above the content cap is never returned.
    METHODS read_oversized_is_miss FOR TESTING.
    "! A file whose data does not match its SHA1 is never returned.
    METHODS read_sha1_mismatch_is_miss FOR TESTING.
    METHODS store_then_read_roundtrip FOR TESTING.
    METHODS store_skips_oversized FOR TESTING.
    "! Content within the content cap whose exported payload still exceeds
    "! the payload cap (large file metadata) is not stored.
    METHODS store_skips_oversized_payload FOR TESTING.
    "! Above C_MAX_CACHE_ROWS the oldest C_EVICTION_BATCH_ROWS rows are
    "! evicted, the newer ones are kept.
    METHODS purge_evicts_oldest FOR TESTING.
    "! No signature (row cap): the form is serialized normally, never cached.
    METHODS no_signature_not_cached FOR TESTING RAISING zcx_abapgit_exception.
    "! Unknown form: either the enqueue raises or the language falls back
    "! to the logon language.
    METHODS language_of_unknown_form FOR TESTING.
    "! Simulated runtime errors (GV_TEST_FAIL_COUNTDOWN) are swallowed by
    "! each helper and turn into "no hash", "no signature", "miss", "no row".
    METHODS fail_context_hash FOR TESTING.
    METHODS fail_try_read_is_miss FOR TESTING.
    METHODS fail_store_writes_nothing FOR TESTING.
    METHODS fail_purge_is_silent FOR TESTING.
    "! Failure before the lookup: the form is serialized normally, no row.
    METHODS serialize_fail_lookup FOR TESTING RAISING zcx_abapgit_exception.
    "! Failure in the publish pass (5th check): result returned, no row.
    METHODS serialize_fail_publish FOR TESTING RAISING zcx_abapgit_exception.
    "! Signature changing between lookup and publish (7th check makes the
    "! publish signature empty): the result is not stored.
    METHODS serialize_publish_mismatch FOR TESTING RAISING zcx_abapgit_exception.
ENDCLASS.


CLASS ltcl_ssfo_cache IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #( ( 'ZAOG_SSFO_CACHE' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    DATA lv_form TYPE tdsfname.

    gi_environment->clear_doubles( ).
    mv_active = zcl_abapgit_ortec_git_switch=>is_ssfo_cache_active( ).
    SELECT SINGLE formname FROM stxfadm INTO @lv_form WHERE formname = @c_real_form.
    mv_real_exists = xsdbool( sy-subrc = 0 ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ssfo_cache=>gv_max_signature_rows = zcl_abapgit_ortec_ssfo_cache=>c_max_signature_rows.
    zcl_abapgit_ortec_ssfo_cache=>gv_max_signature_bytes = zcl_abapgit_ortec_ssfo_cache=>c_max_signature_bytes.
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 0.
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( mv_active ).
  ENDMETHOD.

  METHOD i18n.
    rs_params-main_language      = 'E'.
    rs_params-main_language_only = abap_true.
  ENDMETHOD.

  METHOD test_item.
    rs_item-obj_type = 'SSFO'.
    rs_item-obj_name = c_test_form.
  ENDMETHOD.

  METHOD one_file.
    rs_result-item = test_item( ).
    TRY.
        APPEND VALUE #( path     = '/src/'
                        filename = 'zaog_test_ssfo.ssfo.xml'
                        data     = iv_data
                        sha1     = zcl_abapgit_hash=>sha1_blob( iv_data ) ) TO rs_result-files.
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( lx_error->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD row_count.
    SELECT COUNT( * ) FROM zaog_ssfo_cache INTO @rv_count WHERE formname = @iv_formname.
  ENDMETHOD.

  METHOD read_test_row.
    DATA ls_read TYPE zif_abapgit_objects=>ty_serialization.

    rv_found = zcl_abapgit_ortec_ssfo_cache=>try_read(
      EXPORTING iv_formname         = c_test_form
                iv_language         = 'E'
                iv_context_hash     = c_ctx
                iv_source_signature = c_sig
                is_item             = test_item( )
      IMPORTING es_serialization    = ls_read ).
    IF rv_found = abap_false.
      cl_abap_unit_assert=>assert_initial( ls_read ).
    ENDIF.
  ENDMETHOD.

  METHOD store_test_row.
    zcl_abapgit_ortec_ssfo_cache=>store(
      iv_formname         = c_test_form
      iv_language         = 'E'
      iv_context_hash     = c_ctx
      iv_source_signature = c_sig
      is_serialization    = is_serialization ).
  ENDMETHOD.

  METHOD insert_payload.
    DATA ls_row TYPE zaog_ssfo_cache.

    ls_row-formname         = c_test_form.
    ls_row-form_lang        = 'E'.
    ls_row-context_hash     = c_ctx.
    ls_row-source_signature = c_sig.
    ls_row-payload_version  = zcl_abapgit_ortec_ssfo_cache=>c_payload_version.
    EXPORT payload = is_payload TO DATA BUFFER ls_row-payload.
    ls_row-payload_size = xstrlen( ls_row-payload ).
    INSERT zaog_ssfo_cache FROM @ls_row.
  ENDMETHOD.

  METHOD skip_without_real_form.
    IF mv_real_exists = abap_false.
      cl_abap_unit_assert=>skip( |Smart Form { c_real_form } not available| ).
    ENDIF.
  ENDMETHOD.

  METHOD non_ssfo_passes_through.
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_true ).

    DATA(ls_result) = zcl_abapgit_ortec_ssfo_cache=>serialize(
      is_item        = VALUE #( obj_type = 'DTEL' obj_name = 'XUBNAME' )
      is_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
  ENDMETHOD.

  METHOD cache_off_passes_through.
    skip_without_real_form( ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_false ).

    DATA(ls_result) = zcl_abapgit_ortec_ssfo_cache=>serialize(
      is_item        = VALUE #( obj_type = 'SSFO' obj_name = c_real_form )
      is_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_real_form ) exp = 0 ).
  ENDMETHOD.

  METHOD real_form_miss_then_hit.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    skip_without_real_form( ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_true ).
    ls_item = VALUE #( obj_type = 'SSFO' obj_name = c_real_form ).

    DATA(ls_first) = zcl_abapgit_ortec_ssfo_cache=>serialize( is_item = ls_item is_i18n_params = i18n( ) ).
    cl_abap_unit_assert=>assert_not_initial( ls_first-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_real_form ) exp = 1 ).

    DATA(ls_second) = zcl_abapgit_ortec_ssfo_cache=>serialize( is_item = ls_item is_i18n_params = i18n( ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_second exp = ls_first ).
  ENDMETHOD.

  METHOD unknown_form_not_cached.
    DATA lv_ortec_failed TYPE abap_bool.
    DATA lv_std_failed TYPE abap_bool.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_true ).
    ls_item = test_item( ).

    TRY.
        zcl_abapgit_ortec_ssfo_cache=>serialize( is_item = ls_item is_i18n_params = i18n( ) ).
      CATCH zcx_abapgit_exception.
        lv_ortec_failed = abap_true.
    ENDTRY.
    TRY.
        zcl_abapgit_objects=>serialize(
          is_item        = ls_item
          io_i18n_params = zcl_abapgit_i18n_params=>new( is_params = i18n( ) ) ).
      CATCH zcx_abapgit_exception.
        lv_std_failed = abap_true.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( act = lv_ortec_failed exp = lv_std_failed ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 0 ).
  ENDMETHOD.

  METHOD language_of_real_form.
    DATA lo_form TYPE REF TO cl_ssf_fb_smart_form.
    DATA lv_language TYPE sylangu.

    skip_without_real_form( ).

    zcl_abapgit_ortec_ssfo_cache=>resolve_effective_language(
      EXPORTING iv_formname = c_real_form
      IMPORTING eo_form     = lo_form
                ev_language = lv_language ).
    lo_form->dequeue( formname = c_real_form ).

    cl_abap_unit_assert=>assert_bound( lo_form ).
    cl_abap_unit_assert=>assert_not_initial( lv_language ).
  ENDMETHOD.

  METHOD context_hash_guards.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    ls_item = test_item( ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ssfo_cache=>compute_context_hash(
      is_item        = ls_item
      is_i18n_params = i18n( )
      iv_language    = space ) ).

    ls_item-obj_type = 'PROG'.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ssfo_cache=>compute_context_hash(
      is_item        = ls_item
      is_i18n_params = i18n( )
      iv_language    = 'E' ) ).

    CLEAR ls_item.
    ls_item-obj_type = 'SSFO'.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ssfo_cache=>compute_context_hash(
      is_item        = ls_item
      is_i18n_params = i18n( )
      iv_language    = 'E' ) ).
  ENDMETHOD.

  METHOD context_hash_is_stable.
    DATA(lv_hash_e) = zcl_abapgit_ortec_ssfo_cache=>compute_context_hash(
      is_item        = test_item( )
      is_i18n_params = i18n( )
      iv_language    = 'E' ).
    DATA(lv_hash_d) = zcl_abapgit_ortec_ssfo_cache=>compute_context_hash(
      is_item        = test_item( )
      is_i18n_params = i18n( )
      iv_language    = 'D' ).

    cl_abap_unit_assert=>assert_equals( act = strlen( lv_hash_e ) exp = 40 ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_ssfo_cache=>compute_context_hash(
              is_item        = test_item( )
              is_i18n_params = i18n( )
              iv_language    = 'E' )
      exp = lv_hash_e ).
    cl_abap_unit_assert=>assert_differs( act = lv_hash_d exp = lv_hash_e ).
  ENDMETHOD.

  METHOD read_missing_row.
    cl_abap_unit_assert=>assert_false( read_test_row( ) ).
  ENDMETHOD.

  METHOD read_corrupt_payload.
    DATA ls_row TYPE zaog_ssfo_cache.

    ls_row-formname         = c_test_form.
    ls_row-form_lang        = 'E'.
    ls_row-context_hash     = c_ctx.
    ls_row-source_signature = c_sig.
    ls_row-payload_version  = zcl_abapgit_ortec_ssfo_cache=>c_payload_version.
    ls_row-payload          = 'DEADBEEF'.
    INSERT zaog_ssfo_cache FROM @ls_row.

    cl_abap_unit_assert=>assert_false( read_test_row( ) ).
  ENDMETHOD.

  METHOD read_mismatch_self_heals.
    DATA ls_payload TYPE zcl_abapgit_ortec_ssfo_cache=>ty_payload.

    ls_payload-payload_version  = zcl_abapgit_ortec_ssfo_cache=>c_payload_version.
    ls_payload-formname         = c_test_form.
    ls_payload-form_language    = 'E'.
    ls_payload-context_hash     = 'OTHER'.
    ls_payload-source_signature = c_sig.
    ls_payload-serialization    = one_file( CONV xstring( '41' ) ).
    insert_payload( ls_payload ).

    cl_abap_unit_assert=>assert_false( read_test_row( ) ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 0 ).
  ENDMETHOD.

  METHOD read_zero_files_self_heals.
    DATA ls_empty TYPE zif_abapgit_objects=>ty_serialization.

    ls_empty-item = test_item( ).
    store_test_row( ls_empty ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 1 ).

    cl_abap_unit_assert=>assert_false( read_test_row( ) ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 0 ).
  ENDMETHOD.

  METHOD read_oversized_is_miss.
    DATA ls_payload TYPE zcl_abapgit_ortec_ssfo_cache=>ty_payload.
    DATA lv_chunk TYPE xstring.

    " 16 MB > C_MAX_CACHE_CONTENT_BYTES (12 MB)
    lv_chunk = '00'.
    DO 24 TIMES.
      CONCATENATE lv_chunk lv_chunk INTO lv_chunk IN BYTE MODE.
    ENDDO.
    ls_payload-payload_version  = zcl_abapgit_ortec_ssfo_cache=>c_payload_version.
    ls_payload-formname         = c_test_form.
    ls_payload-form_language    = 'E'.
    ls_payload-context_hash     = c_ctx.
    ls_payload-source_signature = c_sig.
    ls_payload-serialization    = one_file( lv_chunk ).
    insert_payload( ls_payload ).

    cl_abap_unit_assert=>assert_false( read_test_row( ) ).
  ENDMETHOD.

  METHOD read_sha1_mismatch_is_miss.
    DATA ls_payload TYPE zcl_abapgit_ortec_ssfo_cache=>ty_payload.

    ls_payload-payload_version  = zcl_abapgit_ortec_ssfo_cache=>c_payload_version.
    ls_payload-formname         = c_test_form.
    ls_payload-form_language    = 'E'.
    ls_payload-context_hash     = c_ctx.
    ls_payload-source_signature = c_sig.
    ls_payload-serialization    = one_file( CONV xstring( '41' ) ).
    ls_payload-serialization-files[ 1 ]-sha1 = 'BADSHA1'.
    insert_payload( ls_payload ).

    cl_abap_unit_assert=>assert_false( read_test_row( ) ).
  ENDMETHOD.

  METHOD store_then_read_roundtrip.
    DATA ls_read TYPE zif_abapgit_objects=>ty_serialization.
    DATA ls_row TYPE zaog_ssfo_cache.

    DATA(ls_stored) = one_file( CONV xstring( '414243' ) ).
    store_test_row( ls_stored ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ssfo_cache=>try_read(
      EXPORTING iv_formname         = c_test_form
                iv_language         = 'E'
                iv_context_hash     = c_ctx
                iv_source_signature = c_sig
                is_item             = test_item( )
      IMPORTING es_serialization    = ls_read ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_read exp = ls_stored ).

    SELECT SINGLE * FROM zaog_ssfo_cache INTO @ls_row WHERE formname = @c_test_form.
    cl_abap_unit_assert=>assert_equals( act = ls_row-payload_size exp = xstrlen( ls_row-payload ) ).
    cl_abap_unit_assert=>assert_not_initial( ls_row-last_used_at ).
  ENDMETHOD.

  METHOD store_skips_oversized.
    DATA lv_chunk TYPE xstring.
    DATA ls_big TYPE zif_abapgit_objects=>ty_serialization.

    " 2 x 8 MB > C_MAX_CACHE_CONTENT_BYTES (12 MB); the loop stops early
    lv_chunk = '00'.
    DO 23 TIMES.
      CONCATENATE lv_chunk lv_chunk INTO lv_chunk IN BYTE MODE.
    ENDDO.
    ls_big = one_file( lv_chunk ).
    APPEND VALUE #( path = '/src/' filename = 'b.xml' data = lv_chunk ) TO ls_big-files.
    APPEND VALUE #( path = '/src/' filename = 'c.xml' data = lv_chunk ) TO ls_big-files.

    store_test_row( ls_big ).

    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 0 ).
  ENDMETHOD.

  METHOD store_skips_oversized_payload.
    DATA lv_data TYPE xstring.
    DATA ls_big TYPE zif_abapgit_objects=>ty_serialization.

    " 8 MB of data (within the 12 MB content cap) plus 8 MB of file name
    " metadata (4 M characters) > C_MAX_CACHE_PAYLOAD_BYTES (16 MB)
    lv_data = '00'.
    DO 23 TIMES.
      CONCATENATE lv_data lv_data INTO lv_data IN BYTE MODE.
    ENDDO.
    ls_big = one_file( lv_data ).
    ls_big-files[ 1 ]-filename = repeat( val = 'abcdefghijklmnop' occ = 262144 ).

    store_test_row( ls_big ).

    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 0 ).
  ENDMETHOD.

  METHOD purge_evicts_oldest.
    DATA lt_rows TYPE STANDARD TABLE OF zaog_ssfo_cache WITH EMPTY KEY.
    DATA lv_total TYPE i.
    DATA lv_old_after TYPE i.
    DATA lv_new_after TYPE i.
    DATA lv_insert TYPE i.
    DATA lv_batch TYPE i.

    " One row above the row limit; the C_EVICTION_BATCH_ROWS oldest rows
    " (last used at 1) must go, every newer row (last used at 2) must stay.
    lv_insert = zcl_abapgit_ortec_ssfo_cache=>c_max_cache_rows + 1.
    lv_batch = zcl_abapgit_ortec_ssfo_cache=>c_eviction_batch_rows.
    DO lv_insert TIMES.
      IF sy-index <= lv_batch.
        APPEND VALUE #( formname     = |{ c_test_prefix }_O{ sy-index WIDTH = 6 ALIGN = RIGHT PAD = '0' }|
                        payload_size = 1
                        created_at   = 1
                        last_used_at = 1 ) TO lt_rows.
      ELSE.
        APPEND VALUE #( formname     = |{ c_test_prefix }_N{ sy-index WIDTH = 6 ALIGN = RIGHT PAD = '0' }|
                        payload_size = 1
                        created_at   = 2
                        last_used_at = 2 ) TO lt_rows.
      ENDIF.
    ENDDO.
    gi_environment->insert_test_data( lt_rows ).
    SELECT COUNT( * ) FROM zaog_ssfo_cache INTO @lv_total.
    cl_abap_unit_assert=>assert_equals( act = lv_total exp = lv_insert ).

    zcl_abapgit_ortec_ssfo_cache=>purge_to_limits( ).

    SELECT COUNT( * ) FROM zaog_ssfo_cache INTO @lv_old_after WHERE last_used_at = 1.
    SELECT COUNT( * ) FROM zaog_ssfo_cache INTO @lv_new_after WHERE last_used_at = 2.
    cl_abap_unit_assert=>assert_equals( act = lv_old_after exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = lv_new_after exp = lv_insert - lv_batch ).
  ENDMETHOD.

  METHOD no_signature_not_cached.
    skip_without_real_form( ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_true ).
    zcl_abapgit_ortec_ssfo_cache=>gv_max_signature_rows = 0.

    DATA(ls_result) = zcl_abapgit_ortec_ssfo_cache=>serialize(
      is_item        = VALUE #( obj_type = 'SSFO' obj_name = c_real_form )
      is_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_real_form ) exp = 0 ).
  ENDMETHOD.

  METHOD language_of_unknown_form.
    DATA lo_form TYPE REF TO cl_ssf_fb_smart_form.
    DATA lv_language TYPE sylangu.

    TRY.
        zcl_abapgit_ortec_ssfo_cache=>resolve_effective_language(
          EXPORTING iv_formname = c_test_form
          IMPORTING eo_form     = lo_form
                    ev_language = lv_language ).
        lo_form->dequeue( formname = c_test_form ).
        cl_abap_unit_assert=>assert_not_initial( lv_language ).
      CATCH cx_ssf_fb.
        cl_abap_unit_assert=>assert_initial( lv_language ).
    ENDTRY.
  ENDMETHOD.

  METHOD fail_context_hash.
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 1.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ssfo_cache=>compute_context_hash(
      is_item        = test_item( )
      is_i18n_params = i18n( )
      iv_language    = 'E' ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown exp = 0 ).
  ENDMETHOD.

  METHOD fail_try_read_is_miss.
    store_test_row( one_file( CONV xstring( '414243' ) ) ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 1 ).

    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 1.
    cl_abap_unit_assert=>assert_false( read_test_row( ) ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 1 ).

    " Without the simulated failure the same row is a hit
    cl_abap_unit_assert=>assert_true( read_test_row( ) ).
  ENDMETHOD.

  METHOD fail_store_writes_nothing.
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 1.

    store_test_row( one_file( CONV xstring( '414243' ) ) ).

    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_form ) exp = 0 ).
  ENDMETHOD.

  METHOD fail_purge_is_silent.
    DATA lv_before TYPE i.
    DATA lv_after TYPE i.

    SELECT COUNT( * ) FROM zaog_ssfo_cache INTO @lv_before.
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 1.

    zcl_abapgit_ortec_ssfo_cache=>purge_to_limits( ).

    SELECT COUNT( * ) FROM zaog_ssfo_cache INTO @lv_after.
    cl_abap_unit_assert=>assert_equals( act = lv_after exp = lv_before ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown exp = 0 ).
  ENDMETHOD.

  METHOD serialize_fail_lookup.
    skip_without_real_form( ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_true ).
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 1.

    DATA(ls_result) = zcl_abapgit_ortec_ssfo_cache=>serialize(
      is_item        = VALUE #( obj_type = 'SSFO' obj_name = c_real_form )
      is_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_real_form ) exp = 0 ).
  ENDMETHOD.

  METHOD serialize_fail_publish.
    skip_without_real_form( ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_true ).
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 5.

    DATA(ls_result) = zcl_abapgit_ortec_ssfo_cache=>serialize(
      is_item        = VALUE #( obj_type = 'SSFO' obj_name = c_real_form )
      is_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_real_form ) exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown exp = 0 ).
  ENDMETHOD.

  METHOD serialize_publish_mismatch.
    skip_without_real_form( ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_true ).
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 7.

    DATA(ls_result) = zcl_abapgit_ortec_ssfo_cache=>serialize(
      is_item        = VALUE #( obj_type = 'SSFO' obj_name = c_real_form )
      is_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_real_form ) exp = 0 ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown exp = 0 ).
  ENDMETHOD.

ENDCLASS.


"! Active-source signature against test doubles of the Smart Forms source
"! tables (STXF*): the fixture form is fully controlled, no live form rows.
CLASS ltcl_ssfo_signature DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    CONSTANTS c_form TYPE tdsfname VALUE 'ZAOG_TEST_SSFO'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.

    "! Active fixture form: 2 content, 1 object text, 1 text, 1 admin text
    "! and 1 variant text row in language D (plus an admin text in E).
    METHODS insert_form.
    METHODS signature
      EXPORTING ev_row_count        TYPE i
                ev_input_bytes      TYPE int8
      RETURNING VALUE(rv_signature) TYPE char40.

    METHODS signature_unknown_form FOR TESTING.
    "! 40 characters, rows and bytes reported, stable on repeated calls.
    METHODS signature_of_form FOR TESTING.
    "! Changed source rows yield a different signature.
    METHODS signature_tracks_changes FOR TESTING.
    "! A saved but not activated form (STXFCONTS) has no signature.
    METHODS signature_saved_form FOR TESTING.
    "! Each of the five row-cap checks stops the signature as soon as the
    "! cumulative row count exceeds the cap.
    METHODS signature_row_caps FOR TESTING.
    METHODS signature_byte_cap FOR TESTING.
    "! A simulated runtime error turns into "no signature".
    METHODS fail_signature FOR TESTING.
ENDCLASS.


CLASS ltcl_ssfo_signature IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'STXFADM' ) ( 'STXFCONTS' ) ( 'STXFCONT' ) ( 'STXFOBJT' )
      ( 'STXFTXT' ) ( 'STXFADMT' ) ( 'STXFVART' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_ssfo_cache=>gv_max_signature_rows = zcl_abapgit_ortec_ssfo_cache=>c_max_signature_rows.
    zcl_abapgit_ortec_ssfo_cache=>gv_max_signature_bytes = zcl_abapgit_ortec_ssfo_cache=>c_max_signature_bytes.
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 0.
  ENDMETHOD.

  METHOD insert_form.
    DATA lt_adm TYPE STANDARD TABLE OF stxfadm WITH DEFAULT KEY.
    DATA lt_cont TYPE STANDARD TABLE OF stxfcont WITH DEFAULT KEY.
    DATA lt_objt TYPE STANDARD TABLE OF stxfobjt WITH DEFAULT KEY.
    DATA lt_txt TYPE STANDARD TABLE OF stxftxt WITH DEFAULT KEY.
    DATA lt_admt TYPE STANDARD TABLE OF stxfadmt WITH DEFAULT KEY.
    DATA lt_vart TYPE STANDARD TABLE OF stxfvart WITH DEFAULT KEY.

    lt_adm = VALUE #( ( formname = c_form ) ).
    lt_cont = VALUE #( ( relid = 'XX' formname = c_form srtf2 = 0 )
                       ( relid = 'XX' formname = c_form srtf2 = 1 ) ).
    lt_objt = VALUE #( ( langu = 'D' formname = c_form objtype = 'WI' iname = 'MAIN' ) ).
    lt_txt = VALUE #( ( spras = 'D' txtype = 'F' formname = c_form iname = 'TEXT1' linenr = '000001' ) ).
    lt_admt = VALUE #( ( langu = 'D' formname = c_form )
                       ( langu = 'E' formname = c_form ) ).
    lt_vart = VALUE #( ( langu = 'D' formname = c_form vari = 'VAR1' ) ).

    gi_environment->insert_test_data( lt_adm ).
    gi_environment->insert_test_data( lt_cont ).
    gi_environment->insert_test_data( lt_objt ).
    gi_environment->insert_test_data( lt_txt ).
    gi_environment->insert_test_data( lt_admt ).
    gi_environment->insert_test_data( lt_vart ).
  ENDMETHOD.

  METHOD signature.
    rv_signature = zcl_abapgit_ortec_ssfo_cache=>compute_active_signature(
      EXPORTING iv_formname    = c_form
                iv_language    = 'D'
      IMPORTING ev_row_count   = ev_row_count
                ev_input_bytes = ev_input_bytes ).
  ENDMETHOD.

  METHOD signature_unknown_form.
    DATA lv_rows TYPE i.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ssfo_cache=>compute_active_signature(
      EXPORTING iv_formname  = c_form
                iv_language  = 'E'
      IMPORTING ev_row_count = lv_rows ) ).
    cl_abap_unit_assert=>assert_equals( act = lv_rows exp = 0 ).
  ENDMETHOD.

  METHOD signature_of_form.
    DATA lv_rows TYPE i.
    DATA lv_bytes TYPE int8.

    insert_form( ).

    DATA(lv_sig) = signature( IMPORTING ev_row_count   = lv_rows
                                        ev_input_bytes = lv_bytes ).

    cl_abap_unit_assert=>assert_equals( act = strlen( lv_sig ) exp = 40 ).
    cl_abap_unit_assert=>assert_equals( act = lv_rows exp = 6 ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_bytes > 0 ) ).
    cl_abap_unit_assert=>assert_equals( act = signature( ) exp = lv_sig ).
  ENDMETHOD.

  METHOD signature_tracks_changes.
    DATA lt_txt TYPE STANDARD TABLE OF stxftxt WITH DEFAULT KEY.

    insert_form( ).
    DATA(lv_before) = signature( ).

    lt_txt = VALUE #( ( spras = 'D' txtype = 'F' formname = c_form iname = 'TEXT1' linenr = '000002' ) ).
    gi_environment->insert_test_data( lt_txt ).

    cl_abap_unit_assert=>assert_not_initial( lv_before ).
    cl_abap_unit_assert=>assert_differs( act = signature( ) exp = lv_before ).
  ENDMETHOD.

  METHOD signature_saved_form.
    DATA lt_conts TYPE STANDARD TABLE OF stxfconts WITH DEFAULT KEY.
    DATA lv_rows TYPE i.

    insert_form( ).
    lt_conts = VALUE #( ( relid = 'XX' formname = c_form srtf2 = 0 ) ).
    gi_environment->insert_test_data( lt_conts ).

    cl_abap_unit_assert=>assert_initial( signature( IMPORTING ev_row_count = lv_rows ) ).
    cl_abap_unit_assert=>assert_equals( act = lv_rows exp = 0 ).
  ENDMETHOD.

  METHOD signature_row_caps.
    " Fixture rows per stage: STXFCONT 2, STXFOBJT 1, STXFTXT 1, STXFADMT 1, STXFVART 1
    DATA lt_cumulated TYPE STANDARD TABLE OF i WITH EMPTY KEY.
    DATA lv_rows TYPE i.

    insert_form( ).
    lt_cumulated = VALUE #( ( 2 ) ( 3 ) ( 4 ) ( 5 ) ( 6 ) ).

    LOOP AT lt_cumulated INTO DATA(lv_cumulated).
      DATA(lv_stage) = sy-tabix.
      zcl_abapgit_ortec_ssfo_cache=>gv_max_signature_rows = lv_cumulated - 1.
      cl_abap_unit_assert=>assert_initial(
        act = signature( IMPORTING ev_row_count = lv_rows )
        msg = |Stage { lv_stage }| ).
      cl_abap_unit_assert=>assert_equals( act = lv_rows exp = lv_cumulated msg = |Stage { lv_stage }| ).
    ENDLOOP.

    zcl_abapgit_ortec_ssfo_cache=>gv_max_signature_rows = 6.
    cl_abap_unit_assert=>assert_not_initial( signature( ) ).
  ENDMETHOD.

  METHOD signature_byte_cap.
    DATA lv_bytes TYPE int8.

    insert_form( ).
    zcl_abapgit_ortec_ssfo_cache=>gv_max_signature_bytes = 1.

    cl_abap_unit_assert=>assert_initial( signature( IMPORTING ev_input_bytes = lv_bytes ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( lv_bytes > 1 ) ).
  ENDMETHOD.

  METHOD fail_signature.
    insert_form( ).
    zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown = 1.

    cl_abap_unit_assert=>assert_initial( signature( ) ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_ssfo_cache=>gv_test_fail_countdown exp = 0 ).
  ENDMETHOD.

ENDCLASS.
