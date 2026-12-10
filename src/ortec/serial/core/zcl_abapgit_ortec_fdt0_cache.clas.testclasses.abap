CLASS ltcl_fdt0_cache DEFINITION DEFERRED.
CLASS ltcl_fdt0_signature DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_fdt0_cache DEFINITION LOCAL FRIENDS ltcl_fdt0_cache ltcl_fdt0_signature.

"! ZAOG_FDT_CACHE is replaced by an ABAP SQL test double, so no test reads
"! or writes live cache rows. The end-to-end tests still serialize the SAP
"! standard BRF+ application C_REAL_APP_NAME through the standard serializer
"! (BRF+ API, read-only); FDT_ADMN_0000S is not doubled here because that
"! API reads it too.
CLASS ltcl_fdt0_cache DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    CONSTANTS c_test_app TYPE zaog_fdt_cache-application_id VALUE 'ZAOGTEST00000000000000000000FDT0'.
    CONSTANTS c_real_app_name TYPE sobj_name VALUE 'FIJP_MASK_MY_NUMBER'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    DATA mv_active TYPE abap_bool.
    DATA mv_real_app TYPE zaog_fdt_cache-application_id.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    METHODS i18n
      RETURNING VALUE(ro_params) TYPE REF TO zcl_abapgit_i18n_params.
    METHODS one_file
      IMPORTING iv_data          TYPE xstring
      RETURNING VALUE(rs_result) TYPE zif_abapgit_objects=>ty_serialization.
    METHODS row_count
      IMPORTING iv_app          TYPE zaog_fdt_cache-application_id
      RETURNING VALUE(rv_count) TYPE i.

    METHODS non_fdt0_passes_through FOR TESTING RAISING zcx_abapgit_exception.
    "! Unknown application: no application id, standard path decides, no row.
    METHODS unknown_app_not_cached FOR TESTING.
    "! First call misses and stores, second call is served from the cache
    "! with an identical result.
    METHODS real_app_miss_then_hit FOR TESTING RAISING zcx_abapgit_exception.
    METHODS read_missing_row FOR TESTING.
    "! A payload that cannot be IMPORTed is deleted and reported as a miss.
    METHODS read_corrupt_row_self_heals FOR TESTING.
    "! A stored zero-file serialization is deleted and reported as a miss.
    METHODS read_zero_files_self_heals FOR TESTING.
    METHODS store_then_read_roundtrip FOR TESTING.
    "! Storing a new signature purges the superseded one (one live row).
    METHODS store_purges_old_signature FOR TESTING.
    "! Content above C_MAX_CACHE_CONTENT_BYTES is never stored.
    METHODS store_skips_oversized FOR TESTING.
    "! Content just below the content cap whose exported payload still
    "! exceeds C_MAX_CACHE_PAYLOAD_BYTES (large file metadata) is not stored.
    METHODS store_skips_oversized_payload FOR TESTING.
    "! FDT0 with the cache switched off is never read from or written to it.
    METHODS cache_off_passes_through FOR TESTING RAISING zcx_abapgit_exception.
    "! A graph above the row cap yields no signature; the object is still
    "! serialized normally but never cached.
    METHODS oversized_graph_not_cached FOR TESTING RAISING zcx_abapgit_exception.
ENDCLASS.


CLASS ltcl_fdt0_cache IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #( ( 'ZAOG_FDT_CACHE' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    mv_active = zcl_abapgit_ortec_git_switch=>is_fdt0_cache_active( ).
    mv_real_app = zcl_abapgit_ortec_fdt0_cache=>resolve_application_id( c_real_app_name ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_fdt0_cache=>gv_max_signature_rows = zcl_abapgit_ortec_fdt0_cache=>c_max_signature_rows.
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( mv_active ).
  ENDMETHOD.

  METHOD i18n.
    ro_params = zcl_abapgit_i18n_params=>new( is_params = VALUE #(
      main_language      = 'E'
      main_language_only = abap_true ) ).
  ENDMETHOD.

  METHOD one_file.
    rs_result-item-obj_type = 'FDT0'.
    rs_result-item-obj_name = 'ZAOG_TEST'.
    APPEND VALUE #( path = '/src/' filename = 'zaog_test.fdt0.xml' data = iv_data ) TO rs_result-files.
  ENDMETHOD.

  METHOD row_count.
    SELECT COUNT( * ) FROM zaog_fdt_cache INTO @rv_count WHERE application_id = @iv_app.
  ENDMETHOD.

  METHOD non_fdt0_passes_through.
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( abap_true ).

    DATA(ls_result) = zcl_abapgit_ortec_fdt0_cache=>serialize(
      is_item        = VALUE #( obj_type = 'DTEL' obj_name = 'XUBNAME' )
      io_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
  ENDMETHOD.

  METHOD unknown_app_not_cached.
    DATA lv_ortec_failed TYPE abap_bool.
    DATA lv_std_failed TYPE abap_bool.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( abap_true ).
    ls_item = VALUE #( obj_type = 'FDT0' obj_name = 'ZAOG_TEST_NO_SUCH_APPLICATION' ).

    TRY.
        zcl_abapgit_ortec_fdt0_cache=>serialize( is_item = ls_item io_i18n_params = i18n( ) ).
      CATCH zcx_abapgit_exception.
        lv_ortec_failed = abap_true.
    ENDTRY.
    TRY.
        zcl_abapgit_objects=>serialize( is_item = ls_item io_i18n_params = i18n( ) ).
      CATCH zcx_abapgit_exception.
        lv_std_failed = abap_true.
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( act = lv_ortec_failed exp = lv_std_failed ).
  ENDMETHOD.

  METHOD real_app_miss_then_hit.
    DATA ls_item TYPE zif_abapgit_definitions=>ty_item.

    IF mv_real_app IS INITIAL.
      cl_abap_unit_assert=>skip( |BRF+ application { c_real_app_name } not available| ).
    ENDIF.

    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( abap_true ).
    ls_item = VALUE #( obj_type = 'FDT0' obj_name = c_real_app_name ).

    DATA(ls_first) = zcl_abapgit_ortec_fdt0_cache=>serialize( is_item = ls_item io_i18n_params = i18n( ) ).
    cl_abap_unit_assert=>assert_not_initial( ls_first-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( mv_real_app ) exp = 1 ).

    DATA(ls_second) = zcl_abapgit_ortec_fdt0_cache=>serialize( is_item = ls_item io_i18n_params = i18n( ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_second exp = ls_first ).
  ENDMETHOD.

  METHOD read_missing_row.
    DATA ls_read TYPE zif_abapgit_objects=>ty_serialization.

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fdt0_cache=>try_read(
      EXPORTING iv_application_id = c_test_app
                iv_signature      = 'SIG1'
      IMPORTING es_serialization  = ls_read ) ).
    cl_abap_unit_assert=>assert_initial( ls_read ).
  ENDMETHOD.

  METHOD read_corrupt_row_self_heals.
    DATA ls_read TYPE zif_abapgit_objects=>ty_serialization.
    DATA ls_row TYPE zaog_fdt_cache.

    ls_row-application_id = c_test_app.
    ls_row-signature      = 'SIG1'.
    ls_row-payload        = 'DEADBEEF'.
    INSERT zaog_fdt_cache FROM @ls_row.

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fdt0_cache=>try_read(
      EXPORTING iv_application_id = c_test_app
                iv_signature      = 'SIG1'
      IMPORTING es_serialization  = ls_read ) ).
    cl_abap_unit_assert=>assert_initial( ls_read ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_app ) exp = 0 ).
  ENDMETHOD.

  METHOD read_zero_files_self_heals.
    DATA ls_read TYPE zif_abapgit_objects=>ty_serialization.
    DATA ls_empty TYPE zif_abapgit_objects=>ty_serialization.

    ls_empty-item-obj_type = 'FDT0'.
    zcl_abapgit_ortec_fdt0_cache=>store(
      iv_application_id = c_test_app
      iv_signature      = 'SIG1'
      iv_obj_name       = 'ZAOG_TEST'
      is_serialization  = ls_empty ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_app ) exp = 1 ).

    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fdt0_cache=>try_read(
      EXPORTING iv_application_id = c_test_app
                iv_signature      = 'SIG1'
      IMPORTING es_serialization  = ls_read ) ).
    cl_abap_unit_assert=>assert_initial( ls_read ).
    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_app ) exp = 0 ).
  ENDMETHOD.

  METHOD store_then_read_roundtrip.
    DATA ls_read TYPE zif_abapgit_objects=>ty_serialization.
    DATA ls_row TYPE zaog_fdt_cache.

    DATA(ls_stored) = one_file( CONV xstring( '414243' ) ).
    zcl_abapgit_ortec_fdt0_cache=>store(
      iv_application_id = c_test_app
      iv_signature      = 'SIG1'
      iv_obj_name       = 'ZAOG_TEST'
      is_serialization  = ls_stored ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_fdt0_cache=>try_read(
      EXPORTING iv_application_id = c_test_app
                iv_signature      = 'SIG1'
      IMPORTING es_serialization  = ls_read ) ).
    cl_abap_unit_assert=>assert_equals( act = ls_read exp = ls_stored ).

    SELECT SINGLE * FROM zaog_fdt_cache INTO @ls_row
      WHERE application_id = @c_test_app AND signature = 'SIG1'.
    cl_abap_unit_assert=>assert_equals( act = ls_row-obj_name exp = 'ZAOG_TEST' ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-payload_size exp = xstrlen( ls_row-payload ) ).
    cl_abap_unit_assert=>assert_not_initial( ls_row-last_used_at ).
  ENDMETHOD.

  METHOD store_purges_old_signature.
    DATA ls_read TYPE zif_abapgit_objects=>ty_serialization.

    zcl_abapgit_ortec_fdt0_cache=>store(
      iv_application_id = c_test_app
      iv_signature      = 'SIG1'
      iv_obj_name       = 'ZAOG_TEST'
      is_serialization  = one_file( CONV xstring( '01' ) ) ).
    zcl_abapgit_ortec_fdt0_cache=>store(
      iv_application_id = c_test_app
      iv_signature      = 'SIG2'
      iv_obj_name       = 'ZAOG_TEST'
      is_serialization  = one_file( CONV xstring( '02' ) ) ).

    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_app ) exp = 1 ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_fdt0_cache=>try_read(
      EXPORTING iv_application_id = c_test_app
                iv_signature      = 'SIG1'
      IMPORTING es_serialization  = ls_read ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_fdt0_cache=>try_read(
      EXPORTING iv_application_id = c_test_app
                iv_signature      = 'SIG2'
      IMPORTING es_serialization  = ls_read ) ).
  ENDMETHOD.

  METHOD store_skips_oversized.
    DATA lv_chunk TYPE xstring.
    DATA ls_big TYPE zif_abapgit_objects=>ty_serialization.

    " 2 x 32 MB > C_MAX_CACHE_CONTENT_BYTES (48 MB); the loop stops early
    lv_chunk = '00'.
    DO 25 TIMES.
      CONCATENATE lv_chunk lv_chunk INTO lv_chunk IN BYTE MODE.
    ENDDO.
    ls_big = one_file( lv_chunk ).
    APPEND VALUE #( path = '/src/' filename = 'b.xml' data = lv_chunk ) TO ls_big-files.
    APPEND VALUE #( path = '/src/' filename = 'c.xml' data = lv_chunk ) TO ls_big-files.

    cl_abap_unit_assert=>assert_true( xsdbool(
      zcl_abapgit_ortec_fdt0_cache=>get_serialization_bytes( ls_big )
        > zcl_abapgit_ortec_fdt0_cache=>c_max_cache_content_bytes ) ).

    zcl_abapgit_ortec_fdt0_cache=>store(
      iv_application_id = c_test_app
      iv_signature      = 'SIG1'
      iv_obj_name       = 'ZAOG_TEST'
      is_serialization  = ls_big ).

    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_app ) exp = 0 ).
  ENDMETHOD.

  METHOD store_skips_oversized_payload.
    DATA lv_data TYPE xstring.
    DATA lv_name TYPE string.
    DATA ls_big TYPE zif_abapgit_objects=>ty_serialization.
    DATA lv_payload TYPE xstring.

    " 48 MB - 1 KB of data: exactly within the content cap
    lv_data = '00'.
    DO 10 TIMES.
      CONCATENATE lv_data lv_data INTO lv_data IN BYTE MODE.
    ENDDO.
    DATA(lv_kb) = lv_data.
    DO 14 TIMES.
      CONCATENATE lv_data lv_data INTO lv_data IN BYTE MODE.
    ENDDO.
    DATA(lv_16mb) = lv_data.
    CONCATENATE lv_16mb lv_16mb lv_16mb INTO lv_data IN BYTE MODE.
    DATA(lv_len) = xstrlen( lv_data ) - xstrlen( lv_kb ).
    lv_data = lv_data(lv_len).
    " 4 M characters of file name metadata
    lv_name = repeat( val = 'abcdefghijklmnop' occ = 262144 ).

    ls_big = one_file( lv_data ).
    ls_big-files[ 1 ]-filename = lv_name.

    cl_abap_unit_assert=>assert_false( xsdbool(
      zcl_abapgit_ortec_fdt0_cache=>get_serialization_bytes( ls_big )
        > zcl_abapgit_ortec_fdt0_cache=>c_max_cache_content_bytes ) ).
    EXPORT data = ls_big TO DATA BUFFER lv_payload.
    cl_abap_unit_assert=>assert_true( xsdbool(
      xstrlen( lv_payload ) > zcl_abapgit_ortec_fdt0_cache=>c_max_cache_payload_bytes ) ).
    CLEAR lv_payload.

    zcl_abapgit_ortec_fdt0_cache=>store(
      iv_application_id = c_test_app
      iv_signature      = 'SIG1'
      iv_obj_name       = 'ZAOG_TEST'
      is_serialization  = ls_big ).

    cl_abap_unit_assert=>assert_equals( act = row_count( c_test_app ) exp = 0 ).
  ENDMETHOD.

  METHOD cache_off_passes_through.
    IF mv_real_app IS INITIAL.
      cl_abap_unit_assert=>skip( |BRF+ application { c_real_app_name } not available| ).
    ENDIF.
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( abap_false ).

    DATA(ls_result) = zcl_abapgit_ortec_fdt0_cache=>serialize(
      is_item        = VALUE #( obj_type = 'FDT0' obj_name = c_real_app_name )
      io_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( mv_real_app ) exp = 0 ).
  ENDMETHOD.

  METHOD oversized_graph_not_cached.
    IF mv_real_app IS INITIAL.
      cl_abap_unit_assert=>skip( |BRF+ application { c_real_app_name } not available| ).
    ENDIF.
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( abap_true ).
    zcl_abapgit_ortec_fdt0_cache=>gv_max_signature_rows = 1.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fdt0_cache=>compute_signature( mv_real_app ) ).

    DATA(ls_result) = zcl_abapgit_ortec_fdt0_cache=>serialize(
      is_item        = VALUE #( obj_type = 'FDT0' obj_name = c_real_app_name )
      io_i18n_params = i18n( ) ).

    cl_abap_unit_assert=>assert_not_initial( ls_result-files ).
    cl_abap_unit_assert=>assert_equals( act = row_count( mv_real_app ) exp = 0 ).
  ENDMETHOD.

ENDCLASS.


"! Application lookup and graph signature against a test double of
"! FDT_ADMN_0000S: the fixture graph is fully controlled, no live BRF+ rows.
CLASS ltcl_fdt0_signature DEFINITION FINAL FOR TESTING
  DURATION SHORT
  RISK LEVEL HARMLESS.

  PRIVATE SECTION.
    CONSTANTS c_app_id TYPE fdt_admn_0000s-application_id VALUE 'ZAOGTEST0000000000000000000APP01'.
    CONSTANTS c_app_name TYPE sobj_name VALUE 'ZAOG_TEST_FDT0_APPLICATION'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.

    "! Application row plus two owned objects of the fixture application.
    METHODS insert_graph
      IMPORTING iv_version TYPE fdt_admn_0000s-version DEFAULT '000001'.

    METHODS resolve_known_and_unknown FOR TESTING.
    METHODS signature_empty_graph FOR TESTING.
    METHODS signature_is_stable FOR TESTING.
    "! A changed admin row (new version) yields a different signature.
    METHODS signature_tracks_changes FOR TESTING.
    "! A graph above the row cap yields no signature.
    METHODS signature_oversized_graph FOR TESTING.
ENDCLASS.


CLASS ltcl_fdt0_signature IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #( ( 'FDT_ADMN_0000S' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_fdt0_cache=>gv_max_signature_rows = zcl_abapgit_ortec_fdt0_cache=>c_max_signature_rows.
  ENDMETHOD.

  METHOD insert_graph.
    DATA lt_rows TYPE STANDARD TABLE OF fdt_admn_0000s WITH DEFAULT KEY.

    APPEND VALUE #( id = c_app_id application_id = c_app_id object_type = 'AP'
                    name = c_app_name version = iv_version ) TO lt_rows.
    APPEND VALUE #( id = 'ZAOGTEST0000000000000000000OBJ01' application_id = c_app_id
                    object_type = 'EX' name = 'ZAOG_TEST_EXPR' version = iv_version ) TO lt_rows.
    APPEND VALUE #( id = 'ZAOGTEST0000000000000000000OBJ02' application_id = c_app_id
                    object_type = 'DO' name = 'ZAOG_TEST_DATA' version = '000001' ) TO lt_rows.
    gi_environment->insert_test_data( lt_rows ).
  ENDMETHOD.

  METHOD resolve_known_and_unknown.
    insert_graph( ).

    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_fdt0_cache=>resolve_application_id( 'ZAOG_TEST_NO_SUCH_APPLICATION' ) ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_fdt0_cache=>resolve_application_id( c_app_name )
      exp = c_app_id ).
    " Only application rows (object type AP) are resolved.
    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_fdt0_cache=>resolve_application_id( 'ZAOG_TEST_EXPR' ) ).
  ENDMETHOD.

  METHOD signature_empty_graph.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fdt0_cache=>compute_signature( c_app_id ) ).
  ENDMETHOD.

  METHOD signature_is_stable.
    insert_graph( ).

    DATA(lv_sig) = zcl_abapgit_ortec_fdt0_cache=>compute_signature( c_app_id ).
    cl_abap_unit_assert=>assert_equals( act = strlen( lv_sig ) exp = 40 ).
    cl_abap_unit_assert=>assert_equals( act = to_upper( lv_sig ) exp = lv_sig ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_fdt0_cache=>compute_signature( c_app_id )
      exp = lv_sig ).
  ENDMETHOD.

  METHOD signature_tracks_changes.
    insert_graph( ).
    DATA(lv_before) = zcl_abapgit_ortec_fdt0_cache=>compute_signature( c_app_id ).

    gi_environment->clear_doubles( ).
    insert_graph( '000002' ).
    DATA(lv_after) = zcl_abapgit_ortec_fdt0_cache=>compute_signature( c_app_id ).

    cl_abap_unit_assert=>assert_not_initial( lv_after ).
    cl_abap_unit_assert=>assert_differs( act = lv_after exp = lv_before ).
  ENDMETHOD.

  METHOD signature_oversized_graph.
    insert_graph( ).
    zcl_abapgit_ortec_fdt0_cache=>gv_max_signature_rows = 2.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_fdt0_cache=>compute_signature( c_app_id ) ).

    zcl_abapgit_ortec_fdt0_cache=>gv_max_signature_rows = 3.
    cl_abap_unit_assert=>assert_not_initial( zcl_abapgit_ortec_fdt0_cache=>compute_signature( c_app_id ) ).
  ENDMETHOD.

ENDCLASS.
