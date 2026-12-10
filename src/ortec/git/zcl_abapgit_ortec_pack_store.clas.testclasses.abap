CLASS ltcl_pack_store DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_pack_store DEFINITION LOCAL FRIENDS ltcl_pack_store.

CLASS ltcl_pack_store DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE zcl_abapgit_ortec_pack_store=>ty_repo_key VALUE 'ZAOGT_PSTORE'.
    "! ABAP SQL test doubles: every read and write of the pack tables goes to the doubles, never to the live DB
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    METHODS teardown.
    METHODS reset_seams.
    "! register creates a partial meta row; progress and completion update it
    METHODS register_progress_complete FOR TESTING RAISING cx_static_check.
    METHODS raw_pack_roundtrip FOR TESTING RAISING cx_static_check.
    "! a missing raw pack is mapped to the ORTEC git exception
    METHODS raw_pack_missing FOR TESTING RAISING cx_static_check.
    METHODS cleanup_repo FOR TESTING RAISING cx_static_check.
    "! a UUID generator failure is mapped to the ORTEC git exception
    METHODS register_uuid_failure FOR TESTING RAISING cx_static_check.
    "! a second register with the same pack id fails on the duplicate key
    METHODS register_duplicate_fails FOR TESTING RAISING cx_static_check.
    "! a raw pack DB write failure is mapped to the ORTEC git exception
    METHODS store_raw_db_failure FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_pack_store IMPLEMENTATION.
  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_PACK_META' )
      ( 'ZAOG_RAW_PACK' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    reset_seams( ).
    gi_environment->clear_doubles( ).
  ENDMETHOD.

  METHOD teardown.
    reset_seams( ).
  ENDMETHOD.

  METHOD reset_seams.
    CLEAR zcl_abapgit_ortec_pack_store=>gv_test_fail_uuid.
    CLEAR zcl_abapgit_ortec_pack_store=>gv_test_pack_id.
    CLEAR zcl_abapgit_ortec_pack_store=>gv_test_fail_db.
  ENDMETHOD.

  METHOD register_progress_complete.
    DATA lv_pack_id TYPE zcl_abapgit_ortec_pack_store=>ty_pack_id.
    DATA ls_meta TYPE zaog_pack_meta.

    lv_pack_id = zcl_abapgit_ortec_pack_store=>register_pack(
      iv_repo_key   = mc_repo
      iv_pack_sha1  = 'aa11223344556677889900aabbccddeeff001122'
      iv_obj_count  = 10
      iv_total_size = 1234 ).
    cl_abap_unit_assert=>assert_not_initial( lv_pack_id ).

    SELECT SINGLE * FROM zaog_pack_meta INTO ls_meta WHERE repo_key = mc_repo AND pack_id = lv_pack_id.
    cl_abap_unit_assert=>assert_subrc( ).
    cl_abap_unit_assert=>assert_equals( act = ls_meta-status exp = 'P' ).
    cl_abap_unit_assert=>assert_equals( act = ls_meta-obj_count exp = 10 ).
    cl_abap_unit_assert=>assert_equals( act = ls_meta-total_size exp = 1234 ).
    cl_abap_unit_assert=>assert_equals( act = ls_meta-obj_decoded exp = 0 ).

    zcl_abapgit_ortec_pack_store=>update_progress( iv_repo_key = mc_repo iv_pack_id = lv_pack_id iv_obj_decoded = 4 ).
    SELECT SINGLE * FROM zaog_pack_meta INTO ls_meta WHERE repo_key = mc_repo AND pack_id = lv_pack_id.
    cl_abap_unit_assert=>assert_equals( act = ls_meta-obj_decoded exp = 4 ).

    zcl_abapgit_ortec_pack_store=>mark_complete( iv_repo_key = mc_repo iv_pack_id = lv_pack_id ).
    SELECT SINGLE * FROM zaog_pack_meta INTO ls_meta WHERE repo_key = mc_repo AND pack_id = lv_pack_id.
    cl_abap_unit_assert=>assert_equals( act = ls_meta-status exp = 'C' ).
  ENDMETHOD.

  METHOD raw_pack_roundtrip.
    DATA lv_raw TYPE xstring.

    zcl_abapgit_ortec_pack_store=>store_raw_pack( iv_repo_key = mc_repo iv_pack_id = 'PACK1' iv_raw_data = 'CAFE' ).
    lv_raw = zcl_abapgit_ortec_pack_store=>get_raw_pack( iv_repo_key = mc_repo iv_pack_id = 'PACK1' ).
    cl_abap_unit_assert=>assert_equals( act = lv_raw exp = 'CAFE' ).
  ENDMETHOD.

  METHOD raw_pack_missing.
    TRY.
        zcl_abapgit_ortec_pack_store=>get_raw_pack( iv_repo_key = mc_repo iv_pack_id = 'NOT_THERE' ).
        cl_abap_unit_assert=>fail( 'missing raw pack must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD cleanup_repo.
    DATA lv_pack_id TYPE zcl_abapgit_ortec_pack_store=>ty_pack_id.
    DATA lv_count TYPE i.

    lv_pack_id = zcl_abapgit_ortec_pack_store=>register_pack(
      iv_repo_key   = mc_repo
      iv_pack_sha1  = 'aa11223344556677889900aabbccddeeff001122'
      iv_obj_count  = 1
      iv_total_size = 1 ).
    zcl_abapgit_ortec_pack_store=>store_raw_pack( iv_repo_key = mc_repo iv_pack_id = lv_pack_id iv_raw_data = '01' ).

    zcl_abapgit_ortec_pack_store=>cleanup_repo( mc_repo ).

    SELECT COUNT(*) FROM zaog_pack_meta INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 ).
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 ).
  ENDMETHOD.

  METHOD register_uuid_failure.
    DATA lv_count TYPE i.

    zcl_abapgit_ortec_pack_store=>gv_test_fail_uuid = abap_true.
    TRY.
        zcl_abapgit_ortec_pack_store=>register_pack(
          iv_repo_key   = mc_repo
          iv_pack_sha1  = 'aa11223344556677889900aabbccddeeff001122'
          iv_obj_count  = 1
          iv_total_size = 1 ).
        cl_abap_unit_assert=>fail( 'UUID failure must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.

    SELECT COUNT(*) FROM zaog_pack_meta INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 ).
  ENDMETHOD.

  METHOD register_duplicate_fails.
    DATA lv_pack_id TYPE zcl_abapgit_ortec_pack_store=>ty_pack_id.

    zcl_abapgit_ortec_pack_store=>gv_test_pack_id = 'ZAOGTPSTOREDUPLICATEPACKID000001'.
    lv_pack_id = zcl_abapgit_ortec_pack_store=>register_pack(
      iv_repo_key   = mc_repo
      iv_pack_sha1  = 'aa11223344556677889900aabbccddeeff001122'
      iv_obj_count  = 1
      iv_total_size = 1 ).
    cl_abap_unit_assert=>assert_equals( act = lv_pack_id exp = zcl_abapgit_ortec_pack_store=>gv_test_pack_id ).

    TRY.
        zcl_abapgit_ortec_pack_store=>register_pack(
          iv_repo_key   = mc_repo
          iv_pack_sha1  = 'aa11223344556677889900aabbccddeeff001122'
          iv_obj_count  = 2
          iv_total_size = 2 ).
        cl_abap_unit_assert=>fail( 'duplicate pack id must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD store_raw_db_failure.
    DATA lv_count TYPE i.

    zcl_abapgit_ortec_pack_store=>gv_test_fail_db = abap_true.
    TRY.
        zcl_abapgit_ortec_pack_store=>store_raw_pack( iv_repo_key = mc_repo iv_pack_id = 'PACK1' iv_raw_data = 'CAFE' ).
        cl_abap_unit_assert=>fail( 'raw pack DB failure must raise' ).
      CATCH zcx_abapgit_ortec_git ##NO_HANDLER.
    ENDTRY.

    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 ).
  ENDMETHOD.
ENDCLASS.
