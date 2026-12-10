CLASS ltcl_pack_store DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE zcl_abapgit_ortec_pack_store=>ty_repo_key VALUE 'ZAOGT_PSTORE'.
    METHODS setup.
    METHODS teardown.
    "! register creates a partial meta row; progress and completion update it
    METHODS register_progress_complete FOR TESTING RAISING cx_static_check.
    METHODS raw_pack_roundtrip FOR TESTING RAISING cx_static_check.
    "! a missing raw pack is mapped to the ORTEC git exception
    METHODS raw_pack_missing FOR TESTING RAISING cx_static_check.
    METHODS cleanup_repo FOR TESTING RAISING cx_static_check.
ENDCLASS.

CLASS ltcl_pack_store IMPLEMENTATION.
  METHOD setup.
    zcl_abapgit_ortec_pack_store=>cleanup_repo( mc_repo ).
    COMMIT WORK.
  ENDMETHOD.

  METHOD teardown.
    ROLLBACK WORK.
    zcl_abapgit_ortec_pack_store=>cleanup_repo( mc_repo ).
    COMMIT WORK.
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
ENDCLASS.
