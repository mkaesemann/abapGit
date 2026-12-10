CLASS ltcl_pack_index DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOG_TEST_IX'.
    CONSTANTS mc_pack TYPE c LENGTH 32 VALUE 'TESTPACK00000000000000000000001A'.
    METHODS setup. METHODS teardown.
    METHODS store_and_get FOR TESTING RAISING cx_static_check.
    METHODS mark_decoded  FOR TESTING RAISING cx_static_check.
    "! update_entries only changes the fields flagged in _control and keeps the others
    METHODS update_entries_partial FOR TESTING RAISING cx_static_check.
    "! empty input tables are no-ops for store_entries and update_entries
    METHODS empty_input_no_op FOR TESTING RAISING cx_static_check.
ENDCLASS.
CLASS ltcl_pack_index IMPLEMENTATION.
  METHOD setup. zcl_abapgit_ortec_pack_index=>cleanup_repo( mc_repo ). ENDMETHOD.
  METHOD teardown. zcl_abapgit_ortec_pack_index=>cleanup_repo( mc_repo ). ROLLBACK WORK. ENDMETHOD.
  METHOD store_and_get.
    DATA lt_e TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries. DATA ls_e TYPE zcl_abapgit_ortec_pack_index=>ty_index_entry.
    ls_e-obj_index = 1. ls_e-obj_sha1 = 'aa11223344556677889900aabbccddeeff001122'. ls_e-obj_type = 'blob'. ls_e-uncomp_len = 100. ls_e-dec_status = 'P'. APPEND ls_e TO lt_e.
    ls_e-obj_index = 2. ls_e-obj_sha1 = 'bb11223344556677889900aabbccddeeff001122'. ls_e-obj_type = 'commit'. ls_e-dec_status = 'D'. APPEND ls_e TO lt_e.
    zcl_abapgit_ortec_pack_index=>store_entries( iv_repo_key = mc_repo iv_pack_id = mc_pack it_entries = lt_e ).
    DATA lt_p TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries.
    lt_p = zcl_abapgit_ortec_pack_index=>get_pending( iv_repo_key = mc_repo iv_pack_id = mc_pack ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_p ) exp = 1 msg = 'Only 1 pending' ).
  ENDMETHOD.
  METHOD mark_decoded.
    DATA lt_e TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries. DATA ls_e TYPE zcl_abapgit_ortec_pack_index=>ty_index_entry.
    ls_e-obj_index = 1. ls_e-obj_type = 'blob'. ls_e-dec_status = 'P'. APPEND ls_e TO lt_e.
    zcl_abapgit_ortec_pack_index=>store_entries( iv_repo_key = mc_repo iv_pack_id = mc_pack it_entries = lt_e ).
    zcl_abapgit_ortec_pack_index=>mark_decoded( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_obj_index = 1 iv_obj_sha1 = 'cc11223344556677889900aabbccddeeff001122' ).
    DATA lt_p TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries.
    lt_p = zcl_abapgit_ortec_pack_index=>get_pending( iv_repo_key = mc_repo iv_pack_id = mc_pack ).
    cl_abap_unit_assert=>assert_initial( act = lt_p msg = 'No pending after mark' ).
  ENDMETHOD.
  METHOD update_entries_partial.
    DATA lt_e TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries.
    DATA ls_e TYPE zcl_abapgit_ortec_pack_index=>ty_index_entry.
    DATA lt_u TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries_upd.
    DATA ls_u TYPE zcl_abapgit_ortec_pack_index=>ty_index_entries_upd.
    DATA lt_p TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries.
    DATA ls_p TYPE zcl_abapgit_ortec_pack_index=>ty_index_entry.

    ls_e-obj_index = 1. ls_e-obj_type = 'blob'. ls_e-uncomp_len = 10. ls_e-dec_status = 'P'. APPEND ls_e TO lt_e.
    ls_e-obj_index = 2. ls_e-obj_type = 'tree'. ls_e-uncomp_len = 20. ls_e-dec_status = 'P'. APPEND ls_e TO lt_e.
    zcl_abapgit_ortec_pack_index=>store_entries( iv_repo_key = mc_repo iv_pack_id = mc_pack it_entries = lt_e ).

    ls_u-obj_index = 1.
    ls_u-comp_len  = 77.
    ls_u-uncomp_len = 999. " not flagged, must not be written
    " indicator components are x(1): use the RAP flag value like the production caller
    ls_u-_control-comp_len = if_abap_behv=>mk-on.
    APPEND ls_u TO lt_u.
    zcl_abapgit_ortec_pack_index=>update_entries( iv_repo_key = mc_repo iv_pack_id = mc_pack it_entries = lt_u ).

    lt_p = zcl_abapgit_ortec_pack_index=>get_pending( iv_repo_key = mc_repo iv_pack_id = mc_pack ).
    cl_abap_unit_assert=>assert_equals( act = lines( lt_p ) exp = 2 ).
    READ TABLE lt_p INTO ls_p WITH KEY obj_index = 1.
    cl_abap_unit_assert=>assert_equals( act = ls_p-comp_len exp = 77 msg = 'flagged field updated' ).
    cl_abap_unit_assert=>assert_equals( act = ls_p-uncomp_len exp = 10 msg = 'unflagged field kept' ).
    cl_abap_unit_assert=>assert_equals( act = ls_p-obj_type exp = 'blob' msg = 'type kept' ).
    READ TABLE lt_p INTO ls_p WITH KEY obj_index = 2.
    cl_abap_unit_assert=>assert_equals( act = ls_p-comp_len exp = 0 msg = 'other row untouched' ).
  ENDMETHOD.
  METHOD empty_input_no_op.
    DATA lt_e TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries.
    DATA lt_u TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries_upd.
    DATA lt_p TYPE zcl_abapgit_ortec_pack_index=>tty_index_entries.

    zcl_abapgit_ortec_pack_index=>store_entries( iv_repo_key = mc_repo iv_pack_id = mc_pack it_entries = lt_e ).
    zcl_abapgit_ortec_pack_index=>update_entries( iv_repo_key = mc_repo iv_pack_id = mc_pack it_entries = lt_u ).
    lt_p = zcl_abapgit_ortec_pack_index=>get_pending( iv_repo_key = mc_repo iv_pack_id = mc_pack ).
    cl_abap_unit_assert=>assert_initial( lt_p ).
  ENDMETHOD.
ENDCLASS.
