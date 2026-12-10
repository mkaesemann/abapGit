CLASS zcl_abapgit_ortec_pack_raw DEFINITION LOCAL FRIENDS ltcl_pack_raw.

CLASS ltcl_pack_raw DEFINITION FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.
  PRIVATE SECTION.
    CONSTANTS mc_repo TYPE c LENGTH 12 VALUE 'ZAOGT_RAW'.
    CONSTANTS mc_pack TYPE c LENGTH 32 VALUE 'ZAOGT_RAW_PACK_TEST'.
    "! ABAP SQL test doubles: every read and write of the pack tables goes to the doubles, never to the live DB
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.
    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS setup.
    "! D2B1 attempt-id correlation (target_design §9).
    METHODS attempt_id_on_fetch_sess FOR TESTING RAISING cx_static_check.
    METHODS store_load_delete FOR TESTING RAISING cx_static_check.
    METHODS load_missing_raises FOR TESTING RAISING cx_static_check.
    METHODS delete_repo_removes_all FOR TESTING RAISING cx_static_check.
    "! create_session stores the deepen level; blank level falls back to 1
    METHODS session_deepen_level FOR TESTING RAISING cx_static_check.
    "! all four column combinations of update_session_progress
    METHODS progress_variants FOR TESTING RAISING cx_static_check.
    METHODS fail_and_complete FOR TESTING RAISING cx_static_check.
    METHODS find_active_session FOR TESTING RAISING cx_static_check.
    "! a non-numeric ERROR_TEXT must not break session reads (deepen level 1)
    METHODS session_bad_deepen_text FOR TESTING RAISING cx_static_check.
    METHODS get_session_missing FOR TESTING RAISING cx_static_check.
    METHODS cleanup_partial_removes FOR TESTING RAISING cx_static_check.
    METHODS cleanup_partial_with_reason FOR TESTING RAISING cx_static_check.
    METHODS cleanup_partial_incomplete FOR TESTING RAISING cx_static_check.
    METHODS lock_acquire_release FOR TESTING RAISING cx_static_check.
    METHODS lock_busy_times_out FOR TESTING RAISING cx_static_check.
    METHODS lock_invalid_attempts FOR TESTING RAISING cx_static_check.
ENDCLASS.
CLASS ltcl_pack_raw IMPLEMENTATION.
  METHOD class_setup.
    gi_environment = cl_osql_test_environment=>create( VALUE #(
      ( 'ZAOG_FETCH_SESS' )
      ( 'ZAOG_RAW_PACK' )
      ( 'ZAOG_PACK_IDX' )
      ( 'ZAOG_OBJ_STORE' )
      ( 'ZAOG_PACK_META' ) ) ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_obj_store=>invalidate_cache( ).
  ENDMETHOD.

  METHOD attempt_id_on_fetch_sess.
    " D2B1 (target_design §9): create_session's optional iv_attempt_id must
    " be persisted onto the new ZAOG_FETCH_SESS.ATTEMPT_ID column so a
    " resumable-decode session can be correlated with the owning
    " ZAOG_COMMIT_HIST attempt for diagnostics/cleanup.
    DATA lv_session_id TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA lv_attempt    TYPE zcl_abapgit_ortec_mat_state=>ty_attempt_id.
    DATA lv_actual     TYPE zaog_fetch_sess-attempt_id.

    lv_attempt = 'ATTEMPT_D2B1_FETCH_SESS_0001'.

    lv_session_id = zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key   = mc_repo
      iv_pack_id    = 'ZAOGT_RAW_PACK_TEST'
      iv_obj_total  = 1
      iv_attempt_id = lv_attempt ).
    COMMIT WORK.

    cl_abap_unit_assert=>assert_not_initial( act = lv_session_id
      msg = 'create_session must return a non-initial session id' ).

    SELECT SINGLE attempt_id FROM zaog_fetch_sess INTO lv_actual
      WHERE session_id = lv_session_id.
    cl_abap_unit_assert=>assert_equals( act = lv_actual exp = lv_attempt
      msg = 'A supplied iv_attempt_id must be persisted onto the resulting ZAOG_FETCH_SESS row' ).
  ENDMETHOD.

  METHOD store_load_delete.
    DATA lv_raw TYPE xstring.

    zcl_abapgit_ortec_pack_raw=>store( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_raw_data = '5041434B' ).
    lv_raw = zcl_abapgit_ortec_pack_raw=>load( iv_repo_key = mc_repo iv_pack_id = mc_pack ).
    cl_abap_unit_assert=>assert_equals( act = lv_raw exp = '5041434B' ).

    zcl_abapgit_ortec_pack_raw=>delete( iv_repo_key = mc_repo iv_pack_id = mc_pack ).
    TRY.
        zcl_abapgit_ortec_pack_raw=>load( iv_repo_key = mc_repo iv_pack_id = mc_pack ).
        cl_abap_unit_assert=>fail( 'deleted pack must not load' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD load_missing_raises.
    DATA lv_empty TYPE xstring.

    TRY.
        zcl_abapgit_ortec_pack_raw=>load( iv_repo_key = mc_repo iv_pack_id = 'NOT_THERE' ).
        cl_abap_unit_assert=>fail( 'missing pack must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.

    " a stored but empty payload counts as missing as well
    zcl_abapgit_ortec_pack_raw=>store( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_raw_data = lv_empty ).
    TRY.
        zcl_abapgit_ortec_pack_raw=>load( iv_repo_key = mc_repo iv_pack_id = mc_pack ).
        cl_abap_unit_assert=>fail( 'empty pack must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.

  METHOD delete_repo_removes_all.
    DATA lv_count TYPE i.

    zcl_abapgit_ortec_pack_raw=>store( iv_repo_key = mc_repo iv_pack_id = 'P1' iv_raw_data = '01' ).
    zcl_abapgit_ortec_pack_raw=>store( iv_repo_key = mc_repo iv_pack_id = 'P2' iv_raw_data = '02' ).
    zcl_abapgit_ortec_pack_raw=>delete_repo( mc_repo ).
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 ).
  ENDMETHOD.

  METHOD session_deepen_level.
    DATA lv_sid TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA ls_sess TYPE zcl_abapgit_ortec_pack_raw=>ty_session_info.

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack
      iv_obj_total    = 5
      iv_branch_name  = 'refs/heads/main'
      iv_deepen_level = 3 ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-deepen_level exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-obj_total exp = 5 ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-branch_name exp = 'refs/heads/main' ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'A' ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-phase exp = 'D' ).

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack
      iv_obj_total    = 1
      iv_deepen_level = 0 ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-deepen_level exp = 1 ).
  ENDMETHOD.

  METHOD progress_variants.
    DATA lv_sid TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA ls_row TYPE zaog_fetch_sess.

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key   = mc_repo
      iv_pack_id    = mc_pack
      iv_obj_total  = 10
      iv_attempt_id = 'ATT_A' ).

    zcl_abapgit_ortec_pack_raw=>update_session_progress( iv_session_id = lv_sid iv_obj_done = 1 ).
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_row WHERE session_id = lv_sid.
    cl_abap_unit_assert=>assert_equals( act = ls_row-obj_done exp = 1 ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-attempt_id exp = 'ATT_A' msg = 'attempt kept' ).

    zcl_abapgit_ortec_pack_raw=>update_session_progress( iv_session_id = lv_sid iv_obj_done = 2 iv_curr_offset = 100 ).
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_row WHERE session_id = lv_sid.
    cl_abap_unit_assert=>assert_equals( act = ls_row-obj_done exp = 2 ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-curr_offset exp = 100 ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-attempt_id exp = 'ATT_A' ).

    zcl_abapgit_ortec_pack_raw=>update_session_progress( iv_session_id = lv_sid iv_obj_done = 3 iv_attempt_id = 'ATT_B' ).
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_row WHERE session_id = lv_sid.
    cl_abap_unit_assert=>assert_equals( act = ls_row-obj_done exp = 3 ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-curr_offset exp = 100 msg = 'offset kept' ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-attempt_id exp = 'ATT_B' ).

    zcl_abapgit_ortec_pack_raw=>update_session_progress(
      iv_session_id  = lv_sid
      iv_obj_done    = 4
      iv_curr_offset = 200
      iv_attempt_id  = 'ATT_C' ).
    SELECT SINGLE * FROM zaog_fetch_sess INTO ls_row WHERE session_id = lv_sid.
    cl_abap_unit_assert=>assert_equals( act = ls_row-obj_done exp = 4 ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-curr_offset exp = 200 ).
    cl_abap_unit_assert=>assert_equals( act = ls_row-attempt_id exp = 'ATT_C' ).
  ENDMETHOD.

  METHOD fail_and_complete.
    DATA lv_sid TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA ls_sess TYPE zcl_abapgit_ortec_pack_raw=>ty_session_info.

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_obj_total = 2 ).
    zcl_abapgit_ortec_pack_raw=>fail_session( iv_session_id = lv_sid iv_obj_done = 1 ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'F' ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-obj_done exp = 1 ).

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_obj_total = 2 ).
    zcl_abapgit_ortec_pack_raw=>complete_session( lv_sid ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'C' ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-phase exp = 'C' ).
  ENDMETHOD.

  METHOD find_active_session.
    DATA lv_sid TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA ls_sess TYPE zcl_abapgit_ortec_pack_raw=>ty_session_info.

    ls_sess = zcl_abapgit_ortec_pack_raw=>find_active_session( mc_repo ).
    cl_abap_unit_assert=>assert_initial( ls_sess ).

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack
      iv_obj_total    = 7
      iv_deepen_level = 4 ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>find_active_session( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-session_id exp = lv_sid ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-pack_id exp = mc_pack ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-deepen_level exp = 4 ).

    zcl_abapgit_ortec_pack_raw=>complete_session( lv_sid ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>find_active_session( mc_repo ).
    cl_abap_unit_assert=>assert_initial( act = ls_sess msg = 'completed session is not active' ).
  ENDMETHOD.

  METHOD session_bad_deepen_text.
    DATA lv_sid TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA ls_sess TYPE zcl_abapgit_ortec_pack_raw=>ty_session_info.

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session(
      iv_repo_key     = mc_repo
      iv_pack_id      = mc_pack
      iv_obj_total    = 1
      iv_deepen_level = 5 ).
    UPDATE zaog_fetch_sess SET error_text = 'garbage' WHERE session_id = lv_sid.

    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-deepen_level exp = 1 ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>find_active_session( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-deepen_level exp = 1 ).

    " empty error text keeps the default too
    UPDATE zaog_fetch_sess SET error_text = space WHERE session_id = lv_sid.
    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-deepen_level exp = 1 ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>find_active_session( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-deepen_level exp = 1 ).
  ENDMETHOD.

  METHOD get_session_missing.
    DATA ls_sess TYPE zcl_abapgit_ortec_pack_raw=>ty_session_info.

    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( 'ZAOGT_NO_SUCH_SESSION' ).
    cl_abap_unit_assert=>assert_initial( ls_sess ).
  ENDMETHOD.

  METHOD cleanup_partial_removes.
    DATA lv_sid TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA ls_sess TYPE zcl_abapgit_ortec_pack_raw=>ty_session_info.
    DATA ls_idx TYPE zaog_pack_idx.
    DATA ls_obj TYPE zaog_obj_store.
    DATA ls_meta TYPE zaog_pack_meta.
    DATA lv_count TYPE i.

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_obj_total = 3 ).
    zcl_abapgit_ortec_pack_raw=>update_session_progress( iv_session_id = lv_sid iv_obj_done = 2 ).

    ls_idx-repo_key = mc_repo. ls_idx-pack_id = mc_pack. ls_idx-obj_index = 1. ls_idx-dec_status = 'P'.
    INSERT zaog_pack_idx FROM ls_idx.
    ls_obj-repo_key = mc_repo. ls_obj-obj_sha1 = 'aa00000000000000000000000000000000000001'.
    ls_obj-pack_id = mc_pack. ls_obj-status = 'P'.
    INSERT zaog_obj_store FROM ls_obj.
    ls_obj-obj_sha1 = 'aa00000000000000000000000000000000000002'. ls_obj-status = 'R'.
    INSERT zaog_obj_store FROM ls_obj.
    zcl_abapgit_ortec_pack_raw=>store( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_raw_data = '01' ).
    ls_meta-repo_key = mc_repo. ls_meta-pack_id = mc_pack. ls_meta-status = 'P'.
    INSERT zaog_pack_meta FROM ls_meta.

    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    zcl_abapgit_ortec_pack_raw=>cleanup_partial_session( ls_sess ).

    SELECT COUNT(*) FROM zaog_pack_idx INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = 'pack index removed' ).
    SELECT COUNT(*) FROM zaog_obj_store INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1 msg = 'only partial objects removed' ).
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 msg = 'raw pack removed' ).
    SELECT SINGLE * FROM zaog_pack_meta INTO ls_meta WHERE repo_key = mc_repo AND pack_id = mc_pack.
    cl_abap_unit_assert=>assert_equals( act = ls_meta-status exp = 'F' ).
    cl_abap_unit_assert=>assert_equals( act = ls_meta-obj_decoded exp = 2 ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-status exp = 'F' ).
    cl_abap_unit_assert=>assert_equals( act = ls_sess-phase exp = 'F' ).
  ENDMETHOD.

  METHOD cleanup_partial_with_reason.
    DATA lv_sid TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA ls_sess TYPE zcl_abapgit_ortec_pack_raw=>ty_session_info.
    DATA lv_text TYPE zaog_fetch_sess-error_text.

    lv_sid = zcl_abapgit_ortec_pack_raw=>create_session( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_obj_total = 3 ).
    ls_sess = zcl_abapgit_ortec_pack_raw=>get_session( lv_sid ).
    zcl_abapgit_ortec_pack_raw=>cleanup_partial_session( is_session = ls_sess iv_reason = 'abandoned' ).

    SELECT SINGLE error_text FROM zaog_fetch_sess INTO lv_text WHERE session_id = lv_sid.
    cl_abap_unit_assert=>assert_equals( act = lv_text exp = 'abandoned' ).
  ENDMETHOD.

  METHOD cleanup_partial_incomplete.
    DATA ls_sess TYPE zcl_abapgit_ortec_pack_raw=>ty_session_info.
    DATA lv_count TYPE i.

    zcl_abapgit_ortec_pack_raw=>store( iv_repo_key = mc_repo iv_pack_id = mc_pack iv_raw_data = '01' ).
    " missing session id: nothing may be deleted
    ls_sess-repo_key = mc_repo.
    ls_sess-pack_id  = mc_pack.
    zcl_abapgit_ortec_pack_raw=>cleanup_partial_session( ls_sess ).
    SELECT COUNT(*) FROM zaog_raw_pack INTO lv_count WHERE repo_key = mc_repo.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1 ).
  ENDMETHOD.

  METHOD lock_acquire_release.
    DATA lv_lock TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.
    DATA lv_count TYPE i.

    lv_lock = zcl_abapgit_ortec_pack_raw=>acquire_repo_lock( mc_repo ).
    cl_abap_unit_assert=>assert_equals( act = lv_lock exp = |LOCK_{ mc_repo }| ).
    SELECT COUNT(*) FROM zaog_fetch_sess INTO lv_count WHERE session_id = lv_lock AND status = 'L'.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 1 ).

    zcl_abapgit_ortec_pack_raw=>release_repo_lock( lv_lock ).
    SELECT COUNT(*) FROM zaog_fetch_sess INTO lv_count WHERE session_id = lv_lock.
    cl_abap_unit_assert=>assert_equals( act = lv_count exp = 0 ).

    " initial id is a no-op
    zcl_abapgit_ortec_pack_raw=>release_repo_lock( space ).
  ENDMETHOD.

  METHOD lock_busy_times_out.
    DATA lv_lock TYPE zcl_abapgit_ortec_pack_raw=>ty_session_id.

    lv_lock = zcl_abapgit_ortec_pack_raw=>acquire_repo_lock( mc_repo ).
    TRY.
        " base 2000 ms: the capped wait branch (> 2 s) is reached, but with 1 attempt only one wait happens
        zcl_abapgit_ortec_pack_raw=>acquire_repo_lock(
          iv_repo_key     = mc_repo
          iv_max_attempts = 1
          iv_base_wait_ms = 0 ).
        cl_abap_unit_assert=>fail( 'held lock must time out' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
    zcl_abapgit_ortec_pack_raw=>release_repo_lock( lv_lock ).
  ENDMETHOD.

  METHOD lock_invalid_attempts.
    TRY.
        zcl_abapgit_ortec_pack_raw=>acquire_repo_lock( iv_repo_key = mc_repo iv_max_attempts = 0 ).
        cl_abap_unit_assert=>fail( 'zero attempts must raise' ).
      CATCH zcx_abapgit_exception ##NO_HANDLER.
    ENDTRY.
  ENDMETHOD.
ENDCLASS.
