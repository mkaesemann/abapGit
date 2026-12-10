CLASS ltcl_ser_orch_flow DEFINITION DEFERRED.
CLASS lcl_progress_double DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_ser_orch DEFINITION LOCAL FRIENDS ltcl_ser_orch ltcl_ser_orch_flow lcl_progress_double.

CLASS ltcl_ser_orch DEFINITION FINAL
  FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.

  PRIVATE SECTION.
    METHODS setup.

    METHODS build_run_id
      RETURNING VALUE(rv_run_id) TYPE sysuuid_x16.

    METHODS build_result
      IMPORTING iv_obj_type      TYPE trobjtype
                iv_obj_name      TYPE sobj_name
                iv_rc            TYPE i DEFAULT 0
      RETURNING VALUE(rs_result) TYPE zaog_ser_batch_result.

    METHODS build_tadir
      IMPORTING iv_obj_type     TYPE trobjtype
                iv_obj_name     TYPE sobj_name
      RETURNING VALUE(rs_tadir) TYPE zif_abapgit_definitions=>ty_tadir.

    METHODS key_sets_equal_match           FOR TESTING.
    METHODS key_sets_equal_count_mismatch  FOR TESTING.
    METHODS key_sets_content_mismatch      FOR TESTING.

    METHODS breaker_stays_closed_below_min FOR TESTING.
    METHODS breaker_trips_on_high_failure  FOR TESTING.
    METHODS breaker_ignores_other_runs     FOR TESTING.

    METHODS purge_blocked_while_awaiting   FOR TESTING.
    METHODS discard_clears_run_state       FOR TESTING.
    METHODS purge_removes_terminal_rows    FOR TESTING.

    METHODS release_budget_floors_at_zero  FOR TESTING.

    METHODS no_parallel_parity             FOR TESTING.
    METHODS wait_complete_when_done        FOR TESTING.
    METHODS wait_zero_incomplete           FOR TESTING.
    METHODS wait_subrc4_incomplete         FOR TESTING.
    METHODS wait_subrc8_timeout            FOR TESTING.
    METHODS all_success_allows_return      FOR TESTING.
    METHODS failure_blocks_return          FOR TESTING.
    METHODS incomplete_blocks_return       FOR TESTING.
    METHODS fallback_fail_marks_failed     FOR TESTING.
    METHODS queued_failures_block_return   FOR TESTING.
    METHODS drain_fail_marks_batch         FOR TESTING.
    METHODS terminal_counts_isolated       FOR TESTING.
    METHODS wapa_partition_separates       FOR TESTING.
    METHODS wapa_batches_singletons        FOR TESTING.

    METHODS next_task_name_is_unique       FOR TESTING.
    METHODS breaker_gates_before_dispatch  FOR TESTING.
    METHODS merge_fails_without_context    FOR TESTING.
    METHODS merge_fails_on_bad_payload     FOR TESTING.
    METHODS merge_succeeds_with_payload    FOR TESTING.
    METHODS merge_empty_file_list_fails    FOR TESTING.

    METHODS split_depth_below_cap_false     FOR TESTING.
    METHODS split_depth_at_cap_true         FOR TESTING.
    METHODS split_depth_above_cap_true      FOR TESTING.
    METHODS before_dispatch_dd_buf_empty    FOR TESTING.
    METHODS before_dispatch_oo_buf_empty    FOR TESTING.
    METHODS before_dispatch_msag_buf_empty  FOR TESTING.
    METHODS before_dispatch_tabl_buf_empty  FOR TESTING.

    METHODS byte_sum_all_buffers_empty      FOR TESTING.
    METHODS byte_sum_one_buffer_populated   FOR TESTING.
    METHODS byte_sum_all_buffers_populated  FOR TESTING.
    METHODS byte_sum_below_limit            FOR TESTING.
    METHODS byte_sum_exactly_at_limit       FOR TESTING.
    METHODS byte_sum_above_limit            FOR TESTING.
    METHODS byte_sum_overflow_boundary      FOR TESTING.

    METHODS zero_file_success_flagged    FOR TESTING.
    METHODS nonzero_file_not_flagged      FOR TESTING.
    METHODS zero_file_but_failed_row_ok   FOR TESTING.
    METHODS zero_file_unmatched_row_ok    FOR TESTING.
    METHODS fallback_missing_doma_resolves FOR TESTING.

ENDCLASS.


CLASS ltcl_ser_orch IMPLEMENTATION.
  METHOD setup.
    " isolate every test from any other test's static state - see
    " git-workflow-safety / abap-coding conventions for this codebase's
    " established pattern of clearing CLASS-DATA between tests.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_dispatch.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_resolved.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_failed.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_task_outcomes.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_broken_runs.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_run_context.
    CLEAR zcl_abapgit_ortec_ser_orch=>mv_test_raise_drain.
  ENDMETHOD.

  METHOD build_run_id.
    TRY.
        rv_run_id = cl_system_uuid=>create_uuid_x16_static( ).
      CATCH cx_uuid_error INTO DATA(lx_uuid).
        cl_abap_unit_assert=>fail( msg = lx_uuid->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD build_result.
    rs_result-obj_type = iv_obj_type.
    rs_result-obj_name = iv_obj_name.
    rs_result-rc       = iv_rc.
  ENDMETHOD.

  METHOD build_tadir.
    rs_tadir-object   = iv_obj_type.
    rs_tadir-obj_name = iv_obj_name.
  ENDMETHOD.

  METHOD key_sets_equal_match.
    DATA(lt_result) = VALUE zaog_ser_batch_result_tt( ( build_result( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) )
                                                      ( build_result( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ).
    DATA(lt_keys) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) )
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ).

    cl_abap_unit_assert=>assert_true(
        zcl_abapgit_ortec_ser_orch=>object_key_sets_equal( it_result = lt_result it_object_keys = lt_keys ) ).
  ENDMETHOD.

  METHOD key_sets_equal_count_mismatch.
    DATA(lt_result) = VALUE zaog_ser_batch_result_tt( ( build_result( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ) ).
    DATA(lt_keys) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) )
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ).

    cl_abap_unit_assert=>assert_false(
        zcl_abapgit_ortec_ser_orch=>object_key_sets_equal( it_result = lt_result it_object_keys = lt_keys ) ).
  ENDMETHOD.

  METHOD key_sets_content_mismatch.
    DATA(lt_result) = VALUE zaog_ser_batch_result_tt( ( build_result( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) )
                                                      ( build_result( iv_obj_type = 'CLAS' iv_obj_name = 'C' ) ) ).
    DATA(lt_keys) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) )
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ).

    cl_abap_unit_assert=>assert_false(
        zcl_abapgit_ortec_ser_orch=>object_key_sets_equal( it_result = lt_result it_object_keys = lt_keys ) ).
  ENDMETHOD.

  METHOD breaker_stays_closed_below_min.
    DATA(lv_run) = build_run_id( ).

    " c_breaker_min_sample = 5: only 4 confirmed failures - must not trip
    DO 4 TIMES.
      zcl_abapgit_ortec_ser_orch=>record_task_outcome( iv_run_id = lv_run iv_success = abap_false ).
    ENDDO.

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_broken_runs
         WITH TABLE KEY table_line = lv_run
         TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).
  ENDMETHOD.

  METHOD breaker_trips_on_high_failure.
    DATA(lv_run) = build_run_id( ).

    " 5 confirmed outcomes, 4 failures = 80% >= c_breaker_failure_ratio (70%)
    DO 4 TIMES.
      zcl_abapgit_ortec_ser_orch=>record_task_outcome( iv_run_id = lv_run iv_success = abap_false ).
    ENDDO.
    zcl_abapgit_ortec_ser_orch=>record_task_outcome( iv_run_id = lv_run iv_success = abap_true ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_broken_runs
         WITH TABLE KEY table_line = lv_run
         TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 0 act = sy-subrc ).
  ENDMETHOD.

  METHOD breaker_ignores_other_runs.
    DATA(lv_run_a) = build_run_id( ).
    DATA(lv_run_b) = build_run_id( ).

    " run A: 5 confirmed failures - trips
    DO 5 TIMES.
      zcl_abapgit_ortec_ser_orch=>record_task_outcome( iv_run_id = lv_run_a iv_success = abap_false ).
    ENDDO.
    " run B: 5 confirmed successes - must stay healthy regardless of A
    DO 5 TIMES.
      zcl_abapgit_ortec_ser_orch=>record_task_outcome( iv_run_id = lv_run_b iv_success = abap_true ).
    ENDDO.

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_broken_runs
         WITH TABLE KEY table_line = lv_run_a
         TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 0 act = sy-subrc ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_broken_runs
         WITH TABLE KEY table_line = lv_run_b
         TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).
  ENDMETHOD.

  METHOD purge_blocked_while_awaiting.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( task_name = 'T1'
                    run_id    = lv_run
                    state     = zcl_abapgit_ortec_ser_orch=>c_state_awaiting )
           INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch.
    INSERT VALUE #( run_id = lv_run ) INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    zcl_abapgit_ortec_ser_orch=>purge_run_state( lv_run ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context
         WITH TABLE KEY run_id = lv_run
         TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 0 act = sy-subrc ).
  ENDMETHOD.

  METHOD discard_clears_run_state.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( task_name = 'T1'
                    run_id    = lv_run
                    state     = zcl_abapgit_ortec_ser_orch=>c_state_awaiting )
           INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch.
    INSERT VALUE #( run_id = lv_run obj_type = 'CLAS' obj_name = 'A' )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_resolved.
    APPEND VALUE #( run_id = lv_run seq = 1 success = abap_true )
      TO zcl_abapgit_ortec_ser_orch=>mt_task_outcomes.
    INSERT lv_run INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_broken_runs.
    INSERT VALUE #( run_id = lv_run ) INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>discard_run_state( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_discard).
        cl_abap_unit_assert=>fail( msg = lx_discard->get_text( ) ).
    ENDTRY.

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch
         WITH TABLE KEY task_name = 'T1'
         TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context
         WITH TABLE KEY run_id = lv_run
         TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_resolved
      WITH TABLE KEY run_id = lv_run obj_type = 'CLAS' obj_name = 'A'
      TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_task_outcomes ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_broken_runs
      WITH TABLE KEY table_line = lv_run
      TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).
  ENDMETHOD.

  METHOD purge_removes_terminal_rows.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( task_name = 'T1'
                    run_id    = lv_run
                    state     = zcl_abapgit_ortec_ser_orch=>c_state_received )
           INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch.
    INSERT VALUE #( run_id = lv_run ) INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    zcl_abapgit_ortec_ser_orch=>purge_run_state( lv_run ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch
         WITH TABLE KEY task_name = 'T1'
         TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).
  ENDMETHOD.

  METHOD release_budget_floors_at_zero.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run in_flight = 0 ) INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>release_in_flight_budget( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_release).
        cl_abap_unit_assert=>fail( msg = lx_release->get_text( ) ).
    ENDTRY.

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context INTO DATA(ls_ctx) WITH TABLE KEY run_id = lv_run.
    cl_abap_unit_assert=>assert_equals( exp = 0 act = ls_ctx-in_flight ).
  ENDMETHOD.

  METHOD no_parallel_parity.
    " Pins ZCL_ABAPGIT_ORTEC_SER_ORCH's local IS_STANDARD_NO_PARALLEL_TYPE
    " copy against ZCL_ABAPGIT_SERIALIZE=>IS_NO_PARALLEL's ACTUAL, current,
    " PRIVATE source (read directly, not called - that method stays
    " private, see this test's own class-level doc and the method's own
    " ABAP Doc). If the standard method's denylist ever changes, this
    " test's own hardcoded expectations must be reviewed and updated to
    " match, keeping the two in permanent, visible sync instead of silent
    " drift. Covers every currently-denylisted type plus representative
    " allowed types.
    cl_abap_unit_assert=>assert_true( act = zcl_abapgit_ortec_ser_orch=>is_standard_no_parallel_type( 'ECTC' ) ).
    cl_abap_unit_assert=>assert_true( act = zcl_abapgit_ortec_ser_orch=>is_standard_no_parallel_type( 'ECTD' ) ).

    cl_abap_unit_assert=>assert_false( act = zcl_abapgit_ortec_ser_orch=>is_standard_no_parallel_type( 'CLAS' ) ).
    cl_abap_unit_assert=>assert_false( act = zcl_abapgit_ortec_ser_orch=>is_standard_no_parallel_type( 'INTF' ) ).
    cl_abap_unit_assert=>assert_false( act = zcl_abapgit_ortec_ser_orch=>is_standard_no_parallel_type( 'DDLS' ) ).
    cl_abap_unit_assert=>assert_false( act = zcl_abapgit_ortec_ser_orch=>is_standard_no_parallel_type( 'WAPA' ) ).
  ENDMETHOD.

  METHOD wait_complete_when_done.
    cl_abap_unit_assert=>assert_equals(
      exp = 0
      act = zcl_abapgit_ortec_ser_orch=>interpret_wait_result(
              iv_wait_subrc   = 4
              iv_run_complete = abap_true ) ).
  ENDMETHOD.

  METHOD wait_zero_incomplete.
    cl_abap_unit_assert=>assert_equals(
      exp = 4
      act = zcl_abapgit_ortec_ser_orch=>interpret_wait_result(
              iv_wait_subrc   = 0
              iv_run_complete = abap_false ) ).
  ENDMETHOD.

  METHOD wait_subrc4_incomplete.
    cl_abap_unit_assert=>assert_equals(
      exp = 4
      act = zcl_abapgit_ortec_ser_orch=>interpret_wait_result(
              iv_wait_subrc   = 4
              iv_run_complete = abap_false ) ).
  ENDMETHOD.

  METHOD wait_subrc8_timeout.
    cl_abap_unit_assert=>assert_equals(
      exp = 8
      act = zcl_abapgit_ortec_ser_orch=>interpret_wait_result(
              iv_wait_subrc   = 8
              iv_run_complete = abap_false ) ).
  ENDMETHOD.

  METHOD all_success_allows_return.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run expected_count = 2 )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>mark_object_success(
          iv_run_id = lv_run
          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ).
        zcl_abapgit_ortec_ser_orch=>mark_object_success(
          iv_run_id = lv_run
          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ).
        zcl_abapgit_ortec_ser_orch=>assert_successful_run(
          iv_run_id      = lv_run
          iv_wait_result = 0 ).
      CATCH zcx_abapgit_exception INTO DATA(lx_all_success).
        cl_abap_unit_assert=>fail( msg = lx_all_success->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD failure_blocks_return.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run expected_count = 2 )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>mark_object_success(
          iv_run_id = lv_run
          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ).
        zcl_abapgit_ortec_ser_orch=>mark_object_failures(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ) ).
      CATCH zcx_abapgit_exception INTO DATA(lx_mark_setup).
        cl_abap_unit_assert=>fail( msg = lx_mark_setup->get_text( ) ).
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_ser_orch=>assert_successful_run(
          iv_run_id      = lv_run
          iv_wait_result = 0 ).
        cl_abap_unit_assert=>fail( msg = 'expected failure to block success' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_failure).
        cl_abap_unit_assert=>assert_true( act = boolc( lx_failure->get_text( ) CS 'object(s) failed' ) ).
        cl_abap_unit_assert=>assert_true( act = boolc( lx_failure->get_text( ) CS 'CLAS B' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD incomplete_blocks_return.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run expected_count = 2 )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>mark_object_success(
          iv_run_id = lv_run
          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ).
      CATCH zcx_abapgit_exception INTO DATA(lx_mark_incomplete).
        cl_abap_unit_assert=>fail( msg = lx_mark_incomplete->get_text( ) ).
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_ser_orch=>assert_successful_run(
          iv_run_id      = lv_run
          iv_wait_result = 0 ).
        cl_abap_unit_assert=>fail( msg = 'expected incomplete terminal count to fail' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_incomplete).
        cl_abap_unit_assert=>assert_true( act = boolc( lx_incomplete->get_text( ) CS 'missing batch result condition' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD fallback_fail_marks_failed.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run expected_count = 1 )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>route_to_sequential_fallback(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( build_tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'NOPE' ) ) ) ).
      CATCH zcx_abapgit_exception INTO DATA(lx_fallback).
        cl_abap_unit_assert=>fail( msg = lx_fallback->get_text( ) ).
    ENDTRY.

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_failed
      WITH TABLE KEY run_id = lv_run obj_type = 'ZZZZ' obj_name = 'NOPE'
      TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 0 act = sy-subrc ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_resolved
      WITH TABLE KEY run_id = lv_run obj_type = 'ZZZZ' obj_name = 'NOPE'
      TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).
  ENDMETHOD.

  METHOD fallback_missing_doma_resolves.
    " A missing DOMA returns early in ZCL_ABAPGIT_OBJECT_DOMA, but the
    " wrapper ZCL_ABAPGIT_OBJECTS=>SERIALIZE still contributes metadata XML.
    " ROUTE_TO_SEQUENTIAL_FALLBACK therefore sees a non-empty file list and
    " records a resolved object rather than a failed zero-file fallback.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run expected_count = 1 )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>route_to_sequential_fallback(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( build_tadir( iv_obj_type = 'DOMA' iv_obj_name = 'ZZZZ_SLICE3_NOT_A_REAL_DOMAIN' ) ) ) ).
      CATCH zcx_abapgit_exception INTO DATA(lx_fallback).
        cl_abap_unit_assert=>fail( msg = lx_fallback->get_text( ) ).
    ENDTRY.

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_failed
      WITH TABLE KEY run_id = lv_run obj_type = 'DOMA' obj_name = 'ZZZZ_SLICE3_NOT_A_REAL_DOMAIN'
      TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 4 act = sy-subrc ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_resolved
      WITH TABLE KEY run_id = lv_run obj_type = 'DOMA' obj_name = 'ZZZZ_SLICE3_NOT_A_REAL_DOMAIN'
      TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 0 act = sy-subrc ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context INTO DATA(ls_ctx)
      WITH TABLE KEY run_id = lv_run.
    cl_abap_unit_assert=>assert_true( xsdbool( lines( ls_ctx-files ) > 0 ) ).
  ENDMETHOD.

  METHOD queued_failures_block_return.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #(
      run_id         = lv_run
      expected_count = 2
      queue          = VALUE zcl_abapgit_ortec_ser_planner=>tt_batch(
                         ( items = VALUE #(
                             ( tadir = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ) ) ) )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>mark_object_success(
          iv_run_id = lv_run
          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ).
        zcl_abapgit_ortec_ser_orch=>mark_queued_failures( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_qf_setup).
        cl_abap_unit_assert=>fail( msg = lx_qf_setup->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 2 act = zcl_abapgit_ortec_ser_orch=>count_terminal_objects( lv_run ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_ser_orch=>count_failed_objects( lv_run ) ).
    cl_abap_unit_assert=>assert_true( act = zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>assert_successful_run(
          iv_run_id      = lv_run
          iv_wait_result = 0 ).
        cl_abap_unit_assert=>fail( msg = 'expected explicit queued failure to block success' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_queued_failure).
        cl_abap_unit_assert=>assert_true( act = boolc( lx_queued_failure->get_text( ) CS 'object(s) failed' ) ).
        cl_abap_unit_assert=>assert_false( act = boolc( lx_queued_failure->get_text( ) CS 'missing batch result condition' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD drain_fail_marks_batch.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #(
      run_id         = lv_run
      worker_count   = 1
      expected_count = 2
      queue          = VALUE zcl_abapgit_ortec_ser_planner=>tt_batch(
                         ( items = VALUE #(
                             ( tadir = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ) ) ) )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>mark_object_success(
          iv_run_id = lv_run
          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ).
      CATCH zcx_abapgit_exception INTO DATA(lx_drain_setup).
        cl_abap_unit_assert=>fail( msg = lx_drain_setup->get_text( ) ).
    ENDTRY.

    zcl_abapgit_ortec_ser_orch=>mv_test_raise_drain = abap_true.

    TRY.
        zcl_abapgit_ortec_ser_orch=>drain_queue( lv_run ).
        cl_abap_unit_assert=>fail( msg = 'expected drain_queue seam failure' ).
      CATCH zcx_abapgit_exception.
    ENDTRY.

    TRY.
        zcl_abapgit_ortec_ser_orch=>mark_queued_failures( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_drain_mark).
        cl_abap_unit_assert=>fail( msg = lx_drain_mark->get_text( ) ).
    ENDTRY.

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_failed
      WITH TABLE KEY run_id = lv_run obj_type = 'CLAS' obj_name = 'B'
      TRANSPORTING NO FIELDS.
    cl_abap_unit_assert=>assert_subrc( exp = 0 act = sy-subrc ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = zcl_abapgit_ortec_ser_orch=>count_terminal_objects( lv_run ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_ser_orch=>count_failed_objects( lv_run ) ).
    cl_abap_unit_assert=>assert_true( act = zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>assert_successful_run(
          iv_run_id      = lv_run
          iv_wait_result = 0 ).
        cl_abap_unit_assert=>fail( msg = 'expected drain failure to become explicit failed-object outcome' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_drain_failure).
        cl_abap_unit_assert=>assert_true( act = boolc( lx_drain_failure->get_text( ) CS 'object(s) failed' ) ).
        cl_abap_unit_assert=>assert_false( act = boolc( lx_drain_failure->get_text( ) CS 'missing batch result condition' ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD terminal_counts_isolated.
    DATA(lv_run_a) = build_run_id( ).
    DATA(lv_run_b) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run_a expected_count = 1 )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.
    INSERT VALUE #( run_id = lv_run_b expected_count = 1 )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    TRY.
        zcl_abapgit_ortec_ser_orch=>mark_object_success(
          iv_run_id = lv_run_a
          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ).
        zcl_abapgit_ortec_ser_orch=>mark_object_failures(
          iv_run_id      = lv_run_b
          it_object_keys = VALUE #( ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ) ).
      CATCH zcx_abapgit_exception INTO DATA(lx_isolated).
        cl_abap_unit_assert=>fail( msg = lx_isolated->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_ser_orch=>count_terminal_objects( lv_run_a ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_ser_orch=>count_terminal_objects( lv_run_b ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_ser_orch=>count_failed_objects( lv_run_a ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_ser_orch=>count_failed_objects( lv_run_b ) ).
    cl_abap_unit_assert=>assert_true( act = zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run_a ) ).
    cl_abap_unit_assert=>assert_true( act = zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run_b ) ).
  ENDMETHOD.

  METHOD wapa_partition_separates.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.
    DATA(lt_input) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_A' ) )
      ( build_tadir( iv_obj_type = 'WAPA' iv_obj_name = 'ZWAPA_A' ) )
      ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_B' ) )
      ( build_tadir( iv_obj_type = 'WAPA' iv_obj_name = 'ZWAPA_B' ) ) ).

    TRY.
        DATA(ls_partition) = zcl_abapgit_ortec_ser_orch=>partition_objects(
          it_tadir         = lt_input
          iv_max_processes = 4
          is_i18n_params   = ls_params ).
      CATCH zcx_abapgit_exception INTO DATA(lx_partition).
        cl_abap_unit_assert=>fail( msg = lx_partition->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 0 act = lines( ls_partition-forced_seq ) ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_partition-eligible ) ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_partition-wapa ) ).

    READ TABLE ls_partition-eligible INDEX 1 INTO DATA(ls_eligible_1).
    READ TABLE ls_partition-eligible INDEX 2 INTO DATA(ls_eligible_2).
    cl_abap_unit_assert=>assert_equals( exp = 'CLAS' act = ls_eligible_1-object ).
    cl_abap_unit_assert=>assert_equals( exp = 'CLAS' act = ls_eligible_2-object ).

    READ TABLE ls_partition-wapa INDEX 1 INTO DATA(ls_wapa_1).
    READ TABLE ls_partition-wapa INDEX 2 INTO DATA(ls_wapa_2).
    cl_abap_unit_assert=>assert_equals( exp = 'WAPA' act = ls_wapa_1-object ).
    cl_abap_unit_assert=>assert_equals( exp = 'WAPA' act = ls_wapa_2-object ).
  ENDMETHOD.

  METHOD wapa_batches_singletons.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.
    DATA(lt_input) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_A' ) )
      ( build_tadir( iv_obj_type = 'WAPA' iv_obj_name = 'ZWAPA_A' ) )
      ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_B' ) )
      ( build_tadir( iv_obj_type = 'WAPA' iv_obj_name = 'ZWAPA_B' ) ) ).

    TRY.
        DATA(ls_partition) = zcl_abapgit_ortec_ser_orch=>partition_objects(
          it_tadir         = lt_input
          iv_max_processes = 4
          is_i18n_params   = ls_params ).
        DATA(lt_eligible_work) = VALUE zcl_abapgit_ortec_ser_planner=>tt_work_item(
          FOR ls_key IN ls_partition-eligible
          ( tadir = ls_key est_ms = 10 est_bytes = 100 est_source = 'F' ) ).
        DATA(lt_eligible_batches) = zcl_abapgit_ortec_ser_planner=>build_initial_batches(
          it_work_items   = lt_eligible_work
          iv_worker_count = 1
          iv_row_limit    = 25
          iv_byte_limit   = 1000 ).
        DATA(lt_wapa_batches) = zcl_abapgit_ortec_ser_orch=>build_wapa_singleton_batches( ls_partition-wapa ).
      CATCH zcx_abapgit_exception INTO DATA(lx_wapa_batch).
        cl_abap_unit_assert=>fail( msg = lx_wapa_batch->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( lt_eligible_batches ) ).
    READ TABLE lt_eligible_batches INDEX 1 INTO DATA(ls_eligible_batch).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_eligible_batch-items ) ).

    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( lt_wapa_batches ) ).
    READ TABLE lt_wapa_batches INDEX 1 INTO DATA(ls_wapa_batch_1).
    READ TABLE lt_wapa_batches INDEX 2 INTO DATA(ls_wapa_batch_2).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( ls_wapa_batch_1-items ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( ls_wapa_batch_2-items ) ).
    READ TABLE ls_wapa_batch_1-items INDEX 1 INTO DATA(ls_wapa_item_1).
    READ TABLE ls_wapa_batch_2-items INDEX 1 INTO DATA(ls_wapa_item_2).
    cl_abap_unit_assert=>assert_equals( exp = 'WAPA' act = ls_wapa_item_1-tadir-object ).
    cl_abap_unit_assert=>assert_equals( exp = 'WAPA' act = ls_wapa_item_2-tadir-object ).
  ENDMETHOD.

  METHOD next_task_name_is_unique.
    " AR-1-003 regression test (independent adversarial audit) - the
    " earlier truncated-RUN_ID-hex scheme could produce identical task
    " names for two different runs; the session-wide monotonic counter
    " cannot.
    TRY.
        DATA(lv_name_1) = zcl_abapgit_ortec_ser_orch=>next_task_name( ).
        DATA(lv_name_2) = zcl_abapgit_ortec_ser_orch=>next_task_name( ).
      CATCH zcx_abapgit_exception INTO DATA(lx_task_name).
        cl_abap_unit_assert=>fail( msg = lx_task_name->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_differs( exp = lv_name_1 act = lv_name_2 ).
  ENDMETHOD.

  METHOD breaker_gates_before_dispatch.
    " AR-1-002 regression test (independent adversarial audit) - a
    " tripped breaker must stop BEFORE_DISPATCH from ever reaching
    " DISPATCH_BATCH (no new MT_DISPATCH row). No run context is
    " inserted, so the fallback it routes to returns immediately without
    " touching any real object - a zero-risk, deterministic check of the
    " gate itself.
    DATA(lv_run) = build_run_id( ).
    INSERT lv_run INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_broken_runs.

    DATA(lt_keys) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZZZ' ) ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>before_dispatch(
            iv_run_id      = lv_run
            it_object_keys = lt_keys
            iv_attempt     = 1
            iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_exc).
        cl_abap_unit_assert=>fail( msg = 'Run is broken, cannot dispatch.' ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
  ENDMETHOD.

  METHOD merge_fails_without_context.
    " AR-1-004 regression test (independent adversarial audit).
    DATA(lv_run) = build_run_id( ).

    DATA(lv_merged) = zcl_abapgit_ortec_ser_orch=>merge_into_mt_files(
                          iv_run_id = lv_run
                          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' )
                          is_result = build_result( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ).

    cl_abap_unit_assert=>assert_false( lv_merged ).
  ENDMETHOD.

  METHOD merge_fails_on_bad_payload.
    " AR-1-004 regression test (independent adversarial audit) - a
    " corrupted/incompatible FILES_XSTRING must not be silently treated
    " as a successful merge.
    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run ) INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_run_context>).
    IF sy-subrc = 0.
      INSERT VALUE #( file-path = '/existing/' ) INTO TABLE <ls_run_context>-files.
    ENDIF.

    DATA(ls_result) = build_result( iv_obj_type = 'CLAS' iv_obj_name = 'A' ).
    ls_result-files_xstring = '0102030405'.

    DATA(lv_merged) = zcl_abapgit_ortec_ser_orch=>merge_into_mt_files(
                          iv_run_id = lv_run
                          is_tadir  = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' )
                          is_result = ls_result ).

    cl_abap_unit_assert=>assert_false( lv_merged ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context INTO DATA(ls_bad_ctx) WITH TABLE KEY run_id = lv_run.
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( ls_bad_ctx-files ) ).
    READ TABLE ls_bad_ctx-files INDEX 1 INTO DATA(ls_bad_file).
    cl_abap_unit_assert=>assert_equals( exp = '/existing/' act = ls_bad_file-file-path ).
  ENDMETHOD.

  METHOD merge_succeeds_with_payload.
    DATA ls_serialization TYPE zif_abapgit_objects=>ty_serialization.
    DATA lv_buffer        TYPE xstring.

    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run ) INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    ls_serialization-item-obj_type = 'CLAS'.
    ls_serialization-item-obj_name = 'ZCL_TEST'.
    APPEND INITIAL LINE TO ls_serialization-files ASSIGNING FIELD-SYMBOL(<ls_file>).
    <ls_file>-filename = 'zcl_test.clas.abap'.
    <ls_file>-data = '4142'.
    APPEND INITIAL LINE TO ls_serialization-files ASSIGNING FIELD-SYMBOL(<ls_file_2>).
    <ls_file_2>-filename = 'zcl_test.clas.xml'.
    <ls_file_2>-data = '4344'.

    EXPORT data = ls_serialization TO DATA BUFFER lv_buffer.

    DATA(ls_result) = build_result( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_TEST' ).
    ls_result-files_xstring = lv_buffer.

    DATA(ls_tadir) = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_TEST' ).
    ls_tadir-path = '/src/test/'.

    DATA(lv_merged) = zcl_abapgit_ortec_ser_orch=>merge_into_mt_files(
                          iv_run_id = lv_run
                          is_tadir  = ls_tadir
                          is_result = ls_result ).

    cl_abap_unit_assert=>assert_true( lv_merged ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context INTO DATA(ls_ctx) WITH TABLE KEY run_id = lv_run.
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_ctx-files ) ).

    READ TABLE ls_ctx-files INDEX 1 INTO DATA(ls_ctx_file_1).
    cl_abap_unit_assert=>assert_equals( exp = '/src/test/' act = ls_ctx_file_1-file-path ).
    cl_abap_unit_assert=>assert_equals( exp = 'CLAS' act = ls_ctx_file_1-item-obj_type ).
    cl_abap_unit_assert=>assert_equals( exp = 'ZCL_TEST' act = ls_ctx_file_1-item-obj_name ).
    cl_abap_unit_assert=>assert_equals( exp = 'zcl_test.clas.abap' act = ls_ctx_file_1-file-filename ).
    cl_abap_unit_assert=>assert_equals( exp = '4142' act = ls_ctx_file_1-file-data ).

    READ TABLE ls_ctx-files INDEX 2 INTO DATA(ls_ctx_file_2).
    cl_abap_unit_assert=>assert_equals( exp = '/src/test/' act = ls_ctx_file_2-file-path ).
    cl_abap_unit_assert=>assert_equals( exp = 'CLAS' act = ls_ctx_file_2-item-obj_type ).
    cl_abap_unit_assert=>assert_equals( exp = 'ZCL_TEST' act = ls_ctx_file_2-item-obj_name ).
    cl_abap_unit_assert=>assert_equals( exp = 'zcl_test.clas.xml' act = ls_ctx_file_2-file-filename ).
    cl_abap_unit_assert=>assert_equals( exp = '4344' act = ls_ctx_file_2-file-data ).
  ENDMETHOD.

  METHOD merge_empty_file_list_fails.
    " Zero imported files are intentionally rejected by MERGE_INTO_MT_FILES
    " so the caller can route through the single-object fallback path.
    DATA ls_serialization TYPE zif_abapgit_objects=>ty_serialization.
    DATA lv_buffer        TYPE xstring.

    DATA(lv_run) = build_run_id( ).
    INSERT VALUE #( run_id = lv_run ) INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.

    ls_serialization-item-obj_type = 'CLAS'.
    ls_serialization-item-obj_name = 'ZCL_EMPTY'.
    EXPORT data = ls_serialization TO DATA BUFFER lv_buffer.

    DATA(ls_result) = build_result( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_EMPTY' ).
    ls_result-files_xstring = lv_buffer.

    DATA(ls_tadir) = build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_EMPTY' ).
    ls_tadir-path = '/src/empty/'.

    DATA(lv_merged) = zcl_abapgit_ortec_ser_orch=>merge_into_mt_files(
                          iv_run_id = lv_run
                          is_tadir  = ls_tadir
                          is_result = ls_result ).

    cl_abap_unit_assert=>assert_false( lv_merged ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context INTO DATA(ls_empty_ctx) WITH TABLE KEY run_id = lv_run.
    cl_abap_unit_assert=>assert_equals( exp = 0 act = lines( ls_empty_ctx-files ) ).
  ENDMETHOD.

  METHOD split_depth_below_cap_false.
    " SER-SLICE-3 (serialization_slice_3_provider_contract.md §4) -
    " boundary check one step below C_MAX_PRE_DISPATCH_SPLITS.
    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_orch=>split_depth_at_cap(
        zcl_abapgit_ortec_ser_orch=>c_max_pre_dispatch_splits - 1 ) ).
  ENDMETHOD.

  METHOD split_depth_at_cap_true.
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_orch=>split_depth_at_cap(
        zcl_abapgit_ortec_ser_orch=>c_max_pre_dispatch_splits ) ).
  ENDMETHOD.

  METHOD split_depth_above_cap_true.
    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_orch=>split_depth_at_cap(
        zcl_abapgit_ortec_ser_orch=>c_max_pre_dispatch_splits + 1 ) ).
  ENDMETHOD.

  METHOD before_dispatch_dd_buf_empty.
    " SER-SLICE-3 - a batch with no DOMA/DTEL objects must extract to an
    " INITIAL (0-byte) DD buffer, so BEFORE_DISPATCH's actual-byte gate
    " never trips for object types the DD provider does not cover, and
    " BEFORE_DISPATCH must still reach DISPATCH_BATCH's real MT_DISPATCH
    " insert for a broken (non-existent) run rather than looping forever -
    " this exercises the wiring without a real RFC round trip, mirroring
    " BREAKER_GATES_BEFORE_DISPATCH's own no-run-context technique.
    DATA(lv_run) = build_run_id( ).
    DATA(lt_keys) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZZZ' ) ) ).

    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch( lt_keys ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>before_dispatch(
            iv_run_id      = lv_run
            it_object_keys = lt_keys
            iv_attempt     = 1
            iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_exc).
        cl_abap_unit_assert=>fail( msg = lx_exc->get_text( ) ).
    ENDTRY.

    " No run context exists, so DISPATCH_BATCH's own guard clause returns
    " immediately without ever issuing a real CALL FUNCTION - MT_DISPATCH
    " stays empty, proving the DD-buffer computation did not interfere
    " with the pre-existing no-context short-circuit.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
  ENDMETHOD.

  METHOD before_dispatch_oo_buf_empty.
    " SER-SLICE-3 Phase 4 (serialization_slice_3_clas_intf.md) - mirrors
    " BEFORE_DISPATCH_DD_BUF_EMPTY exactly, for the new CLAS/INTF batch
    " buffer: PREPARE() was never called on ZCL_ABAPGIT_ORTEC_SER_PREF_OO,
    " so EXTRACT_FOR_BATCH must extract to an INITIAL (0-byte) buffer with
    " no DB access, and BEFORE_DISPATCH must still reach DISPATCH_BATCH's
    " real MT_DISPATCH insert for a broken (non-existent) run.
    zcl_abapgit_ortec_ser_pref_oo=>clear( ).

    DATA(lv_run) = build_run_id( ).
    DATA(lt_keys) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZZZ' ) ) ).

    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_ser_pref_oo=>extract_for_batch( lt_keys ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>before_dispatch(
            iv_run_id      = lv_run
            it_object_keys = lt_keys
            iv_attempt     = 1
            iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_exc_oo).
        cl_abap_unit_assert=>fail( msg = lx_exc_oo->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
  ENDMETHOD.

  METHOD before_dispatch_msag_buf_empty.
    " SER-SLICE-3 Phase 6 (serialization_slice_3_msag.md) - mirrors
    " BEFORE_DISPATCH_DD_BUF_EMPTY/_OO_BUF_EMPTY exactly, for the MSAG
    " batch buffer.
    zcl_abapgit_ortec_ser_pref=>clear( ).

    DATA(lv_run) = build_run_id( ).
    DATA(lt_keys) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZZZ' ) ) ).

    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_ser_pref=>extract_for_batch( lt_keys ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>before_dispatch(
            iv_run_id      = lv_run
            it_object_keys = lt_keys
            iv_attempt     = 1
            iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_exc_msag).
        cl_abap_unit_assert=>fail( msg = lx_exc_msag->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
  ENDMETHOD.

  METHOD before_dispatch_tabl_buf_empty.
    " SER-SLICE-4 Package A - mirrors BEFORE_DISPATCH_DD_BUF_EMPTY/
    " _OO_BUF_EMPTY/_MSAG_BUF_EMPTY exactly, for the new TABL batch buffer.
    zcl_abapgit_ortec_ser_pref_ext=>clear( ).

    DATA(lv_run) = build_run_id( ).
    DATA(lt_keys) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
                              ( build_tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZZZ' ) ) ).

    cl_abap_unit_assert=>assert_initial(
      zcl_abapgit_ortec_ser_pref_ext=>extract_for_batch_tabl( lt_keys ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>before_dispatch(
            iv_run_id      = lv_run
            it_object_keys = lt_keys
            iv_attempt     = 1
            iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_exc_tabl).
        cl_abap_unit_assert=>fail( msg = lx_exc_tabl->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
  ENDMETHOD.

  METHOD byte_sum_all_buffers_empty.
    " SER-SLICE-4 shared prerequisite - an INITIAL buffer contributes
    " exactly 0, never treated as payload.
    cl_abap_unit_assert=>assert_equals(
      exp = 0
      act = zcl_abapgit_ortec_ser_orch=>sum_provider_buffer_bytes( ) ).
  ENDMETHOD.

  METHOD byte_sum_one_buffer_populated.
    DATA(lv_buf) = zcl_abapgit_convert=>string_to_xstring_utf8( repeat( val = 'A' occ = 1000 ) ).

    cl_abap_unit_assert=>assert_equals(
      exp = 1000
      act = zcl_abapgit_ortec_ser_orch=>sum_provider_buffer_bytes( iv_buffer_msag = lv_buf ) ).
  ENDMETHOD.

  METHOD byte_sum_all_buffers_populated.
    DATA(lv_100) = zcl_abapgit_convert=>string_to_xstring_utf8( repeat( val = 'A' occ = 100 ) ).

    cl_abap_unit_assert=>assert_equals(
      exp = 600
      act = zcl_abapgit_ortec_ser_orch=>sum_provider_buffer_bytes(
              iv_buffer_dd       = lv_100
              iv_buffer_oo_batch = lv_100
              iv_buffer_msag     = lv_100
              iv_buffer_tabl     = lv_100
              iv_buffer_prog     = lv_100
              iv_buffer_fugr     = lv_100 ) ).
  ENDMETHOD.

  METHOD byte_sum_below_limit.
    DATA(lv_buf) = zcl_abapgit_convert=>string_to_xstring_utf8(
      repeat( val = 'A' occ = zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes - 1 ) ).
    DATA(lv_sum) = zcl_abapgit_ortec_ser_orch=>sum_provider_buffer_bytes( iv_buffer_dd = lv_buf ).

    cl_abap_unit_assert=>assert_true( xsdbool(
      lv_sum <= zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes ) ).
  ENDMETHOD.

  METHOD byte_sum_exactly_at_limit.
    DATA(lv_buf) = zcl_abapgit_convert=>string_to_xstring_utf8(
      repeat( val = 'A' occ = zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes ) ).
    DATA(lv_sum) = zcl_abapgit_ortec_ser_orch=>sum_provider_buffer_bytes( iv_buffer_dd = lv_buf ).

    " BEFORE_DISPATCH's own admission test is "> c_max_actual_batch_bytes"
    " (strictly greater) - a sum EXACTLY at the limit must NOT trip the
    " split condition.
    cl_abap_unit_assert=>assert_equals(
      exp = zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes
      act = lv_sum ).
    cl_abap_unit_assert=>assert_false( xsdbool(
      lv_sum > zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes ) ).
  ENDMETHOD.

  METHOD byte_sum_above_limit.
    DATA(lv_buf) = zcl_abapgit_convert=>string_to_xstring_utf8(
      repeat( val = 'A' occ = zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes + 1 ) ).
    DATA(lv_sum) = zcl_abapgit_ortec_ser_orch=>sum_provider_buffer_bytes( iv_buffer_dd = lv_buf ).

    cl_abap_unit_assert=>assert_true( xsdbool(
      lv_sum > zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes ) ).
  ENDMETHOD.

  METHOD byte_sum_overflow_boundary.
    " The original multi-gigabyte synthetic boundary probe exceeded ABAP's
    " own maximum STRING size before SUM_PROVIDER_BUFFER_BYTES was even
    " called. Keep the intent testable by verifying the RESULT TYPE really
    " is INT8 and that summing all six provider buffers stays exact beyond
    " the normal dispatch admission limit.
    DATA(lv_buf) = zcl_abapgit_convert=>string_to_xstring_utf8(
      repeat( val = 'A' occ = zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes ) ).

    DATA(lv_sum) = zcl_abapgit_ortec_ser_orch=>sum_provider_buffer_bytes(
                     iv_buffer_dd       = lv_buf
                     iv_buffer_oo_batch = lv_buf
                     iv_buffer_msag     = lv_buf
                     iv_buffer_tabl     = lv_buf
                     iv_buffer_prog     = lv_buf
                     iv_buffer_fugr     = lv_buf ).
    DATA(lv_expected) = CONV int8( zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes ) * 6.
    DATA(lo_sum_type) = CAST cl_abap_elemdescr( cl_abap_typedescr=>describe_by_data( lv_sum ) ).

    cl_abap_unit_assert=>assert_equals(
      exp = cl_abap_typedescr=>typekind_int8
      act = lo_sum_type->type_kind ).
    cl_abap_unit_assert=>assert_equals(
      exp = 8
      act = lo_sum_type->length ).
    cl_abap_unit_assert=>assert_equals(
      exp = lv_expected
      act = lv_sum ).
    cl_abap_unit_assert=>assert_true( xsdbool(
      lv_sum > zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes ) ).
  ENDMETHOD.

  METHOD zero_file_success_flagged.
    " SER-SLICE-3 parity incident (serialization_slice_3_dtel_doma_
    " parity.md, H5) - the exact suspicious combination: worker reports
    " success (RC = 0) for a REQUESTED object, but zero files.
    DATA(ls_row) = build_result( iv_obj_type = 'DTEL' iv_obj_name = 'A' iv_rc = 0 ).
    ls_row-output_file_count = 0.

    cl_abap_unit_assert=>assert_true(
      zcl_abapgit_ortec_ser_orch=>is_zero_file_success_bad(
        is_row       = ls_row
        iv_key_found = abap_true ) ).
  ENDMETHOD.

  METHOD nonzero_file_not_flagged.
    DATA(ls_row) = build_result( iv_obj_type = 'DTEL' iv_obj_name = 'A' iv_rc = 0 ).
    ls_row-output_file_count = 1.

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_orch=>is_zero_file_success_bad(
        is_row       = ls_row
        iv_key_found = abap_true ) ).
  ENDMETHOD.

  METHOD zero_file_but_failed_row_ok.
    " RC <> 0 already goes through the ordinary failure branch - the
    " zero-file guard must not double-trigger for a real, reported
    " failure (it is not a "success with no files" case at all).
    DATA(ls_row) = build_result( iv_obj_type = 'DTEL' iv_obj_name = 'A' iv_rc = 4 ).
    ls_row-output_file_count = 0.

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_orch=>is_zero_file_success_bad(
        is_row       = ls_row
        iv_key_found = abap_true ) ).
  ENDMETHOD.

  METHOD zero_file_unmatched_row_ok.
    " An unrequested/unmatched row (IV_KEY_FOUND = FALSE) is handled by
    " the pre-existing object_key_sets_equal mismatch gate upstream, not
    " this guard - must not double-trigger here.
    DATA(ls_row) = build_result( iv_obj_type = 'DTEL' iv_obj_name = 'A' iv_rc = 0 ).
    ls_row-output_file_count = 0.

    cl_abap_unit_assert=>assert_false(
      zcl_abapgit_ortec_ser_orch=>is_zero_file_success_bad(
        is_row       = ls_row
        iv_key_found = abap_false ) ).
  ENDMETHOD.
ENDCLASS.

"! Progress test double: counts calls, can raise, and can simulate an
"! object completing (as an aRFC callback would) on every SHOW.
CLASS lcl_progress_double DEFINITION FINAL FOR TESTING.
  PUBLIC SECTION.
    INTERFACES zif_abapgit_progress.
    DATA mv_raise      TYPE abap_bool.
    DATA mv_bump       TYPE abap_bool.
    DATA mv_show_count TYPE i.
    DATA mv_off_count  TYPE i.
ENDCLASS.


CLASS lcl_progress_double IMPLEMENTATION.
  METHOD zif_abapgit_progress~show.
    mv_show_count = mv_show_count + 1.
    IF mv_bump = abap_true.
      LOOP AT zcl_abapgit_ortec_ser_orch=>mt_run_context ASSIGNING FIELD-SYMBOL(<ls_ctx>).
        <ls_ctx>-terminal_count = <ls_ctx>-terminal_count + 1.
      ENDLOOP.
    ENDIF.
    IF mv_raise = abap_true.
      zcx_abapgit_exception=>raise( 'progress double: show' ).
    ENDIF.
  ENDMETHOD.

  METHOD zif_abapgit_progress~set_total.
    RETURN.
  ENDMETHOD.

  METHOD zif_abapgit_progress~off.
    mv_off_count = mv_off_count + 1.
    IF mv_raise = abap_true.
      zcx_abapgit_exception=>raise( 'progress double: off' ).
    ENDIF.
  ENDMETHOD.
ENDCLASS.


"! Run-level flow tests: SERIALIZE end to end without RFC (forced
"! sequential, empty and queued-only runs), the post-RECEIVE callback
"! logic (PROCESS_BATCH_RESULT), the completion wait, statistics and the
"! defensive no-context paths of the helpers.
CLASS ltcl_ser_orch_flow DEFINITION FINAL
  FOR TESTING RISK LEVEL HARMLESS DURATION SHORT.

  PRIVATE SECTION.
    CONSTANTS c_missing_doma TYPE sobj_name VALUE 'ZZZZ_SLICE3_NOT_A_REAL_DOMAIN'.

    DATA mo_progress TYPE REF TO lcl_progress_double.

    METHODS setup.
    METHODS teardown.

    METHODS new_run_id
      RETURNING VALUE(rv_run_id) TYPE sysuuid_x16.

    METHODS tadir
      IMPORTING iv_obj_type     TYPE trobjtype
                iv_obj_name     TYPE sobj_name
                iv_path         TYPE string DEFAULT '/src/'
      RETURNING VALUE(rs_tadir) TYPE zif_abapgit_definitions=>ty_tadir.

    METHODS add_context
      IMPORTING iv_run_id   TYPE sysuuid_x16
                iv_expected TYPE i DEFAULT 1
                iv_with_log TYPE abap_bool DEFAULT abap_true
      RETURNING VALUE(ri_log) TYPE REF TO zif_abapgit_log.

    METHODS add_dispatch
      IMPORTING iv_task   TYPE char40
                iv_run_id TYPE sysuuid_x16
                it_keys   TYPE zif_abapgit_definitions=>ty_tadir_tt
                iv_state  TYPE c DEFAULT zcl_abapgit_ortec_ser_orch=>c_state_awaiting.

    METHODS valid_payload
      IMPORTING iv_obj_name      TYPE sobj_name
      RETURNING VALUE(rv_buffer) TYPE xstring.

    METHODS serialize_empty_run          FOR TESTING.
    METHODS serialize_sequential_success FOR TESTING.
    METHODS serialize_sequential_failure FOR TESTING.
    METHODS serialize_queued_times_out   FOR TESTING.
    METHODS wait_ends_on_progress        FOR TESTING.
    METHODS wait_stall_times_out         FOR TESTING.
    METHODS on_end_ignores_received      FOR TESTING.
    METHODS process_unknown_task_noop    FOR TESTING.
    METHODS process_receive_fail_bisects FOR TESTING.
    METHODS process_receive_fail_single  FOR TESTING.
    METHODS handle_failure_no_context    FOR TESTING.
    METHODS process_result_mismatch      FOR TESTING.
    METHODS process_mixed_rows           FOR TESTING.
    METHODS process_rows_without_log     FOR TESTING.
    METHODS process_rows_without_context FOR TESTING.
    METHODS collect_stat_paths           FOR TESTING.
    METHODS report_stats_noop_paths      FOR TESTING.
    METHODS report_stats_renders         FOR TESTING.
    METHODS helpers_without_context      FOR TESTING.
    METHODS assert_run_messages          FOR TESTING.
    METHODS mark_success_after_failure   FOR TESTING.
    METHODS fallback_translation_override FOR TESTING.
    METHODS partition_forced_sequential  FOR TESTING.

    METHODS reset_seams.
    "! Feeds one callback of each kind whose sequential fallback raises
    "! (receive failure, result mismatch, zero-file row, merge failure).
    METHODS run_failing_fallbacks
      IMPORTING iv_with_log      TYPE abap_bool
      RETURNING VALUE(rv_run_id) TYPE sysuuid_x16.

    "! Run id generation fails: nothing is left behind, the run fails.
    METHODS serialize_uuid_failure       FOR TESTING.
    "! Eligible object, start of the task fails: the run still completes
    "! through the sequential fallback.
    METHODS serialize_dispatch_fallback  FOR TESTING.
    METHODS dispatch_started_awaits      FOR TESTING.
    METHODS dispatch_retries_resource    FOR TESTING.
    "! More than five RESOURCE_FAILUREs: give up and fall back.
    METHODS dispatch_retry_limit         FOR TESTING.
    METHODS dispatch_failure_falls_back  FOR TESTING.
    METHODS dispatch_without_context     FOR TESTING.
    "! Above the real-byte limit a group is split down to single objects.
    METHODS before_dispatch_splits       FOR TESTING.
    "! Above the real-byte limit at the split depth cap: sequential.
    METHODS before_dispatch_depth_cap    FOR TESTING.
    METHODS drain_stops_at_capacity      FOR TESTING.
    "! A raising fallback inside the callback is logged and the objects
    "! are marked failed, never propagated.
    METHODS process_fallback_raises      FOR TESTING.
    METHODS process_fallback_raises_nolog FOR TESTING.
    "! Empty dispatches: no keys to send, empty result accepted.
    METHODS empty_batch_round_trip       FOR TESTING.
    "! A failed row whose object is not part of the request (duplicate
    "! requested key) is logged but never marked.
    METHODS process_unrequested_fail_row FOR TESTING.
ENDCLASS.


CLASS ltcl_ser_orch_flow IMPLEMENTATION.
  METHOD setup.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_dispatch.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_resolved.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_failed.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_task_outcomes.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_broken_runs.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_run_context.
    CLEAR zcl_abapgit_ortec_ser_orch=>mv_test_raise_drain.
    CLEAR zcl_abapgit_ortec_ser_orch=>gt_serial_stats.
    zcl_abapgit_ortec_ser_orch=>mv_stall_timeout_s = zcl_abapgit_ortec_ser_orch=>c_batch_rfc_timeout_s.
    reset_seams( ).

    mo_progress = NEW #( ).
    zcl_abapgit_progress=>set_instance( mo_progress ).
  ENDMETHOD.

  METHOD teardown.
    DATA li_no_progress TYPE REF TO zif_abapgit_progress.

    zcl_abapgit_progress=>set_instance( li_no_progress ).
    zcl_abapgit_ortec_ser_orch=>mv_stall_timeout_s = zcl_abapgit_ortec_ser_orch=>c_batch_rfc_timeout_s.
    reset_seams( ).
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_dispatch.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_resolved.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_failed.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_task_outcomes.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_broken_runs.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_run_context.
    CLEAR zcl_abapgit_ortec_ser_orch=>gt_serial_stats.
  ENDMETHOD.

  METHOD new_run_id.
    TRY.
        rv_run_id = cl_system_uuid=>create_uuid_x16_static( ).
      CATCH cx_uuid_error INTO DATA(lx_uuid).
        cl_abap_unit_assert=>fail( msg = lx_uuid->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD tadir.
    rs_tadir-object   = iv_obj_type.
    rs_tadir-obj_name = iv_obj_name.
    rs_tadir-path     = iv_path.
  ENDMETHOD.

  METHOD add_context.
    IF iv_with_log = abap_true.
      ri_log = NEW zcl_abapgit_log( ).
    ENDIF.
    INSERT VALUE #( run_id         = iv_run_id
                    expected_count = iv_expected
                    worker_count   = 1
                    ii_log         = ri_log
                    is_i18n_params = VALUE #( main_language = sy-langu main_language_only = abap_true ) )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_run_context.
  ENDMETHOD.

  METHOD add_dispatch.
    INSERT VALUE #( task_name   = iv_task
                    run_id      = iv_run_id
                    batch_id    = 'B1'
                    attempt     = 1
                    object_keys = it_keys
                    state       = iv_state )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch.
  ENDMETHOD.

  METHOD valid_payload.
    DATA ls_serialization TYPE zif_abapgit_objects=>ty_serialization.

    ls_serialization-item-obj_type = 'CLAS'.
    ls_serialization-item-obj_name = iv_obj_name.
    APPEND INITIAL LINE TO ls_serialization-files ASSIGNING FIELD-SYMBOL(<ls_file>).
    <ls_file>-filename = 'test.clas.abap'.
    <ls_file>-data     = '4142'.
    EXPORT data = ls_serialization TO DATA BUFFER rv_buffer.
  ENDMETHOD.

  METHOD serialize_empty_run.
    DATA lt_tadir  TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.

    ls_params-main_language = sy-langu.
    TRY.
        DATA(lt_files) = zcl_abapgit_ortec_ser_orch=>serialize(
          it_tadir         = lt_tadir
          iv_max_processes = 2
          is_i18n_params   = ls_params ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( lt_files ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_run_context ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = mo_progress->mv_off_count ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_fdt0_cache_active( ) ).
  ENDMETHOD.

  METHOD serialize_sequential_success.
    " One worker forces the sequential fallback; the missing DOMA still
    " yields metadata files (see FALLBACK_MISSING_DOMA_RESOLVES). The
    " progress double raises on SHOW/OFF, which must never break the run.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.

    ls_params-main_language      = sy-langu.
    ls_params-main_language_only = abap_true.
    mo_progress->mv_raise = abap_true.

    TRY.
        DATA(lt_files) = zcl_abapgit_ortec_ser_orch=>serialize(
          it_tadir         = VALUE #( ( tadir( iv_obj_type = 'DOMA' iv_obj_name = c_missing_doma ) ) )
          iv_max_processes = 1
          is_i18n_params   = ls_params ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_not_initial( lt_files ).
    LOOP AT lt_files INTO DATA(ls_file).
      cl_abap_unit_assert=>assert_equals( exp = '/src/' act = ls_file-file-path ).
    ENDLOOP.
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_run_context ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_resolved ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = mo_progress->mv_off_count ).
  ENDMETHOD.

  METHOD serialize_sequential_failure.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.

    ls_params-main_language = sy-langu.
    mo_progress->mv_raise = abap_true.

    TRY.
        zcl_abapgit_ortec_ser_orch=>serialize(
          it_tadir         = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'NOPE' ) ) )
          iv_max_processes = 1
          is_i18n_params   = ls_params
          ii_log           = NEW zcl_abapgit_log( ) ).
        cl_abap_unit_assert=>fail( msg = 'failed object must fail the run' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( exp = '*object(s) failed*' act = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_run_context ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_failed ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = mo_progress->mv_off_count ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_ssfo_cache_active( ) ).
  ENDMETHOD.

  METHOD serialize_queued_times_out.
    " Zero workers: the eligible object is planned and queued but never
    " dispatched (no RFC). With a zero stall budget the wait gives up at
    " once, the partial run is discarded and the timeout is reported.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.

    ls_params-main_language = sy-langu.
    zcl_abapgit_ortec_ser_orch=>mv_stall_timeout_s = 0.

    TRY.
        zcl_abapgit_ortec_ser_orch=>serialize(
          it_tadir         = VALUE #( ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_ABAPGIT_ORTEC_VERSION' ) ) )
          iv_max_processes = 0
          is_i18n_params   = ls_params ).
        cl_abap_unit_assert=>fail( msg = 'queued run without workers must time out' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( exp = '*wait limit exceeded*' act = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_run_context ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
  ENDMETHOD.

  METHOD wait_ends_on_progress.
    DATA(lv_run) = new_run_id( ).
    add_context( lv_run ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    <ls_ctx>-ii_progress = mo_progress.
    mo_progress->mv_bump = abap_true.

    TRY.
        DATA(lv_result) = zcl_abapgit_ortec_ser_orch=>wait_for_run_completion( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 0 act = lv_result ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = mo_progress->mv_show_count ).
  ENDMETHOD.

  METHOD wait_stall_times_out.
    DATA(lv_run) = new_run_id( ).
    add_context( lv_run ).
    zcl_abapgit_ortec_ser_orch=>mv_stall_timeout_s = 0.

    TRY.
        DATA(lv_result) = zcl_abapgit_ortec_ser_orch=>wait_for_run_completion( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 8 act = lv_result ).
  ENDMETHOD.

  METHOD on_end_ignores_received.
    " A duplicate/late callback for an already received dispatch must not
    " RECEIVE again or change anything.
    DATA(lv_run) = new_run_id( ).
    add_dispatch( iv_task   = 'T1'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) ) )
                  iv_state  = zcl_abapgit_ortec_ser_orch=>c_state_received ).

    zcl_abapgit_ortec_ser_orch=>on_end_of_batch( 'T1' ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO DATA(ls_d) WITH TABLE KEY task_name = 'T1'.
    cl_abap_unit_assert=>assert_equals( exp = zcl_abapgit_ortec_ser_orch=>c_state_received act = ls_d-state ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_task_outcomes ).
  ENDMETHOD.

  METHOD process_unknown_task_noop.
    DATA lt_result TYPE zaog_ser_batch_result_tt.

    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'UNKNOWN'
      iv_receive_subrc = 0
      it_result        = lt_result
      iv_out_rows      = 0 ).

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_task_outcomes ).
  ENDMETHOD.

  METHOD process_receive_fail_bisects.
    DATA lt_result TYPE zaog_ser_batch_result_tt.

    DATA(lv_run) = new_run_id( ).
    add_context( iv_run_id = lv_run iv_expected = 3 ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    <ls_ctx>-in_flight = 1.
    add_dispatch( iv_task   = 'T1'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) )
                                       ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) )
                                       ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'C' ) ) ) ).

    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T1'
      iv_receive_subrc = 2
      it_result        = lt_result
      iv_out_rows      = 0 ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO DATA(ls_d) WITH TABLE KEY task_name = 'T1'.
    cl_abap_unit_assert=>assert_equals( exp = zcl_abapgit_ortec_ser_orch=>c_state_received_failure act = ls_d-state ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = <ls_ctx>-in_flight ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( <ls_ctx>-queue ) ).
    READ TABLE <ls_ctx>-queue INDEX 1 INTO DATA(ls_half_1).
    READ TABLE <ls_ctx>-queue INDEX 2 INTO DATA(ls_half_2).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( ls_half_1-items ) ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_half_2-items ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_task_outcomes ) ).
  ENDMETHOD.

  METHOD process_receive_fail_single.
    DATA lt_result TYPE zaog_ser_batch_result_tt.

    DATA(lv_run) = new_run_id( ).
    add_context( lv_run ).
    add_dispatch( iv_task   = 'T1'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'NOPE' ) ) ) ).

    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T1'
      iv_receive_subrc = 1
      it_result        = lt_result
      iv_out_rows      = 0 ).

    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_failed[ run_id = lv_run obj_type = 'ZZZZ' obj_name = 'NOPE' ] ) ) ).
  ENDMETHOD.

  METHOD handle_failure_no_context.
    " Without a run context the halves cannot be queued; the fallback is
    " a no-op then, and nothing may be recorded.
    DATA ls_dispatch TYPE zcl_abapgit_ortec_ser_orch=>ty_dispatch.

    ls_dispatch-run_id      = new_run_id( ).
    ls_dispatch-object_keys = VALUE #( ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ) )
                                       ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ).
    TRY.
        zcl_abapgit_ortec_ser_orch=>handle_receive_failure(
          iv_run_id   = ls_dispatch-run_id
          is_dispatch = ls_dispatch ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_failed ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_resolved ).
  ENDMETHOD.

  METHOD process_result_mismatch.
    DATA(lv_run) = new_run_id( ).
    DATA(li_log) = add_context( lv_run ).
    add_dispatch( iv_task   = 'T1'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'NOPE' ) ) ) ).

    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T1'
      iv_receive_subrc = 0
      it_result        = VALUE #( ( obj_type = 'ZZZZ' obj_name = 'OTHER' ) )
      iv_out_rows      = 1 ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO DATA(ls_d) WITH TABLE KEY task_name = 'T1'.
    cl_abap_unit_assert=>assert_equals( exp = zcl_abapgit_ortec_ser_orch=>c_state_received_failure act = ls_d-state ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_failed[ run_id = lv_run obj_type = 'ZZZZ' obj_name = 'NOPE' ] ) ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( li_log->count( ) >= 2 ) ).
  ENDMETHOD.

  METHOD process_mixed_rows.
    " One callback carrying every per-row outcome:
    " A merged ok, B zero-file -> fallback resolves, C bad payload -> fallback
    " fails, D worker error, E already resolved earlier -> skipped.
    DATA(lv_run) = new_run_id( ).
    DATA(li_log) = add_context( iv_run_id = lv_run iv_expected = 5 ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    <ls_ctx>-serial_stats_active = abap_true.
    INSERT VALUE #( run_id = lv_run obj_type = 'CLAS' obj_name = 'ZCL_ORCH_TEST_E' )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_resolved.

    add_dispatch( iv_task   = 'T1'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_ORCH_TEST_A' ) )
                                       ( tadir( iv_obj_type = 'DOMA' iv_obj_name = c_missing_doma ) )
                                       ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'MERGE_FAIL' ) )
                                       ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'RC_FAIL' ) )
                                       ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_ORCH_TEST_E' ) ) ) ).

    DATA(lt_result) = VALUE zaog_ser_batch_result_tt(
      ( obj_type = 'CLAS' obj_name = 'ZCL_ORCH_TEST_A' rc = 0 output_file_count = 1
        elapsed_ms = 10 output_bytes = 100 files_xstring = valid_payload( 'ZCL_ORCH_TEST_A' ) )
      ( obj_type = 'DOMA' obj_name = c_missing_doma rc = 0 output_file_count = 0 )
      ( obj_type = 'ZZZZ' obj_name = 'MERGE_FAIL' rc = 0 output_file_count = 1 files_xstring = '0102' )
      ( obj_type = 'ZZZZ' obj_name = 'RC_FAIL' rc = 4 msgid = 'ZZ' msgno = '001' msgv1 = 'boom' )
      ( obj_type = 'CLAS' obj_name = 'ZCL_ORCH_TEST_E' rc = 0 output_file_count = 1 ) ).

    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T1'
      iv_receive_subrc = 0
      it_result        = lt_result
      iv_out_rows      = 5 ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO DATA(ls_d) WITH TABLE KEY task_name = 'T1'.
    cl_abap_unit_assert=>assert_equals( exp = zcl_abapgit_ortec_ser_orch=>c_state_received act = ls_d-state ).

    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_resolved[ run_id = lv_run obj_type = 'CLAS' obj_name = 'ZCL_ORCH_TEST_A' ] ) ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_resolved[ run_id = lv_run obj_type = 'DOMA' obj_name = c_missing_doma ] ) ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_failed[ run_id = lv_run obj_type = 'ZZZZ' obj_name = 'MERGE_FAIL' ] ) ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_failed[ run_id = lv_run obj_type = 'ZZZZ' obj_name = 'RC_FAIL' ] ) ) ).

    cl_abap_unit_assert=>assert_equals( exp = 'boom' act = <ls_ctx>-first_fail_detail ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = <ls_ctx>-failed_count ).
    cl_abap_unit_assert=>assert_not_initial( <ls_ctx>-ewma ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>gt_serial_stats[ obj_type = 'CLAS' obj_name = 'ZCL_ORCH_TEST_A' ] ) ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( li_log->count( ) >= 3 ) ).
  ENDMETHOD.

  METHOD process_rows_without_log.
    " Same outcomes as PROCESS_MIXED_ROWS, but the run has no log sink:
    " nothing may be logged, outcomes must still be recorded. Two worker
    " errors: only the first one's detail is kept.
    DATA(lv_run) = new_run_id( ).
    add_context( iv_run_id = lv_run iv_expected = 6 iv_with_log = abap_false ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).

    add_dispatch( iv_task   = 'T1'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'MISMATCH' ) ) ) ).
    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T1'
      iv_receive_subrc = 0
      it_result        = VALUE #( ( obj_type = 'ZZZZ' obj_name = 'MISMATCH' ) )
      iv_out_rows      = 2 ).

    add_dispatch( iv_task   = 'T2'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'DOMA' iv_obj_name = c_missing_doma ) )
                                       ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'MERGE_FAIL' ) )
                                       ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'RC_FAIL_1' ) )
                                       ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'RC_FAIL_2' ) ) ) ).
    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T2'
      iv_receive_subrc = 0
      it_result        = VALUE #(
        ( obj_type = 'DOMA' obj_name = c_missing_doma rc = 0 output_file_count = 0 )
        ( obj_type = 'ZZZZ' obj_name = 'MERGE_FAIL' rc = 0 output_file_count = 1 files_xstring = '0102' )
        ( obj_type = 'ZZZZ' obj_name = 'RC_FAIL_1' rc = 4 msgv1 = 'first' )
        ( obj_type = 'ZZZZ' obj_name = 'RC_FAIL_2' rc = 4 msgv1 = 'second' ) )
      iv_out_rows      = 4 ).

    cl_abap_unit_assert=>assert_equals( exp = 4 act = <ls_ctx>-failed_count ).
    cl_abap_unit_assert=>assert_equals( exp = 5 act = <ls_ctx>-terminal_count ).
    cl_abap_unit_assert=>assert_equals( exp = 'first' act = <ls_ctx>-first_fail_detail ).
    cl_abap_unit_assert=>assert_equals( exp = 'ZZZZ' act = <ls_ctx>-first_fail_type ).
    cl_abap_unit_assert=>assert_equals( exp = 'MISMATCH' act = <ls_ctx>-first_fail_name ).
  ENDMETHOD.

  METHOD process_rows_without_context.
    " A callback whose run context is already gone: the dispatch row is
    " still updated, merges fail safely, and failures are recorded once.
    DATA(lv_run) = new_run_id( ).
    add_dispatch( iv_task   = 'T1'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_ORCH_TEST_A' ) )
                                       ( tadir( iv_obj_type = 'DOMA' iv_obj_name = c_missing_doma ) )
                                       ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'RC_FAIL' ) ) ) ).

    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T1'
      iv_receive_subrc = 0
      it_result        = VALUE #(
        ( obj_type = 'CLAS' obj_name = 'ZCL_ORCH_TEST_A' rc = 0 output_file_count = 1
          files_xstring = valid_payload( 'ZCL_ORCH_TEST_A' ) )
        ( obj_type = 'DOMA' obj_name = c_missing_doma rc = 0 output_file_count = 0 )
        ( obj_type = 'ZZZZ' obj_name = 'RC_FAIL' rc = 4 msgv1 = 'boom' ) )
      iv_out_rows      = 3 ).

    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO DATA(ls_d) WITH TABLE KEY task_name = 'T1'.
    cl_abap_unit_assert=>assert_equals( exp = zcl_abapgit_ortec_ser_orch=>c_state_received act = ls_d-state ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_resolved ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_failed ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>gt_serial_stats ).

    " receive failure of a single object without context: no-op fallback
    add_dispatch( iv_task   = 'T2'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_ORCH_TEST_B' ) ) ) ).
    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T2'
      iv_receive_subrc = 1
      it_result        = VALUE #( )
      iv_out_rows      = 0 ).
    READ TABLE zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO ls_d WITH TABLE KEY task_name = 'T2'.
    cl_abap_unit_assert=>assert_equals( exp = zcl_abapgit_ortec_ser_orch=>c_state_received_failure act = ls_d-state ).
  ENDMETHOD.

  METHOD collect_stat_paths.
    DATA(lv_run) = new_run_id( ).
    DATA(ls_row) = VALUE zaog_ser_batch_result( obj_type = 'CLAS' obj_name = 'A' elapsed_ms = 5 ).

    " no context: ignored
    zcl_abapgit_ortec_ser_orch=>collect_serial_stat( iv_run_id = lv_run is_row = ls_row ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>gt_serial_stats ).

    " context with statistics off: ignored
    add_context( lv_run ).
    zcl_abapgit_ortec_ser_orch=>collect_serial_stat( iv_run_id = lv_run is_row = ls_row ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>gt_serial_stats ).

    " statistics on: insert, then the same key again overwrites
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    <ls_ctx>-serial_stats_active = abap_true.
    zcl_abapgit_ortec_ser_orch=>collect_serial_stat( iv_run_id = lv_run is_row = ls_row ).
    ls_row-elapsed_ms = 7.
    zcl_abapgit_ortec_ser_orch=>collect_serial_stat( iv_run_id = lv_run is_row = ls_row ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>gt_serial_stats ) ).
    READ TABLE zcl_abapgit_ortec_ser_orch=>gt_serial_stats INTO DATA(ls_stat)
      WITH TABLE KEY obj_type = 'CLAS' obj_name = 'A'.
    cl_abap_unit_assert=>assert_equals( exp = 7 act = ls_stat-elapsed_ms ).

    " reset only when active
    zcl_abapgit_ortec_ser_orch=>reset_serial_stats( abap_false ).
    cl_abap_unit_assert=>assert_not_initial( zcl_abapgit_ortec_ser_orch=>gt_serial_stats ).
    zcl_abapgit_ortec_ser_orch=>reset_serial_stats( abap_true ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>gt_serial_stats ).
  ENDMETHOD.

  METHOD report_stats_noop_paths.
    INSERT VALUE #( obj_type = 'CLAS' obj_name = 'A' elapsed_ms = 5 ) INTO TABLE zcl_abapgit_ortec_ser_orch=>gt_serial_stats.
    " inactive: nothing rendered even with data
    zcl_abapgit_ortec_ser_orch=>report_serial_stats( abap_false ).
    CLEAR zcl_abapgit_ortec_ser_orch=>gt_serial_stats.
    " active but empty: nothing rendered
    zcl_abapgit_ortec_ser_orch=>report_serial_stats( abap_true ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>gt_serial_stats ).
  ENDMETHOD.

  METHOD report_stats_renders.
    " More than 20 rows so the top-20 cut is exercised. CL_DEMO_OUTPUT has
    " no front end in an ABAP Unit run; the call must simply not fail.
    DO 22 TIMES.
      INSERT VALUE #( obj_type     = COND #( WHEN sy-index MOD 2 = 0 THEN 'CLAS' ELSE 'PROG' )
                      obj_name     = |OBJ{ sy-index }|
                      elapsed_ms   = sy-index
                      output_bytes = 10 ) INTO TABLE zcl_abapgit_ortec_ser_orch=>gt_serial_stats.
    ENDDO.

    zcl_abapgit_ortec_ser_orch=>report_serial_stats( abap_true ).

    cl_abap_unit_assert=>assert_equals( exp = 22 act = lines( zcl_abapgit_ortec_ser_orch=>gt_serial_stats ) ).
  ENDMETHOD.

  METHOD helpers_without_context.
    DATA(lv_run) = new_run_id( ).
    DATA(ls_key) = tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ).

    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_orch=>has_no_pending_callbacks( lv_run ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_orch=>has_dispatchable_capacity( lv_run ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_ser_orch=>count_terminal_objects( lv_run ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_ser_orch=>count_failed_objects( lv_run ) ).
    zcl_abapgit_ortec_ser_orch=>report_progress( lv_run ).
    zcl_abapgit_ortec_ser_orch=>release_in_flight_budget( lv_run ).
    zcl_abapgit_ortec_ser_orch=>mark_queued_failures( lv_run ).
    TRY.
        zcl_abapgit_ortec_ser_orch=>drain_queue( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.
    " failures are still recorded without a context
    zcl_abapgit_ortec_ser_orch=>mark_object_failures( iv_run_id = lv_run it_object_keys = VALUE #( ( ls_key ) ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_failed ) ).
    zcl_abapgit_ortec_ser_orch=>mark_object_success( iv_run_id = lv_run is_tadir = ls_key ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_failed ).

    cl_abap_unit_assert=>assert_equals(
      exp = 2
      act = zcl_abapgit_ortec_ser_orch=>count_expected_objects( VALUE #(
              ( ls_key ) ( ls_key ) ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'B' ) ) ) ) ).

    " with a context: in-flight work, free capacity, awaiting dispatch
    add_context( lv_run ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    <ls_ctx>-in_flight = 2.
    <ls_ctx>-worker_count = 3.
    APPEND VALUE #( items = VALUE #( ( tadir = ls_key ) ) ) TO <ls_ctx>-queue.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_orch=>has_no_pending_callbacks( lv_run ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_orch=>has_dispatchable_capacity( lv_run ) ).
    zcl_abapgit_ortec_ser_orch=>release_in_flight_budget( lv_run ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = <ls_ctx>-in_flight ).
    " no progress instance bound: silently skipped
    zcl_abapgit_ortec_ser_orch=>report_progress( lv_run ).

    CLEAR <ls_ctx>-queue.
    add_dispatch( iv_task = 'T9' iv_run_id = lv_run it_keys = VALUE #( ( ls_key ) ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run ) ).

    " queued work but no free worker: drain must not dispatch
    <ls_ctx>-worker_count = 1.
    APPEND VALUE #( items = VALUE #( ( tadir = ls_key ) ) ) TO <ls_ctx>-queue.
    TRY.
        zcl_abapgit_ortec_ser_orch=>drain_queue( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_drain).
        cl_abap_unit_assert=>fail( msg = lx_drain->get_text( ) ).
    ENDTRY.
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( <ls_ctx>-queue ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_dispatch ) ).
  ENDMETHOD.

  METHOD assert_run_messages.
    DATA(lv_run) = new_run_id( ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>assert_successful_run( iv_run_id = lv_run iv_wait_result = 0 ).
        cl_abap_unit_assert=>fail( msg = 'missing context must fail' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_no_ctx).
        cl_abap_unit_assert=>assert_char_cp( exp = '*run context missing*' act = lx_no_ctx->get_text( ) ).
    ENDTRY.

    add_context( lv_run ).
    TRY.
        zcl_abapgit_ortec_ser_orch=>assert_successful_run( iv_run_id = lv_run iv_wait_result = 8 ).
        cl_abap_unit_assert=>fail( msg = 'wait timeout must fail' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_timeout).
        cl_abap_unit_assert=>assert_char_cp( exp = '*wait limit exceeded*' act = lx_timeout->get_text( ) ).
    ENDTRY.

    zcl_abapgit_ortec_ser_orch=>mark_object_failures(
      iv_run_id      = lv_run
      it_object_keys = VALUE #( ( tadir( iv_obj_type = 'PROG' iv_obj_name = 'ZFAIL' ) ) ) ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    <ls_ctx>-first_fail_detail = 'worker said no'.
    TRY.
        zcl_abapgit_ortec_ser_orch=>assert_successful_run( iv_run_id = lv_run iv_wait_result = 0 ).
        cl_abap_unit_assert=>fail( msg = 'failed object must fail' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_detail).
        cl_abap_unit_assert=>assert_char_cp( exp = '*PROG ZFAIL: worker said no*' act = lx_detail->get_text( ) ).
    ENDTRY.
  ENDMETHOD.

  METHOD mark_success_after_failure.
    " A later success upgrades an earlier failure exactly once.
    DATA(lv_run) = new_run_id( ).
    DATA(ls_key) = tadir( iv_obj_type = 'CLAS' iv_obj_name = 'A' ).
    add_context( lv_run ).

    zcl_abapgit_ortec_ser_orch=>mark_object_failures( iv_run_id = lv_run it_object_keys = VALUE #( ( ls_key ) ) ).
    zcl_abapgit_ortec_ser_orch=>mark_object_failures( iv_run_id = lv_run it_object_keys = VALUE #( ( ls_key ) ) ).
    zcl_abapgit_ortec_ser_orch=>mark_object_success( iv_run_id = lv_run is_tadir = ls_key ).
    zcl_abapgit_ortec_ser_orch=>mark_object_success( iv_run_id = lv_run is_tadir = ls_key ).

    cl_abap_unit_assert=>assert_equals( exp = 1 act = zcl_abapgit_ortec_ser_orch=>count_terminal_objects( lv_run ) ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = zcl_abapgit_ortec_ser_orch=>count_failed_objects( lv_run ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_failed ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run ) ).
  ENDMETHOD.

  METHOD fallback_translation_override.
    " Run-level MAIN_LANGUAGE_ONLY is off and a no-translation pattern
    " exists: the fallback recomputes the flag per object. An already
    " resolved object is skipped.
    DATA(lv_run) = new_run_id( ).
    add_context( iv_run_id = lv_run iv_expected = 2 ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    <ls_ctx>-is_i18n_params-main_language_only = abap_false.
    <ls_ctx>-wo_translation_patterns = VALUE #( ( `*/no_tran/*` ) ).
    INSERT VALUE #( run_id = lv_run obj_type = 'CLAS' obj_name = 'DONE' )
      INTO TABLE zcl_abapgit_ortec_ser_orch=>mt_resolved.

    TRY.
        zcl_abapgit_ortec_ser_orch=>route_to_sequential_fallback(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( tadir( iv_obj_type = 'DOMA'
                                             iv_obj_name = c_missing_doma
                                             iv_path     = '/src/no_tran/' ) )
                                    ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'DONE' ) ) ) ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_resolved[ run_id = lv_run obj_type = 'DOMA' obj_name = c_missing_doma ] ) ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = <ls_ctx>-terminal_count ).
    LOOP AT <ls_ctx>-files INTO DATA(ls_file).
      cl_abap_unit_assert=>assert_equals( exp = '/src/no_tran/' act = ls_file-file-path ).
    ENDLOOP.
  ENDMETHOD.

  METHOD partition_forced_sequential.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.

    DATA(lt_input) = VALUE zif_abapgit_definitions=>ty_tadir_tt(
      ( tadir( iv_obj_type = 'ECTC' iv_obj_name = 'ZECTC' ) )
      ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_NT' iv_path = '/src/no_tran/' ) )
      ( tadir( iv_obj_type = 'CLAS' iv_obj_name = 'ZCL_OK' ) ) ).

    TRY.
        DATA(ls_parallel) = zcl_abapgit_ortec_ser_orch=>partition_objects(
          it_tadir                   = lt_input
          iv_max_processes           = 4
          is_i18n_params             = ls_params
          it_wo_translation_patterns = VALUE #( ( `*/no_tran/*` ) ) ).
        DATA(ls_single) = zcl_abapgit_ortec_ser_orch=>partition_objects(
          it_tadir         = lt_input
          iv_max_processes = 1
          is_i18n_params   = ls_params ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_parallel-forced_seq ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( ls_parallel-eligible ) ).
    cl_abap_unit_assert=>assert_equals( exp = 3 act = lines( ls_single-forced_seq ) ).
  ENDMETHOD.

  METHOD reset_seams.
    CLEAR zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc.
    CLEAR zcl_abapgit_ortec_ser_orch=>mv_test_fail_uuid.
    CLEAR zcl_abapgit_ortec_ser_orch=>mv_test_fail_fallback.
    zcl_abapgit_ortec_ser_orch=>mv_resource_retry_wait_s = 1.
    zcl_abapgit_ortec_ser_orch=>mv_max_actual_batch_bytes = zcl_abapgit_ortec_ser_orch=>c_max_actual_batch_bytes.
  ENDMETHOD.

  METHOD run_failing_fallbacks.
    rv_run_id = new_run_id( ).
    add_context( iv_run_id = rv_run_id iv_expected = 4 iv_with_log = iv_with_log ).
    zcl_abapgit_ortec_ser_orch=>mv_test_fail_fallback = abap_true.

    " receive failure of a single object
    add_dispatch( iv_task   = 'T1'
                  iv_run_id = rv_run_id
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'RECEIVE' ) ) ) ).
    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T1'
      iv_receive_subrc = 1
      it_result        = VALUE #( )
      iv_out_rows      = 0 ).

    " result set not matching the request
    add_dispatch( iv_task   = 'T2'
                  iv_run_id = rv_run_id
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'MISMATCH' ) ) ) ).
    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T2'
      iv_receive_subrc = 0
      it_result        = VALUE #( ( obj_type = 'ZZZZ' obj_name = 'OTHER' ) )
      iv_out_rows      = 1 ).

    " zero-file success row and unmergeable payload row
    add_dispatch( iv_task   = 'T3'
                  iv_run_id = rv_run_id
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'DOMA' iv_obj_name = c_missing_doma ) )
                                       ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'MERGE_FAIL' ) ) ) ).
    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T3'
      iv_receive_subrc = 0
      it_result        = VALUE #(
        ( obj_type = 'DOMA' obj_name = c_missing_doma rc = 0 output_file_count = 0 )
        ( obj_type = 'ZZZZ' obj_name = 'MERGE_FAIL' rc = 0 output_file_count = 1 files_xstring = '0102' ) )
      iv_out_rows      = 2 ).
  ENDMETHOD.

  METHOD serialize_uuid_failure.
    DATA lt_tadir  TYPE zif_abapgit_definitions=>ty_tadir_tt.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.

    ls_params-main_language = sy-langu.
    zcl_abapgit_ortec_ser_orch=>mv_test_fail_uuid = abap_true.

    TRY.
        zcl_abapgit_ortec_ser_orch=>serialize(
          it_tadir         = lt_tadir
          iv_max_processes = 2
          is_i18n_params   = ls_params ).
        cl_abap_unit_assert=>fail( msg = 'run id failure must fail the run' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>assert_char_cp( exp = '*run id*' act = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_run_context ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_ssfo_cache_active( ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_fdt0_cache_active( ) ).
  ENDMETHOD.

  METHOD serialize_dispatch_fallback.
    DATA ls_params TYPE zif_abapgit_definitions=>ty_i18n_params.

    ls_params-main_language      = sy-langu.
    ls_params-main_language_only = abap_true.
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 1 ) ).

    TRY.
        DATA(lt_files) = zcl_abapgit_ortec_ser_orch=>serialize(
          it_tadir         = VALUE #( ( tadir( iv_obj_type = 'DOMA' iv_obj_name = c_missing_doma ) ) )
          iv_max_processes = 2
          is_i18n_params   = ls_params ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc ).
    cl_abap_unit_assert=>assert_not_initial( lt_files ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_run_context ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
  ENDMETHOD.

  METHOD dispatch_started_awaits.
    DATA(lv_run) = new_run_id( ).
    add_context( iv_run_id = lv_run iv_expected = 2 ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 0 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>before_dispatch(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'A' ) )
                                    ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'B' ) ) )
          iv_attempt     = 1
          iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_dispatch ) ).
    LOOP AT zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO DATA(ls_d).
      cl_abap_unit_assert=>assert_equals( exp = zcl_abapgit_ortec_ser_orch=>c_state_awaiting act = ls_d-state ).
      cl_abap_unit_assert=>assert_equals( exp = 2 act = lines( ls_d-object_keys ) ).
      cl_abap_unit_assert=>assert_equals( exp = 'B1' act = ls_d-batch_id ).
    ENDLOOP.
    cl_abap_unit_assert=>assert_equals( exp = 1 act = <ls_ctx>-in_flight ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = <ls_ctx>-dispatch_seq ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run ) ).
  ENDMETHOD.

  METHOD dispatch_retries_resource.
    DATA(lv_run) = new_run_id( ).
    add_context( lv_run ).
    zcl_abapgit_ortec_ser_orch=>mv_resource_retry_wait_s = 0.
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 3 ) ( 3 ) ( 0 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>dispatch_batch(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'A' ) ) )
          iv_attempt     = 1
          iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_dispatch ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_failed ).
  ENDMETHOD.

  METHOD dispatch_retry_limit.
    DATA(lv_run) = new_run_id( ).
    add_context( lv_run ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    zcl_abapgit_ortec_ser_orch=>mv_resource_retry_wait_s = 0.
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 3 ) ( 3 ) ( 3 ) ( 3 ) ( 3 ) ( 3 ) ( 0 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>dispatch_batch(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( tadir( iv_obj_type = 'DOMA' iv_obj_name = c_missing_doma ) ) )
          iv_attempt     = 1
          iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    " six RESOURCE_FAILUREs consumed, the seventh entry is never reached
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc ) ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
    cl_abap_unit_assert=>assert_equals( exp = 0 act = <ls_ctx>-in_flight ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_resolved[ run_id = lv_run obj_type = 'DOMA' obj_name = c_missing_doma ] ) ) ).
  ENDMETHOD.

  METHOD dispatch_failure_falls_back.
    DATA(lv_run) = new_run_id( ).
    add_context( lv_run ).
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 1 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>dispatch_batch(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'NOPE' ) ) )
          iv_attempt     = 1
          iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_failed[ run_id = lv_run obj_type = 'ZZZZ' obj_name = 'NOPE' ] ) ) ).
  ENDMETHOD.

  METHOD dispatch_without_context.
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 0 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>dispatch_batch(
          iv_run_id      = new_run_id( )
          it_object_keys = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'A' ) ) )
          iv_attempt     = 1
          iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc ) ).
  ENDMETHOD.

  METHOD before_dispatch_splits.
    DATA lv_singletons TYPE i.

    DATA(lv_run) = new_run_id( ).
    add_context( iv_run_id = lv_run iv_expected = 3 ).
    zcl_abapgit_ortec_ser_orch=>mv_max_actual_batch_bytes = -1.
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 0 ) ( 0 ) ( 0 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>before_dispatch(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'A' ) )
                                    ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'B' ) )
                                    ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'C' ) ) )
          iv_attempt     = 1
          iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 3 act = lines( zcl_abapgit_ortec_ser_orch=>mt_dispatch ) ).
    LOOP AT zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO DATA(ls_d).
      IF lines( ls_d-object_keys ) = 1.
        lv_singletons = lv_singletons + 1.
      ENDIF.
    ENDLOOP.
    cl_abap_unit_assert=>assert_equals( exp = 3 act = lv_singletons ).
  ENDMETHOD.

  METHOD before_dispatch_depth_cap.
    DATA(lv_run) = new_run_id( ).
    add_context( iv_run_id = lv_run iv_expected = 2 ).
    zcl_abapgit_ortec_ser_orch=>mv_max_actual_batch_bytes = -1.
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 0 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>before_dispatch(
          iv_run_id      = lv_run
          it_object_keys = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'A' ) )
                                    ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'B' ) ) )
          iv_attempt     = 1
          iv_batch_id    = 'B1'
          iv_split_depth = zcl_abapgit_ortec_ser_orch=>c_max_pre_dispatch_splits ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_dispatch ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc ) ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = zcl_abapgit_ortec_ser_orch=>count_failed_objects( lv_run ) ).
  ENDMETHOD.

  METHOD drain_stops_at_capacity.
    DATA(lv_run) = new_run_id( ).
    add_context( iv_run_id = lv_run iv_expected = 2 ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).
    APPEND VALUE #( items = VALUE #( ( tadir = tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'A' ) ) ) ) TO <ls_ctx>-queue.
    APPEND VALUE #( items = VALUE #( ( tadir = tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'B' ) ) ) ) TO <ls_ctx>-queue.
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 0 ) ( 0 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>drain_queue( lv_run ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    " worker_count = 1: one batch in flight, the other stays queued
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_dispatch ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( <ls_ctx>-queue ) ).
    cl_abap_unit_assert=>assert_equals( exp = 1 act = <ls_ctx>-in_flight ).
  ENDMETHOD.

  METHOD process_fallback_raises.
    DATA(lv_run) = run_failing_fallbacks( abap_true ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).

    cl_abap_unit_assert=>assert_equals( exp = 4 act = <ls_ctx>-failed_count ).
    cl_abap_unit_assert=>assert_initial( zcl_abapgit_ortec_ser_orch=>mt_resolved ).
    " every raising fallback is logged, plus the mismatch/zero-file/merge warnings
    cl_abap_unit_assert=>assert_true( xsdbool( <ls_ctx>-ii_log->count( ) >= 7 ) ).
  ENDMETHOD.

  METHOD process_fallback_raises_nolog.
    DATA(lv_run) = run_failing_fallbacks( abap_false ).
    ASSIGN zcl_abapgit_ortec_ser_orch=>mt_run_context[ run_id = lv_run ] TO FIELD-SYMBOL(<ls_ctx>).

    cl_abap_unit_assert=>assert_equals( exp = 4 act = <ls_ctx>-failed_count ).
    cl_abap_unit_assert=>assert_equals( exp = 4 act = lines( zcl_abapgit_ortec_ser_orch=>mt_failed ) ).
  ENDMETHOD.

  METHOD empty_batch_round_trip.
    DATA lt_keys TYPE zif_abapgit_definitions=>ty_tadir_tt.

    DATA(lv_run) = new_run_id( ).
    add_context( iv_run_id = lv_run iv_expected = 0 ).
    zcl_abapgit_ortec_ser_orch=>mt_test_dispatch_subrc = VALUE #( ( 0 ) ).

    TRY.
        zcl_abapgit_ortec_ser_orch=>dispatch_batch(
          iv_run_id      = lv_run
          it_object_keys = lt_keys
          iv_attempt     = 1
          iv_batch_id    = 'B1' ).
      CATCH zcx_abapgit_exception INTO DATA(lx_error).
        cl_abap_unit_assert=>fail( msg = lx_error->get_text( ) ).
    ENDTRY.

    cl_abap_unit_assert=>assert_equals( exp = 1 act = lines( zcl_abapgit_ortec_ser_orch=>mt_dispatch ) ).
    LOOP AT zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO DATA(ls_d).
      zcl_abapgit_ortec_ser_orch=>process_batch_result(
        iv_task          = ls_d-task_name
        iv_receive_subrc = 0
        it_result        = VALUE #( )
        iv_out_rows      = 0 ).
    ENDLOOP.

    LOOP AT zcl_abapgit_ortec_ser_orch=>mt_dispatch INTO ls_d.
      cl_abap_unit_assert=>assert_equals( exp = zcl_abapgit_ortec_ser_orch=>c_state_received act = ls_d-state ).
    ENDLOOP.
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_ser_orch=>is_run_complete( lv_run ) ).
  ENDMETHOD.

  METHOD process_unrequested_fail_row.
    DATA(lv_run) = new_run_id( ).
    DATA(li_log) = add_context( iv_run_id = lv_run iv_expected = 1 ).
    add_dispatch( iv_task   = 'T1'
                  iv_run_id = lv_run
                  it_keys   = VALUE #( ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'A' ) )
                                       ( tadir( iv_obj_type = 'ZZZZ' iv_obj_name = 'A' ) ) ) ).

    zcl_abapgit_ortec_ser_orch=>process_batch_result(
      iv_task          = 'T1'
      iv_receive_subrc = 0
      it_result        = VALUE #( ( obj_type = 'ZZZZ' obj_name = 'C' rc = 4 msgv1 = 'stray' )
                                  ( obj_type = 'ZZZZ' obj_name = 'A' rc = 4 msgv1 = 'real' ) )
      iv_out_rows      = 2 ).

    cl_abap_unit_assert=>assert_false( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_failed[ run_id = lv_run obj_type = 'ZZZZ' obj_name = 'C' ] ) ) ).
    cl_abap_unit_assert=>assert_true( xsdbool( line_exists(
      zcl_abapgit_ortec_ser_orch=>mt_failed[ run_id = lv_run obj_type = 'ZZZZ' obj_name = 'A' ] ) ) ).
    cl_abap_unit_assert=>assert_equals( exp = 2 act = li_log->count( ) ).
  ENDMETHOD.
ENDCLASS.
