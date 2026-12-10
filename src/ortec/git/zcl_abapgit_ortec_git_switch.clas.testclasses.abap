CLASS ltcl_persist_failures DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_git_switch DEFINITION LOCAL FRIENDS ltcl_persist_failures.

"! Snapshot/restore of the live ORTEC persistence rows (ZABAPGIT type
"! ORTEC: the shared #REPO_CONFIG row and the current user's row). The
"! persisted switch setters rewrite these whole rows, which also hold real
"! repository settings - every test class that calls a persisted setter
"! must take a snapshot in setup and restore it exactly in teardown.
CLASS ltc_ortec_config_guard DEFINITION FOR TESTING CREATE PUBLIC.
  PUBLIC SECTION.
    METHODS snapshot.
    METHODS restore.
  PRIVATE SECTION.
    TYPES ty_rows TYPE STANDARD TABLE OF zabapgit WITH DEFAULT KEY.
    DATA mt_rows TYPE ty_rows.
    METHODS read_rows
      RETURNING VALUE(rt_rows) TYPE ty_rows.
ENDCLASS.

CLASS ltc_ortec_config_guard IMPLEMENTATION.
  METHOD read_rows.
    SELECT * FROM zabapgit INTO TABLE rt_rows
      WHERE type = zcl_abapgit_persistence_ortec=>c_type_ortec
        AND ( value = zcl_abapgit_persistence_ortec=>c_shared_repo_config
           OR value = sy-uname ).
  ENDMETHOD.

  METHOD snapshot.
    mt_rows = read_rows( ).
  ENDMETHOD.

  METHOD restore.
    DATA lt_current TYPE ty_rows.
    FIELD-SYMBOLS <ls_row> TYPE zabapgit.

    ROLLBACK WORK.
    lt_current = read_rows( ).
    " Rows that did not exist before the test are removed; pre-existing rows
    " are written back unchanged (never deleted).
    LOOP AT lt_current ASSIGNING <ls_row>.
      READ TABLE mt_rows WITH KEY type = <ls_row>-type value = <ls_row>-value TRANSPORTING NO FIELDS.
      IF sy-subrc <> 0.
        DELETE zabapgit FROM <ls_row>.
      ENDIF.
    ENDLOOP.
    IF mt_rows IS NOT INITIAL.
      MODIFY zabapgit FROM TABLE mt_rows.
    ENDIF.
    COMMIT WORK AND WAIT.
  ENDMETHOD.
ENDCLASS.

CLASS ltcl_serial_batch_switch DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS:
      c_url_a TYPE string VALUE 'https://test-git-switch-batch-a.example.com/repo.git',
      c_url_b TYPE string VALUE 'https://test-git-switch-batch-b.example.com/repo.git'.

    DATA mo_config_guard TYPE REF TO ltc_ortec_config_guard.

    METHODS:
      setup,
      teardown,
      roundtrip_via_switch FOR TESTING RAISING cx_static_check,
      default_off_unconfigured_repo FOR TESTING RAISING cx_static_check,
      reads_per_repo_not_global FOR TESTING RAISING cx_static_check,
      no_url_falls_back_to_test_seam FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_serial_batch_switch IMPLEMENTATION.

  METHOD setup.
    CREATE OBJECT mo_config_guard.
    mo_config_guard->snapshot( ).
  ENDMETHOD.

  METHOD teardown.
    " Restore the test-seam CLASS-DATA to its documented default so this
    " class does not leak state into other test classes sharing the
    " no-URL fallback path.
    zcl_abapgit_ortec_git_switch=>set_serial_batch_active( abap_false ).
    mo_config_guard->restore( ).
  ENDMETHOD.

  METHOD roundtrip_via_switch.

    zcl_abapgit_ortec_git_switch=>set_repo_use_serial_batch(
      iv_url     = c_url_a
      iv_enabled = abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>get_repo_use_serial_batch( c_url_a )
      exp = abap_true ).

  ENDMETHOD.

  METHOD default_off_unconfigured_repo.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>get_repo_use_serial_batch(
                'https://never-configured-switch.example.com/repo.git' )
      exp = abap_false ).

  ENDMETHOD.

  METHOD reads_per_repo_not_global.

    zcl_abapgit_ortec_git_switch=>set_repo_use_serial_batch(
      iv_url     = c_url_a
      iv_enabled = abap_true ).
    zcl_abapgit_ortec_git_switch=>set_repo_use_serial_batch(
      iv_url     = c_url_b
      iv_enabled = abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_serial_batch_active( c_url_a )
      exp = abap_true
      msg = 'Repository A opted in must route to the adaptive batch path' ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_serial_batch_active( c_url_b )
      exp = abap_false
      msg = 'Repository B did not opt in and must not be affected by repository A' ).

  ENDMETHOD.

  METHOD no_url_falls_back_to_test_seam.

    " Regression: existing callers that construct a controlled state
    " without a repository URL must keep working exactly as before this
    " change (Phase 7 will remove this fallback's remaining relevance).
    zcl_abapgit_ortec_git_switch=>set_serial_batch_active( abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_serial_batch_active( )
      exp = abap_true ).

    zcl_abapgit_ortec_git_switch=>set_serial_batch_active( abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_serial_batch_active( )
      exp = abap_false ).

  ENDMETHOD.

ENDCLASS.


CLASS ltcl_serial_prefetch_switch DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    METHODS:
      teardown,
      prefetch_default_off        FOR TESTING RAISING cx_static_check,
      wapa_default_off            FOR TESTING RAISING cx_static_check,
      wapa_delegates_to_prefetch  FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_serial_prefetch_switch IMPLEMENTATION.

  METHOD teardown.
    " SER-SLICE-3 Phase 7: OFF is the documented default - restore it so
    " this class does not leak state into other test classes sharing the
    " same session-global CLASS-DATA.
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_false ).
  ENDMETHOD.

  METHOD prefetch_default_off.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_serial_prefetch_active( )
      exp = abap_false
      msg = 'Finding F-1 fix: classic per-object path must default to NOT consulting ORTEC caches' ).

  ENDMETHOD.

  METHOD wapa_default_off.

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_wapa_active( )
      exp = abap_false
      msg = 'Finding F-2 fix: WAPA replacement must default off, not unconditionally on' ).

  ENDMETHOD.

  METHOD wapa_delegates_to_prefetch.

    " ZCL_ABAPGIT_ORTEC_SER_ORCH=>SERIALIZE cannot run standalone in a unit
    " test (needs live RFC batch dispatch + DB-backed result polling), so
    " this directly exercises the PREPARE/CLEAR-adjacent
    " set_serial_prefetch_active pairing logic that ORCH's own run window
    " relies on - proving IS_WAPA_ACTIVE and IS_SERIAL_PREFETCH_ACTIVE
    " share the exact same underlying flag.
    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_true ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_serial_prefetch_active( )
      exp = abap_true ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_wapa_active( )
      exp = abap_true ).

    zcl_abapgit_ortec_git_switch=>set_serial_prefetch_active( abap_false ).

    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_serial_prefetch_active( )
      exp = abap_false ).
    cl_abap_unit_assert=>assert_equals(
      act = zcl_abapgit_ortec_git_switch=>is_wapa_active( )
      exp = abap_false ).

  ENDMETHOD.

ENDCLASS.


"! Session switches and per-repository flags not covered above. Every
"! session switch is saved in setup and restored in teardown; persisted
"! flags only use the dedicated test URL and are reset to OFF afterwards.
CLASS ltcl_session_switches DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_url TYPE string VALUE 'https://test-git-switch-batch-a.example.com/repo.git'.

    DATA mv_bulk_exists TYPE abap_bool.
    DATA mv_avoid_timeout TYPE abap_bool.
    DATA mv_fdt0 TYPE abap_bool.
    DATA mv_ssfo TYPE abap_bool.
    DATA mo_config_guard TYPE REF TO ltc_ortec_config_guard.

    METHODS:
      setup,
      teardown,
      bulk_exists_roundtrip FOR TESTING RAISING cx_static_check,
      avoid_timeout_roundtrip FOR TESTING RAISING cx_static_check,
      avoid_timeout_inactive_noop FOR TESTING RAISING cx_static_check,
      avoid_timeout_active_runs FOR TESTING RAISING cx_static_check,
      fdt0_cache_roundtrip FOR TESTING RAISING cx_static_check,
      ssfo_cache_roundtrip FOR TESTING RAISING cx_static_check,
      repo_cache_roundtrip FOR TESTING RAISING cx_static_check,
      repo_cache_default_off FOR TESTING RAISING cx_static_check,
      serial_stats_roundtrip FOR TESTING RAISING cx_static_check,
      serial_stats_no_url_is_off FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_session_switches IMPLEMENTATION.

  METHOD setup.
    mv_bulk_exists = zcl_abapgit_ortec_git_switch=>is_bulk_exists_active( ).
    mv_avoid_timeout = zcl_abapgit_ortec_git_switch=>is_avoid_timeout_active( ).
    mv_fdt0 = zcl_abapgit_ortec_git_switch=>is_fdt0_cache_active( ).
    mv_ssfo = zcl_abapgit_ortec_git_switch=>is_ssfo_cache_active( ).
    CREATE OBJECT mo_config_guard.
    mo_config_guard->snapshot( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_git_switch=>set_bulk_exists_active( mv_bulk_exists ).
    zcl_abapgit_ortec_git_switch=>set_avoid_timeout_active( mv_avoid_timeout ).
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( mv_fdt0 ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( mv_ssfo ).
    mo_config_guard->restore( ).
  ENDMETHOD.

  METHOD bulk_exists_roundtrip.
    zcl_abapgit_ortec_git_switch=>set_bulk_exists_active( abap_false ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_bulk_exists_active( ) ).
    zcl_abapgit_ortec_git_switch=>set_bulk_exists_active( abap_true ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>is_bulk_exists_active( ) ).
  ENDMETHOD.

  METHOD avoid_timeout_roundtrip.
    zcl_abapgit_ortec_git_switch=>set_avoid_timeout_active( abap_false ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_avoid_timeout_active( ) ).
    zcl_abapgit_ortec_git_switch=>set_avoid_timeout_active( abap_true ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>is_avoid_timeout_active( ) ).
  ENDMETHOD.

  METHOD avoid_timeout_inactive_noop.
    zcl_abapgit_ortec_git_switch=>set_avoid_timeout_active( abap_false ).
    " Must return without calling TH_REDISPATCH and leave the flag untouched.
    zcl_abapgit_ortec_git_switch=>avoid_timeout( ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_avoid_timeout_active( ) ).
  ENDMETHOD.

  METHOD avoid_timeout_active_runs.
    zcl_abapgit_ortec_git_switch=>set_avoid_timeout_active( abap_true ).
    " TH_REDISPATCH failures are swallowed (EXCEPTIONS OTHERS); the call
    " must never raise or change the switch.
    zcl_abapgit_ortec_git_switch=>avoid_timeout( ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>is_avoid_timeout_active( ) ).
  ENDMETHOD.

  METHOD fdt0_cache_roundtrip.
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( abap_true ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>is_fdt0_cache_active( ) ).
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( abap_false ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_fdt0_cache_active( ) ).
  ENDMETHOD.

  METHOD ssfo_cache_roundtrip.
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_true ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>is_ssfo_cache_active( ) ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( abap_false ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_ssfo_cache_active( ) ).
  ENDMETHOD.

  METHOD repo_cache_roundtrip.
    zcl_abapgit_ortec_git_switch=>set_use_repo_cache(
      iv_url     = c_url
      iv_enabled = abap_true ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>get_use_repo_cache( c_url ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>is_active_for_repo( c_url ) ).

    zcl_abapgit_ortec_git_switch=>set_use_repo_cache(
      iv_url     = c_url
      iv_enabled = abap_false ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_active_for_repo( c_url ) ).
  ENDMETHOD.

  METHOD repo_cache_default_off.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_active_for_repo(
      'https://never-configured-switch.example.com/repo.git' ) ).
  ENDMETHOD.

  METHOD serial_stats_roundtrip.
    zcl_abapgit_ortec_git_switch=>set_repo_use_serial_stats(
      iv_url     = c_url
      iv_enabled = abap_true ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>get_repo_use_serial_stats( c_url ) ).
    cl_abap_unit_assert=>assert_true( zcl_abapgit_ortec_git_switch=>is_serial_stats_active( c_url ) ).

    zcl_abapgit_ortec_git_switch=>set_repo_use_serial_stats(
      iv_url     = c_url
      iv_enabled = abap_false ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_serial_stats_active( c_url ) ).
  ENDMETHOD.

  METHOD serial_stats_no_url_is_off.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_serial_stats_active( ) ).
  ENDMETHOD.

ENDCLASS.


"! Persistence failures inside the switch wrappers (fault injected via
"! gv_test_fail_persist): getters must degrade to OFF, setters must
"! swallow the error. The fault is raised before any persistence access,
"! so no live ZABAPGIT row is read or written; the config guard is kept
"! as a safety net anyway.
CLASS ltcl_persist_failures DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_url TYPE string VALUE 'https://test-git-switch-batch-a.example.com/repo.git'.

    DATA mo_config_guard TYPE REF TO ltc_ortec_config_guard.

    METHODS:
      setup,
      teardown,
      getters_degrade_to_off FOR TESTING RAISING cx_static_check,
      setters_swallow_errors FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_persist_failures IMPLEMENTATION.

  METHOD setup.
    CREATE OBJECT mo_config_guard.
    mo_config_guard->snapshot( ).
    zcl_abapgit_ortec_git_switch=>gv_test_fail_persist = abap_true.
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_git_switch=>gv_test_fail_persist = abap_false.
    mo_config_guard->restore( ).
  ENDMETHOD.

  METHOD getters_degrade_to_off.
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>get_use_repo_cache( c_url ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_active_for_repo( c_url ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>get_repo_use_serial_batch( c_url ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_serial_batch_active( c_url ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>get_repo_use_serial_stats( c_url ) ).
    cl_abap_unit_assert=>assert_false( zcl_abapgit_ortec_git_switch=>is_serial_stats_active( c_url ) ).
  ENDMETHOD.

  METHOD setters_swallow_errors.
    " None of these may raise; with the fault active nothing is persisted,
    " so every flag keeps the value it had before (whatever that is).
    zcl_abapgit_ortec_git_switch=>gv_test_fail_persist = abap_false.
    DATA(lv_cache) = zcl_abapgit_ortec_git_switch=>get_use_repo_cache( c_url ).
    DATA(lv_batch) = zcl_abapgit_ortec_git_switch=>get_repo_use_serial_batch( c_url ).
    DATA(lv_stats) = zcl_abapgit_ortec_git_switch=>get_repo_use_serial_stats( c_url ).

    zcl_abapgit_ortec_git_switch=>gv_test_fail_persist = abap_true.
    zcl_abapgit_ortec_git_switch=>set_use_repo_cache(
      iv_url     = c_url
      iv_enabled = xsdbool( lv_cache = abap_false ) ).
    zcl_abapgit_ortec_git_switch=>set_repo_use_serial_batch(
      iv_url     = c_url
      iv_enabled = xsdbool( lv_batch = abap_false ) ).
    zcl_abapgit_ortec_git_switch=>set_repo_use_serial_stats(
      iv_url     = c_url
      iv_enabled = xsdbool( lv_stats = abap_false ) ).

    zcl_abapgit_ortec_git_switch=>gv_test_fail_persist = abap_false.
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_git_switch=>get_use_repo_cache( c_url )
      exp = lv_cache
      msg = 'A failed setter must not have changed the cache flag' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_git_switch=>get_repo_use_serial_batch( c_url )
      exp = lv_batch
      msg = 'A failed setter must not have changed the batch flag' ).
    cl_abap_unit_assert=>assert_equals( act = zcl_abapgit_ortec_git_switch=>get_repo_use_serial_stats( c_url )
      exp = lv_stats
      msg = 'A failed setter must not have changed the stats flag' ).
  ENDMETHOD.

ENDCLASS.
