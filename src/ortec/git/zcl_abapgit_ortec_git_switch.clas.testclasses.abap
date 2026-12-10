CLASS ltcl_persist_failures DEFINITION DEFERRED.
CLASS zcl_abapgit_ortec_git_switch DEFINITION LOCAL FRIENDS ltcl_persist_failures.

"! ABAP SQL test double for ZABAPGIT. The persisted switch setters rewrite
"! whole ORTEC persistence rows (shared #REPO_CONFIG and the user row) that
"! also hold real repository settings, so every test class that reaches the
"! persistence layer runs against an empty double instead of the live table.
CLASS lcl_zabapgit_double DEFINITION FINAL FOR TESTING.
  PUBLIC SECTION.
    CLASS-METHODS create
      RETURNING VALUE(ri_environment) TYPE REF TO if_osql_test_environment.
ENDCLASS.

CLASS lcl_zabapgit_double IMPLEMENTATION.
  METHOD create.
    ri_environment = cl_osql_test_environment=>create( VALUE #( ( 'ZABAPGIT' ) ) ).
  ENDMETHOD.
ENDCLASS.

CLASS ltcl_serial_batch_switch DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS:
      c_url_a TYPE string VALUE 'https://test-git-switch-batch-a.example.com/repo.git',
      c_url_b TYPE string VALUE 'https://test-git-switch-batch-b.example.com/repo.git'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS:
      setup,
      teardown,
      roundtrip_via_switch FOR TESTING RAISING cx_static_check,
      default_off_unconfigured_repo FOR TESTING RAISING cx_static_check,
      reads_per_repo_not_global FOR TESTING RAISING cx_static_check,
      no_url_falls_back_to_test_seam FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_serial_batch_switch IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = lcl_zabapgit_double=>create( ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
  ENDMETHOD.

  METHOD teardown.
    " Restore the test-seam CLASS-DATA to its documented default so this
    " class does not leak state into other test classes sharing the
    " no-URL fallback path.
    zcl_abapgit_ortec_git_switch=>set_serial_batch_active( abap_false ).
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
"! flags only use the dedicated test URL and land in the ZABAPGIT double.
CLASS ltcl_session_switches DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_url TYPE string VALUE 'https://test-git-switch-batch-a.example.com/repo.git'.

    DATA mv_bulk_exists TYPE abap_bool.
    DATA mv_avoid_timeout TYPE abap_bool.
    DATA mv_fdt0 TYPE abap_bool.
    DATA mv_ssfo TYPE abap_bool.
    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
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

  METHOD class_setup.
    gi_environment = lcl_zabapgit_double=>create( ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    mv_bulk_exists = zcl_abapgit_ortec_git_switch=>is_bulk_exists_active( ).
    mv_avoid_timeout = zcl_abapgit_ortec_git_switch=>is_avoid_timeout_active( ).
    mv_fdt0 = zcl_abapgit_ortec_git_switch=>is_fdt0_cache_active( ).
    mv_ssfo = zcl_abapgit_ortec_git_switch=>is_ssfo_cache_active( ).
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_git_switch=>set_bulk_exists_active( mv_bulk_exists ).
    zcl_abapgit_ortec_git_switch=>set_avoid_timeout_active( mv_avoid_timeout ).
    zcl_abapgit_ortec_git_switch=>set_fdt0_cache_active( mv_fdt0 ).
    zcl_abapgit_ortec_git_switch=>set_ssfo_cache_active( mv_ssfo ).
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
"! swallow the error. The fault is raised before any persistence access;
"! the reference reads without the fault go to the ZABAPGIT double.
CLASS ltcl_persist_failures DEFINITION FOR TESTING
  RISK LEVEL HARMLESS
  DURATION SHORT FINAL.

  PRIVATE SECTION.
    CONSTANTS c_url TYPE string VALUE 'https://test-git-switch-batch-a.example.com/repo.git'.

    CLASS-DATA gi_environment TYPE REF TO if_osql_test_environment.

    CLASS-METHODS class_setup.
    CLASS-METHODS class_teardown.
    METHODS:
      setup,
      teardown,
      getters_degrade_to_off FOR TESTING RAISING cx_static_check,
      setters_swallow_errors FOR TESTING RAISING cx_static_check.

ENDCLASS.


CLASS ltcl_persist_failures IMPLEMENTATION.

  METHOD class_setup.
    gi_environment = lcl_zabapgit_double=>create( ).
  ENDMETHOD.

  METHOD class_teardown.
    gi_environment->destroy( ).
  ENDMETHOD.

  METHOD setup.
    gi_environment->clear_doubles( ).
    zcl_abapgit_ortec_git_switch=>gv_test_fail_persist = abap_true.
  ENDMETHOD.

  METHOD teardown.
    zcl_abapgit_ortec_git_switch=>gv_test_fail_persist = abap_false.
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
